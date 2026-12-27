//! Rows as packed columns, as `Vortex.Array.from_buffer/3` takes them, for the files of a flush.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;

use rustler::{Atom, Encoder, Env, Error, NifResult, ResourceArc, Term};

use super::{BUCKET, Bucket, Buffer, Done, Fail, Field, NONE, Values, answer, binary, read};
use crate::atoms;
use crate::fit::{Type, kind_of};

/// Values of any length one after the other, and where the first one begins and each ends.
struct Text {
    bytes: Vec<u8>,
    ends: Vec<u8>,
}

impl Text {
    fn new() -> Self {
        Text {
            bytes: Vec::new(),
            ends: 0u32.to_ne_bytes().to_vec(),
        }
    }

    fn push(&mut self, value: &[u8]) -> Done<()> {
        self.bytes.extend_from_slice(value);
        let end = u32::try_from(self.bytes.len()).map_err(|_| Fail::Refused)?;
        self.ends.extend_from_slice(&end.to_ne_bytes());
        Ok(())
    }
}

enum Data {
    /// The bytes of numbers, or a byte for each boolean.
    Fixed(Vec<u8>),
    Text(Text),
}

pub(super) struct Column {
    data: Data,
    /// A byte for each row, which is 0 for nil.
    valid: Vec<u8>,
}

impl Column {
    pub(super) fn new(text: bool) -> Self {
        let data = if text {
            Data::Text(Text::new())
        } else {
            Data::Fixed(Vec::new())
        };
        Column {
            data,
            valid: Vec::new(),
        }
    }

    /// Adds a value to a column of text.
    pub(super) fn push_text(&mut self, value: Option<&[u8]>) -> Done<()> {
        let Data::Text(text) = &mut self.data else {
            return Err(Fail::Refused);
        };
        self.valid.push(u8::from(value.is_some()));
        text.push(value.unwrap_or_default())
    }

    /// Adds some rows of a bucket. It has no such field if the field is newer.
    pub(super) fn extend(&mut self, field: Option<&Field>, kind: Type, rows: &[u32]) -> Done<()> {
        let Some(field) = field else {
            self.valid.resize(self.valid.len() + rows.len(), 0);
            match &mut self.data {
                Data::Fixed(bytes) => bytes.resize(bytes.len() + rows.len() * width(kind), 0),
                Data::Text(text) => rows.iter().try_for_each(|_| text.push(&[]))?,
            }
            return Ok(());
        };
        let at = || rows.iter().map(|&at| at as usize);
        self.valid.extend(at().map(|at| u8::from(field.valid[at])));

        match (&mut self.data, &field.values, kind) {
            (Data::Fixed(bytes), Values::Int(all), Type::Int) => {
                bytes.extend(at().flat_map(|at| all[at].to_ne_bytes()));
            }
            (Data::Fixed(bytes), Values::Float(all), Type::Float) => {
                bytes.extend(at().flat_map(|at| all[at].to_ne_bytes()));
            }
            (Data::Fixed(bytes), Values::Bool(all), Type::Bool) => {
                bytes.extend(at().map(|at| u8::from(all[at])));
            }
            (Data::Text(text), Values::Text(all, ends), Type::Text) => {
                at().try_for_each(|at| text.push(&all[start(ends, at)..ends[at]]))?;
            }
            _ => return Err(Fail::Refused),
        }
        Ok(())
    }

    /// `{numbers, validity}` of a column without text.
    pub(super) fn numbers<'a>(&self, env: Env<'a>) -> Term<'a> {
        let (Data::Fixed(bytes) | Data::Text(Text { bytes, .. })) = &self.data;
        (binary(env, bytes), binary(env, &self.valid)).encode(env)
    }

    /// `{data, offsets, validity}`, with nil for offsets that are not needed and if no value is nil.
    pub(super) fn term<'a>(&self, env: Env<'a>) -> Term<'a> {
        let nil = atoms::nil().encode(env);
        let (data, offsets) = match &self.data {
            Data::Fixed(bytes) => (binary(env, bytes), nil),
            Data::Text(text) => (binary(env, &text.bytes), binary(env, &text.ends)),
        };
        let valid = if self.valid.contains(&0) {
            binary(env, &self.valid)
        } else {
            nil
        };
        (data, offsets, valid).encode(env)
    }
}

fn width(kind: Type) -> usize {
    if matches!(kind, Type::Bool) { 1 } else { 8 }
}

fn start(ends: &[usize], at: usize) -> usize {
    if at == 0 { 0 } else { ends[at - 1] }
}

/// The tag values of the rows by number, with their text.
#[derive(Default)]
struct Names(HashMap<u32, Arc<[u8]>>);

impl Names {
    fn get(&mut self, buffer: &Buffer, number: u32) -> Done<&[u8]> {
        Ok(match self.0.entry(number) {
            Entry::Occupied(known) => known.into_mut(),
            Entry::Vacant(place) => place.insert(buffer.with_table(true, |table| {
                table.dictionary.names[number as usize].clone()
            })?),
        })
    }
}

/// What a row takes by the estimate for ETS, which decides where a chunk ends.
fn row_bytes(
    buffer: &Buffer,
    bucket: &Bucket,
    names: &mut Names,
    at: usize,
    overhead: (usize, usize),
) -> Done<usize> {
    let mut bytes = overhead.0 + overhead.1 * (bucket.tags.len() + bucket.fields.len());
    for column in &bucket.tags {
        if column[at] != NONE {
            bytes += names.get(buffer, column[at])?.len();
        }
    }
    for field in &bucket.fields {
        if let Values::Text(_, ends) = &field.values {
            bytes += ends[at] - start(ends, at);
        }
    }
    Ok(bytes)
}

/// `{id, from, to, last_seq}`
type Rows = (u32, i64, i64, i64);
/// `{rows, bytes, bytes of a row, bytes of a column}`
type Limits = (usize, usize, usize, usize);

/// The rows after a place, up to the limits, but at least one.
fn pack<'a>(
    env: Env<'a>,
    buffer: &Buffer,
    (id, from, to, last_seq): Rows,
    mut place: (i64, i64),
    (tags, kinds): (usize, Vec<Type>),
    (max_rows, max_bytes, row, column): Limits,
    (set_values, set_bytes): (usize, usize),
) -> Done<Term<'a>> {
    let (mut times, mut seqs): (Vec<u8>, Vec<u8>) = Default::default();
    let mut seen: Option<(i64, i64, i64)> = None;
    let mut numbers: Vec<Vec<u32>> = vec![Vec::new(); tags];
    let mut fields: Vec<Column> = kinds
        .iter()
        .map(|kind| Column::new(matches!(kind, Type::Text)))
        .collect();
    let mut names = Names::default();
    let mut picked: Vec<u32> = Vec::new();
    let (mut rows, mut bytes, mut full) = (0, 0, false);
    let mut low = from.max(place.0).div_euclid(BUCKET);
    let high = (to - 1).div_euclid(BUCKET);

    while !full && let Some((number, bucket)) = buffer.bucket(id, low, high, false, true)? {
        let bucket = read(&bucket, true)?;
        let sorted = bucket.sorted(true)?;
        let first = sorted.count(|key| key <= place || key.0 < from);
        let end = sorted.count(|(time, _)| time < to);
        picked.clear();

        for n in first..end {
            let at = sorted.place(n);
            let (time, seq) = (bucket.times[at], bucket.seqs[at]);
            if seq > last_seq {
                continue;
            }
            let size = row_bytes(buffer, &bucket, &mut names, at, (row, column))?;
            if rows == max_rows || (rows > 0 && bytes + size > max_bytes) {
                full = true;
                break;
            }
            rows += 1;
            bytes += size;
            place = (time, seq);
            picked.push(at as u32);
            times.extend_from_slice(&time.to_ne_bytes());
            seqs.extend_from_slice(&seq.to_ne_bytes());
            seen = Some(seen.map_or((time, seq, seq), |(first, min, max)| {
                (first, min.min(seq), max.max(seq))
            }));
        }

        for (tag, column) in numbers.iter_mut().enumerate() {
            match bucket.tags.get(tag) {
                Some(all) => column.extend(picked.iter().map(|&at| all[at as usize])),
                None => column.resize(rows, NONE),
            }
        }
        for (n, column) in fields.iter_mut().enumerate() {
            column.extend(bucket.fields.get(n), kinds[n], &picked)?;
        }
        low = number + 1;
    }

    let Some((first, min_seq, max_seq)) = seen else {
        return Ok(atoms::done().encode(env));
    };
    let (mut sets, mut columns) = (Vec::with_capacity(tags), Vec::with_capacity(tags));

    for numbers in &numbers {
        let mut column = Column::new(true);
        let Data::Text(text) = &mut column.data else {
            return Err(Fail::Broken);
        };
        for &number in numbers {
            column.valid.push(u8::from(number != NONE));
            text.push(if number == NONE {
                &[]
            } else {
                names.get(buffer, number)?
            })?;
        }
        columns.push(column.term(env));

        let mut set = numbers.clone();
        set.sort_unstable();
        set.dedup();
        set.retain(|&number| number != NONE);
        let mut values: Vec<Term> = Vec::new();
        let mut size = 0;
        if set.len() <= set_values {
            for number in set {
                let name = names.get(buffer, number)?;
                size += name.len();
                values.push(binary(env, name));
            }
        } else {
            size = usize::MAX;
        }
        // Nil for a tag with many values.
        sets.push(if size <= set_bytes {
            values.encode(env)
        } else {
            atoms::nil().encode(env)
        });
    }

    let fields: Vec<Term> = fields.iter().map(|field| field.term(env)).collect();
    let stats = (rows, first, place.0, min_seq, max_seq);
    let keys = (binary(env, &times), binary(env, &seqs));
    Ok(((stats, keys, columns, fields, sets), place).encode(env))
}

/// Returns `{{stats, keys, tags, fields, sets}, place}` with the place to go on from, or `:done` without a row.
#[rustler::nif(schedule = "DirtyCpu")]
fn buffer_pack<'a>(
    env: Env<'a>,
    buffer: ResourceArc<Buffer>,
    rows: Rows,
    place: (i64, i64),
    shape: (usize, Vec<Atom>),
    limits: Limits,
    set_limits: (usize, usize),
) -> NifResult<Term<'a>> {
    let kinds = shape
        .1
        .into_iter()
        .map(kind_of)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| Error::BadArg)?;
    let shape = (shape.0, kinds);
    answer(
        env,
        pack(env, &buffer, rows, place, shape, limits, set_limits),
    )
}
