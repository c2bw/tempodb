//! Rows from elsewhere, such as files, in a buffer for one use, so that the code for points in memory adds them up too.

use std::sync::{Arc, RwLock};

use rustler::{Atom, Binary, Env, Error, ListIterator, NifResult, ResourceArc, Term};

use super::{BUCKET, Bucket, Buffer, Dictionary, Done, Fail, Field, NONE, Value, answer, write};
use crate::atoms;
use crate::fit::{Type, kind_of};
use rustler::Encoder;

fn list(term: Term) -> Done<ListIterator> {
    term.decode().map_err(|_| Fail::Refused)
}

/// The numbers of tag values. Rows that follow each other often have the same one.
fn numbers(dictionary: &mut Dictionary, column: Term, rows: usize) -> Done<Vec<u32>> {
    let mut numbers = Vec::with_capacity(rows);
    let mut last: Option<(&[u8], u32)> = None;
    for value in list(column)? {
        if value.is_atom() {
            numbers.push(NONE);
            continue;
        }
        let name = value.decode::<Binary>().map_err(|_| Fail::Refused)?;
        let name = name.as_slice();
        let number = match last {
            Some((before, number)) if before == name => number,
            _ => dictionary.number(name),
        };
        last = Some((name, number));
        numbers.push(number);
    }
    Ok(numbers)
}

fn value<'a>(term: Term<'a>, kind: Type) -> Done<Option<Value<'a>>> {
    if term.is_atom() && kind != Type::Bool {
        return Ok(None);
    }
    match kind {
        Type::Int => term.decode().map(Value::Int),
        Type::Float => term.decode().map(Value::Float),
        // Nobody adds up others.
        _ => return Err(Fail::Refused),
    }
    .map(Some)
    .map_err(|_| Fail::Refused)
}

type Columns<'a> = (Vec<i64>, Vec<i64>, Vec<Term<'a>>, Vec<Term<'a>>);

/// Puts rows, `{times, seqs, tags, fields}` with a list for each column, into an empty buffer. They must be in order of time
/// and sequence. The sequences need not rise, so whoever reads must want them all. The fields must be numbers.
#[rustler::nif(schedule = "DirtyCpu")]
fn buffer_fill<'a>(
    env: Env<'a>,
    buffer: ResourceArc<Buffer>,
    id: u32,
    kinds: Vec<Atom>,
    columns: Columns<'a>,
) -> NifResult<Term<'a>> {
    let kinds = kinds.into_iter().map(kind_of);
    let kinds: Vec<Type> = kinds.collect::<Result<_, _>>().map_err(|_| Error::BadArg)?;
    let (times, seqs, tags, fields) = columns;

    let fill = || {
        let rows = times.len();
        let _writer = buffer.writer.lock().map_err(|_| Fail::Broken)?;
        let mut table = write(&buffer.table, true)?;
        let table = table.as_mut().ok_or(Fail::Refused)?;
        let tags = tags
            .iter()
            .map(|&column| numbers(&mut table.dictionary, column, rows))
            .collect::<Done<Vec<_>>>()?;
        let mut fields = fields
            .iter()
            .map(|&column| list(column))
            .collect::<Done<Vec<_>>>()?;

        if !table.buckets.is_empty()
            || seqs.len() != rows
            || tags.iter().any(|column| column.len() != rows)
            || fields.len() != kinds.len()
            || !times.is_sorted()
        {
            return Err(Fail::Refused);
        }

        let mut start = 0;
        while start < rows {
            let number = times[start].div_euclid(BUCKET);
            let end =
                start + times[start..].partition_point(|time| time.div_euclid(BUCKET) == number);
            let mut bucket = Bucket {
                times: times[start..end].to_vec(),
                seqs: seqs[start..end].to_vec(),
                tags: tags
                    .iter()
                    .map(|column| column[start..end].to_vec())
                    .collect(),
                ..Bucket::default()
            };
            for (values, &kind) in fields.iter_mut().zip(&kinds) {
                let mut field = Field::new(kind, 0);
                for _ in start..end {
                    field.push(value(values.next().ok_or(Fail::Refused)?, kind)?);
                }
                bucket.fields.push(field);
            }
            table
                .buckets
                .insert((id, number), Arc::new(RwLock::new(bucket)));
            start = end;
        }
        Ok(atoms::ok().encode(env))
    };
    answer(env, fill())
}
