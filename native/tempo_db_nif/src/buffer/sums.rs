//! Counts, sums, and the least and greatest values of points in memory, by window and group.
//!
//! They are what `TempoDB.Aggregate` gave when it added up rows, to the last bit. So the order in which floats are added
//! is part of the result.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::hash::{BuildHasherDefault, Hasher};

use rustler::types::tuple::make_tuple;
use rustler::{Atom, Binary, Encoder, Env, NifResult, ResourceArc, Term};

use super::{BUCKET, Buffer, Dictionary, Done, Fail, NONE, Sorted, Values, answer, binary, read};
use crate::atoms;
use crate::fit::Type;

/// So many rows are added up at once. A sum holds the lock of a bucket for that long.
const STEPS: usize = 50_000;

/// What is known of the values of a field. All but the count mean nothing while that is 0.
#[derive(Clone, Copy, Default)]
struct Total {
    count: u64,
    /// More than all rows that fit into memory can reach.
    int: i128,
    int_low: i64,
    int_high: i64,
    float: f64,
    float_low: f64,
    float_high: f64,
}

/// Beyond the floats a sum is infinite, and stays so.
fn plus(x: f64, y: f64) -> f64 {
    let sum = x + y;
    if sum.is_finite() { sum } else { f64::INFINITY }
}

impl Total {
    fn of_int(v: i64) -> Self {
        Total {
            count: 1,
            int: v.into(),
            int_low: v,
            int_high: v,
            ..Total::default()
        }
    }

    fn of_float(v: f64) -> Self {
        Total {
            count: 1,
            float: v,
            float_low: v,
            float_high: v,
            ..Total::default()
        }
    }

    fn add_int(&mut self, v: i64) {
        if self.count == 0 {
            *self = Total::of_int(v);
            return;
        }
        self.count += 1;
        self.int += i128::from(v);
        self.int_low = self.int_low.min(v);
        self.int_high = self.int_high.max(v);
    }

    fn add_float(&mut self, v: f64) {
        if self.count == 0 {
            *self = Total::of_float(v);
            return;
        }
        self.count += 1;
        self.float = plus(self.float, v);
        self.widen(v, v);
    }

    /// Of equal values the first stays, which shows with 0.0 and -0.0.
    fn widen(&mut self, low: f64, high: f64) {
        if low < self.float_low {
            self.float_low = low;
        }
        if high > self.float_high {
            self.float_high = high;
        }
    }

    fn merge(&mut self, other: &Total) {
        if self.count == 0 {
            *self = *other;
        } else if other.count > 0 {
            self.count += other.count;
            self.int += other.int;
            self.int_low = self.int_low.min(other.int_low);
            self.int_high = self.int_high.max(other.int_high);
            self.float = plus(self.float, other.float);
            self.widen(other.float_low, other.float_high);
        }
    }

    fn term<'a>(&self, env: Env<'a>, stat: Atom, kind: Option<Type>) -> Done<Term<'a>> {
        if stat == atoms::count() {
            return Ok(self.count.encode(env));
        }
        if self.count == 0 {
            return Ok(atoms::nil().encode(env));
        }
        let (int, float) = if stat == atoms::sum() {
            (self.int, self.float)
        } else if stat == atoms::min() {
            (self.int_low.into(), self.float_low)
        } else if stat == atoms::max() {
            (self.int_high.into(), self.float_high)
        } else {
            return Err(Fail::Refused);
        };
        match kind {
            Some(Type::Int) => Ok(int.encode(env)),
            Some(Type::Float) if float.is_finite() => Ok(float.encode(env)),
            Some(Type::Float) => Ok(atoms::infinity().encode(env)),
            _ => Err(Fail::Refused),
        }
    }
}

/// Hashes a few numbers, for which the hasher of the standard library takes longer than all else here.
#[derive(Default)]
struct Quick(u64);

impl Hasher for Quick {
    fn write(&mut self, bytes: &[u8]) {
        bytes.iter().for_each(|&byte| self.write_u64(byte.into()));
    }

    fn write_u32(&mut self, v: u32) {
        self.write_u64(v.into());
    }

    fn write_i64(&mut self, v: i64) {
        self.write_u64(v as u64);
    }

    fn write_u64(&mut self, v: u64) {
        self.0 = (self.0.rotate_left(5) ^ v).wrapping_mul(0x517c_c1b7_2722_0a95);
    }

    fn finish(&self) -> u64 {
        // Windows have many zeros at their end, and so does the product.
        self.0 ^ (self.0 >> 32)
    }
}

type Quickly<K, V> = HashMap<K, V, BuildHasherDefault<Quick>>;

/// Totals by window and group.
struct Sums {
    places: Quickly<(i64, u32), u32>,
    keys: Vec<(i64, u32)>,
    /// For each field, by place.
    totals: Vec<Vec<Total>>,
}

impl Sums {
    fn new(fields: usize) -> Self {
        Sums {
            places: Quickly::default(),
            keys: Vec::new(),
            totals: vec![Vec::new(); fields],
        }
    }

    fn place(&mut self, key: (i64, u32), max: usize) -> Done<u32> {
        match self.places.entry(key) {
            Entry::Occupied(place) => Ok(*place.get()),
            Entry::Vacant(_) if self.keys.len() >= max => Err(Fail::TooMany),
            Entry::Vacant(place) => {
                let new = self.keys.len() as u32;
                place.insert(new);
                self.keys.push(key);
                for totals in &mut self.totals {
                    totals.push(Total::default());
                }
                Ok(new)
            }
        }
    }

    fn merge(&mut self, other: Sums, max: usize) -> Done<()> {
        for (from, &key) in other.keys.iter().enumerate() {
            let to = self.place(key, max)? as usize;
            for (totals, others) in self.totals.iter_mut().zip(&other.totals) {
                totals[to].merge(&others[from]);
            }
        }
        Ok(())
    }
}

/// The groups of a call, each with the numbers of its tag values. Every buffer has numbers of its own, so these are
/// other ones.
#[derive(Default)]
struct Groups {
    dictionary: Dictionary,
    numbers: HashMap<Vec<u32>, u32>,
    tags: Vec<Vec<u32>>,
}

/// The groups by the numbers of one buffer.
#[derive(Default)]
struct Known {
    /// With one tag, by its number plus one, as `NONE` is the greatest.
    single: Vec<u32>,
    /// With more, a tree with the number of a tag at each step. Its root is 0.
    steps: Quickly<(u32, u32), u32>,
    /// The group at the end of the way through it.
    ends: Vec<u32>,
}

impl Known {
    fn group(
        &mut self,
        groups: &mut Groups,
        buffer: &Buffer,
        columns: &[Option<&[u32]>],
        at: usize,
    ) -> Done<u32> {
        // A bucket can be older than a tag.
        let number = |column: &Option<&[u32]>| column.map_or(NONE, |column| column[at]);

        let (all, place) = match columns {
            [column] => (&mut self.single, number(column).wrapping_add(1) as usize),
            _ => {
                let mut node = 0;
                for column in columns {
                    let new = self.steps.len() as u32 + 1;
                    node = *self.steps.entry((node, number(column))).or_insert(new);
                }
                (&mut self.ends, node as usize)
            }
        };
        if let Some(&group) = all.get(place).filter(|&&group| group != NONE) {
            return Ok(group);
        }
        let numbers: Vec<u32> = columns.iter().map(number).collect();
        let group = groups.find(buffer, &numbers)?;
        if all.len() <= place {
            all.resize(place + 1, NONE);
        }
        all[place] = group;
        Ok(group)
    }
}

impl Groups {
    fn find(&mut self, buffer: &Buffer, numbers: &[u32]) -> Done<u32> {
        let tags: Vec<u32> = buffer.with_table(true, |table| {
            numbers
                .iter()
                .map(|&number| match number {
                    NONE => NONE,
                    _ => self
                        .dictionary
                        .number(&table.dictionary.names[number as usize]),
                })
                .collect()
        })?;
        if let Some(&group) = self.numbers.get(&tags) {
            return Ok(group);
        }
        let group = self.tags.len() as u32;
        self.numbers.insert(tags.clone(), group);
        self.tags.push(tags);
        Ok(group)
    }
}

/// `{id, interval, whether whole buckets are added up on their own, most groups}`
type Question = (u32, Option<i64>, bool, usize);

struct Call<'q> {
    question: Question,
    tags: &'q [usize],
    fields: &'q [usize],
    /// The types of the fields, as far as rows had them.
    kinds: Vec<Option<Type>>,
    groups: Groups,
    /// The place of each group in the window that is open, if the first number is that of the window.
    open: Vec<(u64, u32)>,
    windows: u64,
    /// The rows that count, and the place of each.
    picked: Vec<u32>,
    places: Vec<u32>,
}

/// What rows have to meet.
struct Filter {
    from: i64,
    to: i64,
    last_seq: i64,
    wanted: Vec<(usize, u32)>,
}

impl Call<'_> {
    fn range(&mut self, sums: &mut Sums, buffer: &Buffer, filter: &Filter) -> Done<()> {
        let (id, interval, apart, max) = self.question;
        // If no window can be there already, it makes no difference where its rows are added up.
        let new = sums.keys.is_empty() && interval.is_some_and(|interval| interval <= BUCKET);
        let apart = apart && !new;
        if filter.from >= filter.to {
            return Ok(());
        }
        let mut known = Known::default();
        let (mut low, high) = (
            filter.from.div_euclid(BUCKET),
            (filter.to - 1).div_euclid(BUCKET),
        );

        while let Some((number, bucket)) = buffer.bucket(id, low, high, false, true)? {
            let start = number * BUCKET;
            let whole = apart && filter.from <= start && filter.to >= start + BUCKET;
            let mut part = Sums::new(self.fields.len());
            let mut place: Option<(i64, i64)> = None;

            loop {
                let bucket = read(&bucket, true)?;
                let rows = bucket.sorted(true)?;
                let first = rows
                    .count(|key| key.0 < filter.from || place.is_some_and(|place| key <= place));
                let end = rows.count(|(time, _)| time < filter.to);
                if first >= end {
                    break;
                }
                let stop = end.min(first + STEPS);
                let into = if whole { &mut part } else { &mut *sums };
                self.rows(into, buffer, &mut known, filter, &rows, first..stop)?;
                if stop == end {
                    break;
                }
                place = Some(rows.key(stop - 1));
            }

            if whole {
                sums.merge(part, max)?;
            }
            low = number + 1;
        }
        Ok(())
    }

    fn rows(
        &mut self,
        sums: &mut Sums,
        buffer: &Buffer,
        known: &mut Known,
        filter: &Filter,
        rows: &Sorted,
        range: std::ops::Range<usize>,
    ) -> Done<()> {
        let (_, interval, _, max) = self.question;
        let bucket = rows.bucket;

        self.picked.clear();
        self.picked.extend(range.map(|n| rows.place(n) as u32));
        if bucket.seqs.last().is_some_and(|&seq| seq > filter.last_seq) {
            self.picked
                .retain(|&at| bucket.seqs[at as usize] <= filter.last_seq);
        }
        for &(tag, number) in &filter.wanted {
            match bucket.tags.get(tag) {
                Some(column) => self.picked.retain(|&at| column[at as usize] == number),
                // The bucket is older than the tag.
                None => self.picked.clear(),
            }
        }

        let columns: Vec<Option<&[u32]>> = self
            .tags
            .iter()
            .map(|&tag| bucket.tags.get(tag).map(Vec::as_slice))
            .collect();
        let (mut window, mut till) = (0, i64::MIN);
        self.places.clear();

        for &at in &self.picked {
            let time = bucket.times[at as usize];
            if time >= till {
                // Without windows there is one, which has everything.
                (window, till) = match interval {
                    None => (0, i64::MAX),
                    Some(length) => {
                        let window = time.div_euclid(length) * length;
                        (window, window.saturating_add(length))
                    }
                };
                self.windows += 1;
            }

            let group = known.group(&mut self.groups, buffer, &columns, at as usize)?;
            if self.open.len() <= group as usize {
                self.open.resize(group as usize + 1, (0, 0));
            }
            let open = &mut self.open[group as usize];
            if open.0 != self.windows {
                *open = (self.windows, sums.place((window, group), max)?);
            }
            self.places.push(open.1);
        }

        // One field after the other. The values of each stay in their order.
        for (n, &field) in self.fields.iter().enumerate() {
            let Some(field) = bucket.fields.get(field) else {
                continue;
            };
            let totals = &mut sums.totals[n];
            self.kinds[n] = Some(field.kind());
            let there = self
                .picked
                .iter()
                .zip(&self.places)
                .map(|(&at, &place)| (at as usize, place as usize))
                .filter(|&(at, _)| field.valid[at]);

            match &field.values {
                Values::Int(all) => there.for_each(|(at, place)| totals[place].add_int(all[at])),
                Values::Float(all) => {
                    there.for_each(|(at, place)| totals[place].add_float(all[at]))
                }
                Values::Bool(_) | Values::Text(..) => {
                    there.for_each(|(_, place)| totals[place].count += 1)
                }
            }
        }
        Ok(())
    }

    /// The windows, the groups, and for each field a list of values by stat.
    fn term<'a>(&self, env: Env<'a>, sums: &Sums, stats: &[Atom]) -> Done<Term<'a>> {
        let names = self.groups.dictionary.names.iter();
        let names: Vec<Term> = names.map(|name| binary(env, name)).collect();
        let nil = atoms::nil().encode(env);
        let name = |&number: &u32| match number {
            NONE => nil,
            _ => names[number as usize],
        };
        let group = |tags: &Vec<u32>| make_tuple(env, &tags.iter().map(name).collect::<Vec<_>>());
        let groups: Vec<Term> = self.groups.tags.iter().map(group).collect();

        let windows: Vec<i64> = sums.keys.iter().map(|&(window, _)| window).collect();
        let of: Vec<Term> = sums.keys.iter().map(|&(_, n)| groups[n as usize]).collect();
        let field = |(totals, &kind): (&Vec<Total>, &Option<Type>)| {
            let column = |&stat: &Atom| {
                let values = totals.iter().map(|total| total.term(env, stat, kind));
                Ok((stat, values.collect::<Done<Vec<Term>>>()?).encode(env))
            };
            stats.iter().map(column).collect::<Done<Vec<Term>>>()
        };
        let fields = sums.totals.iter().zip(&self.kinds).map(field);
        Ok((atoms::ok(), windows, of, fields.collect::<Done<Vec<_>>>()?).encode(env))
    }
}

/// Adds up the rows of each range, in all buffers, one after the other. Buffers come with the last sequence to see.
#[rustler::nif(schedule = "DirtyCpu")]
#[allow(clippy::too_many_arguments)]
fn buffer_sums<'a>(
    env: Env<'a>,
    buffers: Vec<(ResourceArc<Buffer>, i64)>,
    ranges: Vec<(i64, i64)>,
    question: Question,
    tags: Vec<usize>,
    fields: Vec<usize>,
    wanted: Vec<(usize, Binary)>,
    stats: Vec<Atom>,
) -> NifResult<Term<'a>> {
    let sum = || {
        if question.1.is_some_and(|interval| interval <= 0) {
            return Err(Fail::Refused);
        }
        let mut sums = Sums::new(fields.len());
        let mut call = Call {
            question,
            tags: &tags,
            fields: &fields,
            kinds: vec![None; fields.len()],
            groups: Groups::default(),
            open: Vec::new(),
            windows: 0,
            picked: Vec::new(),
            places: Vec::new(),
        };

        for &(from, to) in &ranges {
            for (buffer, last_seq) in &buffers {
                // A value without a number is in no row.
                if let Some(wanted) = buffer.wanted(&wanted, true)? {
                    call.range(
                        &mut sums,
                        buffer,
                        &Filter {
                            from,
                            to,
                            last_seq: *last_seq,
                            wanted,
                        },
                    )?;
                }
            }
        }
        call.term(env, &sums, &stats)
    };
    answer(env, sum())
}
