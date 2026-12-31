//! Points in memory by column, see `docs/design-native-buffer.md` and `lib/tempo_db/buffer.ex`.
//!
//! Rows are only added, with rising sequences, so the highest sequence of some moment is a view that does not change.
//!
//! There are three locks. `writer` is held for a whole insert, and only its holder adds to the table. The lock of the table
//! is held to look something up, shared while an insert checks its payload, and never while its holder waits for a bucket.
//! A reader may take it while it holds a bucket. So nobody waits in a circle.

mod columns;
mod fill;
mod pack;
mod sums;

use std::collections::{BTreeMap, HashMap};
use std::ops::Bound::Included;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock, RwLockReadGuard, RwLockWriteGuard, TryLockError};

use rustler::types::tuple::make_tuple;
use rustler::{
    Atom, Binary, Encoder, Env, Error, LocalPid, Monitor, NewBinary, NifResult, Resource,
    ResourceArc, Term,
};

use crate::atoms;
use crate::fit::{ABSENT, Type, kind_of};

/// The length of a bucket in microseconds. Windows of 5 minutes, an hour or a day have whole buckets.
const BUCKET: i64 = 300_000_000;
const BUCKETS_OF_A_DAY: i64 = 86_400_000_000 / BUCKET;
/// The number of a tag that is absent.
const NONE: u32 = u32::MAX;

enum Fail {
    /// A lock is taken, and the caller must not wait.
    Busy,
    /// The buffer was deleted, or the call makes no sense.
    Refused,
    /// There are more groups than allowed.
    TooMany,
    /// A panic has left something half done.
    Broken,
    /// The payload is not one, with the reason of `TempoDB.Storage.Codec`.
    Malformed(Atom),
}

type Done<T> = Result<T, Fail>;

fn answer<'a>(env: Env<'a>, result: Done<Term<'a>>) -> NifResult<Term<'a>> {
    match result {
        Ok(term) => Ok(term),
        Err(Fail::Busy) => Ok(atoms::busy().encode(env)),
        Err(Fail::TooMany) => Ok(atoms::too_many().encode(env)),
        Err(Fail::Malformed(reason)) => Ok((atoms::error(), reason).encode(env)),
        // As a table of ETS that is gone.
        Err(Fail::Refused) => Err(Error::BadArg),
        Err(Fail::Broken) => Err(Error::RaiseAtom("native_buffer_broken")),
    }
}

fn read<T>(lock: &RwLock<T>, wait: bool) -> Done<RwLockReadGuard<'_, T>> {
    if wait {
        return lock.read().map_err(|_| Fail::Broken);
    }
    lock.try_read().map_err(|error| match error {
        TryLockError::WouldBlock => Fail::Busy,
        TryLockError::Poisoned(_) => Fail::Broken,
    })
}

fn write<T>(lock: &RwLock<T>, wait: bool) -> Done<RwLockWriteGuard<'_, T>> {
    if wait {
        return lock.write().map_err(|_| Fail::Broken);
    }
    lock.try_write().map_err(|error| match error {
        TryLockError::WouldBlock => Fail::Busy,
        TryLockError::Poisoned(_) => Fail::Broken,
    })
}

/// What a bucket and each of its columns take, apart from the rows. Few rows in many buckets need more for this than
/// for themselves.
const BUCKET_BYTES: usize = 282;
const TAG_BYTES: usize = 50;
const FIELD_BYTES: usize = 160;
/// What a tag value takes in the dictionary, apart from its text.
const NAME_BYTES: usize = 100;
/// One part in so many of the space for strings can be free.
const SPARE_TEXT: usize = 8;

/// About what an allocation takes.
fn allocated(bytes: usize) -> usize {
    if bytes == 0 { 0 } else { (bytes + 16).max(32) }
}

/// The values of a field. One that is not valid has a zero, or an empty string.
enum Values {
    Int(Vec<i64>),
    Float(Vec<f64>),
    Bool(Vec<bool>),
    /// All strings one after the other, and where each ends.
    Text(Vec<u8>, Vec<usize>),
}

struct Field {
    values: Values,
    valid: Vec<bool>,
}

impl Field {
    /// A column that comes after some rows, which do not have it.
    fn new(kind: Type, rows: usize) -> Self {
        let values = match kind {
            Type::Int => Values::Int(vec![0; rows]),
            Type::Float => Values::Float(vec![0.0; rows]),
            Type::Bool => Values::Bool(vec![false; rows]),
            Type::Text => Values::Text(Vec::new(), vec![0; rows]),
        };
        Field {
            values,
            valid: vec![false; rows],
        }
    }

    fn kind(&self) -> Type {
        match self.values {
            Values::Int(_) => Type::Int,
            Values::Float(_) => Type::Float,
            Values::Bool(_) => Type::Bool,
            Values::Text(..) => Type::Text,
        }
    }

    fn push(&mut self, value: Option<Value>) {
        self.valid.push(value.is_some());
        match (&mut self.values, value) {
            (Values::Int(all), Some(Value::Int(v))) => all.push(v),
            (Values::Float(all), Some(Value::Float(v))) => all.push(v),
            (Values::Bool(all), Some(Value::Bool(v))) => all.push(v),
            (Values::Text(all, ends), Some(Value::Text(v))) => {
                // Twice as much each time would be a lot of free space for long strings.
                if all.capacity() - all.len() < v.len() {
                    all.reserve_exact(v.len().max(all.len() / SPARE_TEXT));
                }
                all.extend_from_slice(v);
                ends.push(all.len());
            }
            (Values::Int(all), _) => all.push(0),
            (Values::Float(all), _) => all.push(0.0),
            (Values::Bool(all), _) => all.push(false),
            (Values::Text(all, ends), _) => ends.push(all.len()),
        }
    }

    fn term<'a>(&self, env: Env<'a>, at: usize) -> Term<'a> {
        if !self.valid[at] {
            return atoms::nil().encode(env);
        }
        match &self.values {
            Values::Int(all) => all[at].encode(env),
            Values::Float(all) => all[at].encode(env),
            Values::Bool(all) => all[at].encode(env),
            Values::Text(all, ends) => {
                let start = if at == 0 { 0 } else { ends[at - 1] };
                binary(env, &all[start..ends[at]])
            }
        }
    }

    /// The bytes of a string, and none for others.
    fn text(&self, at: usize) -> usize {
        match &self.values {
            Values::Text(_, ends) => ends[at] - if at == 0 { 0 } else { ends[at - 1] },
            _ => 0,
        }
    }

    fn memory(&self) -> usize {
        let values = match &self.values {
            Values::Int(all) => allocated(all.capacity() * 8),
            Values::Float(all) => allocated(all.capacity() * 8),
            Values::Bool(all) => allocated(all.capacity()),
            Values::Text(all, ends) => allocated(all.capacity()) + allocated(ends.capacity() * 8),
        };
        allocated(self.valid.capacity()) + values
    }
}

fn binary<'a>(env: Env<'a>, bytes: &[u8]) -> Term<'a> {
    let mut binary = NewBinary::new(env, bytes.len());
    binary.as_mut_slice().copy_from_slice(bytes);
    binary.into()
}

/// The rows of a measurement in 5 minutes, in the order of writing.
#[derive(Default)]
struct Bucket {
    times: Vec<i64>,
    seqs: Vec<i64>,
    tags: Vec<Vec<u32>>,
    fields: Vec<Field>,
    /// Whether a row has an earlier time than one before it.
    late: bool,
    /// Then this has the places of the rows by time, once a reader needed them.
    order: OnceLock<Vec<u32>>,
    /// Those of the first rows, from before the last inserts. The next order is made of them, so there is only one.
    before: Mutex<Vec<u32>>,
}

/// The rows of a bucket by time and sequence.
struct Sorted<'b> {
    bucket: &'b Bucket,
    order: Option<&'b [u32]>,
}

impl Sorted<'_> {
    fn place(&self, n: usize) -> usize {
        self.order.map_or(n, |order| order[n] as usize)
    }

    fn key(&self, n: usize) -> (i64, i64) {
        let at = self.place(n);
        (self.bucket.times[at], self.bucket.seqs[at])
    }

    /// How many rows at the beginning meet a condition that no later one meets.
    fn count(&self, condition: impl Fn((i64, i64)) -> bool) -> usize {
        let (mut low, mut high) = (0, self.bucket.times.len());
        while low < high {
            let middle = low + (high - low) / 2;
            if condition(self.key(middle)) {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        low
    }
}

impl Bucket {
    /// Sorting can take a while, which only those may do who may also wait.
    fn sorted(&self, wait: bool) -> Done<Sorted<'_>> {
        let order = match (self.late, self.order.get()) {
            (false, _) => None,
            (true, Some(order)) => Some(order.as_slice()),
            (true, None) if !wait => return Err(Fail::Busy),
            (true, None) => Some(self.order.get_or_init(|| self.places()).as_slice()),
        };
        Ok(Sorted {
            bucket: self,
            order,
        })
    }

    fn places(&self) -> Vec<u32> {
        // A panic while sorting would have left it empty, which is right too.
        let mut before = self
            .before
            .lock()
            .unwrap_or_else(|broken| broken.into_inner());
        let mut places = std::mem::take(&mut *before);
        let rows = places.len()..self.times.len();
        places.reserve_exact(rows.len());
        places.extend(rows.map(|at| at as u32));
        // Stable, so rows of one time stay in the order of their sequences. It is quick where most are in order already.
        places.sort_by_key(|&at| self.times[at as usize]);
        places
    }

    /// Adds the columns that a schema has got since. Returns what they take without any row.
    fn widen(&mut self, shape: &Shape) -> Done<usize> {
        let rows = self.times.len();
        let (tags, fields) = (self.tags.len(), self.fields.len());
        self.tags.reserve_exact(shape.tags.saturating_sub(tags));
        self.fields
            .reserve_exact(shape.fields.len().saturating_sub(fields));

        while self.tags.len() < shape.tags {
            self.tags.push(vec![NONE; rows]);
        }
        for (n, &kind) in shape.fields.iter().enumerate() {
            match self.fields.get(n) {
                None => self.fields.push(Field::new(kind, rows)),
                Some(field) if field.kind() != kind => return Err(Fail::Refused),
                Some(_) => {}
            }
        }
        let new = if rows == 0 { BUCKET_BYTES } else { 0 };
        Ok(new + (self.tags.len() - tags) * TAG_BYTES + (self.fields.len() - fields) * FIELD_BYTES)
    }

    fn memory(&self) -> usize {
        let tags = self.tags.iter().map(|tag| allocated(tag.capacity() * 4));
        let fields = self.fields.iter().map(Field::memory);

        // With its place in the tree.
        allocated(size_of::<RwLock<Bucket>>() + 16)
            + 40
            + allocated(self.times.capacity() * 8)
            + allocated(self.seqs.capacity() * 8)
            + allocated(self.tags.capacity() * size_of::<Vec<u32>>())
            + allocated(self.fields.capacity() * size_of::<Field>())
            + self
                .order
                .get()
                .map_or(0, |order| allocated(order.capacity() * 4))
            + self
                .before
                .lock()
                .map_or(0, |before| allocated(before.capacity() * 4))
            + tags.chain(fields).sum::<usize>()
    }
}

/// The columns of a schema.
struct Shape {
    tags: usize,
    fields: Vec<Type>,
}

type Key = (u32, i64);
type Shared = Arc<RwLock<Bucket>>;

#[derive(Default)]
struct Table {
    buckets: BTreeMap<Key, Shared>,
    dictionary: Dictionary,
    /// The newest schemas that inserts came with.
    shapes: HashMap<u32, Arc<Shape>>,
}

/// Tag values by number, and the other way round.
#[derive(Default)]
struct Dictionary {
    names: Vec<Arc<[u8]>>,
    numbers: HashMap<Arc<[u8]>, u32>,
}

impl Dictionary {
    fn number(&mut self, name: &[u8]) -> u32 {
        if let Some(&number) = self.numbers.get(name) {
            return number;
        }
        self.add(name.into())
    }

    /// Adds a name that it does not have.
    fn add(&mut self, name: Arc<[u8]>) -> u32 {
        let number = self.names.len() as u32;
        self.names.push(name.clone());
        self.numbers.insert(name, number);
        number
    }
}

#[derive(Default)]
struct Written {
    /// The last sequence.
    last: i64,
    /// How many tag values inserts have counted.
    names: usize,
}

pub struct Buffer {
    /// Nothing, once it was deleted.
    table: RwLock<Option<Table>>,
    writer: Mutex<Written>,
    rows: AtomicUsize,
}

#[rustler::resource_impl]
impl Resource for Buffer {
    const IMPLEMENTS_DOWN: bool = true;

    /// The process that made it has ended without deleting it. As with ETS, that ends the buffer too.
    fn down<'a>(&'a self, _env: Env<'a>, _pid: LocalPid, _monitor: Monitor) {
        self.clear();
    }
}

/// The bytes of a payload that are still to come.
struct Bytes<'b>(&'b [u8]);

impl<'b> Bytes<'b> {
    fn take(&mut self, count: usize) -> Option<&'b [u8]> {
        let (taken, rest) = self.0.split_at_checked(count)?;
        self.0 = rest;
        Some(taken)
    }

    fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        self.take(N)?.try_into().ok()
    }

    fn byte(&mut self) -> Option<u8> {
        self.array::<1>().map(|[byte]| byte)
    }

    fn long(&mut self) -> Option<i64> {
        self.array().map(i64::from_be_bytes)
    }

    fn size(&mut self) -> Option<usize> {
        self.array().map(|bytes| u32::from_be_bytes(bytes) as usize)
    }

    fn head(&mut self) -> Option<(u32, i64)> {
        Some((self.size()? as u32, self.long()?))
    }

    fn text(&mut self, size: usize) -> Option<&'b [u8]> {
        self.take(size)
            .filter(|text| std::str::from_utf8(text).is_ok())
    }

    /// A value, or none for nil. A float that is none for Elixir is malformed too.
    fn value(&mut self, kind: Type) -> Done<Option<Value<'b>>> {
        match self.byte() {
            Some(0) => return Ok(None),
            Some(1) => {}
            _ => return Err(Fail::Malformed(atoms::value())),
        }
        let value = match kind {
            Type::Int => self.long().map(Value::Int),
            Type::Float => self
                .array()
                .map(f64::from_be_bytes)
                .filter(|v| v.is_finite())
                .map(Value::Float),
            Type::Bool => self.byte().filter(|v| *v < 2).map(|v| Value::Bool(v == 1)),
            Type::Text => {
                let text = self.size().and_then(|size| self.text(size));
                return text
                    .map(|v| Some(Value::Text(v)))
                    .ok_or(Fail::Malformed(atoms::string()));
            }
        };
        value.map(Some).ok_or(Fail::Malformed(atoms::value()))
    }
}

enum Value<'b> {
    Int(i64),
    Float(f64),
    Bool(bool),
    Text(&'b [u8]),
}

/// Rows that follow each other in a payload and in a bucket.
struct Run<'b> {
    key: Key,
    shape: Arc<Shape>,
    rows: usize,
    bytes: Bytes<'b>,
}

/// What an insert has found in a payload: the runs, the numbers of all tags, and the strings together.
struct Checked<'b> {
    runs: Vec<Run<'b>>,
    tags: Vec<u32>,
    /// Tag values that the dictionary does not have yet, in the order of the numbers that they will get.
    names: Vec<Arc<[u8]>>,
    text: usize,
    columns: usize,
}

/// Changes nothing. `shapes` has the schemas that came with the payload.
fn check<'b>(
    table: &Table,
    payload: &'b [u8],
    count: usize,
    shapes: &HashMap<u32, Arc<Shape>>,
) -> Done<Checked<'b>> {
    let known = &table.dictionary;
    let mut new: HashMap<&'b [u8], u32> = HashMap::new();
    let mut bytes = Bytes(payload);
    let mut found = Checked {
        runs: Vec::new(),
        tags: Vec::new(),
        names: Vec::new(),
        text: 0,
        columns: 0,
    };

    for _ in 0..count {
        let start = Bytes(bytes.0);
        let (id, time) = bytes.head().ok_or(Fail::Malformed(atoms::row()))?;
        let shape = shapes
            .get(&id)
            .or_else(|| table.shapes.get(&id))
            .ok_or(Fail::Malformed(atoms::measurement()))?;
        let key = (id, time.div_euclid(BUCKET));

        match found.runs.last_mut() {
            Some(run) if run.key == key => run.rows += 1,
            _ => found.runs.push(Run {
                key,
                shape: shape.clone(),
                rows: 1,
                bytes: start,
            }),
        }

        for _ in 0..shape.tags {
            let number = match bytes.size() {
                Some(ABSENT) => NONE,
                size => {
                    let name = size
                        .and_then(|size| bytes.text(size))
                        .ok_or(Fail::Malformed(atoms::string()))?;
                    found.text += name.len();
                    match known.numbers.get(name) {
                        Some(&number) => number,
                        None => *new.entry(name).or_insert_with(|| {
                            found.names.push(name.into());
                            (known.names.len() + found.names.len() - 1) as u32
                        }),
                    }
                }
            };
            found.tags.push(number);
        }
        for &kind in &shape.fields {
            if let Some(Value::Text(text)) = bytes.value(kind)? {
                found.text += text.len();
            }
        }
        found.columns += shape.tags + shape.fields.len();
    }

    if bytes.0.is_empty() {
        Ok(found)
    } else {
        Err(Fail::Malformed(atoms::trailing_bytes()))
    }
}

/// Adds a run that was checked. `tags` has the numbers of its tags and of those after it. Returns what new columns
/// take.
fn append(
    bucket: &mut Bucket,
    run: &mut Run,
    tags: &mut std::slice::Iter<u32>,
    seq: &mut i64,
) -> Done<usize> {
    let shape = run.shape.clone();
    let bytes = bucket.widen(&shape)?;
    if let Some(order) = bucket.order.take() {
        *bucket.before.get_mut().map_err(|_| Fail::Broken)? = order;
    }

    for _ in 0..run.rows {
        let (_, time) = run.bytes.head().ok_or(Fail::Broken)?;
        bucket.late |= bucket.times.last().is_some_and(|&last| last > time);
        bucket.times.push(time);
        bucket.seqs.push(*seq);
        *seq += 1;

        for (n, column) in bucket.tags.iter_mut().enumerate() {
            let number = if n < shape.tags {
                *tags.next().ok_or(Fail::Broken)?
            } else {
                NONE
            };
            column.push(number);
            if number != NONE {
                let size = run.bytes.size().ok_or(Fail::Broken)?;
                run.bytes.take(size).ok_or(Fail::Broken)?;
            } else if n < shape.tags {
                run.bytes.size();
            }
        }
        for (n, field) in bucket.fields.iter_mut().enumerate() {
            field.push(if n < shape.fields.len() {
                run.bytes.value(shape.fields[n])?
            } else {
                None
            });
        }
    }
    Ok(bytes)
}

/// The rows of each measurement and day, the bytes of strings, the number of columns of all rows, and what new buckets,
/// columns and tag values take.
type Added = (Vec<((u32, i64), usize)>, usize, usize, usize);

impl Buffer {
    fn insert(
        &self,
        payload: &[u8],
        count: usize,
        first: i64,
        shapes: Vec<(u32, Shape)>,
        wait: bool,
    ) -> Done<Added> {
        let mut written = match self.writer.try_lock() {
            Ok(written) => written,
            Err(TryLockError::WouldBlock) if !wait => return Err(Fail::Busy),
            Err(TryLockError::WouldBlock) => self.writer.lock().map_err(|_| Fail::Broken)?,
            Err(TryLockError::Poisoned(_)) => return Err(Fail::Broken),
        };
        if first <= written.last {
            return Err(Fail::Refused);
        }

        // All is checked before anything is added, and readers go on meanwhile. Until the lock is taken again the table can
        // only be deleted.
        let shapes: HashMap<u32, Arc<Shape>> = shapes
            .into_iter()
            .map(|(id, shape)| (id, Arc::new(shape)))
            .collect();
        let mut found = self.with_table(wait, |table| check(table, payload, count, &shapes))??;
        let (buckets, places, names) = {
            let mut table = write(&self.table, wait)?;
            let table = table.as_mut().ok_or(Fail::Refused)?;
            table.shapes.extend(shapes);
            for name in found.names.drain(..) {
                table.dictionary.add(name);
            }
            let mut buckets: Vec<Shared> = Vec::new();
            let mut known: HashMap<Key, usize> = HashMap::new();
            let places: Vec<usize> = found
                .runs
                .iter()
                .map(|run| {
                    *known.entry(run.key).or_insert_with(|| {
                        buckets.push(table.buckets.entry(run.key).or_default().clone());
                        buckets.len() - 1
                    })
                })
                .collect();
            (buckets, places, table.dictionary.names.len())
        };

        let mut tags = found.tags.iter();
        let mut seq = first;
        // Also those of an insert that then was busy or refused.
        let mut new = (names - written.names) * NAME_BYTES;

        if wait {
            for (run, &place) in found.runs.iter_mut().zip(&places) {
                let mut bucket = write(&buckets[place], true)?;
                new += append(&mut bucket, run, &mut tags, &mut seq)?;
            }
        } else {
            // All of them or none, as the caller tries again with the whole payload.
            let mut held = buckets
                .iter()
                .map(|bucket| write(bucket, false))
                .collect::<Done<Vec<_>>>()?;
            for (run, &place) in found.runs.iter_mut().zip(&places) {
                new += append(&mut held[place], run, &mut tags, &mut seq)?;
            }
        }

        *written = Written {
            last: seq - 1,
            names,
        };
        self.rows.fetch_add(count, Ordering::Relaxed);

        let mut days: BTreeMap<(u32, i64), usize> = BTreeMap::new();
        for run in &found.runs {
            *days
                .entry((run.key.0, run.key.1.div_euclid(BUCKETS_OF_A_DAY)))
                .or_default() += run.rows;
        }
        Ok((
            days.into_iter().collect(),
            found.text,
            found.columns,
            new + found.text / SPARE_TEXT,
        ))
    }

    /// Frees the memory, also if someone still refers to the buffer.
    fn clear(&self) {
        // What a panic left behind is of no use, but can be freed.
        let table = self
            .table
            .write()
            .unwrap_or_else(|broken| broken.into_inner())
            .take();
        drop(table);
    }

    fn with_table<T>(&self, wait: bool, fun: impl FnOnce(&Table) -> T) -> Done<T> {
        read(&self.table, wait)?
            .as_ref()
            .map(fun)
            .ok_or(Fail::Refused)
    }

    /// The numbers of tag values, or none if one of them is in no row.
    fn wanted(&self, wanted: &[(usize, Binary)], wait: bool) -> Done<Option<Vec<(usize, u32)>>> {
        self.with_table(wait, |table| {
            let numbers = &table.dictionary.numbers;
            wanted
                .iter()
                .map(|(at, name)| numbers.get(name.as_slice()).map(|&number| (*at, number)))
                .collect()
        })
    }

    /// The first bucket from one to another, or the last one if `last`.
    fn bucket(
        &self,
        id: u32,
        from: i64,
        to: i64,
        last: bool,
        wait: bool,
    ) -> Done<Option<(i64, Shared)>> {
        if from > to {
            return Ok(None);
        }
        self.with_table(wait, |table| {
            let mut range = table
                .buckets
                .range((Included((id, from)), Included((id, to))));
            let found = if last {
                range.next_back()
            } else {
                range.next()
            };
            found.map(|(&(_, number), bucket)| (number, bucket.clone()))
        })
    }

    fn span(&self, id: u32, from: i64, to: i64, wait: bool) -> Done<Option<(i64, i64)>> {
        let edge = |last: bool| -> Done<Option<i64>> {
            if from >= to {
                return Ok(None);
            }
            let (mut low, mut high) = (from.div_euclid(BUCKET), (to - 1).div_euclid(BUCKET));

            while let Some((number, bucket)) = self.bucket(id, low, high, last, wait)? {
                let bucket = read(&bucket, wait)?;
                let sorted = bucket.sorted(wait)?;
                let (first, end) = (
                    sorted.count(|(time, _)| time < from),
                    sorted.count(|(time, _)| time < to),
                );
                if first < end {
                    return Ok(Some(sorted.key(if last { end - 1 } else { first }).0));
                }
                if last {
                    high = number - 1
                } else {
                    low = number + 1
                }
            }
            Ok(None)
        };

        Ok(edge(false)?.zip(edge(true)?))
    }
}

/// `{id, from, to, last_seq, descending, rows to return, rows to look at}`
type Query = (u32, i64, i64, i64, bool, usize, usize);

/// Gives the places of the rows of a query, one bucket after the other, to a function. Returns the place to go on from, or
/// none after the last row.
fn walk(
    buffer: &Buffer,
    query: Query,
    wanted: &[(usize, Binary)],
    mut place: (i64, i64),
    wait: bool,
    mut each: impl FnMut(&Bucket, &[u32]) -> Done<()>,
) -> Done<Option<(i64, i64)>> {
    let (id, from, to, last_seq, desc, count, mut steps) = query;
    let Some(wanted) = buffer.wanted(wanted, wait)? else {
        return Ok(None);
    };
    if from >= to {
        return Ok(None);
    }

    let (mut low, mut high) = (from.div_euclid(BUCKET), (to - 1).div_euclid(BUCKET));
    if desc {
        high = high.min(place.0.div_euclid(BUCKET));
    } else {
        low = low.max(place.0.div_euclid(BUCKET));
    }
    let mut found = 0;
    let mut picked: Vec<u32> = Vec::new();

    while let Some((number, bucket)) = buffer.bucket(id, low, high, desc, wait)? {
        let bucket = read(&bucket, wait)?;
        let sorted = bucket.sorted(wait)?;

        let (start, stop) = if desc {
            (
                sorted.count(|(time, _)| time < from),
                sorted.count(|key| key < place && key.0 < to),
            )
        } else {
            (
                sorted.count(|key| key <= place || key.0 < from),
                sorted.count(|(time, _)| time < to),
            )
        };
        picked.clear();

        for n in 0..stop.saturating_sub(start) {
            let n = if desc { stop - 1 - n } else { start + n };
            let at = sorted.place(n);
            let seq = bucket.seqs[at];

            let is = |&(tag, number): &(usize, u32)| {
                bucket
                    .tags
                    .get(tag)
                    .is_some_and(|column| column[at] == number)
            };
            if seq <= last_seq && wanted.iter().all(is) {
                picked.push(at as u32);
                found += 1;
            }

            steps = steps.saturating_sub(1);
            if steps == 0 || found >= count {
                place = (bucket.times[at], seq);
                each(&bucket, &picked)?;
                return Ok(Some(place));
            }
        }
        each(&bucket, &picked)?;

        if desc {
            high = number - 1
        } else {
            low = number + 1
        }
    }
    Ok(None)
}

/// Terms for tag values. Many rows have the same ones, and share them.
#[derive(Default)]
struct Names<'a>(HashMap<u32, Term<'a>>);

impl<'a> Names<'a> {
    fn term(&mut self, env: Env<'a>, table: &Table, number: u32) -> Term<'a> {
        match number {
            NONE => atoms::nil().encode(env),
            _ => *self
                .0
                .entry(number)
                .or_insert_with(|| binary(env, &table.dictionary.names[number as usize])),
        }
    }
}

/// Tuples of tag values, by their numbers.
#[derive(Default)]
struct Sets<'a> {
    names: Names<'a>,
    known: HashMap<Vec<u32>, Term<'a>>,
}

impl<'a> Sets<'a> {
    fn term(&mut self, env: Env<'a>, buffer: &Buffer, set: &[u32], wait: bool) -> Done<Term<'a>> {
        if let Some(&tags) = self.known.get(set) {
            return Ok(tags);
        }
        let names = &mut self.names;
        let terms: Vec<Term> = buffer.with_table(wait, |table| {
            let term = |&number: &u32| names.term(env, table, number);
            set.iter().map(term).collect()
        })?;
        let tags = make_tuple(env, &terms);
        self.known.insert(set.to_vec(), tags);
        Ok(tags)
    }
}

/// Where to go on, for Elixir.
fn next<'a>(env: Env<'a>, place: Option<(i64, i64)>) -> Term<'a> {
    match place {
        Some(place) => place.encode(env),
        None => atoms::done().encode(env),
    }
}

fn rows<'a>(
    env: Env<'a>,
    buffer: &Buffer,
    query: Query,
    wanted: Vec<(usize, Binary)>,
    place: (i64, i64),
    wait: bool,
) -> Done<Term<'a>> {
    let mut found: Vec<Term> = Vec::new();
    let mut sets = Sets::default();
    let mut set: Vec<u32> = Vec::new();
    let mut values: Vec<Term> = Vec::new();

    let place = walk(buffer, query, &wanted, place, wait, |bucket, picked| {
        for &at in picked {
            let at = at as usize;
            set.clear();
            set.extend(bucket.tags.iter().map(|column| column[at]));
            let tags = sets.term(env, buffer, &set, wait)?;
            values.clear();
            values.extend(bucket.fields.iter().map(|field| field.term(env, at)));
            let key = (bucket.times[at], bucket.seqs[at]).encode(env);
            found.push(make_tuple(env, &[key, tags, make_tuple(env, &values)]));
        }
        Ok(())
    })?;
    Ok((found, next(env, place)).encode(env))
}

/// A buffer that lasts until `buffer_delete`, or until the end of the process that calls this.
#[rustler::nif]
fn buffer_new(env: Env) -> NifResult<ResourceArc<Buffer>> {
    let buffer = ResourceArc::new(Buffer {
        table: RwLock::new(Some(Table::default())),
        writer: Mutex::default(),
        rows: AtomicUsize::new(0),
    });
    // There is none if that process has ended already.
    env.monitor(&buffer, &env.pid()).ok_or(Error::BadArg)?;
    Ok(buffer)
}

/// Frees the memory, also if someone still refers to the buffer.
#[rustler::nif(schedule = "DirtyCpu")]
fn buffer_delete(buffer: ResourceArc<Buffer>) -> NifResult<Atom> {
    buffer.clear();
    Ok(atoms::ok())
}

fn insert<'a>(
    env: Env<'a>,
    buffer: &Buffer,
    payload: Binary,
    counts: (usize, i64),
    shapes: Vec<(u32, usize, Vec<Atom>)>,
    wait: bool,
) -> NifResult<Term<'a>> {
    let shapes = shapes
        .into_iter()
        .map(|(id, tags, kinds)| {
            let fields = kinds
                .into_iter()
                .map(kind_of)
                .collect::<Result<_, _>>()
                .map_err(|_| Error::BadArg)?;
            Ok((id, Shape { tags, fields }))
        })
        .collect::<NifResult<Vec<_>>>()?;

    let added = buffer.insert(payload.as_slice(), counts.0, counts.1, shapes, wait);
    answer(
        env,
        added.map(|(days, text, columns, new)| (atoms::ok(), days, text, columns, new).encode(env)),
    )
}

#[rustler::nif(schedule = "DirtyCpu")]
fn buffer_insert<'a>(
    env: Env<'a>,
    buffer: ResourceArc<Buffer>,
    payload: Binary,
    counts: (usize, i64),
    shapes: Vec<(u32, usize, Vec<Atom>)>,
) -> NifResult<Term<'a>> {
    insert(env, &buffer, payload, counts, shapes, true)
}

/// For a few rows. Returns `:busy` where it would have to wait.
#[rustler::nif]
fn buffer_insert_short<'a>(
    env: Env<'a>,
    buffer: ResourceArc<Buffer>,
    payload: Binary,
    counts: (usize, i64),
    shapes: Vec<(u32, usize, Vec<Atom>)>,
) -> NifResult<Term<'a>> {
    insert(env, &buffer, payload, counts, shapes, false)
}

#[rustler::nif(schedule = "DirtyCpu")]
fn buffer_read<'a>(
    env: Env<'a>,
    buffer: ResourceArc<Buffer>,
    query: Query,
    wanted: Vec<(usize, Binary)>,
    place: (i64, i64),
) -> NifResult<Term<'a>> {
    answer(env, rows(env, &buffer, query, wanted, place, true))
}

#[rustler::nif]
fn buffer_read_short<'a>(
    env: Env<'a>,
    buffer: ResourceArc<Buffer>,
    query: Query,
    wanted: Vec<(usize, Binary)>,
    place: (i64, i64),
) -> NifResult<Term<'a>> {
    answer(env, rows(env, &buffer, query, wanted, place, false))
}

#[rustler::nif(schedule = "DirtyCpu")]
fn buffer_span<'a>(
    env: Env<'a>,
    buffer: ResourceArc<Buffer>,
    id: u32,
    from: i64,
    to: i64,
) -> NifResult<Term<'a>> {
    answer(
        env,
        buffer.span(id, from, to, true).map(|span| span.encode(env)),
    )
}

#[rustler::nif]
fn buffer_span_short<'a>(
    env: Env<'a>,
    buffer: ResourceArc<Buffer>,
    id: u32,
    from: i64,
    to: i64,
) -> NifResult<Term<'a>> {
    answer(
        env,
        buffer
            .span(id, from, to, false)
            .map(|span| span.encode(env)),
    )
}

#[rustler::nif]
fn buffer_size(buffer: ResourceArc<Buffer>) -> usize {
    buffer.rows.load(Ordering::Relaxed)
}

/// About how many bytes it takes, for the tests.
#[rustler::nif(schedule = "DirtyCpu")]
fn buffer_memory<'a>(env: Env<'a>, buffer: ResourceArc<Buffer>) -> NifResult<Term<'a>> {
    let measure = || {
        let (buckets, names) = buffer.with_table(true, |table| {
            // A name has two counters before it. The map has a byte and a pair for each place, and some are free.
            let dictionary = &table.dictionary;
            let names: usize = dictionary
                .names
                .iter()
                .map(|name| allocated(name.len() + 16))
                .sum();
            let more =
                dictionary.names.capacity() * 16 + dictionary.numbers.capacity() * 8 / 7 * 25;
            (
                table.buckets.values().cloned().collect::<Vec<_>>(),
                names + more,
            )
        })?;
        buckets
            .iter()
            .try_fold(names, |sum, bucket| Ok(sum + read(bucket, true)?.memory()))
    };
    answer(env, measure().map(|bytes: usize| bytes.encode(env)))
}
