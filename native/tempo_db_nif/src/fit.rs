//! Fits the entries of a batch to their schemas, and encodes them for the log.
//!
//! This must give what `TempoDB.Fit.elixir/4` gives. The encoding is that of `TempoDB.Storage.Codec.row/3`.
//! Whatever does not fit stops everything, as Elixir then finds out what is wrong.

use std::collections::HashMap;

use rustler::types::tuple::{get_tuple, make_tuple};
use rustler::{Atom, Binary, Encoder, Env, Error, NewBinary, Term, TermType};

use crate::atoms;

/// The length of a tag that is absent. No string may be so long.
pub const ABSENT: usize = u32::MAX as usize;

pub enum Stop {
    /// The batch is not of the simple kind.
    Fallback,
    /// A point has no time, and the time of the clock was not given.
    Clock,
}

// A term of another type than wanted.
impl From<Error> for Stop {
    fn from(_: Error) -> Self {
        Stop::Fallback
    }
}

pub type Fit<T> = Result<T, Stop>;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Type {
    Int,
    Float,
    Text,
    Bool,
}

/// `{max_batch_points, max_string_bytes, first_time, last_time, bytes of a point, bytes of a column}`
type Limits = (usize, usize, i64, i64, usize, usize);

/// A schema in use, and what the batch has of it.
struct Known<'a> {
    id: Term<'a>,
    number: u32,
    version: Term<'a>,
    tags: Vec<Term<'a>>,
    fields: Vec<(Term<'a>, Type)>,
    first: i64,
}

impl<'a> Known<'a> {
    fn new(id: Term<'a>, schema: Term<'a>) -> Fit<Self> {
        let fields: Vec<(Term, Atom)> = schema.map_get(atoms::fields())?.decode()?;
        let fields = fields
            .into_iter()
            .map(|(name, kind)| Ok((name, kind_of(kind)?)))
            .collect::<Fit<_>>()?;

        Ok(Known {
            id,
            number: id.decode()?,
            version: schema.map_get(atoms::version())?,
            tags: schema.map_get(atoms::tags())?.decode()?,
            fields,
            first: i64::MAX,
        })
    }
}

pub fn kind_of(atom: Atom) -> Fit<Type> {
    if atom == atoms::float64() {
        Ok(Type::Float)
    } else if atom == atoms::int64() {
        Ok(Type::Int)
    } else if atom == atoms::string() {
        Ok(Type::Text)
    } else if atom == atoms::boolean() {
        Ok(Type::Bool)
    } else {
        Err(Stop::Fallback)
    }
}

/// Terms that every point is compared with.
struct Common<'a> {
    nil: Term<'a>,
    yes: Term<'a>,
    no: Term<'a>,
    tags: Term<'a>,
    timestamp: Term<'a>,
    no_tags: Term<'a>,
}

#[rustler::nif(schedule = "DirtyCpu")]
fn fit_batch<'a>(
    env: Env<'a>,
    entries: Term<'a>,
    ids: Term<'a>,
    schemas: Term<'a>,
    limits: Limits,
    now: Term<'a>,
) -> Term<'a> {
    match fit(env, entries, ids, schemas, limits, now) {
        Ok(batch) => batch,
        Err(Stop::Fallback) => atoms::fallback().encode(env),
        Err(Stop::Clock) => atoms::clock().encode(env),
    }
}

fn fit<'a>(
    env: Env<'a>,
    mut entries: Term<'a>,
    ids: Term<'a>,
    schemas: Term<'a>,
    limits: Limits,
    now: Term<'a>,
) -> Fit<Term<'a>> {
    let (max_points, max_string, first_time, last_time, point_bytes, column_bytes) = limits;
    let max_string = max_string.min(ABSENT - 1);
    let common = Common {
        nil: atoms::nil().encode(env),
        yes: true.encode(env),
        no: false.encode(env),
        tags: atoms::tags().encode(env),
        timestamp: atoms::timestamp().encode(env),
        no_tags: Term::map_new(env),
    };

    let mut known: Vec<Known> = Vec::new();
    let mut places: HashMap<&[u8], usize> = HashMap::new();
    // The measurement of the last point, which mostly is that of the next one.
    let mut last: Option<(&[u8], usize)> = None;

    // A frame starts with the number of new schemas.
    let mut payload: Vec<u8> = vec![0, 0];
    let mut rows: Vec<Term> = Vec::new();
    let mut values: Vec<Term> = Vec::new();
    let mut bytes = 0;

    while !entries.is_empty_list() {
        let (entry, rest) = entries.list_get_cell()?;
        entries = rest;

        if rows.len() >= max_points {
            return Err(Stop::Fallback);
        }

        let (measurement, fields, options) = match *get_tuple(entry)? {
            [measurement, fields] => (measurement, fields, None),
            [measurement, fields, options] => (measurement, fields, Some(options)),
            _ => return Err(Stop::Fallback),
        };

        let name = measurement.decode::<Binary>()?.as_slice();
        let place = match last {
            Some((before, place)) if before == name => place,
            _ => match places.get(name) {
                Some(&place) => place,
                None => {
                    let id = ids.map_get(measurement)?;
                    known.push(Known::new(id, schemas.map_get(id)?)?);
                    places.insert(name, known.len() - 1);
                    known.len() - 1
                }
            },
        };
        last = Some((name, place));
        let schema = &mut known[place];

        // With as many names as the schema, and each of those, a map has no others. So it is no struct either.
        if fields.map_size()? != schema.fields.len() {
            return Err(Stop::Fallback);
        }

        let (tags, time) = options_of(options, &common)?;
        let time = match time {
            Some(time) => time,
            None if now == common.nil => return Err(Stop::Clock),
            None => now,
        };
        let micros: i64 = time.decode()?;

        if micros < first_time || micros > last_time || tags.map_size()? != schema.tags.len() {
            return Err(Stop::Fallback);
        }

        schema.first = schema.first.min(micros);
        payload.extend_from_slice(&schema.number.to_be_bytes());
        payload.extend_from_slice(&micros.to_be_bytes());
        bytes += point_bytes + column_bytes * (schema.tags.len() + schema.fields.len());

        values.clear();
        for name in &schema.tags {
            let value = tags.map_get(*name)?;
            bytes += text(&mut payload, value, max_string)?;
            values.push(value);
        }
        let tags = make_tuple(env, &values);

        values.clear();
        for (name, kind) in &schema.fields {
            let value = fields.map_get(*name)?;
            bytes += field(&mut payload, value, *kind, max_string, &common)?;
            values.push(value);
        }
        let fields = make_tuple(env, &values);

        rows.push(make_tuple(env, &[schema.id, time, tags, fields]));
    }

    let ids: Vec<Term> = known.iter().map(|schema| schema.id).collect();
    let versions: Vec<Term> = known.iter().map(|schema| schema.version).collect();
    let firsts: Vec<i64> = known.iter().map(|schema| schema.first).collect();
    let mut binary = NewBinary::new(env, payload.len());
    binary.as_mut_slice().copy_from_slice(&payload);

    Ok((
        atoms::fitted(),
        rows.len(),
        bytes,
        Term::map_from_term_arrays(env, &ids, &versions)?,
        Term::from(binary),
        Term::map_from_arrays(env, &ids, &firsts)?,
        rows,
    )
        .encode(env))
}

/// The tags and the time: each at most once, in any order, and nothing else.
fn options_of<'a>(
    options: Option<Term<'a>>,
    common: &Common<'a>,
) -> Fit<(Term<'a>, Option<Term<'a>>)> {
    let (mut tags, mut time) = (None, None);

    if let Some(mut options) = options {
        while !options.is_empty_list() {
            let (option, rest) = options.list_get_cell()?;
            options = rest;

            match *get_tuple(option)? {
                [name, value] if name == common.tags && tags.is_none() => tags = Some(value),
                [name, value] if name == common.timestamp && time.is_none() => time = Some(value),
                _ => return Err(Stop::Fallback),
            }
        }
    }

    Ok((tags.unwrap_or(common.no_tags), time))
}

/// Appends a string with its length, and returns that.
fn text(payload: &mut Vec<u8>, value: Term, max: usize) -> Fit<usize> {
    let text = value.decode::<Binary>()?.as_slice();

    if text.len() > max || std::str::from_utf8(text).is_err() {
        return Err(Stop::Fallback);
    }

    payload.extend_from_slice(&(text.len() as u32).to_be_bytes());
    payload.extend_from_slice(text);
    Ok(text.len())
}

/// Appends a zero for nil, or a one and the value. Returns the length of a string.
fn field<'a>(
    payload: &mut Vec<u8>,
    value: Term<'a>,
    kind: Type,
    max: usize,
    common: &Common<'a>,
) -> Fit<usize> {
    if value == common.nil {
        payload.push(0);
        return Ok(0);
    }

    payload.push(1);
    match kind {
        // Rustler would make a float of an integer.
        Type::Float if value.get_type() == TermType::Float => {
            payload.extend_from_slice(&value.decode::<f64>()?.to_be_bytes());
        }
        Type::Int => payload.extend_from_slice(&value.decode::<i64>()?.to_be_bytes()),
        Type::Bool if value == common.yes => payload.push(1),
        Type::Bool if value == common.no => payload.push(0),
        Type::Text => return text(payload, value, max),
        _ => return Err(Stop::Fallback),
    }
    Ok(0)
}
