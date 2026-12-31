//! Fits the entries of a batch to their schemas, and encodes them for the log.
//!
//! This must give what `TempoDB.Fit.elixir/4` gives. The encoding is that of `TempoDB.Storage.Codec.row/3`.
//! Whatever does not fit stops everything, as Elixir then finds out what is wrong.

use std::collections::HashMap;

use rustler::types::tuple::get_tuple;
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

/// Points can lack columns in schemas of at most so many tags and fields, or in none.
type Lacks = Option<(usize, usize)>;

/// `{max_batch_points, max_string_bytes, first_time, last_time, bytes of a point, bytes of a column, lacks}`
type Limits = (usize, usize, i64, i64, usize, usize, Lacks);

/// The name of a column as a string and, if there is such an atom, as an atom.
#[derive(Clone, Copy)]
struct Name<'a> {
    text: Term<'a>,
    atom: Option<Term<'a>>,
}

impl<'a> Name<'a> {
    fn new(text: Term<'a>) -> Fit<Self> {
        let bytes = text.decode::<Binary>()?.as_slice();
        // These are values, and no names.
        let atom = if matches!(bytes, b"nil" | b"true" | b"false") {
            None
        } else {
            Atom::existing_from_utf8_bytes(text.get_env(), bytes).ok()
        };
        Ok(Name {
            text,
            atom: atom.map(|atom| atom.to_term(text.get_env())),
        })
    }

    /// Its value in a map.
    fn value(&self, map: Term<'a>, atoms: &mut bool) -> Option<Term<'a>> {
        // Mostly all names of a batch are of one kind.
        let as_atom = || self.atom.and_then(|atom| map.map_get(atom).ok());
        let as_text = || map.map_get(self.text).ok();

        if *atoms && let Some(value) = as_atom() {
            return Some(value);
        }
        if let Some(value) = as_text() {
            *atoms = false;
            return Some(value);
        }
        if *atoms {
            return None;
        }
        let value = as_atom();
        *atoms = value.is_some();
        value
    }
}

/// How many names fewer than the schema a map has. If just so many are not found, then it has no others, and none twice.
struct Lacking(usize);

impl Lacking {
    fn new(columns: usize, given: usize, allowed: bool) -> Fit<Self> {
        match columns.checked_sub(given) {
            Some(names) if names == 0 || allowed => Ok(Lacking(names)),
            _ => Err(Stop::Fallback),
        }
    }

    fn one(&mut self) -> Fit<()> {
        self.0 = self.0.checked_sub(1).ok_or(Stop::Fallback)?;
        Ok(())
    }

    fn end(self) -> Fit<()> {
        if self.0 == 0 {
            Ok(())
        } else {
            Err(Stop::Fallback)
        }
    }
}

/// A schema in use, and what the batch has of it.
struct Known<'a> {
    id: Term<'a>,
    number: u32,
    version: Term<'a>,
    tags: Vec<Name<'a>>,
    fields: Vec<(Name<'a>, Type)>,
    /// Whether its points can lack columns.
    lacking: bool,
    /// Whether the last map had atoms as names.
    atoms: bool,
    first: i64,
}

impl<'a> Known<'a> {
    fn new(id: Term<'a>, schema: Term<'a>, lacks: Lacks) -> Fit<Self> {
        let fields: Vec<(Term, Atom)> = schema.map_get(atoms::fields())?.decode()?;
        let fields: Vec<_> = fields
            .into_iter()
            .map(|(name, kind)| Ok((Name::new(name)?, kind_of(kind)?)))
            .collect::<Fit<_>>()?;
        let tags: Vec<Term> = schema.map_get(atoms::tags())?.decode()?;

        Ok(Known {
            id,
            number: id.decode()?,
            version: schema.map_get(atoms::version())?,
            lacking: lacks.is_some_and(|(most_tags, most_fields)| {
                tags.len() <= most_tags && fields.len() <= most_fields
            }),
            tags: tags.into_iter().map(Name::new).collect::<Fit<_>>()?,
            fields,
            atoms: false,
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
    datetime: Term<'a>,
    calendar: Term<'a>,
    zone: Term<'a>,
    zero: Term<'a>,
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
    let (max_points, max_string, first_time, last_time, point_bytes, column_bytes, lacks) = limits;
    let max_string = max_string.min(ABSENT - 1);
    let common = Common {
        nil: atoms::nil().encode(env),
        yes: true.encode(env),
        no: false.encode(env),
        tags: atoms::tags().encode(env),
        timestamp: atoms::timestamp().encode(env),
        no_tags: Term::map_new(env),
        datetime: atoms::datetime().encode(env),
        calendar: atoms::iso().encode(env),
        zone: "Etc/UTC".encode(env),
        zero: 0.encode(env),
    };

    let mut known: Vec<Known> = Vec::new();
    let mut places: HashMap<Vec<u8>, usize> = HashMap::new();
    // The measurement of the last point, which mostly is that of the next one.
    let mut last: Option<(Term, usize)> = None;

    // A frame starts with the number of new schemas.
    let mut payload: Vec<u8> = vec![0, 0];
    let mut count = 0;
    let mut bytes = 0;

    while !entries.is_empty_list() {
        let (entry, rest) = entries.list_get_cell()?;
        entries = rest;

        if count >= max_points {
            return Err(Stop::Fallback);
        }

        let (measurement, fields, options) = match *get_tuple(entry)? {
            [measurement, fields] => (measurement, fields, None),
            [measurement, fields, options] => (measurement, fields, Some(options)),
            _ => return Err(Stop::Fallback),
        };

        let place = match last {
            Some((before, place)) if before == measurement => place,
            _ => {
                let name = measurement_name(measurement)?;
                match places.get(&name) {
                    Some(&place) => place,
                    None => {
                        let mut text = NewBinary::new(env, name.len());
                        text.as_mut_slice().copy_from_slice(&name);
                        let id = ids.map_get(Term::from(text))?;
                        known.push(Known::new(id, schemas.map_get(id)?, lacks)?);
                        places.insert(name, known.len() - 1);
                        known.len() - 1
                    }
                }
            }
        };
        last = Some((measurement, place));
        let schema = &mut known[place];

        // A map with only names of the schema is no struct either.
        let given = fields.map_size()?;
        if given == 0 {
            return Err(Stop::Fallback);
        }
        let mut no_fields = Lacking::new(schema.fields.len(), given, schema.lacking)?;

        let (tags, time) = options_of(options, &common)?;
        let micros = match time {
            Some(time) if time.is_map() => datetime(time, &common)?,
            Some(time) => time.decode()?,
            None if now == common.nil => return Err(Stop::Clock),
            None => now.decode()?,
        };

        if micros < first_time || micros > last_time {
            return Err(Stop::Fallback);
        }
        let mut no_tags = Lacking::new(schema.tags.len(), tags.map_size()?, schema.lacking)?;
        let given = given + tags.map_size()?;

        schema.first = schema.first.min(micros);
        payload.extend_from_slice(&schema.number.to_be_bytes());
        payload.extend_from_slice(&micros.to_be_bytes());
        bytes += point_bytes + column_bytes * given;

        let mut atoms = schema.atoms;
        for name in &schema.tags {
            match name.value(tags, &mut atoms) {
                Some(value) => bytes += text(&mut payload, value, max_string)?,
                None => {
                    no_tags.one()?;
                    payload.extend_from_slice(&(ABSENT as u32).to_be_bytes());
                }
            }
        }
        no_tags.end()?;
        for (name, kind) in &schema.fields {
            match name.value(fields, &mut atoms) {
                Some(value) => {
                    bytes += field(&mut payload, value, *kind, max_string, &common)?;
                }
                None => {
                    no_fields.one()?;
                    payload.push(0);
                }
            }
        }
        no_fields.end()?;
        schema.atoms = atoms;
        count += 1;
    }

    let ids: Vec<Term> = known.iter().map(|schema| schema.id).collect();
    let versions: Vec<Term> = known.iter().map(|schema| schema.version).collect();
    let firsts: Vec<i64> = known.iter().map(|schema| schema.first).collect();
    let mut binary = NewBinary::new(env, payload.len());
    binary.as_mut_slice().copy_from_slice(&payload);

    Ok((
        atoms::fitted(),
        count,
        bytes,
        Term::map_from_term_arrays(env, &ids, &versions)?,
        Term::from(binary),
        Term::map_from_arrays(env, &ids, &firsts)?,
    )
        .encode(env))
}

/// The name of a measurement, which can be an atom.
fn measurement_name(term: Term) -> Fit<Vec<u8>> {
    if !term.is_atom() {
        return Ok(term.decode::<Binary>()?.as_slice().to_vec());
    }
    match term.atom_to_string()? {
        name if matches!(name.as_str(), "nil" | "true" | "false") => Err(Stop::Fallback),
        name => Ok(name.into_bytes()),
    }
}

/// The Unix microseconds of a `DateTime` in UTC. Elixir also takes some that no function returns, such as those with a
/// leap second, and decides about them.
fn datetime<'a>(time: Term<'a>, common: &Common<'a>) -> Fit<i64> {
    let get = |name: Atom| time.map_get(name);
    let within = |name: Atom, first: i64, last: i64| -> Fit<i64> {
        let value = get(name)?.decode()?;
        if (first..=last).contains(&value) {
            Ok(value)
        } else {
            Err(Stop::Fallback)
        }
    };

    if get(atoms::__struct__())? != common.datetime
        || get(atoms::calendar())? != common.calendar
        || get(atoms::utc_offset())? != common.zero
        || get(atoms::std_offset())? != common.zero
        || get(atoms::time_zone())? != common.zone
    {
        return Err(Stop::Fallback);
    }

    let (micros, digits): (i64, i64) = get(atoms::microsecond())?.decode()?;
    let year = within(atoms::year(), -9999, 9999)?;
    let month = within(atoms::month(), 1, 12)?;
    let leap = year.rem_euclid(4) == 0 && (year.rem_euclid(100) != 0 || year.rem_euclid(400) == 0);
    let length = match month {
        2 if leap => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    };
    let day = within(atoms::day(), 1, length)?;
    let hour = within(atoms::hour(), 0, 23)?;
    let minute = within(atoms::minute(), 0, 59)?;
    let second = within(atoms::second(), 0, 59)?;

    if !(0..1_000_000).contains(&micros) || !(0..=6).contains(&digits) {
        return Err(Stop::Fallback);
    }
    let seconds = (days(year, month, day) * 24 + hour) * 3600 + minute * 60 + second;
    Ok(seconds * 1_000_000 + micros)
}

/// The days from 1970-01-01 to a date. The years here begin in March, so that a leap day is the last one.
fn days(year: i64, month: i64, day: i64) -> i64 {
    let year = if month < 3 { year - 1 } else { year };
    let month = (month + 9) % 12;
    let leap_days = year.div_euclid(4) - year.div_euclid(100) + year.div_euclid(400);
    // 719,468 days lie between 0000-03-01 and 1970-01-01.
    year * 365 + leap_days + (month * 153 + 2) / 5 + day - 1 - 719_468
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
