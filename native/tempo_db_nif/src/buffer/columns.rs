//! Some columns of the rows of a query, as lists of terms or packed.

use rustler::{Atom, Binary, Encoder, Env, Error, NifResult, ResourceArc, Term};

use super::pack::Column;
use super::{Buffer, Done, NONE, Names, Query, Sets, answer, binary, next, walk};
use crate::atoms;
use crate::fit::{Type, kind_of};

fn lists<'a>(
    env: Env<'a>,
    buffer: &Buffer,
    query: Query,
    (tags, fields): (Vec<usize>, Vec<usize>),
    wanted: Vec<(usize, Binary)>,
    place: (i64, i64),
) -> Done<Term<'a>> {
    let (mut times, mut seqs): (Vec<i64>, Vec<i64>) = Default::default();
    let mut tag_terms: Vec<Vec<Term>> = vec![Vec::new(); tags.len()];
    let mut field_terms: Vec<Vec<Term>> = vec![Vec::new(); fields.len()];
    let mut names = Names::default();
    let nil = atoms::nil().encode(env);

    let place = walk(buffer, query, &wanted, place, true, |bucket, picked| {
        let rows = || picked.iter().map(|&at| at as usize);
        times.extend(rows().map(|at| bucket.times[at]));
        seqs.extend(rows().map(|at| bucket.seqs[at]));

        // A bucket can be older than a column.
        buffer.with_table(true, |table| {
            for (terms, &tag) in tag_terms.iter_mut().zip(&tags) {
                match bucket.tags.get(tag) {
                    Some(all) => terms.extend(rows().map(|at| names.term(env, table, all[at]))),
                    None => terms.resize(times.len(), nil),
                }
            }
        })?;
        for (terms, &field) in field_terms.iter_mut().zip(&fields) {
            match bucket.fields.get(field) {
                Some(field) => terms.extend(rows().map(|at| field.term(env, at))),
                None => terms.resize(times.len(), nil),
            }
        }
        Ok(())
    })?;
    let columns = (times.len(), times, seqs, tag_terms, field_terms);
    Ok((columns, next(env, place)).encode(env))
}

/// Returns `{{count, times, seqs, tags, fields}, place}` with a list for each column, for the places of tags and fields. The
/// place is `:done` after the last row.
#[rustler::nif(schedule = "DirtyCpu")]
fn buffer_columns<'a>(
    env: Env<'a>,
    buffer: ResourceArc<Buffer>,
    query: Query,
    columns: (Vec<usize>, Vec<usize>),
    wanted: Vec<(usize, Binary)>,
    place: (i64, i64),
) -> NifResult<Term<'a>> {
    answer(env, lists(env, &buffer, query, columns, wanted, place))
}

/// Returns `{{count, bytes}, place}` for the rows that `buffer_columns` would return, with the bytes of their strings.
#[rustler::nif(schedule = "DirtyCpu")]
fn buffer_sizes<'a>(
    env: Env<'a>,
    buffer: ResourceArc<Buffer>,
    query: Query,
    columns: (Vec<usize>, Vec<usize>),
    wanted: Vec<(usize, Binary)>,
    place: (i64, i64),
) -> NifResult<Term<'a>> {
    let (tags, fields) = columns;
    let (mut count, mut bytes) = (0, 0);

    let mut sizes = || {
        let place = walk(&buffer, query, &wanted, place, true, |bucket, picked| {
            let rows = || picked.iter().map(|&at| at as usize);
            count += picked.len();
            buffer.with_table(true, |table| {
                let size = |number: u32| match number {
                    NONE => 0,
                    _ => table.dictionary.names[number as usize].len(),
                };
                for all in tags.iter().filter_map(|&tag| bucket.tags.get(tag)) {
                    bytes += rows().map(|at| size(all[at])).sum::<usize>();
                }
            })?;
            for field in fields.iter().filter_map(|&field| bucket.fields.get(field)) {
                bytes += rows().map(|at| field.text(at)).sum::<usize>();
            }
            Ok(())
        })?;
        Ok(((count, bytes), next(env, place)).encode(env))
    };
    answer(env, sizes())
}

/// `{times, tags, fields}` with a list for each column.
type Lists<'a> = (Term<'a>, Vec<Term<'a>>, Vec<Term<'a>>);

/// Puts the values of each row in front of lists, and returns `{lists, place}`. So the lists have the rows in the other
/// order than the query, and none is made twice.
#[rustler::nif(schedule = "DirtyCpu")]
fn buffer_prepend<'a>(
    env: Env<'a>,
    buffer: ResourceArc<Buffer>,
    query: Query,
    columns: (Vec<usize>, Vec<usize>),
    wanted: Vec<(usize, Binary)>,
    place: (i64, i64),
    lists: Lists<'a>,
) -> NifResult<Term<'a>> {
    let (tags, fields) = columns;
    let (mut times, mut tag_lists, mut field_lists) = lists;
    let mut names = Names::default();
    let nil = atoms::nil().encode(env);

    let prepend = || {
        let place = walk(&buffer, query, &wanted, place, true, |bucket, picked| {
            let rows = || picked.iter().map(|&at| at as usize);
            times = rows().fold(times, |list, at| list.list_prepend(bucket.times[at]));

            // A bucket can be older than a column.
            buffer.with_table(true, |table| {
                for (list, &tag) in tag_lists.iter_mut().zip(&tags) {
                    let all = bucket.tags.get(tag);
                    let mut term = |at| all.map_or(nil, |all| names.term(env, table, all[at]));
                    *list = rows().fold(*list, |list, at| list.list_prepend(term(at)));
                }
            })?;
            for (list, &field) in field_lists.iter_mut().zip(&fields) {
                let field = bucket.fields.get(field);
                let term = |at| field.map_or(nil, |field| field.term(env, at));
                *list = rows().fold(*list, |list, at| list.list_prepend(term(at)));
            }
            Ok(())
        })?;
        Ok(((times, tag_lists, field_lists), next(env, place)).encode(env))
    };
    answer(env, prepend())
}

fn packed<'a>(
    env: Env<'a>,
    buffer: &Buffer,
    query: Query,
    (tags, fields): (Vec<usize>, Vec<(usize, Type)>),
    wanted: Vec<(usize, Binary)>,
    place: (i64, i64),
) -> Done<Term<'a>> {
    let (mut times, mut seqs): (Vec<u8>, Vec<u8>) = Default::default();
    let mut columns: Vec<Column> = fields.iter().map(|_| Column::new(false)).collect();
    // The different tags, in the order in which they come.
    let mut series: Vec<Vec<u32>> = Vec::new();
    let mut set: Vec<u32> = Vec::new();

    let place = walk(buffer, query, &wanted, place, true, |bucket, picked| {
        for &at in picked {
            let at = at as usize;
            times.extend_from_slice(&bucket.times[at].to_ne_bytes());
            seqs.extend_from_slice(&bucket.seqs[at].to_ne_bytes());
            set.clear();
            set.extend(tags.iter().map(|&tag| match bucket.tags.get(tag) {
                Some(column) => column[at],
                None => NONE,
            }));
            // Mostly there is one. More than two make no difference to who asks.
            if series.len() < 2 && !series.contains(&set) {
                series.push(set.clone());
            }
        }
        for (column, &(field, kind)) in columns.iter_mut().zip(&fields) {
            column.extend(bucket.fields.get(field), kind, picked)?;
        }
        Ok(())
    })?;

    let mut sets = Sets::default();
    let series: Vec<Term> = series
        .iter()
        .map(|set| sets.term(env, buffer, set, true))
        .collect::<Done<_>>()?;
    let columns: Vec<Term> = columns.iter().map(|column| column.numbers(env)).collect();
    let keys = (binary(env, &times), binary(env, &seqs));
    let part = (times.len() / 8, series, keys, columns);
    Ok((part, next(env, place)).encode(env))
}

/// Returns `{{count, series, {times, seqs}, fields}, place}` for the places of tags, and of fields with their types. Fields are
/// `{numbers, validity}`. `series` has the tags of the rows, but at most two that differ.
#[rustler::nif(schedule = "DirtyCpu")]
fn buffer_packed<'a>(
    env: Env<'a>,
    buffer: ResourceArc<Buffer>,
    query: Query,
    columns: (Vec<usize>, Vec<(usize, Atom)>),
    wanted: Vec<(usize, Binary)>,
    place: (i64, i64),
) -> NifResult<Term<'a>> {
    let fields = columns.1.into_iter();
    let fields = fields
        .map(|(place, kind)| match kind_of(kind) {
            Ok(kind @ (Type::Int | Type::Float)) => Ok((place, kind)),
            _ => Err(Error::BadArg),
        })
        .collect::<Result<Vec<_>, _>>()?;
    let columns = (columns.0, fields);
    answer(env, packed(env, &buffer, query, columns, wanted, place))
}

/// Returns `{{count, {times, seqs}, tags, fields}, place}` with packed columns, `{data, offsets, validity}`, as `buffer_pack`
/// does, but only those for the places of tags, and of fields with their types.
#[rustler::nif(schedule = "DirtyCpu")]
fn buffer_table<'a>(
    env: Env<'a>,
    buffer: ResourceArc<Buffer>,
    query: Query,
    columns: (Vec<usize>, Vec<(usize, Atom)>),
    wanted: Vec<(usize, Binary)>,
    place: (i64, i64),
) -> NifResult<Term<'a>> {
    let (tags, fields) = columns;
    let fields = fields.into_iter();
    let fields = fields
        .map(|(place, kind)| Ok((place, kind_of(kind).map_err(|_| Error::BadArg)?)))
        .collect::<Result<Vec<_>, Error>>()?;

    let table = || {
        let (mut times, mut seqs): (Vec<u8>, Vec<u8>) = Default::default();
        let mut tag_columns: Vec<Column> = tags.iter().map(|_| Column::new(true)).collect();
        let mut field_columns: Vec<Column> = fields
            .iter()
            .map(|(_, kind)| Column::new(matches!(kind, Type::Text)))
            .collect();

        let place = walk(&buffer, query, &wanted, place, true, |bucket, picked| {
            let rows = || picked.iter().map(|&at| at as usize);
            times.extend(rows().flat_map(|at| bucket.times[at].to_ne_bytes()));
            seqs.extend(rows().flat_map(|at| bucket.seqs[at].to_ne_bytes()));
            buffer.with_table(true, |table| {
                for (column, &tag) in tag_columns.iter_mut().zip(&tags) {
                    // A bucket can be older than a tag.
                    let all = bucket.tags.get(tag);
                    for at in rows() {
                        let number = all.map_or(NONE, |all| all[at]);
                        let name =
                            (number != NONE).then(|| &*table.dictionary.names[number as usize]);
                        column.push_text(name)?;
                    }
                }
                Ok(())
            })??;
            for (column, &(field, kind)) in field_columns.iter_mut().zip(&fields) {
                column.extend(bucket.fields.get(field), kind, picked)?;
            }
            Ok(())
        })?;
        let terms = |columns: &[Column]| -> Vec<Term<'a>> {
            columns.iter().map(|column| column.term(env)).collect()
        };
        let keys = (binary(env, &times), binary(env, &seqs));
        let columns = (terms(&tag_columns), terms(&field_columns));
        let table = (times.len() / 8, keys, columns.0, columns.1);
        Ok((table, next(env, place)).encode(env))
    };
    answer(env, table())
}
