//! The native functions of TempoDB, see `docs/design-native.md` and `lib/tempo_db/native.ex`.

mod buffer;
mod fit;

mod atoms {
    rustler::atoms! {
        nil, tags, timestamp, fields, version,
        int64, float64, string, boolean,
        fitted, fallback, clock,
        busy, done, asc, desc, ok, error,
        measurement, row, value, trailing_bytes,
        count, sum, min, max, infinity, too_many,
    }
}

rustler::init!("Elixir.TempoDB.Native");
