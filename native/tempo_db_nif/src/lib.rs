//! The native functions of TempoDB, see `docs/design-native.md` and `lib/tempo_db/native.ex`.

mod fit;

mod atoms {
    rustler::atoms! {
        nil, tags, timestamp, fields, version,
        int64, float64, string, boolean,
        fitted, fallback, clock,
    }
}

rustler::init!("Elixir.TempoDB.Native");
