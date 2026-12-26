# Makes the trace from a recording, the directory of a closed TempoDB database with the measurement `container`.
#
#     MIX_ENV=prod mix run trace.exs <database> <trace.parquet>
[database, parquet] = System.argv()
{:ok, _} = TempoDB.Offline.verify(database)
work = Path.join(Path.dirname(parquet), "trace-#{System.pid()}")
File.mkdir_p!(work)

try do
  {:ok, db} = TempoDB.open(database, maintenance: :manual)
  vortex = Path.join(work, "recording.vortex")
  {:ok, _} = TempoDB.export(db, "container", vortex)
  :ok = TempoDB.close(db)
  IO.inspect(Dataset.Trace.build(vortex, parquet))
after
  File.rm_rf!(work)
end
