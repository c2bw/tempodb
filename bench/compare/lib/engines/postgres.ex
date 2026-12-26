defmodule Compare.Postgres do
  @moduledoc false
  # A server of its own in a container, with its data in a volume that goes with it.
  @behaviour Compare.Engine
  alias Compare.Engine

  @image "postgres:17-alpine"
  @port 55_439
  @options ~w(shared_buffers=1GB work_mem=64MB effective_cache_size=4GB max_wal_size=4GB
              listen_addresses=127.0.0.1 port=#{@port} log_line_prefix=%m|)

  def name, do: "Postgres 17"

  def settings,
    do:
      "in a container on the host network, 1 GB `shared_buffers`, `synchronous_commit=on`, index on `(host, ts)` and BRIN on `ts`. Batches as arrays through `unnest`, the large ones through `COPY`"

  def open(_dir),
    do: start(["CREATE TABLE cpu (ts bigint NOT NULL, host text NOT NULL, usage float8)"])

  @indexes [
    "CREATE INDEX cpu_host_ts ON cpu (host, ts)",
    "CREATE INDEX cpu_ts ON cpu USING brin (ts)",
    "CREATE TABLE cpu_hourly (ts bigint, host text, points bigint, total float8, low float8, high float8, PRIMARY KEY (ts, host))"
  ]

  @doc "Starts a server. `tables` is the SQL that makes the table of points."
  def start(tables, more \\ @indexes) do
    id = "tempodb-compare-#{System.pid()}-#{System.unique_integer([:positive])}"
    password = Base.encode16(:crypto.strong_rand_bytes(16))

    args =
      ~w(run --rm -d --network host --shm-size 1g --name #{id} -e POSTGRES_PASSWORD) ++
        [@image | Enum.flat_map(@options, &["-c", &1])]

    {_, 0} =
      System.cmd("docker", args, env: [{"POSTGRES_PASSWORD", password}], stderr_to_stdout: true)

    System.at_exit(fn _ -> remove(id) end)
    wait(id, 100)

    options = [
      hostname: "127.0.0.1",
      port: @port,
      username: "postgres",
      password: password,
      database: "postgres",
      queue_target: 60_000,
      timeout: 300_000
    ]

    # One connection for all but the many writers. Statements are prepared for each connection, so
    # with more of them most calls would pay for that.
    pool = connect(options, 1)

    for sql <- tables ++ more,
        do: Postgrex.query!(pool, sql, [])

    %{pool: pool, id: id, options: options, statements: :ets.new(:statements, [:public])}
  end

  defp connect(options, size) do
    {:ok, pool} = Postgrex.start_link([pool_size: size] ++ options)
    pool
  end

  # The image starts a first server for its setup, on a socket only.
  defp wait(id, 0), do: raise("#{id} did not start")

  defp wait(id, tries) do
    case System.cmd("docker", ~w(exec #{id} pg_isready -h 127.0.0.1 -p #{@port}),
           stderr_to_stdout: true
         ) do
      {_, 0} ->
        :ok

      _ ->
        Process.sleep(200)
        wait(id, tries - 1)
    end
  end

  defp remove(id), do: System.cmd("docker", ["rm", "-f", "-v", id], stderr_to_stdout: true)

  def close(db) do
    GenServer.stop(db.pool)
    remove(db.id)
  end

  # COPY was up to a third faster for large batches. Its text is made before the clock starts.
  def encode(_, rows) when length(rows) >= 1000,
    do: {:copy, IO.iodata_to_binary(for {t, host, x} <- rows, do: "#{t}\t#{host}\t#{x}\n")}

  def encode(_, rows) do
    {times, hosts, values} =
      Enum.reduce(rows, {[], [], []}, fn {t, h, x}, {ts, hs, xs} ->
        {[t | ts], [h | hs], [x | xs]}
      end)

    [Enum.reverse(times), Enum.reverse(hosts), Enum.reverse(values)]
  end

  def insert(db, {:copy, text}) do
    {:ok, _} =
      Postgrex.transaction(
        db.pool,
        &Enum.into([text], Postgrex.stream(&1, "COPY cpu FROM STDIN", [])),
        timeout: 300_000
      )
  end

  def insert(db, [[t], [host], [x]]),
    do: run(db, "INSERT INTO cpu VALUES ($1, $2, $3)", [t, host, x])

  def insert(db, columns),
    do:
      run(
        db,
        "INSERT INTO cpu SELECT * FROM unnest($1::bigint[], $2::text[], $3::float8[])",
        columns
      )

  def writers(db, count, fun) do
    many = %{db | pool: connect(db.options, 50), statements: :ets.new(:statements, [:public])}
    # Every connection prepares its statement before the clock starts.
    Compare.at_once(50, fn n ->
      Postgrex.transaction(many.pool, fn conn ->
        insert(%{many | pool: conn}, encode(db, [{n, "warm", 0.0}]))
        Process.sleep(100)
      end)
    end)

    Compare.at_once(count, &fun.(many, &1))
    GenServer.stop(many.pool)
  end

  @doc "Runs a statement, which is prepared the first time."
  def run(db, sql, params) do
    query =
      case :ets.lookup(db.statements, sql) do
        [{_, query}] ->
          query

        [] ->
          name = "s#{:erlang.phash2(sql)}"
          query = Postgrex.prepare!(db.pool, name, sql)
          :ets.insert(db.statements, {sql, query})
          query
      end

    Postgrex.execute!(db.pool, query, params, timeout: 300_000)
  end

  def settle(db) do
    for sql <- ["VACUUM ANALYZE", "CHECKPOINT"],
        do: Postgrex.query!(db.pool, sql, [], timeout: 300_000)

    db
  end

  def rollup(db) do
    run(db, Engine.rollup_sql(), [])
    settle(db)
  end

  def bytes(db) do
    sql = "SELECT (pg_total_relation_size('cpu') + pg_total_relation_size('cpu_hourly'))::bigint"
    %{rows: [[bytes]]} = Postgrex.query!(db.pool, sql, [])
    bytes
  end

  def query(db, {kind, _, _, _} = query),
    do: run(db, Engine.sql(kind, &"$#{&1}"), Engine.params(query)).rows

  def another(db),
    do: %{db | pool: connect(db.options, 1), statements: :ets.new(:statements, [:public])}

  def close_other(db), do: GenServer.stop(db.pool)

  def expire(db, time) do
    Postgrex.query!(db.pool, "DELETE FROM cpu WHERE ts < #{time}", [], timeout: 600_000)
    # Without this the space is not used again.
    Postgrex.query!(db.pool, "VACUUM cpu", [], timeout: 600_000)
  end

  def shrink(db), do: Postgrex.query!(db.pool, "VACUUM FULL cpu", [], timeout: 600_000)

  @doc "Memory of the server without the page cache, as the kernel counts it."
  def server_memory(db) do
    {out, 0} = System.cmd("docker", ["exec", db.id, "cat", "/sys/fs/cgroup/memory.stat"])

    for line <- String.split(out, "\n"),
        [name, n] <- [String.split(line, " ")],
        name in ["anon", "shmem"],
        reduce: 0 do
      sum -> sum + String.to_integer(n)
    end
  end

  @doc """
  Kills a process of the server with SIGKILL, after which the server drops all others and recovers
  from its log. Returns the milliseconds that this took by the log of the server, and a new handle.
  """
  def crash(db) do
    %{rows: [[pid]]} =
      Postgrex.query!(
        db.pool,
        "SELECT pid FROM pg_stat_activity WHERE backend_type = 'checkpointer'",
        []
      )

    GenServer.stop(db.pool)
    {_, 0} = System.cmd("docker", ["exec", db.id, "sh", "-c", "kill -9 #{pid}"])
    {recovered(db.id, 600), another(db)}
  end

  defp recovered(_, 0), do: raise("no recovery")

  defp recovered(id, tries) do
    {log, 0} = System.cmd("docker", ["logs", id], stderr_to_stdout: true)
    lines = String.split(log, "\n")
    last = fn text -> lines |> Enum.filter(&(&1 =~ text)) |> List.last() end
    count = fn text -> Enum.count(lines, &(&1 =~ text)) end
    crashes = count.("was terminated by signal 9")
    # The first two lines of this kind are from the setup of the image and from the start.
    if crashes > 0 and count.("ready to accept connections") >= crashes + 2 do
      DateTime.diff(
        at(last.("ready to accept connections")),
        at(last.("was terminated by signal 9")),
        :millisecond
      )
    else
      Process.sleep(50)
      recovered(id, tries - 1)
    end
  end

  defp at(line) do
    [time | _] = String.split(line, "|")
    {:ok, time, 0} = time |> String.replace(" UTC", "Z") |> DateTime.from_iso8601()
    time
  end

  def rows(rows), do: Enum.map(rows, &List.to_tuple/1)

  def round_trip(db), do: run(db, "SELECT 1", [])

  @doc "How often the server has synced its log. Without a flush the numbers are old."
  def syncs(db) do
    Postgrex.query!(db.pool, "SELECT pg_stat_force_next_flush()", [])
    %{rows: [[n]]} = Postgrex.query!(db.pool, "SELECT wal_sync::bigint FROM pg_stat_wal", [])
    n
  end
end

defmodule Compare.Postgres.Partitioned do
  @moduledoc false
  # A table for each day, which is how old data is usually dropped.
  @behaviour Compare.Engine
  alias Compare.Postgres

  @day 86_400_000_000

  def name, do: "Postgres 17, partitions"
  def settings, do: "the same, with a partition for each day"

  def open(_dir) do
    start = TempoDB.Bench.Samples.start()

    days =
      for n <- 0..44 do
        "CREATE TABLE cpu_#{n} PARTITION OF cpu FOR VALUES FROM (#{start + n * @day}) TO (#{start + (n + 1) * @day})"
      end

    Postgres.start([
      "CREATE TABLE cpu (ts bigint NOT NULL, host text NOT NULL, usage float8) PARTITION BY RANGE (ts)"
      | days
    ])
  end

  def expire(db, time) do
    for n <- 0..(div(time - TempoDB.Bench.Samples.start(), @day) - 1) do
      Postgrex.query!(db.pool, "DROP TABLE cpu_#{n}", [])
    end
  end

  def shrink(_), do: nil

  def bytes(db) do
    sql = "SELECT sum(pg_total_relation_size(relid))::bigint FROM pg_partition_tree('cpu')"
    %{rows: [[bytes]]} = Postgrex.query!(db.pool, sql, [])
    bytes
  end

  defdelegate close(db), to: Postgres
  defdelegate encode(db, rows), to: Postgres
  defdelegate insert(db, rows), to: Postgres
  defdelegate writers(db, count, fun), to: Postgres
  defdelegate settle(db), to: Postgres
  defdelegate rollup(db), to: Postgres
  defdelegate query(db, query), to: Postgres
  defdelegate rows(rows), to: Postgres
  defdelegate another(db), to: Postgres
  defdelegate close_other(db), to: Postgres
  defdelegate server_memory(db), to: Postgres
end
