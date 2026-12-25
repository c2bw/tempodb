defmodule Compare.Engine do
  @moduledoc """
  What each database does for the comparison. Rows are `{unix_microseconds, host, usage}`.

  Every commit must be synced before `insert/2` returns. `encode/2` turns rows into the form that
  the driver wants, before the clock starts.
  """
  @type db :: term()
  @type row :: {integer(), String.t(), float()}

  @callback name() :: String.t()
  @callback settings() :: String.t()
  @callback open(Path.t()) :: db()
  @callback close(db()) :: any()
  @callback encode(db(), [row()]) :: term()
  @callback insert(db(), term()) :: any()
  @doc "Runs a function for each of many processes at once, each with a db to insert into."
  @callback writers(db(), pos_integer(), (db(), pos_integer() -> any())) :: any()
  @doc "What the database would do by itself in quiet times: merging, statistics, checkpoints."
  @callback settle(db()) :: db()
  @doc "Hourly summaries of everything."
  @callback rollup(db()) :: db()
  @callback bytes(db()) :: non_neg_integer()
  @callback query(db(), Compare.query()) :: term()
  @doc "Turns a result into sorted `{time, host, number}`, after the clock has stopped."
  @callback rows(term()) :: [row()]

  # For the second round, see Compare.Round2.

  @doc "Another handle on the same database, for a process that works at the same time."
  @callback another(db()) :: db()
  @callback close_other(db()) :: any()
  @doc "Deletes the points before a time, and waits until that is durable."
  @callback expire(db(), integer()) :: any()
  @doc "Gives the space of deleted points back to the file system, or nil if `expire/2` does."
  @callback shrink(db()) :: any() | nil

  def du(path) do
    {out, 0} = System.cmd("du", ["-sb", "--apparent-size", path])
    out |> String.split("\t") |> hd() |> String.to_integer()
  end

  @doc "SQL that all three understand, with the placeholders of each."
  def sql(kind, p) do
    window = fn us, table, value ->
      "SELECT ts - ts % #{us} AS w, host, #{value} FROM #{table} WHERE "
    end

    case kind do
      :latest ->
        "SELECT ts, host, usage FROM cpu WHERE host = #{p.(1)} ORDER BY ts DESC LIMIT 1"

      :points ->
        "SELECT ts, host, usage FROM cpu WHERE host = #{p.(1)} AND ts >= #{p.(2)} AND ts < #{p.(3)} ORDER BY ts"

      {:chart_host, us} ->
        window.(us, "cpu", "avg(usage)") <>
          "host = #{p.(1)} AND ts >= #{p.(2)} AND ts < #{p.(3)} GROUP BY 1, 2 ORDER BY 1, 2"

      {:chart, us} ->
        window.(us, "cpu", "avg(usage)") <>
          "ts >= #{p.(1)} AND ts < #{p.(2)} GROUP BY 1, 2 ORDER BY 1, 2"

      :chart_rollup ->
        "SELECT ts, host, total / points FROM cpu_hourly WHERE ts >= #{p.(1)} AND ts < #{p.(2)} ORDER BY 1, 2"
    end
  end

  def params({kind, host, from, to}) when kind == :points or elem(kind, 0) == :chart_host,
    do: [host, from, to]

  def params({:latest, host, _, _}), do: [host]
  def params({_, _, from, to}), do: [from, to]

  def rollup_sql do
    "INSERT INTO cpu_hourly SELECT ts - ts % 3600000000, host, count(*), sum(usage), min(usage), max(usage) FROM cpu GROUP BY 1, 2 ORDER BY 1, 2"
  end
end
