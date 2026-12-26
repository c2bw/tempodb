defmodule Compare.Docker.Engine do
  @moduledoc """
  What each database does with samples of containers. A row is a list, in the order of `columns/0`, with the
  time in Unix microseconds.

  As in `Compare.Engine`, a commit is synced before `insert/2` returns, and `encode/2` is not timed.
  """
  @callback name() :: String.t()
  @callback settings() :: String.t()
  @callback open(Path.t()) :: term()
  @callback close(term()) :: any()
  @callback encode(term(), [list()]) :: term()
  @callback insert(term(), term()) :: any()
  @callback settle(term()) :: any()
  @callback bytes(term()) :: non_neg_integer()
  @doc "Another handle, for a process that works at the same time."
  @callback another(term()) :: term()
  @callback close_other(term()) :: any()
  @doc "Returns rows as lists of what `Compare.Docker.queries/2` describes, in its order."
  @callback query(term(), tuple()) :: [list()]

  @fields ~w(cpu_percent cpu_time_ns cpu_throttled_ns cpu_count memory_used_bytes memory_cache_bytes
             memory_limit_bytes network_rx_bytes network_tx_bytes disk_read_bytes disk_write_bytes pids)
  @tags ~w(node container container_id)

  def fields, do: @fields
  def tags, do: @tags
  def columns, do: ["time" | @tags] ++ @fields

  @doc "The SQL types of the fields, which all three have."
  def types,
    do:
      Enum.map_join(
        @fields,
        ", ",
        &"#{&1} #{if &1 == "cpu_percent", do: "DOUBLE PRECISION", else: "BIGINT"}"
      )

  @doc """
  SQL that all three understand, with the placeholders `p` of each. In `:wide` the tags are columns of the samples. In
  `:series` they are in a table of their own, as one would do where text is not compressed.
  """
  def sql(kind, layout, p) do
    {from, tag, series} =
      case layout do
        :wide -> {"FROM samples m", "m", "m.container_id, m.container, m.node"}
        :series -> {"FROM series s JOIN samples m ON m.series = s.id", "s", "m.series"}
      end

    real = &"avg(CAST(m.#{&1} AS DOUBLE PRECISION))"
    window = &"m.ts - m.ts % #{&1}"

    case kind do
      :points ->
        "SELECT m.ts, m.cpu_percent, m.memory_used_bytes #{from} " <>
          "WHERE #{tag}.container = #{p.(1)} AND m.ts >= #{p.(2)} AND m.ts < #{p.(3)} ORDER BY m.ts"

      {:windows, us} ->
        "SELECT #{window.(us)}, #{real.("cpu_percent")}, max(m.cpu_percent), #{real.("memory_used_bytes")}, " <>
          "max(m.memory_used_bytes) #{from} " <>
          "WHERE #{tag}.container = #{p.(1)} AND m.ts >= #{p.(2)} AND m.ts < #{p.(3)} GROUP BY 1 ORDER BY 1"

      :now ->
        "SELECT container, ts, cpu_percent, memory_used_bytes FROM (SELECT #{tag}.container, m.ts, m.cpu_percent, " <>
          "m.memory_used_bytes, row_number() OVER (PARTITION BY #{tag}.container ORDER BY m.ts DESC) AS r #{from} " <>
          "WHERE m.ts >= #{p.(1)} AND m.ts < #{p.(2)}) AS x WHERE r = 1 ORDER BY container"

      :top ->
        "SELECT #{tag}.container, avg(m.cpu_percent) AS mean #{from} " <>
          "WHERE m.ts >= #{p.(1)} AND m.ts < #{p.(2)} GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 10"

      {:rates, us} ->
        counters = ~w(network_rx_bytes network_tx_bytes disk_read_bytes disk_write_bytes)

        before =
          Enum.map_join(
            counters,
            ", ",
            &"m.#{&1}, lag(m.#{&1}) OVER (PARTITION BY #{series} ORDER BY m.ts) AS p_#{&1}"
          )

        # A counter that is lower than before has started again from 0.
        rise =
          Enum.map_join(
            counters,
            ", ",
            &"CAST(sum(CASE WHEN p_#{&1} IS NULL THEN 0 WHEN #{&1} < p_#{&1} THEN #{&1} ELSE #{&1} - p_#{&1} END) AS BIGINT)"
          )

        "SELECT w, #{rise} FROM (SELECT #{window.(us)} AS w, #{before} #{from} " <>
          "WHERE #{tag}.container = #{p.(1)} AND m.ts >= #{p.(2)} AND m.ts < #{p.(3)}) AS x GROUP BY w ORDER BY w"

      {:nodes, us} ->
        "SELECT #{window.(us)}, #{tag}.node, #{real.("cpu_percent")}, #{real.("memory_used_bytes")} #{from} " <>
          "WHERE m.ts >= #{p.(1)} AND m.ts < #{p.(2)} GROUP BY 1, 2 ORDER BY 1, 2"

      :count ->
        "SELECT count(*) #{from} WHERE m.ts >= #{p.(1)} AND m.ts < #{p.(2)}"
    end
  end

  def params({_, nil, from, to}), do: [from, to]
  def params({_, container, from, to}), do: [container, from, to]
end
