defmodule Dataset.Trace do
  @moduledoc """
  The recording without names and dates: for each container and round of 10 seconds one sample, with
  increases in place of counters.

  In memory it is `%{rounds: count, donors: tuple}`. A donor is the container that a generated one follows.
  Its `:samples` is a tuple with one tuple for each round, see `sample/0`.
  """
  alias Dataset.Duck

  @typedoc """
  `{offset_us, cpu_percent, cpu_time, throttled, used, cache, rx, tx, read, write, pids}`. The offset is the distance from
  an even grid. CPU time, throttled time, network and disk are increases. Without network, `rx` and `tx` are nil.
  """
  @type sample :: tuple()

  # Before that, containers were replaced, and the collector had a gap.
  @rounds 6_200

  @doc "Writes the trace of a file that `TempoDB.export/4` made. Returns what it has checked."
  def build(vortex, parquet) do
    duck = Duck.open()

    for sql <- [
          "INSTALL vortex",
          "LOAD vortex",
          """
          CREATE TABLE recent AS SELECT * FROM (
            SELECT *, row_number() OVER (PARTITION BY node, container, container_id ORDER BY time DESC) AS back
            FROM read_vortex(#{Duck.text(vortex)})) WHERE back <= #{@rounds}
          """,
          # The order says nothing about the names.
          """
          CREATE TABLE donors AS SELECT *, row_number() OVER (ORDER BY md5(container_id || node)) - 1 AS donor,
            dense_rank() OVER (ORDER BY md5(node)) - 1 AS place
          FROM (SELECT node, container, container_id, regr_slope(epoch_us(time), -back) AS slope,
                  regr_intercept(epoch_us(time), -back) AS base
                FROM recent GROUP BY ALL HAVING count(*) = #{@rounds})
          """,
          """
          CREATE TABLE trace AS SELECT * EXCLUDE (first) FROM (
            SELECT donor::INTEGER AS donor, place::INTEGER AS node, length(container)::INTEGER AS name_length,
              (#{@rounds} - 1 - back)::INTEGER AS round, back = #{@rounds} AS first,
              round(epoch_us(time) - (base - slope * back))::BIGINT AS offset_us,
              cpu_count, memory_limit_bytes, cpu_percent,
              cpu_time_ns - lag(cpu_time_ns) OVER w AS cpu_time_ns,
              cpu_throttled_ns - lag(cpu_throttled_ns) OVER w AS cpu_throttled_ns,
              memory_used_bytes, memory_cache_bytes,
              network_rx_bytes - lag(network_rx_bytes) OVER w AS network_rx_bytes,
              network_tx_bytes - lag(network_tx_bytes) OVER w AS network_tx_bytes,
              disk_read_bytes - lag(disk_read_bytes) OVER w AS disk_read_bytes,
              disk_write_bytes - lag(disk_write_bytes) OVER w AS disk_write_bytes,
              pids
            FROM recent JOIN donors USING (node, container, container_id)
            WINDOW w AS (PARTITION BY donor ORDER BY time)) WHERE NOT first
          """
        ],
        do: Duck.query!(duck, sql)

    [[donors, rows, rounds, text]] =
      Duck.query!(duck, """
      SELECT (SELECT count(*) FROM donors), count(*), count(DISTINCT round),
        (SELECT count(*) FROM information_schema.columns WHERE table_name = 'trace' AND data_type = 'VARCHAR')
      FROM trace
      """)

    sum = fn column ->
      "(SELECT sum(#{column}) FROM trace) = (SELECT sum(h - l) FROM (SELECT max(#{column}) h, min(#{column}) l " <>
        "FROM recent JOIN donors USING (node, container, container_id) GROUP BY donor))"
    end

    counters =
      ~w(cpu_time_ns network_rx_bytes network_tx_bytes disk_read_bytes disk_write_bytes)

    [sums] = Duck.query!(duck, "SELECT " <> Enum.map_join(counters, ", ", sum))

    if rows != donors * (@rounds - 1) or rounds != @rounds - 1 or text != 0 or
         not Enum.all?(sums) do
      raise "the trace is wrong: #{inspect({donors, rows, rounds, text, sums})}"
    end

    Duck.query!(duck, """
    COPY (SELECT * FROM trace ORDER BY donor, round) TO #{Duck.text(parquet)} (FORMAT parquet, COMPRESSION zstd)
    """)

    Duck.close(duck)
    %{donors: donors, rounds: rounds, bytes: File.stat!(parquet).size}
  end

  @doc "Reads a trace, or a part of its rounds."
  def load(parquet, range \\ 0..1_000_000_000) do
    duck = Duck.open()

    rows =
      Duck.query!(duck, """
      SELECT donor, node, name_length, cpu_count, memory_limit_bytes, offset_us, cpu_percent, cpu_time_ns,
        cpu_throttled_ns, memory_used_bytes, memory_cache_bytes, network_rx_bytes, network_tx_bytes,
        disk_read_bytes, disk_write_bytes, pids
      FROM read_parquet(#{Duck.text(parquet)}) WHERE round BETWEEN #{range.first} AND #{range.last}
      ORDER BY donor, round
      """)

    Duck.close(duck)

    rows
    |> Enum.chunk_by(&hd/1)
    |> Enum.map(fn [[_, node, name_length, cpus, limit | _] | _] = rows ->
      samples = for [_, _, _, _, _ | sample] <- rows, do: List.to_tuple(sample)
      donor(node, name_length, cpus, limit, samples)
    end)
    |> new()
  end

  @doc "A trace from donors that `donor/5` made."
  def new([first | _] = donors) do
    rounds = tuple_size(first.samples)
    true = Enum.all?(donors, &(tuple_size(&1.samples) == rounds))
    %{rounds: rounds, donors: List.to_tuple(donors)}
  end

  def donor(node, name_length, cpus, limit, samples) do
    middle = fn at ->
      samples |> Enum.map(&elem(&1, at)) |> Enum.sort() |> Enum.at(div(length(samples), 2))
    end

    total = fn at -> samples |> Enum.map(&(elem(&1, at) || 0)) |> Enum.sum() end
    # Between the lowest and the highest tenth.
    spread = fn at ->
      sorted = samples |> Enum.map(&elem(&1, at)) |> Enum.sort() |> List.to_tuple()
      last = tuple_size(sorted) - 1
      elem(sorted, last - div(last, 10)) - elem(sorted, div(last, 10))
    end

    busy = samples |> Enum.map(&elem(&1, 1)) |> Enum.sort()

    %{
      node: node,
      name_length: name_length,
      cpus: cpus,
      limit: limit,
      samples: List.to_tuple(samples),
      used: middle.(4),
      cache: middle.(5),
      used_spread: spread.(4),
      cache_spread: spread.(5),
      # Of CPU time, throttled time, received, sent, read and written.
      totals: Enum.map([2, 3, 6, 7, 8, 9], total),
      busy: Enum.at(busy, trunc(length(busy) * 0.95))
    }
  end
end
