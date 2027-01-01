defmodule TempoDB.Query do
  @moduledoc """
  A query as data. Build it in steps, then run it with `TempoDB.all/2` or `TempoDB.stream/2`.

      TempoDB.Query.new("cpu")
      |> TempoDB.Query.last(24, :hours)
      |> TempoDB.Query.tags(host: "server-01")
      |> TempoDB.Query.select([:usage])
      |> TempoDB.Query.interval(5, :minutes)
      |> TempoDB.Query.aggregate(:mean)
      |> TempoDB.all(db)

  `TempoDB.query/3` takes the same as a keyword list, and both give the same result.

  The functions here only collect what they are given, and a later value replaces an earlier one.
  Everything is checked when the query runs, against the limits and the columns of the database.
  Relative ranges use the clock of the database at that moment.

  ## Options

    * `range` - `{from, to}` with `from` included and `to` not, as UTC `DateTime`s or integers
      of Unix microseconds, or `{:last, 24, :hours}`, which ends with the present moment.
      Everything by default.
    * `tags` - a map or keyword list of names and values. A point must have all of them.
    * `select` - the names of the fields to return. All by default, and all that hold numbers for
      an aggregate other than `:count`. With `:downsample` also [several lists of names](#module-several-charts-at-once).
    * `order` - `:asc` by time, the default, or `:desc`.
    * `limit` - the most points or buckets to return, the first ones in the order asked for.
    * `aggregate` - `:count`, `:sum`, `:min`, `:max`, `:mean` or `:increase`, or a list of them.
    * `interval` - `{:minutes, 5}`: aggregate for each window of this length. Windows start at
      multiples of it since 1970-01-01 UTC, also before then.
    * `group_by` - names of tags: aggregate or downsample for each combination of their values.
    * `rollups` - `false` reads the points themselves, even where a rollup gives the same.
    * `downsample`, `resolution`, `max_gap`, `gap_policy` and `segments` - see
      [downsampling](#module-downsampling).

  ## Aggregates

  The result has one map for each window and group that has points:

      %{timestamp: ~U[2026-12-24 12:00:00.000000Z], tags: %{"host" => "a"}, values: %{"usage" => 20.0}}

  `timestamp` is the start of the window, or `nil` without `:interval`. `tags` has the names of
  `:group_by`, with `nil` for points without that tag. With a list of aggregates, a value is a map
  such as `%{mean: 20.0, count: 3}`. Results are in order of time, then of the group: by the
  values of its tags in the order of `:group_by`, with `nil` first.

  Points are first restricted to the range, so windows at its ends may be partly covered.

  With `:limit` and `:interval`, the windows at the end that comes first are read, and more of the range only if they have
  too few rows. So such a query can succeed over a range that has more windows than `:max_result_points`. This is not so
  for `:increase`.

    * `:count` - how many values are not `nil`. The others are `nil` when that is zero.
    * `:sum` - exact for integers, of any size. A sum of floats may differ in its last digits
      with the way that points are spread over files. One beyond the floats is the error
      `:overflow`.
    * `:mean` - the sum divided by the count, over all values and not over means of files.
    * `:increase` - for counters: by how much the value rose. Each series, meaning each
      combination of all tags, is followed in order of time. A value lower than the one before it
      is a restart from zero, and counts in full. A rise belongs to the window of its later
      point. The first point of a series within the range has nothing to compare with and adds
      nothing. It is always computed from the points.

  ## Downsampling

  A chart that is 1,200 pixels wide cannot show 100,000 points. With `:downsample` the result has only
  the points that matter for its shape, with peaks. They are points of the database as they
  are, none is averaged or made up:

      TempoDB.query(db, "hardware",
        range: {:last, 24, :hours},
        tags: [host: "server-01"],
        select: [:cpu, :memory, :disk],
        downsample: :multivariate,
        resolution: {:points, 1200},
        max_gap: {:minutes, 1},
        gap_policy: :strict,
        segments: true
      )

    * `downsample` - `:multivariate` selects the same points for several fields, so that all their
      charts have the same times. For one field, there are `:minmax_lttb`, `:lttb`, `:m4`, `:minmax` and
      `:every_nth`. The library `Downsampler` says when to use which.
    * `resolution` - `{:points, 1200}`: the most points to return, over all fields and stretches.
    * `max_gap` - `{:minutes, 1}`: points further apart than this have a gap between them. Without
      it, only a missing value is a gap.
    * `gap_policy` - with `:adaptive`, the default, short gaps are bridged if there are many.
      `:strict` keeps all of them. If the resolution is too low for that, the error is
      `{:resolution_too_low, %{points: points, minimum: minimum}}`.
    * `segments` - `true` returns a list of points for each stretch without a gap, for a chart that
      draws no line across an outage. Otherwise all points are in one list.

  The points must belong to one series, meaning that they have the same tags. Otherwise the error is
  `:several_series`, and `:tags` have to say which, or `:group_by` has to tell them apart. Only fields with numbers can be selected, and
  without `:select` those are all.

  With `:multivariate`, a point that lacks one of the fields is not selected and is a gap for all. Fields
  that no point in the range has are `nil`, and do not count.

  All points of the range are read, and are in memory as packed numbers meanwhile. These may take up to
  `:max_result_bytes` of `TempoDB.Options`, with 16 bytes for a point and 9 for each field, or 17 if it
  has integers. With the default that is 1.5 million points of three fields with floats. `:aggregate` and `:limit` do not go with this. The selection
  runs in a native library, which Downsampler has for Linux. Where there is none, the error is
  `:native_unavailable`.

  ## Several charts at once

  Finding the points takes a good part of the time of such a query. So one query for several charts is quicker than one
  for each, above all for many series with few points:

      TempoDB.query(db, "hardware",
        range: {:last, 7, :days},
        tags: [app: "shop"],
        group_by: [:container_id],
        select: [[:cpu, :memory], [:disk]],
        downsample: :multivariate,
        resolution: {:points, 400}
      )

  `group_by` returns a chart for each combination of values of these tags, and each must be one series.
  `select` with lists returns a chart for each list, and each list selects points of its own. Either of them makes
  the result a list of maps, by the lists of `select` and then by the values of the tags:

      %{tags: %{"container_id" => "a1"}, select: ["cpu", "memory"], points: [...]}

  With `segments: true`, the map has `segments` in place of `points`. Each list of `select` has the whole `resolution`.
  The groups share it by their numbers of points, rounded up, and each gets at least 2, or 4 for `:m4`. So there can be
  a few more points than that. `:max_result_points` holds for all charts together, and so does `:max_result_bytes` for
  what is read, where a field in several lists counts once.
  """

  @enforce_keys [:measurement]
  defstruct [
    :measurement,
    :range,
    :tags,
    :select,
    :order,
    :limit,
    :aggregate,
    :interval,
    :group_by,
    :rollups,
    :downsample,
    :resolution,
    :max_gap,
    :gap_policy,
    :segments
  ]

  @type unit :: :milliseconds | :seconds | :minutes | :hours | :days
  @type name :: String.t() | atom()
  @type aggregate :: :count | :sum | :min | :max | :mean | :increase
  @type algorithm :: :multivariate | :minmax_lttb | :lttb | :m4 | :minmax | :every_nth
  @type range :: {TempoDB.time(), TempoDB.time()} | {:last, pos_integer(), unit()}
  @type t :: %__MODULE__{
          measurement: name(),
          range: range() | nil,
          tags: Enumerable.t({name(), String.t()}) | nil,
          select: [name()] | [[name()]] | nil,
          order: :asc | :desc | nil,
          limit: pos_integer() | nil,
          aggregate: aggregate() | [aggregate()] | nil,
          interval: {unit(), pos_integer()} | nil,
          group_by: [name()] | nil,
          rollups: boolean() | nil,
          downsample: algorithm() | nil,
          resolution: {:points, pos_integer()} | nil,
          max_gap: {unit(), pos_integer()} | nil,
          gap_policy: :adaptive | :strict | nil,
          segments: boolean() | nil
        }

  @doc "Starts a query of everything in a measurement."
  @spec new(name()) :: t()
  def new(measurement), do: %__MODULE__{measurement: measurement}

  @doc "From a time to before another."
  @spec range(t(), TempoDB.time(), TempoDB.time()) :: t()
  def range(query, from, to), do: %{query | range: {from, to}}

  @doc "The time up to now, as in `last(query, 24, :hours)`."
  @spec last(t(), pos_integer(), unit()) :: t()
  def last(query, count, unit), do: %{query | range: {:last, count, unit}}

  @doc "Only points with all of these tags."
  @spec tags(t(), Enumerable.t({name(), String.t()})) :: t()
  def tags(query, tags), do: %{query | tags: tags}

  @doc "Only these fields, or a list of them for each chart, see [several charts at once](#module-several-charts-at-once)."
  @spec select(t(), [name()] | [[name()]]) :: t()
  def select(query, fields), do: %{query | select: fields}

  @doc "`:asc` or `:desc` by time."
  @spec order(t(), :asc | :desc) :: t()
  def order(query, order), do: %{query | order: order}

  @doc "At most this many points or buckets."
  @spec limit(t(), pos_integer()) :: t()
  def limit(query, limit), do: %{query | limit: limit}

  @doc "One aggregate or a list."
  @spec aggregate(t(), aggregate() | [aggregate()]) :: t()
  def aggregate(query, aggregate), do: %{query | aggregate: aggregate}

  @doc "Windows for the aggregate, as in `interval(query, 5, :minutes)`."
  @spec interval(t(), pos_integer(), unit()) :: t()
  def interval(query, count, unit), do: %{query | interval: {unit, count}}

  @doc "Groups for the aggregate or the downsampling, by the values of tags."
  @spec group_by(t(), [name()]) :: t()
  def group_by(query, tags), do: %{query | group_by: tags}

  @doc "Whether rollups may answer an aggregate."
  @spec rollups(t(), boolean()) :: t()
  def rollups(query, use?), do: %{query | rollups: use?}

  @doc """
  At most `points` points that keep the shape of a chart, see [downsampling](#module-downsampling).

      downsample(query, :multivariate, 1200, max_gap: {:minutes, 1}, gap_policy: :strict)

  Takes the options `:max_gap`, `:gap_policy` and `:segments`.
  """
  @spec downsample(t(), algorithm(), pos_integer(), keyword()) :: t()
  def downsample(query, algorithm, points, opts \\ []) do
    opts = Keyword.validate!(opts, [:max_gap, :gap_policy, :segments])
    struct!(query, [downsample: algorithm, resolution: {:points, points}] ++ opts)
  end
end
