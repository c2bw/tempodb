defmodule TempoDB.Plan do
  @moduledoc false
  # A checked query. `new/3` needs only the options of the instance, and `resolve/2` the schema.

  alias TempoDB.{Options, Point, Query}

  # One past the last microsecond that a DateTime can express.
  @after_last 253_402_300_800_000_000
  @first_time -377_705_116_800_000_000
  @names ~w(range tags select order limit aggregate interval group_by rollups
            downsample resolution max_gap gap_policy segments)a
  @algorithms ~w(multivariate minmax_lttb lttb m4 minmax every_nth)a
  @aggregates ~w(count sum min max mean increase)a
  @units %{
    milliseconds: 1_000,
    seconds: 1_000_000,
    minutes: 60_000_000,
    hours: 3_600_000_000,
    days: 86_400_000_000
  }

  defstruct [
    :measurement,
    :limit,
    :select,
    # The fields of each chart, when `select` has lists of them.
    :charts,
    :aggregates,
    :interval,
    :downsample,
    :resolution,
    :max_gap,
    gap_policy: :adaptive,
    segments?: false,
    from: @first_time,
    to: @after_last,
    tags: [],
    order: :asc,
    single?: false,
    group_by: [],
    rollups: true
  ]

  @type t :: %__MODULE__{}

  def first_time, do: @first_time
  def after_last, do: @after_last

  @doc "Checks a query, or a measurement with options."
  def new(%Query{} = query, options) do
    opts = for name <- @names, value = Map.fetch!(query, name), value != nil, do: {name, value}
    # `false` is the one value besides nil that the filter above drops.
    opts = if query.rollups == false, do: [{:rollups, false} | opts], else: opts
    opts = if query.segments == false, do: [{:segments, false} | opts], else: opts
    new(query.measurement, opts, options)
  end

  def new(_, _), do: {:error, {:invalid_option, %{expected: "a TempoDB.Query"}}}

  def new(measurement, opts, options, allowed \\ @names) do
    with {:ok, name} <- measurement(measurement, options),
         :ok <- Options.known(opts, allowed),
         {:ok, {from, to}} <- range(opts[:range], options),
         {:ok, tags} <- tags(opts[:tags], options),
         {:ok, select, charts} <- select(opts[:select], opts, options),
         {:ok, order} <- one_of(Keyword.get(opts, :order, :asc), :order, [:asc, :desc]),
         {:ok, limit} <- limit(opts[:limit], options.max_result_points),
         {:ok, aggregates} <- aggregates(opts[:aggregate]),
         {:ok, interval} <- interval(opts[:interval]),
         {:ok, group_by} <- names(opts[:group_by], :group_by, options),
         {:ok, rollups} <- one_of(Keyword.get(opts, :rollups, true), :rollups, [true, false]),
         :ok <- needs_aggregate(aggregates, opts),
         {:ok, chart} <- downsample(opts, options.max_result_points) do
      {:ok,
       %__MODULE__{
         measurement: name,
         from: from,
         to: to,
         tags: tags,
         select: select,
         charts: charts,
         order: order,
         limit: limit,
         aggregates: aggregates,
         single?: is_atom(opts[:aggregate]),
         interval: interval,
         group_by: group_by || [],
         rollups: rollups
       }
       |> Map.merge(chart)}
    end
  end

  defp measurement(name, options) do
    with {:error, {_, %{reason: reason}}} <- Point.name(name, :measurement, options),
         do: {:error, {:invalid_measurement, %{reason: reason}}}
  end

  defp range(nil, _), do: {:ok, {@first_time, @after_last}}

  defp range({:last, count, unit}, options) do
    with {:ok, length} <- duration({unit, count}, :range) do
      # A point written at this very moment is in it.
      now = options.clock.()
      {:ok, {max(now - length, @first_time), now + 1}}
    end
  end

  defp range({from, to}, _) do
    with {:ok, from} <- Point.time(from), {:ok, to} <- Point.time(to) do
      if from <= to,
        do: {:ok, {from, to}},
        else: Options.invalid(:range, "a start that is not after the end")
    else
      _ -> Options.invalid(:range, "two UTC DateTimes or integers of Unix microseconds")
    end
  end

  defp range(_, _), do: Options.invalid(:range, "{from, to} or {:last, count, unit}")

  @doc "Microseconds of `{unit, count}`."
  def duration(duration, option)

  def duration({unit, count}, _option)
      when is_map_key(@units, unit) and is_integer(count) and count > 0 and
             count <= 1_000_000_000,
      do: {:ok, @units[unit] * count}

  def duration(_, option) do
    units = Enum.map_join([:milliseconds, :seconds, :minutes, :hours, :days], ", ", &inspect/1)
    Options.invalid(option, "a positive integer with one of the units #{units}")
  end

  defp interval(nil), do: {:ok, nil}
  defp interval(interval), do: duration(interval, :interval)

  defp limit(nil, _), do: {:ok, nil}
  defp limit(limit, max) when is_integer(limit) and limit in 1..max//1, do: {:ok, limit}
  defp limit(_, max), do: Options.invalid(:limit, "an integer from 1 to #{max}")

  defp one_of(value, option, allowed) do
    if value in allowed,
      do: {:ok, value},
      else: Options.invalid(option, Enum.map_join(allowed, " or ", &inspect/1))
  end

  defp tags(nil, _), do: {:ok, []}

  defp tags(tags, options) do
    if is_map(tags) and not is_struct(tags),
      do: tags |> Map.to_list() |> tag_pairs(options),
      else: if(Keyword.keyword?(tags), do: tag_pairs(tags, options), else: invalid_tags())
  end

  defp tag_pairs(pairs, options) do
    with {:ok, names} <- names(Enum.map(pairs, &elem(&1, 0)), :tags, options) do
      values = Enum.map(pairs, &elem(&1, 1))

      if Enum.all?(values, &(is_binary(&1) and String.valid?(&1))),
        do: {:ok, Enum.zip(names || [], values)},
        else: invalid_tags()
    end
  end

  defp invalid_tags, do: Options.invalid(:tags, "a map or keyword list of names and strings")

  # Lists of names are charts of their own, that one query reads together.
  defp select([[_ | _] | _] = lists, opts, options) do
    checked =
      Enum.reduce_while(lists, [], fn names, done ->
        case is_list(names) && names(names, :select, options) do
          {:ok, [_ | _] = names} -> {:cont, [names | done]}
          _ -> {:halt, nil}
        end
      end)

    cond do
      checked == nil ->
        Options.invalid(:select, "names, or lists of different names")

      opts[:downsample] == nil ->
        Options.invalid(:select, "a :downsample beside lists of names")

      true ->
        {:ok, checked |> Enum.reverse() |> Enum.concat() |> Enum.uniq(), Enum.reverse(checked)}
    end
  end

  defp select(names, _, options) do
    with {:ok, names} <- names(names, :select, options), do: {:ok, names, nil}
  end

  defp names(nil, _, _), do: {:ok, nil}
  defp names([], :tags, _), do: {:ok, nil}

  defp names([_ | _] = names, option, options) do
    checked =
      Enum.reduce_while(names, [], fn name, done ->
        case Point.name(name, option, options) do
          {:ok, name} -> {:cont, [name | done]}
          _ -> {:halt, nil}
        end
      end)

    if checked != nil and checked == Enum.uniq(checked),
      do: {:ok, Enum.reverse(checked)},
      else: Options.invalid(option, "different names, as strings or atoms")
  rescue
    # An improper list.
    _ in [ArgumentError, FunctionClauseError] -> Options.invalid(option, "a list of names")
  end

  defp names(_, option, _), do: Options.invalid(option, "a list of names, not empty")

  defp aggregates(nil), do: {:ok, nil}
  defp aggregates(one) when is_atom(one), do: aggregates([one])

  defp aggregates([_ | _] = list) do
    if Enum.all?(list, &(&1 in @aggregates)) and Enum.uniq(list) == list,
      do: {:ok, list},
      else: Options.invalid(:aggregate, "one or a list of #{inspect(@aggregates)}")
  end

  defp aggregates(_), do: aggregates([:unknown])

  # What is not asked for may be nil, so that a chart can pass on its settings as they are.
  defp downsample(opts, max) do
    given = &(opts[&1] != nil and {&1, opts[&1]} != {:segments, false})

    if given.(:downsample) do
      algorithm = opts[:downsample]
      # M4 takes four points of each part of the chart.
      least = if algorithm == :m4, do: 4, else: 2

      with {:ok, _} <- one_of(algorithm, :downsample, @algorithms),
           :ok <- alone(:downsample, :aggregate, given),
           :ok <- alone(:limit, :limit, given),
           {:ok, points} <- resolution(opts[:resolution], least, max),
           {:ok, gap} <-
             if(given.(:max_gap), do: duration(opts[:max_gap], :max_gap), else: {:ok, nil}),
           {:ok, policy} <-
             one_of(
               if(given.(:gap_policy), do: opts[:gap_policy], else: :adaptive),
               :gap_policy,
               [:adaptive, :strict]
             ),
           {:ok, segments?} <-
             one_of(given.(:segments) && opts[:segments], :segments, [true, false]) do
        {:ok,
         %{
           downsample: algorithm,
           resolution: points,
           max_gap: gap,
           gap_policy: policy,
           segments?: segments?
         }}
      end
    else
      case Enum.find([:resolution, :max_gap, :gap_policy, :segments], given) do
        nil -> {:ok, %{}}
        option -> Options.invalid(option, "a :downsample beside it")
      end
    end
  end

  defp alone(option, other, given) do
    cond do
      not given.(other) -> :ok
      option == :limit -> Options.invalid(:limit, "no :downsample, whose limit is :resolution")
      true -> Options.invalid(option, "no #{inspect(other)} beside it")
    end
  end

  defp resolution({:points, points}, least, max)
       when is_integer(points) and points >= least and points <= max,
       do: {:ok, points}

  defp resolution(_, least, max),
    do: Options.invalid(:resolution, "{:points, count} with a count from #{least} to #{max}")

  defp needs_aggregate(nil, opts) do
    options =
      if opts[:downsample], do: [:interval, :rollups], else: [:interval, :group_by, :rollups]

    case Enum.find(options, &(opts[&1] != nil)) do
      nil -> :ok
      option -> Options.invalid(option, "an :aggregate beside it")
    end
  end

  defp needs_aggregate(_, _), do: :ok

  @doc """
  Finds the columns that a plan needs in the newest schema of its measurement.

  Returns a view: `tags` and `fields` as `{name, index}` in the order wanted, and `types`.
  """
  def resolve(plan, schema) do
    types = Map.new(schema.fields)

    missing_tag =
      Enum.find(plan.group_by ++ Enum.map(plan.tags, &elem(&1, 0)), &(&1 not in schema.tags))

    missing_field = Enum.find(plan.select || [], &(not is_map_key(types, &1)))

    cond do
      missing_tag ->
        unknown(plan, :tag, missing_tag)

      missing_field ->
        unknown(plan, :field, missing_field)

      true ->
        numeric? =
          plan.downsample != nil or (plan.aggregates != nil and plan.aggregates != [:count])

        fields = plan.select || default_fields(schema, numeric?)
        wrong = numeric? && Enum.find(fields, &(types[&1] not in [:int64, :float64]))

        cond do
          plan.downsample != nil and (wrong || fields == []) ->
            Options.invalid(:downsample, "fields that hold numbers")

          plan.downsample not in [nil, :multivariate] and
              Enum.any?(plan.charts || [fields], &(length(&1) > 1)) ->
            Options.invalid(:downsample, ":multivariate for several fields, or one in :select")

          wrong ->
            Options.invalid(:aggregate, ":count for the field #{inspect(wrong)}, or only numbers")

          fields == [] ->
            Options.invalid(:aggregate, ":count, because no field holds numbers")

          true ->
            {:ok, view(plan, schema, fields, types)}
        end
    end
  end

  defp default_fields(schema, numeric?) do
    for {name, type} <- schema.fields, not numeric? or type in [:int64, :float64], do: name
  end

  defp unknown(plan, kind, name),
    do: {:error, {:unknown_column, %{measurement: plan.measurement, kind: kind, name: name}}}

  defp view(plan, schema, fields, types) do
    tags =
      cond do
        plan.aggregates == nil -> schema.tags
        # Increases follow each series, so they need all tags. Those of the group come first.
        :increase in plan.aggregates -> plan.group_by ++ (schema.tags -- plan.group_by)
        true -> plan.group_by
      end

    view(schema, tags, fields) |> Map.put(:types, Enum.map(fields, &types[&1]))
  end

  @doc "The view of given columns."
  def view(schema, tags, fields) do
    positions = fn names -> names |> Enum.with_index() |> Map.new() end
    tag_at = positions.(schema.tags)
    field_at = positions.(Enum.map(schema.fields, &elem(&1, 0)))

    %{
      tags: Enum.map(tags, &{&1, tag_at[&1]}),
      fields: Enum.map(fields, &{&1, field_at[&1]}),
      tag_at: tag_at,
      # Rows of the newest schema fit as they are.
      whole?: tags == schema.tags and fields == Enum.map(schema.fields, &elem(&1, 0))
    }
  end

  @doc "All columns, as compaction needs them."
  def whole_view(schema), do: view(schema, schema.tags, Enum.map(schema.fields, &elem(&1, 0)))

  @doc "Leaves out what has expired."
  def after_floor(plan, floor) do
    from = max(plan.from, floor)
    %{plan | from: from, to: max(plan.to, from)}
  end

  @doc "Which rows a plan reads. `after_seq` leaves out the first ones that were written."
  def filter(plan), do: %{from: plan.from, to: plan.to, tags: plan.tags, after_seq: 0}
end
