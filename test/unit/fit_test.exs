defmodule TempoDB.FitTest do
  @moduledoc "The native way to fit a batch gives what the one in Elixir gives, to the last byte."
  use ExUnit.Case, async: true
  use ExUnitProperties

  alias TempoDB.{Fit, Native, Options, Point, Schema}
  alias TempoDB.Storage.Codec

  @i64 0x7FFFFFFFFFFFFFFF
  @last DateTime.to_unix(~U[9999-12-31 23:59:59.999999Z], :microsecond)
  @first DateTime.to_unix(~U[-9999-01-01 00:00:00.000000Z], :microsecond)

  @schemas %{
    1 => %Schema{id: 1, measurement: "cpu", version: 1, tags: ["host"], fields: [{"v", :float64}]},
    # In the order in which they came, not that of the names.
    7 => %Schema{
      id: 7,
      measurement: "wide é",
      version: 3,
      tags: ["z", "a"],
      fields: [{"s", :string}, {"i", :int64}, {"b", :boolean}, {"f", :float64}]
    },
    0xFFFFFFFF => %Schema{
      id: 0xFFFFFFFF,
      measurement: "bare",
      version: 2,
      tags: [],
      fields: [{"i", :int64}]
    }
  }
  @ids Map.new(@schemas, fn {id, schema} -> {schema.measurement, id} end)

  defp options(more \\ []) do
    test = self()

    clock = fn ->
      send(test, :clock)
      1_000
    end

    {:ok, options} = Options.new([path: "/tmp/unused", clock: clock] ++ more)
    options
  end

  defp clocks(count \\ 0) do
    receive do
      :clock -> clocks(count + 1)
    after
      0 -> count
    end
  end

  # Both results, which must be equal, also in the times that the clock was asked.
  defp fit(entries, options \\ options()) do
    clocks()
    wanted = Fit.elixir(entries, @ids, @schemas, options)
    asked = clocks()
    found = Fit.native(entries, @ids, @schemas, options)

    case wanted do
      # The time that comes with it only saves asking the clock again, which Elixir does at times.
      {:fallback, _} -> assert {:fallback, _} = found
      _ -> assert bytes(found) == bytes(wanted)
    end

    assert clocks() == asked
    assert asked <= 1
    found
  end

  defp module(:native), do: &Fit.native/4
  defp module(:elixir), do: &Fit.elixir/4

  # `==` would take 1 for 1.0, and 0.0 for -0.0.
  defp bytes(term), do: :erlang.term_to_binary(term, [:deterministic])

  # `{id, time, tags, fields}` of each point in a payload.
  defp rows(<<0::16, payload::binary>>, count) do
    for {id, {{time, _}, tags, fields}} <- Codec.take_rows(payload, 1, count, @schemas),
        do: {id, time, tags, fields}
  end

  defp cpu(tags, fields, time \\ 5), do: {"cpu", fields, [tags: tags, timestamp: time]}

  test "the library is there" do
    assert Native.status() == :ok
  end

  describe "batches that fit" do
    test "of one series, with equal, late and extreme times" do
      times = [5, 5, -7, @first, @last, 0]
      entries = for t <- times, do: cpu(%{"host" => "a"}, %{"v" => t / 7}, t)
      assert {:fitted, 6, bytes, %{1 => 1}, payload, %{1 => @first}} = fit(entries)
      assert bytes == 6 * (240 + 48 + 1)
      assert byte_size(payload) == 2 + 6 * (4 + 8 + 4 + 1 + 9)
      assert Enum.map(rows(payload, 6), &elem(&1, 1)) == times
    end

    test "with values at the limits of their types" do
      for {s, i, b, f} <- [
            {"", @i64, true, -0.0},
            {"é\0", -@i64 - 1, false, 1.7976931348623157e308},
            {nil, nil, nil, nil},
            {"\u{10FFFF}", 0, true, 5.0e-324}
          ] do
        fields = %{"s" => s, "i" => i, "b" => b, "f" => f}
        opts = [timestamp: 1, tags: %{"a" => "", "z" => "ü"}]

        assert {:fitted, 1, _, %{7 => 3}, payload, _} = fit([{"wide é", fields, opts}])
        assert [{7, 1, {"ü", ""}, {^s, ^i, ^b, found}}] = rows(payload, 1)
        assert bytes(found) == bytes(f)
      end
    end

    test "without tags or a time, which the clock gives once" do
      bare = %{"i" => 1}
      entries = [{"bare", bare}, {"bare", bare, []}, {"bare", bare, [timestamp: 3]}]

      entries =
        entries ++ [{"bare", bare, [tags: %{}]}, {"cpu", %{"v" => 1.0}, tags: %{"host" => "h"}}]

      assert {:fitted, 5, _, _, _, %{0xFFFFFFFF => 3, 1 => 1_000}} = fit(entries)
    end

    test "with atoms as names, also mixed with strings" do
      entries = [
        {:cpu, %{v: 1.5}, [tags: %{host: "a"}, timestamp: 1]},
        {"cpu", %{"v" => 1.5}, [tags: %{host: "a"}, timestamp: 1]},
        {:cpu, %{v: 1.5}, [tags: %{"host" => "a"}, timestamp: 1]},
        {:"wide é", %{:s => "x", "i" => 1, :b => nil, "f" => 2.0},
         [tags: %{:z => "1", "a" => "2"}, timestamp: 1]},
        {:bare, %{i: 7}, [timestamp: 1]},
        {"cpu", %{"v" => 1.5}, [tags: %{"host" => "a"}, timestamp: 1]}
      ]

      assert {:fitted, 6, _, _, payload, _} = fit(entries)
      point = {1, 1, {"a"}, {1.5}}
      wide = {7, 1, {"1", "2"}, {"x", 1, nil, 2.0}}
      assert rows(payload, 6) == [point, point, point, wide, {0xFFFFFFFF, 1, {}, {7}}, point]
    end

    test "columns whose names are those of values need strings" do
      schema = %Schema{id: 3, measurement: "odd", version: 1, tags: [], fields: [{"nil", :int64}]}
      fit = &module(&1).(&2, %{"odd" => 3}, %{3 => schema}, options())

      for way <- [:native, :elixir] do
        assert {:fitted, 1, _, _, _, _} = fit.(way, [{"odd", %{"nil" => 1}, [timestamp: 1]}])
        assert {:fallback, _} = fit.(way, [{"odd", %{nil => 1}, [timestamp: 1]}])
      end
    end

    test "with a DateTime of any day" do
      # The first and last of each month around leap years, and the ends of the calendar.
      years = [-9999, -401, -400, -100, -4, -1, 0, 1, 4, 1600, 1900, 1969, 1970, 2000, 2024, 9999]

      times =
        for year <- years, month <- 1..12, last? <- [false, true] do
          first = Date.new!(year, month, 1)
          date = if last?, do: Date.end_of_month(first), else: first
          DateTime.new!(date, if(last?, do: ~T[23:59:59.999999], else: ~T[00:00:00]))
        end

      entries = for time <- times, do: {"bare", %{"i" => 1}, [timestamp: time]}
      count = length(times)
      assert {:fitted, ^count, _, _, payload, _} = fit(entries)
      wanted = Enum.map(times, &DateTime.to_unix(&1, :microsecond))
      assert Enum.map(rows(payload, count), &elem(&1, 1)) == wanted
    end

    test "with strings that are parts of others" do
      <<_::binary-3, part::binary-5, _::binary>> = String.duplicate("abcdefgh", 100)

      assert {:fitted, 1, _, _, payload, _} = fit([cpu(%{"host" => part}, %{"v" => nil})])
      assert [{_, _, {^part}, _}] = rows(payload, 1)
    end
  end

  describe "points that lack columns" do
    @wide [tags: %{"a" => "1"}, timestamp: 1]

    test "have nothing there, and count for less" do
      entries = [
        cpu(%{}, %{"v" => 1.5}),
        {"cpu", %{"v" => 1.5}},
        {"wide é", %{"b" => true}, @wide},
        {"wide é", %{:f => 1.5, "s" => nil}, [timestamp: 1, tags: %{z: "é"}]},
        {"wide é", %{i: 1}, [timestamp: 1]}
      ]

      assert {:fitted, 5, bytes, %{1 => 1, 7 => 3}, payload, %{1 => 5, 7 => 1}} = fit(entries)
      # Of columns that are given, also if they are nil.
      assert bytes == 5 * 240 + 24 * (1 + 1 + 2 + 3 + 1) + 3

      assert rows(payload, 5) == [
               {1, 5, {nil}, {1.5}},
               {1, 1_000, {nil}, {1.5}},
               {7, 1, {nil, "1"}, {nil, nil, true, nil}},
               {7, 1, {"é", nil}, {nil, nil, nil, 1.5}},
               {7, 1, {nil, nil}, {nil, 1, nil, nil}}
             ]
    end

    test "are left to the slower way if there is more to them" do
      for fields <- [
            %{},
            %{"new" => 1},
            %{"i" => 1, "new" => 1},
            %{"i" => 1, "new" => nil},
            %{"i" => 1.5},
            # Twice, and still fewer than the schema has.
            %{:i => 1, "i" => 1},
            %{:i => 1, "i" => 1, "b" => true, "f" => 1.0},
            %{"i" => 1, 1 => 1}
          ] do
        assert {:fallback, _} = fit([{"wide é", fields, @wide}])
      end

      for tags <- [
            %{"new" => "x"},
            %{:a => "x", "a" => "x"},
            %{"a" => nil},
            nil,
            [],
            ~D[2024-01-01]
          ] do
        assert {:fallback, _} = fit([{"wide é", %{"i" => 1}, [tags: tags, timestamp: 1]}])
      end
    end

    test "are errors with a fixed schema, or one that is beyond the limits by now" do
      whole = %{"s" => "", "i" => 1, "b" => true, "f" => 1.0}
      tags = %{"a" => "", "z" => ""}

      for options <- [[schema_changes: :fixed], [max_tags: 1], [max_fields: 3]] do
        options = options(options)
        assert {:fallback, _} = fit([{"wide é", %{"i" => 1}, @wide}], options)
        assert {:fallback, _} = fit([{"wide é", whole, @wide}], options)

        assert {:fallback, _} =
                 fit([{"wide é", %{"i" => 1}, [tags: tags, timestamp: 1]}], options)

        assert {:fallback, _} = slowly([{"wide é", %{"i" => 1}, @wide}], options)
      end

      options = options(max_tags: 2, max_fields: 4)
      assert {:fitted, 1, _, _, _, _} = fit([{"wide é", %{"i" => 1}, @wide}], options)
    end
  end

  describe "everything else is left to the slower way" do
    test "whatever is wrong, at any place in the batch" do
      good = cpu(%{"host" => "a"}, %{"v" => 1.0})
      tags = %{"host" => "a"}
      v = %{"v" => 1.0}

      wrong = [
        # An integer is not a float, and a float not an integer.
        cpu(tags, %{"v" => 1}),
        {"bare", %{"i" => 1.0}, [timestamp: 1]},
        {"bare", %{"i" => @i64 + 1}, [timestamp: 1]},
        {"bare", %{"i" => -@i64 - 2}, [timestamp: 1]},
        {"bare", %{"i" => true}, [timestamp: 1]},
        cpu(tags, %{"v" => "1.0"}),
        cpu(tags, %{"v" => :nope}),
        # A name twice, or one that is a value.
        cpu(tags, %{:v => 1.0, "v" => 1.0}),
        cpu(%{:host => "a", "host" => "a"}, v),
        cpu(tags, %{w: 1.0}),
        cpu(tags, %{nil: 1.0}),
        cpu(tags, %{1 => 1.0}),
        cpu(tags, %{"v" => 1.0, "w" => 1.0}),
        cpu(tags, %{"w" => 1.0}),
        cpu(tags, %{}),
        cpu(tags, [{"v", 1.0}]),
        cpu(tags, %URI{}),
        cpu(%{"host" => <<255>>}, v),
        # Half of a pair of UTF-16.
        cpu(%{"host" => <<0xED, 0xA0, 0x80>>}, v),
        cpu(%{"host" => <<1::7>>}, v),
        cpu(%{"host" => :a}, v),
        cpu(%{"host" => nil}, v),
        # It lacks the tag, and has another.
        cpu(%{"x" => "a"}, v),
        cpu(%{"host" => "a", "x" => "b"}, v),
        cpu([{"host", "a"}], v),
        cpu(nil, v),
        cpu(tags, v, 1.0),
        cpu(tags, v, nil),
        cpu(tags, v, @last + 1),
        cpu(tags, v, @first - 1),
        cpu(tags, v, 2 ** 80),
        cpu(tags, v, ~N[2024-01-01 00:00:00]),
        cpu(tags, v, ~D[2024-01-01]),
        cpu(tags, v, %{~U[2024-01-01 00:00:00Z] | utc_offset: 3600}),
        cpu(tags, v, %{~U[2024-01-01 00:00:00Z] | std_offset: 3600}),
        cpu(tags, v, %{~U[2024-01-01 00:00:00Z] | time_zone: "Europe/Vienna"}),
        cpu(tags, v, %{~U[2024-01-01 00:00:00Z] | calendar: Other}),
        cpu(tags, v, %{~U[2024-01-01 00:00:00Z] | year: 10_000}),
        cpu(tags, v, Map.from_struct(~U[2024-01-01 00:00:00Z])),
        {:none, v, [tags: tags, timestamp: 1]},
        {nil, v, [tags: tags, timestamp: 1]},
        {"none", v, [tags: tags, timestamp: 1]},
        {<<1::3>>, v, [timestamp: 1]},
        {"cpu", v, [tags: tags, tags: tags, timestamp: 1]},
        {"cpu", v, [tags: tags, timestamp: 1, more: 1]},
        {"cpu", v, [tags: tags, other: 1]},
        {"cpu", v, [{:tags, tags} | :x]},
        {"cpu", v, [:tags]},
        {"cpu", v, [{:tags, tags, 1}]},
        {"cpu", v, %{tags: tags}},
        {"cpu", v, nil},
        {"cpu"},
        {"cpu", v, [], []},
        {},
        [],
        :x,
        nil
      ]

      for bad <- wrong, entries <- [[bad], [good, bad], [good, bad, good]] do
        assert {:fallback, _} = fit(entries)
      end

      assert {:fallback, nil} = fit([good | :x])
      assert {:fallback, nil} = fit(:x)
    end

    test "batches and strings beyond the limits" do
      options = options(max_batch_points: 3, max_string_bytes: 4)
      entry = cpu(%{"host" => "1234"}, %{"v" => 1.0})
      assert {:fitted, 3, _, _, _, _} = fit([entry, entry, entry], options)
      assert {:fallback, nil} = fit([entry, entry, entry, entry], options)
      assert {:fallback, nil} = fit([cpu(%{"host" => "12345"}, %{"v" => 1.0})], options)
    end

    test "a clock that gives no time" do
      for now <- [nil, 1.5, @last + 1, 2 ** 70] do
        options = %{options() | clock: fn -> now end}
        assert {:fallback, _} = Fit.native([{"bare", %{"i" => 1}}], @ids, @schemas, options)
      end
    end
  end

  # Nearly always right, so that whole batches fit, and sometimes not.
  defp mostly(good, bad), do: frequency([{400, good}, {1, bad}])
  defp text, do: one_of([string(:ascii, max_length: 20), string(:printable, max_length: 20)])
  defp or_nil(data), do: frequency([{5, data}, {1, constant(nil)}])

  defp entry do
    gen all(
          measurement <- mostly(member_of(["cpu", "wide é", "bare"]), constant("none")),
          schema = @schemas[@ids[measurement]] || @schemas[1],
          tags <- fixed_map(Map.new(schema.tags, &{&1, mostly(text(), binary(max_length: 9))})),
          fields <-
            fixed_map(
              Map.new(schema.fields, fn {name, type} ->
                {name, mostly(or_nil(value(type)), resize(term(), 10))}
              end)
            ),
          time <- mostly(time(), one_of([float(), constant(@last + 1)])),
          atoms <- fixed_list(for _ <- 1..3, do: frequency([{2, constant(true)}, {1, boolean()}])),
          opts <-
            frequency([
              {8, constant(tags: tags, timestamp: time)},
              {4, constant(timestamp: time, tags: tags)},
              {1, constant(tags: tags)}
            ])
        ) do
      [name?, tags?, fields?] = atoms
      opts = Keyword.replace(opts, :tags, atoms(tags, tags?))

      {if(name?, do: String.to_atom(measurement), else: measurement), atoms(fields, fields?),
       opts}
    end
  end

  defp time do
    one_of([
      integer(@first..@last),
      map(integer(@first..@last), &DateTime.from_unix!(&1, :microsecond)),
      map(integer(-100_000..100_000), &DateTime.from_unix!(&1, :second))
    ])
  end

  defp atoms(map, false), do: map
  defp atoms(map, true), do: Map.new(map, fn {name, value} -> {String.to_atom(name), value} end)

  # What the slower way makes of a batch, as `Fit` returns it, if that takes no new version of a schema.
  defp slowly(entries, options) do
    start = {:fitted, 0, 0, %{}, <<0::16>>, %{}}

    Enum.reduce_while(entries, start, fn {measurement, fields, opts}, done ->
      {:fitted, count, sum, versions, payload, firsts} = done

      with {:ok, {name, time, _, _} = point, bytes} <-
             Point.normalize(measurement, fields, opts, 1_000, options),
           %{id: id} = schema <- @schemas[@ids[name]],
           {:ok, ^schema, tags, fields} <- Schema.fit(schema, point, options) do
        payload = Codec.row(payload, id, {{time, count + 1}, tags, fields})
        versions = Map.put(versions, id, schema.version)
        firsts = Map.update(firsts, id, time, &min(&1, time))
        {:cont, {:fitted, count + 1, sum + bytes, versions, payload, firsts}}
      else
        other -> {:halt, {:fallback, other}}
      end
    end)
  end

  defp value(:float64), do: float()
  defp value(:string), do: text()
  defp value(:boolean), do: boolean()
  defp value(:int64), do: one_of([integer(), integer((-@i64 - 1)..@i64)])

  property "random batches give the same in both ways" do
    check all(entries <- list_of(entry(), max_length: 60), max_runs: 150) do
      with {:fitted, _, _, _, _, _} = done <- fit(entries),
           do: assert(bytes(done) == bytes(slowly(entries, options())))
    end
  end

  # Some columns of an entry, and at times one that is new, or one of them under both of its names.
  defp partial do
    gen all(
          {measurement, fields, opts} <- entry(),
          fields <- some(fields),
          tags <- some(opts[:tags]),
          more <-
            frequency([{60, constant(%{})}, {1, constant(%{"w" => 1})}, {1, constant(%{i: 1})}])
        ) do
      {measurement, Map.merge(fields, more), Keyword.replace(opts, :tags, tags)}
    end
  end

  defp some(map) do
    names = Map.keys(map)
    kept = frequency([{3, constant(true)}, {2, constant(false)}])

    map(fixed_list(Enum.map(names, fn _ -> kept end)), fn kept ->
      left = for {name, true} <- Enum.zip(names, kept), do: name
      # A point without any field is an error, which should not end most batches.
      if left == [] and :erlang.phash2(map, 20) > 0, do: map, else: Map.take(map, left)
    end)
  end

  property "random points that lack columns give the same as the slower way" do
    check all(entries <- list_of(partial(), max_length: 30), max_runs: 400) do
      done = fit(entries)
      wanted = slowly(entries, options())

      # Neither way takes a batch that the other one refuses.
      case wanted do
        {:fallback, _} -> assert {:fallback, _} = done
        _ -> assert bytes(done) == bytes(wanted)
      end
    end
  end

  # Here the columns are in the order of their names, as a fixed schema always has them.
  property "with a fixed schema, only points with all columns fit" do
    options = options(schema_changes: :fixed)
    simple = filter(partial(), &(elem(&1, 0) not in ["wide é", :"wide é"]))

    check all(entries <- list_of(simple, max_length: 4), max_runs: 200) do
      case slowly(entries, options) do
        {:fallback, _} -> assert {:fallback, _} = fit(entries, options)
        wanted -> assert bytes(fit(entries, options)) == bytes(wanted)
      end
    end
  end
end
