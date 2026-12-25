defmodule TempoDB.PointTest do
  use ExUnit.Case, async: true

  alias TempoDB.{Options, Point, Schema}

  setup_all do
    {:ok, options} = Options.new(path: "x", max_name_bytes: 10, max_string_bytes: 8, max_tags: 2)
    %{options: options}
  end

  defp normalize(c, measurement, fields, opts \\ []),
    do: Point.normalize(measurement, fields, opts, 7, c.options)

  test "names become strings in order, and values keep their types", c do
    fields = %{:b => 1.5, "a" => 1, :c => true, "d" => "é", :e => nil}

    assert {:ok,
            {"cpu", 7, [{"h", ""}],
             [
               {"a", :int64, 1},
               {"b", :float64, 1.5},
               {"c", :boolean, true},
               {"d", :string, "é"},
               {"e", nil, nil}
             ]}, _} = normalize(c, :cpu, fields, tags: %{h: ""})
  end

  test "the limits of 64 bits and of the calendar", c do
    for value <- [-0x8000000000000000, 0x7FFFFFFFFFFFFFFF],
        do: assert({:ok, _, _} = normalize(c, "m", %{a: value}))

    for value <- [-0x8000000000000001, 0x8000000000000000],
        do: assert({:error, {:invalid_point, %{part: :fields}}} = normalize(c, "m", %{a: value}))

    for time <- [-1, 0, ~U[9999-12-31 23:59:59.999999Z], ~U[1969-12-31 23:59:59Z]],
        do: assert({:ok, _, _} = normalize(c, "m", %{a: 1}, timestamp: time))

    local = %{~U[2026-01-01 00:00:00Z] | time_zone: "Europe/Oslo", utc_offset: 3600}

    for time <- [
          253_402_300_800_000_000,
          0x8000000000000000,
          1.5,
          nil,
          ~N[2026-01-01 00:00:00],
          local
        ] do
      assert {:error, {:invalid_point, %{part: :timestamp}}} =
               normalize(c, "m", %{a: 1}, timestamp: time)
    end
  end

  test "every time that a DateTime can express, and none beyond", c do
    first = DateTime.to_unix(~U[-9999-01-01 00:00:00.000000Z], :microsecond)
    last = DateTime.to_unix(~U[9999-12-31 23:59:59.999999Z], :microsecond)

    for time <- [first, last] do
      assert {:ok, {"m", ^time, _, _}, _} = normalize(c, "m", %{a: 1}, timestamp: time)
      assert {:ok, _} = DateTime.from_unix(time, :microsecond)
    end

    for time <- [first - 1, last + 1] do
      assert {:error, {:invalid_point, %{part: :timestamp}}} =
               normalize(c, "m", %{a: 1}, timestamp: time)

      assert {:error, _} = DateTime.from_unix(time, :microsecond)
    end
  end

  test "options in any order, each at most once", c do
    wanted = normalize(c, "m", %{a: 1}, tags: %{h: "x"}, timestamp: 5)
    assert {:ok, {"m", 5, [{"h", "x"}], _}, _} = wanted
    assert normalize(c, "m", %{a: 1}, timestamp: 5, tags: %{h: "x"}) == wanted
    assert {:ok, {"m", 5, [], _}, _} = normalize(c, "m", %{a: 1}, timestamp: 5)

    for opts <- [
          [timestamp: 5, timestamp: 5],
          [tags: %{}, timestamp: 5, tags: %{}],
          [{"tags", %{}}],
          %{tags: %{}},
          [:tags]
        ],
        do: assert({:error, {:invalid_option, _}} = normalize(c, "m", %{a: 1}, opts))
  end

  test "bad input is refused, and errors do not repeat values", c do
    secret = "secret\xFF"

    cases = [
      {"", %{a: 1}, []},
      {"a\nb", %{a: 1}, []},
      {"a\u0085", %{a: 1}, []},
      {"a\x7F", %{a: 1}, []},
      {"é\t", %{a: 1}, []},
      {"\xFF", %{a: 1}, []},
      {"long name here", %{a: 1}, []},
      {nil, %{a: 1}, []},
      {1, %{a: 1}, []},
      {"m", %{}, []},
      {"m", [a: 1], []},
      {"m", %{a: [1]}, []},
      {"m", %{a: %{}}, []},
      {"m", %{a: :atom}, []},
      {"m", %{:a => 1, "a" => 2}, []},
      {"m", %{1 => 1}, []},
      {"m", %{a: secret}, []},
      {"m", %{a: "123456789"}, []},
      {"m", %{a: 1}, [tags: %{h: :atom}]},
      {"m", %{a: 1}, [tags: %{h: nil}]},
      {"m", %{a: 1}, [tags: %{h: secret}]},
      {"m", %{a: 1}, [tags: %{a: "", b: "", c: ""}]},
      {"m", %{a: 1}, [tags: [h: "a"]]}
    ]

    for {measurement, fields, opts} <- cases do
      assert {:error, {:invalid_point, context}} = normalize(c, measurement, fields, opts)
      refute inspect(context) =~ "secret"
    end

    assert {:error, {:invalid_option, %{option: :tag}}} = normalize(c, "m", %{a: 1}, tag: %{})
  end

  test "the first point makes the schema, and later ones must fit", c do
    point = fn fields, tags ->
      {:ok, point, _} = normalize(c, "m", fields, tags: tags)
      point
    end

    assert {:error, {:invalid_point, %{name: "a"}}} = Schema.infer(1, point.(%{a: nil}, %{}))
    {:ok, schema} = Schema.infer(1, point.(%{b: 1.0, a: 1}, %{t: "x"}))
    assert %{tags: ["t"], fields: [{"a", :int64}, {"b", :float64}]} = schema

    {:ok, fixed} = Options.new(path: "x", schema_changes: :fixed)

    assert {:ok, ^schema, {"y"}, {nil, 2.0}} =
             Schema.fit(schema, point.(%{a: nil, b: 2.0}, %{t: "y"}), fixed)

    conflict = fn fields, tags ->
      {:error, {:schema_conflict, context}} = Schema.fit(schema, point.(fields, tags), fixed)
      context
    end

    assert %{field: "b", expected: :float64, actual: :int64} = conflict.(%{a: 1, b: 2}, %{t: "y"})
    assert %{fields: %{missing: ["b"], unknown: []}} = conflict.(%{a: 1}, %{t: "y"})
    assert %{fields: %{missing: [], unknown: ["c"]}} = conflict.(%{a: 1, b: 1.0, c: 1}, %{t: "y"})
    # Also when a type differs before the missing name.
    assert %{fields: %{missing: ["b"]}} = conflict.(%{a: 1.0}, %{t: "y"})
    assert %{tags: %{missing: ["t"], unknown: []}} = conflict.(%{a: 1, b: 1.0}, %{})
  end

  test "new columns go to the end, whatever their names", c do
    fit = fn schema, fields, tags, options ->
      {:ok, point, _} = normalize(c, "m", fields, tags: tags)
      Schema.fit(schema, point, options)
    end

    {:ok, options} = Options.new(path: "x", max_fields: 3, max_tags: 2)
    {:ok, point, _} = normalize(c, "m", %{m: 1}, tags: %{k: "x"})
    {:ok, first} = Schema.infer(1, point)

    assert {:ok, second, {"x", "y"}, {1, "s"}} =
             fit.(first, %{m: 1, a: "s"}, %{k: "x", b: "y"}, options)

    assert %{version: 2, tags: ["k", "b"], fields: [{"m", :int64}, {"a", :string}]} = second
    assert Schema.follows?(second, first)
    refute Schema.follows?(first, second)
    assert Schema.pad({{1, 1}, {"x"}, {1}}, second) == {{1, 1}, {"x", nil}, {1, nil}}

    # Points of the first shape still fit, and make no new version.
    assert {:ok, ^second, {"z", nil}, {2, nil}} = fit.(second, %{m: 2}, %{k: "z"}, options)
    assert {:ok, ^second, {nil, nil}, {nil, "t"}} = fit.(second, %{a: "t"}, %{}, options)

    assert {:error, {:schema_conflict, %{field: "a", expected: :string, actual: :int64}}} =
             fit.(second, %{a: 1, z: 1}, %{}, options)

    assert {:error, {:invalid_point, %{name: "n"}}} = fit.(second, %{m: 1, n: nil}, %{}, options)

    assert {:error, {:limit_exceeded, %{option: :max_fields}}} =
             fit.(second, %{m: 1, n: 1, o: 1}, %{}, options)

    assert {:error, {:limit_exceeded, %{option: :max_tags}}} =
             fit.(second, %{m: 1}, %{t: "x"}, options)
  end

  test "options" do
    assert {:error, {:invalid_option, %{option: :durability}}} =
             Options.new(path: "x", durability: :none)

    assert {:error, {:invalid_option, %{option: :nope}}} = Options.new(path: "x", nope: 1)
    assert {:error, {:invalid_option, %{option: :path}}} = Options.new([])
    assert {:error, {:invalid_option, %{option: :path}}} = Options.new(path: "a", path: "b")
    assert {:error, {:invalid_option, _}} = Options.new(:x)

    assert {:error, {:invalid_option, %{option: :flush_rows}}} =
             Options.new(path: "x", flush_rows: 0)

    assert {:error, {:invalid_option, %{option: :flush_rows}}} =
             Options.new(path: "x", max_buffer_rows: 20_000)
  end
end
