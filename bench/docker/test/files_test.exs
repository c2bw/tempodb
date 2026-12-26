defmodule Dataset.FilesTest do
  use ExUnit.Case, async: true
  import Dataset.Made
  alias Dataset.{Duck, Writer}

  describe "files" do
    @describetag :tmp_dir

    defp read(dir, name) do
      duck = Duck.open()

      rows =
        Duck.query!(
          duck,
          "SELECT * REPLACE (epoch_us(time) AS time) FROM read_parquet(#{Duck.text(Path.join(dir, name))})"
        )

      Duck.close(duck)
      rows
    end

    test "have all rows in order of writing, late ones too", %{tmp_dir: tmp} do
      settings = eventful(rounds: 2 * 8_640 + 100, late: 0.05)
      dir = Path.join(tmp, "a")
      manifest = Writer.write(trace(), settings, dir)

      assert File.ls!(dir) |> Enum.sort() ==
               ~w(day-01.parquet day-02.parquet day-03.parquet manifest.json)

      expected = for {_, rows} <- all(settings), row <- rows, do: Enum.map(names(), &row[&1])

      expected =
        Enum.sort_by(expected, fn [written, number, time | _] -> {written, number, time} end)

      found = Enum.flat_map(manifest.files, &read(dir, &1.name))
      assert found == Enum.map(expected, &Enum.drop(&1, 2))
      assert manifest.rows == length(found)

      # Some of the first day arrived on the second.
      midnight = settings.start + 86_400_000_000
      assert Enum.any?(read(dir, "day-02.parquet"), &(hd(&1) < midnight))

      assert File.read!(Path.join(dir, "manifest.json")) |> :json.decode() |> Map.get("sha256") ==
               manifest.sha256
    end

    test "are the same for the same seed only, and are not replaced", %{tmp_dir: tmp} do
      write = fn name, seed ->
        Writer.write(trace(), eventful(seed: seed), Path.join(tmp, name))
      end

      a = write.("a", 1)
      assert a.sha256 == write.("b", 1).sha256
      assert a.sha256 != write.("c", 2).sha256
      assert_raise RuntimeError, ~r/already/, fn -> write.("a", 1) end
    end
  end
end
