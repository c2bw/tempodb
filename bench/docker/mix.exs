defmodule Dataset.MixProject do
  use Mix.Project

  # A project of its own, so that TempoDB does not depend on DuckDB.
  def project do
    [
      app: :dataset,
      version: "0.0.0",
      elixir: "~> 1.17",
      deps: deps(),
      test_ignore_filters: [~r|support|]
    ]
  end

  def application, do: [extra_applications: [:logger, :crypto]]

  defp deps, do: [{:tempo_db, path: "../.."}, {:duckdbex, "~> 0.3"}]
end
