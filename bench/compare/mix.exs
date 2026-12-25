defmodule Compare.MixProject do
  use Mix.Project

  # A project of its own, so that TempoDB does not depend on other databases.
  def project do
    [app: :compare, version: "0.0.0", elixir: "~> 1.17", deps: deps(), deps_path: "deps"]
  end

  def application, do: [extra_applications: [:logger, :crypto]]

  defp deps do
    [
      {:tempo_db, path: "../.."},
      {:exqlite, "~> 0.27"},
      {:duckdbex, "~> 0.3"},
      {:postgrex, "~> 0.20"}
    ]
  end
end
