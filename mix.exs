defmodule TempoDB.MixProject do
  use Mix.Project

  @version "0.2.2"
  @source_url "https://github.com/c2bw/tempodb"

  def project do
    [
      app: :tempo_db,
      version: @version,
      elixir: "~> 1.17",
      elixirc_paths: elixirc_paths(Mix.env()),
      start_permanent: Mix.env() == :prod,
      test_ignore_filters: [~r|test/support/|],
      name: "TempoDB",
      description:
        "An embedded, crash-safe time-series database that stores data as Vortex files",
      source_url: @source_url,
      package: package(),
      docs: docs(),
      deps: deps()
    ]
  end

  def application do
    [mod: {TempoDB.Application, []}, extra_applications: [:logger, :crypto]]
  end

  defp elixirc_paths(:test), do: ["lib", "test/support"]
  defp elixirc_paths(_env), do: ["lib"]

  defp deps do
    [
      {:vortex, "~> 0.1.10"},
      {:rustler, "~> 0.38.0", runtime: false},
      {:rustler_precompiled, "~> 0.10"},
      {:downsampler, "~> 0.2.1"},
      {:telemetry, "~> 1.3"},
      {:ex_doc, "~> 0.40", only: :dev, runtime: false},
      {:stream_data, "~> 1.4", only: :test}
    ]
  end

  defp package do
    # Listed even if it is missing, so that Hex refuses to build a package without it. Only scripts/consumer.sh, which
    # builds the library from source, may leave it out.
    checksums =
      if System.get_env("TEMPO_DB_PACKAGE_WITHOUT_CHECKSUMS") == "1",
        do: [],
        else: ["checksum-Elixir.TempoDB.Native.exs"]

    [
      licenses: ["MIT"],
      links: %{"GitHub" => @source_url},
      files: ~w(lib native/tempo_db_nif/src native/tempo_db_nif/Cargo.toml
           native/tempo_db_nif/Cargo.lock native/tempo_db_nif/.cargo/config.toml
           THIRD_PARTY_NOTICES.txt mix.exs .formatter.exs README.md CHANGELOG.md LICENSE
           docs/architecture.md docs/compatibility.md docs/storage-format.md
           docs/troubleshooting.md) ++ checksums
    ]
  end

  defp docs do
    [
      main: "readme",
      source_ref: "v#{@version}",
      extras: [
        "README.md",
        "docs/architecture.md",
        "docs/compatibility.md",
        "docs/storage-format.md",
        "docs/troubleshooting.md",
        "CHANGELOG.md",
        "LICENSE"
      ]
    ]
  end
end
