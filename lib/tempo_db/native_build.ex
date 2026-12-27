defmodule TempoDB.NativeBuild do
  @moduledoc false
  # Decides, while `TempoDB.Native` is compiled, where its library comes from. `scripts/checksums.exs` reads the names of
  # the archives here too.

  @checksum_file "checksum-Elixir.TempoDB.Native.exs"
  @nif_version "2.16"
  @targets [
    "x86_64-unknown-linux-gnu",
    "aarch64-unknown-linux-gnu",
    "x86_64-unknown-linux-musl",
    "aarch64-unknown-linux-musl"
  ]

  def checksum_file, do: @checksum_file
  def nif_version, do: @nif_version
  def targets, do: @targets

  def archive(version, target),
    do: "libtempo_db_nif-v#{version}-nif-#{@nif_version}-#{target}.so.tar.gz"

  @doc """
  Returns `:precompiled`, `:source`, or `{:none, reason}` for a system without a library, on which no database opens.
  Compiling still works there, as applications for Linux are also compiled on macOS.

  `host` is what `RustlerPrecompiled.target/0` returns, and `linux?` tells whether this is Linux.
  """
  def choose!(root, version, force_source?, host, linux?) do
    checksums = Path.join(root, @checksum_file)
    target = target(host)

    cond do
      force_source? ->
        source!()

      not linux? ->
        {:none, {:unsupported_system, target}}

      File.exists?(checksums) and target in @targets ->
        archive = archive(version, target)

        if not String.contains?(File.read!(checksums), ~s("#{archive}")) do
          Mix.raise("""
          #{checksums} has no checksum for #{archive}. In a checkout of the repository, delete that file, as it is of
          another version. In a package from Hex this is a mistake in the release.

          #{instructions()}
          """)
        end

        :precompiled

      File.exists?(checksums) ->
        {:none, {:unsupported_system, target}}

      # Packages never have the tests, so this is a checkout or a dependency from Git.
      File.dir?(Path.join(root, "test")) ->
        source!()

      true ->
        Mix.raise("""
        This package of TempoDB has no #{@checksum_file}, without which its library cannot be verified. That is a
        mistake in the release.

        #{instructions()}
        """)
    end
  end

  defp target({:ok, "nif-" <> host}), do: host |> String.split("-", parts: 2) |> List.last()
  defp target({:error, _}), do: to_string(:erlang.system_info(:system_architecture))

  defp source! do
    if !System.find_executable("cargo") do
      Mix.raise("""
      The library of TempoDB is built from source here, which needs Rust, and there is no cargo in PATH. Install it from
      https://rustup.rs. The package from Hex needs no Rust on Linux with x86-64 or arm64, unless
      TEMPO_DB_BUILD_FROM_SOURCE is set.
      """)
    end

    :source
  end

  @doc "What to do without a precompiled library."
  def instructions do
    "To build it yourself, install Rust from https://rustup.rs and run:\n\n" <>
      "    TEMPO_DB_BUILD_FROM_SOURCE=1 mix deps.compile tempo_db --force"
  end
end
