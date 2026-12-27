defmodule TempoDB.NativeBuildTest do
  use ExUnit.Case, async: true

  alias TempoDB.NativeBuild

  @moduletag :tmp_dir
  @linux {:ok, "nif-2.17-x86_64-unknown-linux-musl"}

  defp checksums(dir, targets) do
    all = Map.new(targets, &{NativeBuild.archive("1.2.3", &1), "sha256:00"})
    File.write!(Path.join(dir, NativeBuild.checksum_file()), inspect(all, limit: :infinity))
  end

  test "a package takes the library of its system", %{tmp_dir: dir} do
    checksums(dir, NativeBuild.targets())
    assert NativeBuild.choose!(dir, "1.2.3", false, @linux, true) == :precompiled
    # Unless it should be built.
    assert NativeBuild.choose!(dir, "1.2.3", true, @linux, true) == :source

    # The file is of another version, or has lost one.
    assert_raise Mix.Error, ~r/no checksum for libtempo_db_nif-v1.2.4-nif-2.16-x86_64/, fn ->
      NativeBuild.choose!(dir, "1.2.4", false, @linux, true)
    end
  end

  test "without a library for the system it still compiles", %{tmp_dir: dir} do
    checksums(dir, NativeBuild.targets())
    mac = {:ok, "nif-2.17-aarch64-apple-darwin"}
    none = {:none, {:unsupported_system, "aarch64-apple-darwin"}}
    assert NativeBuild.choose!(dir, "1.2.3", false, mac, false) == none
    riscv = {:ok, "nif-2.17-riscv64gc-unknown-linux-gnu"}

    assert {:none, {:unsupported_system, "riscv64gc" <> _}} =
             NativeBuild.choose!(dir, "1.2.3", false, riscv, true)

    # Such as a system that RustlerPrecompiled does not know.
    assert {:none, _} = NativeBuild.choose!(dir, "1.2.3", false, {:error, "unknown"}, true)
  end

  test "a checkout builds it, and a package without checksums is a mistake", %{tmp_dir: dir} do
    assert_raise Mix.Error, ~r/mistake in the release/, fn ->
      NativeBuild.choose!(dir, "1.2.3", false, @linux, true)
    end

    File.mkdir!(Path.join(dir, "test"))
    assert NativeBuild.choose!(dir, "1.2.3", false, @linux, true) == :source
  end
end
