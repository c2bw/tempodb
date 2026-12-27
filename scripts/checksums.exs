# Writes the checksums of the archives in a directory, which the package for Hex needs. All of a release must be there.
#
#     elixir scripts/checksums.exs DIR
#
# In a checkout, remove the file afterwards: while it is there, TempoDB does not build its library from source.
Code.require_file("../lib/tempo_db/native_build.ex", __DIR__)
alias TempoDB.NativeBuild

[dir] = System.argv()
root = Path.expand("..", __DIR__)
[_, version] = Regex.run(~r/@version "([^"]+)"/, File.read!(Path.join(root, "mix.exs")))
wanted = NativeBuild.targets() |> Enum.map(&NativeBuild.archive(version, &1)) |> Enum.sort()
found = dir |> Path.join("*.tar.gz") |> Path.wildcard() |> Enum.map(&Path.basename/1) |> Enum.sort()

if found != wanted do
  IO.puts(:stderr, "Wanted #{inspect(wanted, pretty: true)}\nbut found #{inspect(found, pretty: true)}")
  System.halt(1)
end

lines =
  for name <- wanted do
    sum = :crypto.hash(:sha256, File.read!(Path.join(dir, name))) |> Base.encode16(case: :lower)
    ~s(  "#{name}" => "sha256:#{sum}",\n)
  end

File.write!(Path.join(root, NativeBuild.checksum_file()), ["%{\n", lines, "}\n"])
IO.puts("Wrote #{NativeBuild.checksum_file()} for #{version}")
