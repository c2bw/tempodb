defmodule TempoDB.Storage.Layout do
  @moduledoc false
  # Paths, and what may be in the directory of a database.
  #
  # Every path is computed from numbers and generated names. None is ever taken from a file.

  alias TempoDB.{Pack, Segment}
  alias TempoDB.Storage.Disk

  @version 3
  @directories ~w(manifests wal segments rollups packs tmp recovery)
  @filesystems ~w(ext2 ext3 ext4 xfs btrfs f2fs zfs overlay tmpfs)

  def version, do: @version
  def directories, do: @directories

  def lock(root), do: Path.join(root, "LOCK")
  def version_file(root), do: Path.join(root, "VERSION")
  def backup_file(root), do: Path.join(root, "BACKUP")
  def current(root), do: Path.join(root, "CURRENT")

  def manifest(root, generation),
    do: Path.join([root, "manifests", pad(generation, 12) <> ".manifest"])

  def wal(root, first_seq), do: Path.join([root, "wal", pad(first_seq, 20) <> ".log"])
  def job(root, id), do: Path.join([root, "tmp", "job-" <> id])

  @doc "The directory of the measurement or rollup that a segment belongs to."
  def group_dir(root, %{rollup_id: 0} = segment),
    do: Path.join([root, "segments", "m" <> pad(segment.measurement_id, 6)])

  def group_dir(root, segment),
    do: Path.join([root, "rollups", "r" <> pad(segment.rollup_id, 6)])

  def day_dir(root, segment), do: Path.join(group_dir(root, segment), date(segment.day))

  @doc "The file that a table is in."
  def segment(root, %{pack: id} = segment) when id != nil,
    do: pack(root, %{id: id, day: segment.day})

  def segment(root, segment), do: Path.join(day_dir(root, segment), segment.id <> ".vortex")

  def pack_dir(root, pack), do: Path.join([root, "packs", date(pack.day)])
  def pack(root, pack), do: Path.join(pack_dir(root, pack), pack.id <> ".pack")

  @doc "The path of a segment or a pack, and the directory of its day."
  def file(root, %Pack{} = pack), do: pack(root, pack)
  def file(root, %Segment{} = segment), do: segment(root, segment)

  def file_dir(root, file), do: root |> file(file) |> Path.dirname()

  defp date(day), do: ~D[1970-01-01] |> Date.add(day) |> Date.to_iso8601()
  defp pad(number, digits), do: number |> Integer.to_string() |> String.pad_leading(digits, "0")

  def new_id, do: 16 |> :crypto.strong_rand_bytes() |> Base.encode16(case: :lower)

  @doc "The number in a file name such as `000000000007.manifest`, or nil."
  def number(name, extension) do
    with [digits] <- Regex.run(~r/\A\d+(?=\.#{extension}\z)/, name), do: String.to_integer(digits)
  end

  @doc "Resolves symbolic links, also where the end of the path does not exist yet."
  def real_path(path), do: resolve(path |> Path.expand() |> Path.split(), "/", 40)

  defp resolve(_, _, 0), do: {:error, {:io, %{operation: :open, reason: :eloop}}}
  defp resolve([], done, _), do: {:ok, done}

  defp resolve([part | rest], done, links) do
    path = Path.join(done, part)

    case File.read_link(path) do
      {:ok, target} -> resolve(Path.split(Path.expand(target, done)) ++ rest, "/", links - 1)
      {:error, _} -> resolve(rest, path, links)
    end
  end

  @doc """
  Names the file system of an existing directory, or refuses one without the guarantees that
  docs/architecture.md lists.
  """
  def filesystem(root) do
    with {:unix, :linux} <- :os.type(),
         {:ok, table} <- File.read("/proc/self/mountinfo") do
      type = mounted(table, root)

      if type in @filesystems,
        do: {:ok, type},
        else: {:error, {:unsupported_filesystem, %{filesystem: type, supported: @filesystems}}}
    else
      _ -> {:error, {:unsupported_platform, %{os: :os.type(), supported: [{:unix, :linux}]}}}
    end
  end

  @doc false
  def mounted(table, root) do
    parts = Path.split(root)

    table
    |> String.split("\n", trim: true)
    |> Enum.flat_map(fn line ->
      with [left, right] <- String.split(line, " - ", parts: 2),
           mount = left |> String.split(" ") |> Enum.at(4) |> unescape() |> Path.split(),
           true <- List.starts_with?(parts, mount),
           do: [{length(mount), right |> String.split(" ") |> hd()}],
           else: (_ -> [])
    end)
    # Of two mounts at one place, the later hides the earlier.
    |> Enum.reduce({0, nil}, fn {depth, _} = mount, {best, _} = acc ->
      if depth >= best, do: mount, else: acc
    end)
    |> elem(1)
  end

  defp unescape(mount),
    do: Regex.replace(~r/\\([0-7]{3})/, mount, fn _, code -> <<String.to_integer(code, 8)>> end)

  @doc "Creates the directory with its missing parents."
  def create_root(disk, root) do
    if File.dir?(root) do
      :ok
    else
      with :ok <- create_root(disk, Path.dirname(root)), do: Disk.mkdir(disk, root)
    end
  end

  @doc """
  Tells what a directory holds, without changing it: `:database`, or `:empty` for one that can
  become a database. That includes one whose creation was interrupted, which never took a write.
  """
  def classify(root) do
    with {:ok, names} <- list(root) do
      cond do
        "BACKUP" in names -> {:error, {:is_backup, %{path: root}}}
        "VERSION" in names -> check_version(root)
        names -- ["LOCK" | created_names()] != [] -> foreign(names)
        true -> unfinished(root, names)
      end
    end
  end

  defp created_names, do: ["CURRENT" | @directories]

  # Creation writes VERSION last. Without it there may be the first manifest and an empty log.
  defp unfinished(root, names) do
    contents =
      for dir <- @directories, dir in names, do: {dir, list(Path.join(root, dir))}

    header = TempoDB.Storage.WAL.header_size()

    harmless? =
      Enum.all?(contents, fn
        {"manifests", {:ok, files}} ->
          files -- [Path.basename(manifest(root, 1))] == []

        {"wal", {:ok, []}} ->
          true

        {"wal", {:ok, [file]}} ->
          file == Path.basename(wal(root, 1)) and size(wal(root, 1)) <= header

        {"tmp", {:ok, files}} ->
          files -- ["manifest", "wal", "current", "version"] == []

        {_, {:ok, files}} ->
          files == []

        _ ->
          false
      end)

    if harmless?, do: {:ok, :empty}, else: {:error, {:corrupt_root, %{missing: "VERSION"}}}
  end

  defp foreign(names) do
    sample = names |> Enum.sort() |> Enum.take(5)
    {:error, {:not_a_database, %{reason: "the directory holds other files", found: sample}}}
  end

  defp size(path) do
    case File.lstat(path) do
      {:ok, %{type: :regular, size: size}} -> size
      _ -> :infinity
    end
  end

  defp check_version(root) do
    with {:ok, _} <- read_version(root), do: {:ok, :database}
  end

  defp read_version(root) do
    with {:ok, text} <- Disk.read(version_file(root), 64) do
      case Regex.run(~r/\Atempodb-storage (\d{1,9})\n\z/, text) do
        [_, digits] ->
          case String.to_integer(digits) do
            @version ->
              {:ok, @version}

            found ->
              {:error, {:unsupported_version, %{found: found, supported: [@version]}}}
          end

        nil ->
          {:error, {:corrupt_root, %{file: "VERSION", reason: :malformed}}}
      end
    end
  end

  @doc "What an existing database or backup is."
  def identify(root) do
    with {:ok, names} <- list(root),
         :ok <- if("VERSION" in names, do: :ok, else: foreign(names)),
         {:ok, version} <- read_version(root),
         {:ok, backup?} <- backup?(root, "BACKUP" in names),
         do: {:ok, %{version: version, backup?: backup?}}
  end

  defp backup?(_, false), do: {:ok, false}

  defp backup?(root, true) do
    with {:ok, text} <- Disk.read(backup_file(root), 64) do
      if text == backup_text(),
        do: {:ok, true},
        else: {:error, {:corrupt_root, %{file: "BACKUP", reason: :malformed}}}
    end
  end

  def version_text, do: "tempodb-storage #{@version}\n"
  def backup_text, do: "tempodb-backup 1\n"

  def list(path) do
    with :ok <- Disk.directory(path) do
      case File.ls(path) do
        {:ok, names} -> {:ok, names}
        {:error, reason} -> {:error, {:io, %{operation: :list, path: path, reason: reason}}}
      end
    end
  end
end
