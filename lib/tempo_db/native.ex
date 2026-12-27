defmodule TempoDB.Native do
  @moduledoc false
  # The functions of `native/tempo_db_nif`. Without the library each returns the error of `status/0`, and no database opens.

  alias TempoDB.NativeBuild

  # A module whose `@on_load` fails does not exist, and a release that loads all modules first would not start. So
  # this keeps the reason and goes on.
  defmodule Load do
    @moduledoc false
    defmacro __before_compile__(env) do
      load =
        Enum.find(
          [:load_rustler_precompiled, :rustler_init],
          &Module.defines?(env.module, {&1, 0})
        )

      quote do
        defoverridable [{unquote(load), 0}]

        def unquote(load)() do
          :persistent_term.put(__MODULE__, super())
          :ok
        end
      end
    end
  end

  version = Mix.Project.config()[:version]
  root = Path.expand("../..", __DIR__)

  # Also while the file is missing, so that adding it compiles this module again.
  @external_resource Path.join(root, NativeBuild.checksum_file())

  force_source? =
    System.get_env("TEMPO_DB_BUILD_FROM_SOURCE") in ["1", "true"] or
      System.get_env("RUSTLER_PRECOMPILED_FORCE_BUILD_ALL") in ["1", "true"] or
      Application.compile_env(:rustler_precompiled, :force_build_all, false) == true or
      Application.compile_env(:rustler_precompiled, [:force_build, :tempo_db], false) == true

  linux? = :os.type() == {:unix, :linux}
  host = RustlerPrecompiled.target()

  case NativeBuild.choose!(root, version, force_source?, host, linux?) do
    {:none, reason} ->
      IO.warn(
        "TempoDB has no precompiled library for this system, so no database opens on it. " <>
          NativeBuild.instructions(),
        []
      )

      @on_load :rustler_init
      @no_library {:error, reason}
      def rustler_init, do: @no_library

    build ->
      use RustlerPrecompiled,
        otp_app: :tempo_db,
        crate: "tempo_db_nif",
        base_url: "https://github.com/c2bw/tempodb/releases/download/v#{version}",
        version: version,
        nif_versions: [NativeBuild.nif_version()],
        targets: NativeBuild.targets(),
        force_build: build == :source
  end

  # After Rustler, whose function loads the library.
  @before_compile __MODULE__.Load

  @doc "`:ok`, or an error with the reason why there is no library."
  def status do
    # Loads this module, if nothing has.
    Code.ensure_loaded!(__MODULE__)
    :persistent_term.get(__MODULE__)
  end

  @doc "Tells whether the library is there."
  def available do
    with {:error, reason} <- status(),
         do: {:error, {:native_unavailable, %{library: :tempo_db, reason: reason}}}
  end

  @doc """
  Fits and encodes a batch, see `TempoDB.Fit`. Returns `:clock` if a point has no time and `now` is nil, and
  `:fallback` for all that does not fit.
  """
  def fit_batch(_entries, _ids, _schemas, _limits, _now), do: :persistent_term.get(__MODULE__)

  # The functions of `TempoDB.Buffer`. Those with `short` stay on a normal scheduler, and return `:busy` where
  # they would have to wait.
  def buffer_new, do: :persistent_term.get(__MODULE__)
  def buffer_delete(_buffer), do: :persistent_term.get(__MODULE__)
  def buffer_insert(_buffer, _payload, _counts, _shapes), do: :persistent_term.get(__MODULE__)

  def buffer_insert_short(_buffer, _payload, _counts, _shapes),
    do: :persistent_term.get(__MODULE__)

  def buffer_read(_buffer, _query, _wanted, _place), do: :persistent_term.get(__MODULE__)
  def buffer_read_short(_buffer, _query, _wanted, _place), do: :persistent_term.get(__MODULE__)

  def buffer_columns(_buffer, _query, _columns, _wanted, _place),
    do: :persistent_term.get(__MODULE__)

  def buffer_sizes(_buffer, _query, _columns, _wanted, _place),
    do: :persistent_term.get(__MODULE__)

  def buffer_prepend(_buffer, _query, _columns, _wanted, _place, _lists),
    do: :persistent_term.get(__MODULE__)

  def buffer_fill(_buffer, _id, _kinds, _columns), do: :persistent_term.get(__MODULE__)

  def buffer_table(_buffer, _query, _columns, _wanted, _place),
    do: :persistent_term.get(__MODULE__)

  def buffer_packed(_buffer, _query, _columns, _wanted, _place),
    do: :persistent_term.get(__MODULE__)

  def buffer_span(_buffer, _id, _from, _to), do: :persistent_term.get(__MODULE__)
  def buffer_span_short(_buffer, _id, _from, _to), do: :persistent_term.get(__MODULE__)

  def buffer_sums(_buffers, _ranges, _question, _tags, _fields, _wanted, _stats),
    do: :persistent_term.get(__MODULE__)

  def buffer_increases(_buffer, _range, _question, _tags, _fields, _wanted, _stats, _before),
    do: :persistent_term.get(__MODULE__)

  def buffer_pack(_buffer, _rows, _place, _shape, _limits, _set_limits),
    do: :persistent_term.get(__MODULE__)

  def buffer_size(_buffer), do: :persistent_term.get(__MODULE__)
  def buffer_memory(_buffer), do: :persistent_term.get(__MODULE__)
end
