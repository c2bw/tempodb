defmodule TempoDB.Native do
  @moduledoc false
  # The functions of `native/tempo_db_nif`. Without the library each returns the error of `status/0`, and no database opens.

  use Rustler, otp_app: :tempo_db, crate: "tempo_db_nif"

  # After Rustler, whose function loads the library.
  @before_compile __MODULE__.Load

  # A module whose `@on_load` fails does not exist, and a release that loads all modules first would not start. So
  # this keeps the reason and goes on.
  defmodule Load do
    @moduledoc false
    defmacro __before_compile__(_env) do
      quote do
        defoverridable rustler_init: 0

        def rustler_init do
          :persistent_term.put(__MODULE__, super())
          :ok
        end
      end
    end
  end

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
  def buffer_span(_buffer, _id, _from, _to), do: :persistent_term.get(__MODULE__)
  def buffer_span_short(_buffer, _id, _from, _to), do: :persistent_term.get(__MODULE__)

  def buffer_sums(_buffers, _ranges, _question, _tags, _fields, _wanted, _stats),
    do: :persistent_term.get(__MODULE__)

  def buffer_pack(_buffer, _rows, _place, _shape, _limits, _set_limits),
    do: :persistent_term.get(__MODULE__)

  def buffer_size(_buffer), do: :persistent_term.get(__MODULE__)
  def buffer_memory(_buffer), do: :persistent_term.get(__MODULE__)
end
