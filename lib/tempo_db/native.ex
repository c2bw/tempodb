defmodule TempoDB.Native do
  @moduledoc false
  # The functions of `native/tempo_db_nif`. Without the library each returns the error of `status/0`, and its caller goes on in
  # Elixir. `config :tempo_db, native: false` leaves the library out.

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
          result =
            if Application.get_env(:tempo_db, :native, true),
              do: super(),
              else: {:error, :disabled}

          :persistent_term.put(__MODULE__, result)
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

  @doc """
  Fits and encodes a batch, see `TempoDB.Fit`. Returns `:clock` if a point has no time and `now` is nil, and
  `:fallback` for all that does not fit.
  """
  def fit_batch(_entries, _ids, _schemas, _limits, _now), do: :persistent_term.get(__MODULE__)
end
