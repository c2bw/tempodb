defmodule TempoDB.Error do
  @moduledoc """
  Raised while a stream of `TempoDB.stream/2` runs. `reason` is what other functions return in
  `{:error, reason}`.
  """

  defexception [:reason]

  @type t :: %__MODULE__{reason: TempoDB.reason()}

  @impl true
  def message(%{reason: {code, context}}), do: "TempoDB: #{code}: #{inspect(context)}"
  def message(%{reason: reason}), do: "TempoDB: #{inspect(reason)}"
end
