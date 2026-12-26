defmodule Dataset.Settings do
  @moduledoc """
  What a dataset is made from, besides the trace.

    * `:containers`, `:rounds` - its size. A round is 10 seconds
    * `:start` - Unix microseconds, midnight in UTC
    * `:vary` - whether values are changed. Without it, they are those of the trace
    * `:replay` - a round of the trace to start from, in place of blocks. For the check
    * the scenarios, which are **invented**: `:restarts` and `:redeploys` in a week for each container,
      `:away` in 14 days for each node, and the shares `:late` of samples, and `:daily`, `:leaking` and
      `:limited` of containers
  """
  @start DateTime.to_unix(~U[2026-11-02 00:00:00Z], :microsecond)

  defstruct containers: 200,
            rounds: 14 * 8_640,
            seed: 20_261_226,
            start: @start,
            vary: true,
            replay: nil,
            restarts: 0,
            redeploys: 0,
            away: 0,
            late: 0,
            daily: 0,
            leaking: 0,
            limited: 0

  def variant("plain"), do: %__MODULE__{}

  def variant("eventful") do
    %__MODULE__{
      restarts: 1,
      redeploys: 1,
      away: 1,
      late: 0.005,
      daily: 0.3,
      leaking: 0.03,
      limited: 0.05
    }
  end

  @doc "A random state of its own for each thing, so that a new scenario does not change the others."
  def random(%{seed: seed}, key) do
    <<a::58, b::58, c::58, _::bits>> = :crypto.hash(:sha256, inspect({seed, key}))
    :rand.seed_s(:exsss, {a, b, c})
  end
end
