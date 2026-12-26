defmodule Dataset.RepeatTest do
  use ExUnit.Case, async: true
  import Dataset.Made
  alias Dataset.Writer

  # A change of this hash means that datasets made before cannot be made again. If that is wanted, raise
  # `generator` in `Dataset.Writer`, and make and measure them anew.
  @sha256 "a711a580058e81f7b9f6c3b25bbbd8af09d7104e05c2b4730852364248ccf189"

  @tag :tmp_dir
  test "the same trace and seed give the same rows as ever", %{tmp_dir: tmp} do
    settings = eventful(containers: 30, rounds: 2_000, late: 0.05)
    assert Writer.write(trace(), settings, Path.join(tmp, "a")).sha256 == @sha256
  end
end
