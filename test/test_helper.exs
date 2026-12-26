# Machines with two CPUs, as in CI, need far longer than others.
# On a busy computer 100 ms are not enough. A message that comes ends the wait.
ExUnit.start(timeout: 180_000, assert_receive_timeout: 5_000)
