import Config

# Vortex takes its number of threads from the CPUs, and with two of them it has only one. TempoDB then reads
# one file at a time, so tests of parallel reads need a number that does not depend on the machine.
if config_env() == :test, do: config(:vortex, worker_threads: 4)
