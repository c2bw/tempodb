[
  inputs: [
    "{mix,.formatter}.exs",
    "config/*.exs",
    "{lib,test,examples}/**/*.{ex,exs}",
    "bench/*.exs",
    "bench/compare/*.exs",
    "bench/compare/config/*.exs",
    "bench/compare/lib/**/*.ex",
    "bench/docker/*.exs",
    "bench/docker/{lib,test}/**/*.{ex,exs}"
  ],
  # From stream_data, which the dev environment does not have.
  locals_without_parens: [check: 1, check: 2, property: 1, property: 2]
]
