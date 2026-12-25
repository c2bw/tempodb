import Config

# SQLite then uses malloc. With the allocator of Erlang, which is the default of exqlite, four
# readers at once took twice as long, because they waited for each other.
config :exqlite, disable_erlang_allocator: true
