Application.put_env(:ash, :default_string_length_count, :codepoints)
ExUnit.start(exclude: [:vector_index])
Application.put_env(:ash_mongodb, :sandbox, true)
Application.put_env(:ash, :validate_domain_config_inclusion?, false)
Logger.configure(level: :warning)

{:ok, _} =
  Mongo.start_link(
    name: TestRepo,
    pool_size: 12,
    queue_target: 1000,
    url: System.get_env("MONGODB_URL", "mongodb://127.0.0.1:27019/ash_test?replicaSet=rs0")
  )

{:ok, _} =
  Mongo.start_link(
    name: SecondaryRepo,
    pool_size: 4,
    queue_target: 1000,
    url: System.get_env("MONGODB_URL", "mongodb://127.0.0.1:27019/ash_test?replicaSet=rs0")
  )

Application.put_env(:ash_mongodb, :repos, %{ArchiveRepo => SecondaryRepo})
{:ok, _} = AshMongoDB.Sandbox.start_link(repos: [TestRepo, SecondaryRepo])
ExUnit.after_suite(fn _ -> :ok = AshMongoDB.Sandbox.drain() end)
Code.require_file("resources.ex", __DIR__)
