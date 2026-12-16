Code.require_file("../test/test_helper.exs", __DIR__)

defmodule ShardsTest do
  use ExUnit.Case

  test "transactional bulk changes across two shards" do
    :ok = AshMongoDB.Sandbox.checkout()
    db = AshMongoDB.Sandbox.options(TestRepo)[:database]
    ns = db <> ".fast"

    assert {:ok, _} =
             Mongo.command(TestRepo, [enableSharding: db, primaryShard: "first"],
               database: "admin"
             )

    alias AshMongoDB.Sharding
    assert :unsharded = Sharding.status(FastItem)
    assert {:ok, _} = Sharding.apply_key(FastItem)
    assert :current = Sharding.status(FastItem)
    assert {:ok, :unchanged} = Sharding.apply_key(FastItem)

    for cmd <- [
          [split: ns, middle: %{_id: 0}],
          [moveChunk: ns, find: %{_id: 1}, to: "second"]
        ] do
      assert {:ok, _} = Mongo.command(TestRepo, cmd, database: "admin")
    end

    Ash.bulk_create!([%{id: -1, value: 1}, %{id: 1, value: 2}], FastItem, :create)
    result = Ash.bulk_update!(FastItem, :bump, %{}, strategy: :atomic, return_records?: true)
    assert Enum.sort(Enum.map(result.records, & &1.value)) == [2, 3]
    assert Ash.count!(FastItem) == 2
    assert {:ok, _} = Sharding.assign_zone(FastItem, "second", "positive")
    assert {:ok, _} = Sharding.zone_range(FastItem, [0], [100], "positive")
    assert {:ok, _} = Sharding.zone_range(FastItem, [0], [100], nil)
  end
end
