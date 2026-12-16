Code.require_file("../test/test_helper.exs", __DIR__)

defmodule ShardsTest do
  use ExUnit.Case

  test "transactional bulk changes across two shards" do
    :ok = AshMongoDB.Sandbox.checkout()
    db = AshMongoDB.Sandbox.options(TestRepo)[:database]
    ns = db <> ".fast"

    for cmd <- [
          [enableSharding: db, primaryShard: "first"],
          [shardCollection: ns, key: %{_id: 1}],
          [split: ns, middle: %{_id: 0}],
          [moveChunk: ns, find: %{_id: 1}, to: "second"]
        ] do
      assert {:ok, _} = Mongo.command(TestRepo, cmd, database: "admin")
    end

    Ash.bulk_create!([%{id: -1, value: 1}, %{id: 1, value: 2}], FastItem, :create)
    result = Ash.bulk_update!(FastItem, :bump, %{}, strategy: :atomic, return_records?: true)
    assert Enum.sort(Enum.map(result.records, & &1.value)) == [2, 3]
    assert Ash.count!(FastItem) == 2
  end
end
