defmodule ConstraintsTest do
  use ExUnit.Case, async: true
  alias AshMongoDB.{Sandbox, Migrations}
  @moduletag :tmp_dir
  test "named checks protect driver writes and map failures to Ash fields", %{tmp_dir: path} do
    :ok = Sandbox.checkout()
    {:created, _} = Migrations.generate(IntervalItem, path: path)
    {:applied, 1} = Migrations.run(IntervalItem, :up, path: path)
    assert %{drift: []} = Migrations.run(IntervalItem, :status, path: path)
    item = Ash.create!(IntervalItem, %{low: 1, high: 2})

    assert {:error, %Mongo.WriteError{}} =
             Mongo.insert_one(
               TestRepo,
               "intervals",
               %{"_id" => Ash.UUID.generate(), "low" => -1, "upper" => 2},
               Sandbox.options(TestRepo)
             )

    assert {:error, error} = Ash.create(IntervalItem, %{low: 5, high: 2})
    assert Exception.message(error) =~ "must cover low"
    assert {:error, _} = Ash.update(item, %{low: -1})
    assert {:rolled_back, 1} = Migrations.run(IntervalItem, :down, path: path)
    Ash.update!(item, %{low: -1})
  end
end
