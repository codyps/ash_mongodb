defmodule MultiBatchSnapshotTest do
  use ExUnit.Case, async: true
  require Ash.Query

  @size 1003
  @opts [strategy: :atomic, return_records?: true, return_errors?: true]

  setup do
    :ok = AshMongoDB.Sandbox.checkout()
    opts = AshMongoDB.Sandbox.options(TestRepo)

    docs =
      for i <- 1..@size, do: %{"_id" => Ash.UUID.generate(), "name" => "user#{i}", "score" => i}

    {:ok, _} = Mongo.insert_many(TestRepo, "authors", docs, opts)
    %{docs: docs, opts: opts}
  end

  test "multi-batch arithmetic retains all fields, changes and previous values" do
    result = Ash.bulk_update!(Author, :bump, %{}, @opts)
    assert %{updated: @size} = AshMongoDB.bulk_summary(result)
    assert MapSet.size(MapSet.new(result.records, & &1.id)) == @size

    for row <- result.records do
      assert row.name == "user#{row.score - 2}"
      assert AshMongoDB.write_result(row).previous_values == %{score: row.score - 2}
    end
  end

  test "cyclic assignments use the original snapshot across chunks", %{docs: docs, opts: opts} do
    links =
      Enum.zip_with(docs, [List.last(docs) | docs], fn a, b ->
        %{"_id" => Ash.UUID.generate(), "from_id" => a["_id"], "to_id" => b["_id"]}
      end)

    :ok =
      Mongo.create_indexes(TestRepo, "follows", [[name: "by_source", key: [from_id: 1]]], opts)

    {:ok, _} = Mongo.insert_many(TestRepo, "follows", links, opts)
    query = Ash.Query.sort(Author, :score)
    changed = Ash.bulk_update!(query, :copy_followed_score, %{}, @opts)
    assert %{updated: @size} = AshMongoDB.bulk_summary(changed)

    for row <- changed.records do
      old = AshMongoDB.write_result(row).previous_values.score
      assert row.score == if(old == 1, do: @size, else: old - 1)
      assert row.name == "user#{old}"
    end

    assert %{status: :success} =
             Ash.bulk_update!(Author, :copy_followed_score, %{},
               strategy: :atomic,
               return_errors?: true
             )

    assert Ash.get!(Author, hd(docs)["_id"]).score == @size - 1
    assert Ash.get!(Author, List.last(docs)["_id"]).score == @size - 2
  end
end
