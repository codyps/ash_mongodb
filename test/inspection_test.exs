defmodule InspectionTest do
  use ExUnit.Case, async: true
  require Ash.Query

  test "standalone summaries use the same shared or independent stages as execution" do
    q = Author |> Ash.Query.filter(score > 1) |> Ash.Query.sort(:name)

    assert {:ok, [%{"$match" => _}, %{"$group" => %{"value" => %{"$sum" => 1}}}]} =
             AshMongoDB.aggregate_pipeline(q, {:rows, :count})

    assert {:ok, stages} =
             AshMongoDB.aggregate_pipeline(q, [
               {:lo, :min, field: :score},
               {:hi, :max, field: :score}
             ])

    assert %{"$group" => %{"a0" => %{"$min" => _}, "a1" => %{"$max" => _}}} = List.last(stages)

    assert {:ok, stages} =
             AshMongoDB.aggregate_pipeline(q, [{:rows, :count}, {:lo, :min, field: :score}])

    assert %{"$facet" => _} = List.last(stages)
  end

  test "read-only inspection of filtered atomic writes, joined updates and deletes" do
    q = Author |> Ash.Query.filter(score >= 2) |> Ash.Query.limit(3)
    cs = Ash.Changeset.fully_atomic_changeset(Author, :bump, %{})

    assert {:ok,
            %{
              operation: :update,
              snapshot?: false,
              selection: selection,
              assignments: [%{"$set" => %{"score" => %{"$add" => _}}}]
            }} = AshMongoDB.write_plan(q, cs)

    assert [%{"$match" => _}, %{"$limit" => 3}] = selection

    assert {:ok, %{operation: :destroy, selection: ^selection, assignments: []}} =
             AshMongoDB.write_plan(q, :destroy)

    joined = Ash.Changeset.fully_atomic_changeset(Author, :rescore, %{})
    assert {:ok, %{snapshot?: true, assignments: stages}} = AshMongoDB.write_plan(q, joined)
    assert Enum.any?(stages, &Map.has_key?(&1, "$lookup"))
    assert {:error, _} = AshMongoDB.write_plan(Ash.Query.new(Post), cs)
  end
end
