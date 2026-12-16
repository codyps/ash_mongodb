defmodule CombinationTest do
  use ExUnit.Case, async: true
  require Ash.Query
  import Ash.Expr
  alias Ash.Query.Combination, as: C

  setup do
    :ok = AshMongoDB.Sandbox.checkout()
    for i <- 1..4, do: Ash.create!(Author, %{name: "A#{i}", score: i})
    :ok
  end

  defp combined(rest) do
    Author
    |> Ash.Query.combination_of([C.base(filter: expr(score <= 2)) | rest])
    |> Ash.Query.sort(:score)
  end

  test "sets and bags handle repeated rows, intersections and differences" do
    opts = [filter: expr(score >= 2)]

    for {branches, scores} <- [
          {[C.union(opts)], [1, 2, 3, 4]},
          {[C.union_all(opts)], [1, 2, 2, 3, 4]},
          {[C.intersect(opts)], [2]},
          {[C.except(opts)], [1]},
          {[C.union_all(filter: expr(score == 1)), C.intersect(opts)], [2]}
        ] do
      query = combined(branches)
      assert Enum.map(Ash.read!(query), & &1.score) == scores

      assert Ash.read!(query, action: :paged, page: [limit: 1, count: true]).count ==
               length(scores)
    end
  end

  test "branch ordering and limits precede outer filters and calculations" do
    query =
      combined([C.union(sort: [score: :desc], limit: 1)])
      |> Ash.Query.filter(score > 1)
      |> Ash.Query.load(:double)

    assert [%{double: 4}, %{double: 8}] = Ash.read!(query)
  end

  test "inspect a pipeline and run MongoDB explain without changing records" do
    query = Author |> Ash.Query.filter(score == 2) |> Ash.Query.limit(1)

    assert {:ok, [%{"$match" => _}, %{"$limit" => 1}, %{"$project" => _}]} =
             AshMongoDB.pipeline(query)

    assert {:ok, %{"ok" => ok}} = AshMongoDB.explain(query, :execution_stats)
    assert ok == 1
  end
end
