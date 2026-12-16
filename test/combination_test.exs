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

      assert Ash.count!(query) == length(scores)
      assert Ash.sum!(query, :score) == Enum.sum(scores)

      assert Ash.aggregate!(query, [{:rows, :count}, {:total, :sum, field: :score}]) ==
               %{rows: length(scores), total: Enum.sum(scores)}

      assert AshMongoDB.count!(query) == length(scores)

      assert AshMongoDB.aggregate!(query, [{:total, :sum, field: :score}, {:rows, :count}]) ==
               %{total: Enum.sum(scores), rows: length(scores)}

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

  test "standalone aggregate branches honor outer filtering, offset and limit" do
    q =
      combined([C.union_all(filter: expr(score >= 2))])
      |> Ash.Query.filter(score >= 2)
      |> Ash.Query.offset(1)
      |> Ash.Query.limit(2)

    assert {:ok, 2} = Ash.count(q)
    assert 5 == Ash.sum!(q, :score)
    assert {:ok, 2} = AshMongoDB.count(q)
    assert {:ok, %{total: 5}} = AshMongoDB.aggregate(q, {:total, :sum, field: :score})
    assert 5 == q |> AshMongoDB.for_aggregate() |> Ash.sum!(:score)
    assert AshMongoDB.count!(Author) == 4
    assert 0 == AshMongoDB.count!(combined([C.intersect(filter: expr(score > 3))]))
  end

  test "read preparations can build branches before aggregate dispatch" do
    q = Ash.Query.for_read(Author, :combined_scores)
    assert Ash.count!(q) == 3
    assert Ash.sum!(q, :score) == 4
    assert Ash.count!(Author) == 4
  end

  test "the adapter helper refreshes branches changed after preparation" do
    q = combined([C.union_all(filter: expr(score >= 2))]) |> Ash.Query.for_read(:read)
    assert Ash.count!(q) == 5
    assert q |> Ash.Query.unset(:combination_of) |> AshMongoDB.count!() == 4

    assert q
           |> Ash.Query.combination_of([C.except(filter: expr(score > 1))])
           |> AshMongoDB.count!() == 1
  end

  test "context tenant counts are isolated and preserve duplicates" do
    for tenant <- ["one", "two"], do: Ash.create!(TenantItem, %{name: "item"}, tenant: tenant)
    q = TenantItem |> Ash.Query.combination_of([C.base([]), C.union_all([])])
    assert 2 == Ash.count!(q, tenant: "one")
    assert 0 == Ash.count!(q, tenant: "missing")
  end

  test "inspect a pipeline and run MongoDB explain without changing records" do
    query = Author |> Ash.Query.filter(score == 2) |> Ash.Query.limit(1)

    assert {:ok, [%{"$match" => _}, %{"$limit" => 1}, %{"$project" => _}]} =
             AshMongoDB.pipeline(query)

    assert {:ok, %{"ok" => ok}} = AshMongoDB.explain(query, :execution_stats)
    assert ok == 1
  end

  test "attribute tenants scope each branch before limits" do
    for {tenant, name} <- [{"b", "A"}, {"a", "B"}, {"a", "C"}],
        do: Ash.create!(ScopedItem, %{name: name}, tenant: tenant)

    q =
      ScopedItem
      |> Ash.Query.combination_of([
        C.base(sort: [name: :asc], limit: 1),
        C.union_all(sort: [name: :asc], limit: 1)
      ])

    assert [%{name: "B"}, %{name: "B"}] = Ash.read!(q, tenant: "a")
    assert Ash.count!(q, tenant: "a") == 2
    assert Ash.count!(q, tenant: "missing") == 0
  end

  test "transactional combinations retain bags and lock distinct targets" do
    assert {:ok, :done} =
             Ash.transaction(Author, fn ->
               q = combined([C.union_all(filter: expr(score >= 2))])
               assert Ash.count!(q) == 5

               assert Enum.map(Ash.read!(Ash.Query.lock(q, :for_update)), & &1.score) == [
                        1,
                        2,
                        2,
                        3,
                        4
                      ]

               assert [%{score: 3}] =
                        combined([
                          C.union(filter: expr(score == 3)),
                          C.except(filter: expr(score == 1)),
                          C.intersect(filter: expr(score > 2))
                        ])
                        |> Ash.read!()

               :done
             end)
  end

  test "combined mutations write each matching document once" do
    q = combined([C.union_all(filter: expr(score == 2))])
    opts = [strategy: :atomic, return_records?: true, return_errors?: true]
    result = Ash.bulk_update!(q, :bump, %{}, opts)
    assert Enum.sort(Enum.map(result.records, & &1.score)) == [3, 4]
    result = Ash.bulk_destroy!(combined([C.union(filter: expr(score == 4))]), :destroy, %{}, opts)
    assert length(result.records) == 2
    assert Ash.count!(Author) == 2
  end

  test "branch calculations participate in sets, outer filters and results" do
    a = %{rank: calc(score + 10, type: :integer)}
    b = %{rank: calc(score + 20, type: :integer)}

    q =
      Author
      |> Ash.Query.combination_of([
        C.base(filter: expr(score == 1), calculations: a),
        C.union(filter: expr(score == 1), calculations: b),
        C.union(filter: expr(score == 1), calculations: b)
      ])

    assert Enum.sort(Enum.map(Ash.read!(q), & &1.calculations.rank)) == [11, 21]
    filtered = Ash.Query.filter(q, ^combinations(:rank) > 15)
    assert [%{calculations: %{rank: 21}}] = Ash.read!(filtered)

    assert {:ok, [%{calculations: %{rank: 21}}]} =
             Ash.transaction(Author, fn -> Ash.read!(filtered) end)

    assert 2 == Ash.count!(q)
  end

  test "branches can project over a stored attribute without changing it" do
    q =
      Author
      |> Ash.Query.combination_of([
        C.base(
          filter: expr(score == 1),
          calculations: %{score: calc(score + 10, type: :integer)}
        ),
        C.union(
          filter: expr(score == 2),
          calculations: %{score: calc(score + 20, type: :integer)}
        )
      ])
      |> Ash.Query.sort(:score)

    assert [%{score: 11}, %{score: 22}] = Ash.read!(q)
    assert 10 == Ash.sum!(Author, :score)
  end
end
