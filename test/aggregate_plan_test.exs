defmodule AggregatePlanTest do
  use ExUnit.Case, async: true
  require Ash.Query
  import Ash.Expr
  alias AshMongoDB.Pipeline

  setup do
    :ok = AshMongoDB.Sandbox.checkout()

    for {name, score} <- [{"A", 1}, {"B", 1}, {"C", 4}, {"D", nil}] do
      Ash.create!(Author, %{name: name, score: score})
    end

    :ok
  end

  defp aggregate(name, kind, opts \\ []), do: Ash.Query.Aggregate.new!(Author, name, kind, opts)

  test "plain counts keep filters, distinct keys, offset and limit without retaining documents" do
    query =
      Author
      |> Ash.Query.filter(name != "D")
      |> Ash.Query.distinct(:score)
      |> Ash.Query.distinct_sort(name: :desc)
      |> Ash.Query.sort(:name)
      |> Ash.Query.offset(1)
      |> Ash.Query.limit(2)

    {:ok, dl} = Ash.Query.data_layer_query(query)

    assert {[%{"$match" => _}, %{"$group" => group}, %{"$skip" => 1}, %{"$limit" => 2}], []} =
             Pipeline.aggregate_input(dl, [aggregate(:rows, :count)])

    assert Map.keys(group) == ["_id"]
    assert Ash.count!(query) == 1
    assert Ash.exists?(query)
    refute Ash.exists?(Ash.Query.offset(query, 2))
    assert Ash.count!(Ash.Query.limit(query, 0)) == 0
    assert [%{name: "C"}] = Ash.read!(query)
  end

  test "filtered counts and first must retain the selected representative" do
    query =
      Author
      |> Ash.Query.distinct(:score)
      |> Ash.Query.distinct_sort(name: :desc)
      |> Ash.Query.sort(:name)
      |> Ash.Query.limit(1)

    assert %{n: 1} = Ash.aggregate!(query, {:n, :count, query: [filter: expr(name == "B")]})
    assert %{n: 0} = Ash.aggregate!(query, {:n, :count, query: [filter: expr(name == "A")]})
    assert %{first: "B"} = Ash.aggregate!(query, {:first, :first, field: :name})
    assert Ash.count!(Ash.Query.sort(Author, :score), field: :score) == 3
  end

  test "compatible standalone metrics share a group and preserve empty defaults" do
    metrics = for kind <- [:min, :max, :avg, :sum], do: {kind, kind, field: :score}

    indexed =
      for {name, kind, opts} <- metrics, do: {aggregate(name, kind, opts), Atom.to_string(name)}

    assert {:group, [%{"$match" => _}, %{"$group" => group}]} = Pipeline.groups(Author, indexed)
    assert map_size(group) == 5
    assert Ash.aggregate!(Author, metrics) == %{min: 1, max: 4, avg: 2.0, sum: 6}

    for q <- [Ash.Query.filter(Author, name == "Z"), Ash.Query.filter(Author, is_nil(score))] do
      assert Ash.aggregate!(q, metrics) ==
               Map.new(metrics, fn {name, _, _} = metric ->
                 {name, Map.fetch!(Ash.aggregate!(q, metric), name)}
               end)
    end
  end

  test "different filters, null handling and list transformations remain independent" do
    metrics = [
      {:rows, :count},
      {:scored, :count, field: :score},
      {:high, :sum, field: :score, query: [filter: expr(score > 1)]},
      {:scores, :list, field: :score, uniq?: true, query: [sort: [score: :desc]]}
    ]

    assert {:facet, [%{"$facet" => _}]} =
             Pipeline.groups(Author, [
               {aggregate(:rows, :count), "a"},
               {aggregate(:scored, :count, field: :score), "b"}
             ])

    assert Ash.aggregate!(Author, metrics) == %{rows: 4, scored: 3, high: 4, scores: [4, 1]}
  end
end
