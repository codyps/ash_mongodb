defmodule VectorIndexTest do
  use ExUnit.Case, async: false
  alias AshMongoDB.{Native, Sandbox, SearchIndex}
  require Ash.Query

  test "review search migrations offline and reject unexpected definitions" do
    source = %{"mappings" => %{"dynamic" => true}}
    dest = %{"mappings" => %{"dynamic" => false}}
    entry = %{"latestDefinition" => source}
    assert :create = SearchIndex.plan(nil, :search, nil, source)
    assert :drop = SearchIndex.plan(entry, :search, source, nil)
    assert :update = SearchIndex.plan(entry, :search, source, dest)
    assert :unchanged = SearchIndex.plan(entry, :search, nil, source)
    assert {:error, :index_drift} = SearchIndex.plan(entry, :search, dest, nil)
    assert {:error, :incompatible_index} = SearchIndex.plan(entry, :vectorSearch, source, nil)
    assert {:error, :incompatible_index} = SearchIndex.plan(%{}, :search, nil, nil)
  end

  test "search deployment commands cannot run in a transaction" do
    :ok = Sandbox.checkout()

    Mongo.transaction(TestRepo, fn ->
      assert_raise ArgumentError, fn -> SearchIndex.create(Place, "titles", :search, %{}) end
      assert_raise ArgumentError, fn -> SearchIndex.update(Place, "titles", %{}) end
      assert_raise ArgumentError, fn -> SearchIndex.drop(Place, "titles") end

      assert_raise ArgumentError, fn ->
        SearchIndex.migrate(Place, "titles", :search, nil, %{})
      end

      :ok
    end)
    |> then(&assert(&1 == :ok or &1 == {:ok, :ok}))
  end

  @tag :vector_index
  @tag timeout: 120_000
  test "nearest neighbors from a live vector index with an Ash filter" do
    :ok = Sandbox.checkout()

    for {embedding, amount} <- [{[1.0, 0.0], 1}, {[0.8, 0.2], 2}, {[0.0, 1.0], 3}] do
      Ash.create!(Measurement, %{embedding: embedding, amount: amount})
    end

    index = %{
      name: "emb",
      type: "vectorSearch",
      definition: %{
        fields: [
          %{type: "vector", path: "embedding", numDimensions: 2, similarity: "cosine"},
          %{type: "filter", path: "amount"}
        ]
      }
    }

    assert {:ok, _} =
             AshMongoDB.SearchIndex.create(Measurement, "emb", :vectorSearch, index.definition)

    q = Native.vector(Measurement, :embedding, "emb", [1.0, 0.0], 2, 20)
    assert [1, 2] == await_index(q, 90)
    assert {:ok, indexes} = AshMongoDB.SearchIndex.list(Measurement)
    assert Enum.any?(indexes, &(&1["name"] == "emb"))
    pre = Native.vector(Measurement, :embedding, "emb", [1.0, 0.0], 1, 20, filter: [amount: 2])
    assert [%{amount: 2, calculations: %{search_score: score}}] = Ash.read!(pre)
    assert score > 0
    assert [%{amount: 2}] = q |> Ash.Query.filter(amount > 1) |> Ash.read!()
  end

  @tag :vector_index
  @tag timeout: 120_000
  test "Atlas text queries return search relevance" do
    :ok = Sandbox.checkout()
    for title <- ["river", "river crossing", "lake"], do: Ash.create!(Place, %{title: title})

    assert {:ok, _} =
             SearchIndex.migrate(Place, "titles", :search, nil, %{
               "mappings" => %{"dynamic" => true}
             })

    q = Native.atlas(Place, :title, "titles", "river")
    assert [nil, nil] == await_index(q, 90)
    rows = Ash.read!(q)
    assert Enum.sort(Enum.map(rows, & &1.title)) == ["river", "river crossing"]
    assert Enum.all?(rows, &(&1.calculations.search_score > 0))

    [one | _] =
      Native.atlas(Place, :title, "titles", "river",
        highlight?: true,
        token?: true,
        score_details?: true
      )
      |> Ash.read!()

    assert [_ | _] = one.calculations.highlights
    assert is_map(one.calculations.score_details)
    token = one.calculations.search_token
    assert is_binary(token)
    assert [two] = Ash.read!(Native.atlas(Place, :title, "titles", "river", after: token))
    refute two.id == one.id
    assert length(Ash.read!(Native.atlas(Place, :title, "titles", "rivir", fuzzy: 1))) == 2
    assert {:ok, rows} = SearchIndex.list(Place)
    live = Enum.find(rows, &(&1["name"] == "titles"))["latestDefinition"]
    assert is_map(live)
    assert {:ok, :unchanged} = SearchIndex.migrate(Place, "titles", :search, nil, live)
    assert {:error, :index_drift} = SearchIndex.migrate(Place, "titles", :search, %{}, nil)
    assert {:ok, _} = SearchIndex.migrate(Place, "titles", :search, live, nil)
  end

  defp await_index(q, attempts) do
    case Ash.read(q) do
      {:ok, [_, _] = rows} ->
        Enum.map(rows, &Map.get(&1, :amount))

      _ when attempts > 0 ->
        Process.sleep(1000)
        await_index(q, attempts - 1)

      result ->
        flunk("vector index did not become ready: #{inspect(result)}")
    end
  end
end
