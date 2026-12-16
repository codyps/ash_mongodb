defmodule AtlasTest do
  use ExUnit.Case, async: true
  alias AshMongoDB.{Atlas, Native, SearchIndex}
  require Ash.Query

  setup do
    :ok = AshMongoDB.Sandbox.checkout()
  end

  test "compound and pagination metadata" do
    q =
      Native.atlas(Place, :title, "titles", "river",
        autocomplete?: true,
        fuzzy: 1,
        boost: 2,
        should: [title: "lake"],
        must_not: [title: "dry"],
        filter: [title: "abc"],
        after: "token",
        highlight?: true,
        score_details?: true
      )

    assert {:ok,
            [
              %{"$search" => %{"compound" => c, "searchAfter" => "token"}},
              %{"$set" => fields} | _
            ]} = AshMongoDB.pipeline(q)

    assert [%{"autocomplete" => %{"fuzzy" => %{"maxEdits" => 1}}}] = c["must"]
    assert length(c["filter"]) == 1
    assert map_size(fields) == 4

    assert_raise ArgumentError, fn ->
      Native.atlas(Place, :title, "g", "foo", fuzzy: 1, synonyms: "abc")
    end

    assert_raise ArgumentError, fn ->
      Native.atlas(AuditItem, :guarded, "g", "foo", highlight?: true)
    end
  end

  test "equality prefilters stay in the final filter and accept tenant constraint" do
    q =
      Measurement
      |> Ash.Query.filter(amount == 4)
      |> Native.vector(:embedding, "emb", [0, 1], 2, 5, prefilter_fields: [:amount], exact?: true)

    assert {:ok,
            [
              %{"$vectorSearch" => %{"exact" => true, "filter" => %{"amount" => 4}}},
              _,
              %{"$match" => _} | _
            ]} = AshMongoDB.pipeline(q)

    q = ScopedItem |> Ash.Query.set_tenant("example") |> Native.atlas(:name, "titles", "word")

    assert {:ok,
            [
              %{
                "$search" => %{
                  "compound" => %{
                    "filter" => [%{"equals" => %{"path" => "org", "value" => "example"}}]
                  }
                }
              }
              | _
            ]} = AshMongoDB.pipeline(q)

    assert %{"fields" => [%{"quantization" => "scalar"}, %{"path" => "amount"}]} =
             SearchIndex.vector_definition(Measurement, :embedding, 2,
               filters: [:amount],
               quantization: :scalar
             )
  end

  test "synonyms, compound vector restrictions and invalid inputs" do
    assert {:ok, [%{"$search" => %{"text" => %{"synonyms" => "words"}}} | _]} =
             AshMongoDB.pipeline(Native.atlas(Place, :title, "g", "river", synonyms: "words"))

    q =
      Measurement
      |> Ash.Query.filter(amount == 3)
      |> Native.vector(:embedding, "v", [1, 2], 1, 10,
        filter: [amount: 3],
        prefilter_fields: [:amount]
      )

    assert {:ok, [%{"$vectorSearch" => %{"filter" => %{"$and" => [_, _]}}} | _]} =
             AshMongoDB.pipeline(q)

    assert_raise ArgumentError, fn ->
      Native.atlas(Place, :title, "g", "river", autocomplete?: true, synonyms: "words")
    end

    assert_raise ArgumentError, fn -> Native.atlas(Place, :title, "g", "river", fuzzy: 3) end

    assert_raise ArgumentError, fn ->
      Native.atlas(AuditItem, :value, "g", "river", should: [guarded: "test"])
    end

    assert_raise ArgumentError, fn -> Atlas.hybrid!(q, q, weights: [-1, 2]) end

    assert_raise ArgumentError, fn ->
      SearchIndex.vector_definition(Measurement, :embedding, 2, quantization: :binary)
    end

    assert_raise ArgumentError, fn ->
      Native.vector(Inventory, :tags, "v", [1], 1, 10, filter: [details: %{}])
    end
  end

  test "fusion uses actor policies on each branch" do
    for n <- [-1, 1, 2, 3], do: Ash.create!(AuditItem, %{value: n}, authorize?: false)
    a = Ash.Query.sort(AuditItem, :value)
    b = AuditItem |> Ash.Query.filter(value >= 2) |> Ash.Query.sort(:value)

    assert [%{value: 2, calculations: %{fusion_score: score}}, %{value: 3}, %{value: 1}] =
             Atlas.hybrid!(a, b, actor: %{id: 1})

    assert score > 0
  end
end
