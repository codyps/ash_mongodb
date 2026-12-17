defmodule KeysetTest do
  use ExUnit.Case, async: true
  require Ash.Query

  setup do
    :ok = AshMongoDB.Sandbox.checkout()
  end

  test "compound cursors preserve ties, nil placement and backward navigation" do
    for {name, score} <- [{"a", 1}, {"b", 1}, {"c", 1}, {"d", 2}, {"e", nil}, {"f", nil}] do
      Ash.create!(Author, %{name: name, score: score})
    end

    for {sort, expected} <- [
          {[score: :asc, name: :asc], ~w(a b c d e f)},
          {[score: :desc, name: :asc], ~w(e f d a b c)},
          {[score: :asc_nils_first, name: :desc], ~w(f e c b a d)}
        ] do
      query = Author |> Ash.Query.for_read(:cursor) |> Ash.Query.sort(sort)
      first = Ash.read!(query, page: [limit: 2])
      second = Ash.page!(first, :next)
      third = Ash.page!(second, :next)
      refute third.more?
      assert Enum.map(first.results ++ second.results ++ third.results, & &1.name) == expected
      assert Enum.map(Ash.page!(third, :prev).results, & &1.name) == Enum.slice(expected, 2, 2)
      assert Enum.map(Ash.page!(second, :prev).results, & &1.name) == Enum.take(expected, 2)
    end
  end

  test "compound range and equality branches use the index past the cursor" do
    opts = AshMongoDB.Sandbox.options(TestRepo)

    :ok =
      Mongo.create_indexes(
        TestRepo,
        "authors",
        [[name: "score_name", key: [score: 1, name: 1]]],
        opts
      )

    docs =
      for i <- 1..500,
          do: %{"_id" => Ash.UUID.generate(), "name" => "item#{i}", "score" => div(i, 10)}

    {:ok, _} = Mongo.insert_many(TestRepo, "authors", docs, opts)

    query =
      Author
      |> Ash.Query.filter(score > 42 or (score == 42 and name > "item425"))
      |> Ash.Query.sort(score: :asc_nils_first, name: :asc)
      |> Ash.Query.limit(5)
      |> AshMongoDB.Native.read_options(hint: "score_name")

    assert {:ok, [%{"$match" => %{"$or" => [_, _]}} | _]} = AshMongoDB.pipeline(query)

    assert {:ok, %{keys_examined: keys, examined: examined, indexes: ["score_name"]}} =
             AshMongoDB.diagnostics(query)

    assert is_integer(keys) and keys < 30
    assert is_integer(examined) and examined < 30
    assert Enum.map(Ash.read!(query), & &1.name) == ~w(item426 item427 item428 item429 item430)
  end

  test "unsupported branches retain expression, negation and relationship semantics" do
    a = Ash.create!(Author, %{name: "A", score: 1})
    Ash.create!(Author, %{name: "B", score: nil})
    Ash.create!(Author, %{name: "C", score: 3})
    Ash.create!(Post, %{author_id: a.id, likes: 1})
    mixed = Ash.Query.filter(Author, score > 2 or exists(posts, likes == 1))
    assert Enum.sort(Enum.map(Ash.read!(mixed), & &1.name)) == ["A", "C"]
    negated = Ash.Query.filter(Author, not (score > 2 or name == "A"))
    assert [] == Ash.read!(negated)
    assert [%{name: "B"}] = Ash.read!(Ash.Query.filter(Author, score > 4 or is_nil(score)))
  end

  test "native OR handles missing keys and excludes arrays containing a scalar or null" do
    docs =
      for {name, fields} <- [
            {"missing", %{}},
            {"null", %{"score" => nil}},
            {"array", %{"score" => [1, nil]}},
            {"one", %{"score" => 1}}
          ] do
        Map.merge(fields, %{"_id" => Ash.UUID.generate(), "name" => name})
      end

    {:ok, _} = Mongo.insert_many(TestRepo, "authors", docs, AshMongoDB.Sandbox.options(TestRepo))
    query = Ash.Query.filter(Author, score == 1 or is_nil(score))
    assert Enum.sort(Enum.map(Ash.read!(query), & &1.name)) == ["missing", "null", "one"]
  end

  test "BSON date and ObjectId ranges use native comparisons" do
    for i <- 1..3 do
      Ash.create!(Entry, %{account: "a", number: i, posted: Date.new!(2025, 2, i)})
    end

    date = ~D[2025-02-02]
    q = Ash.Query.filter(Entry, posted > ^date)
    assert {:ok, [%{"$match" => %{"posted" => %{"$gt" => ^date}}} | _]} = AshMongoDB.pipeline(q)
    assert [%{number: 3}] = Ash.read!(q)

    [a, b] =
      for name <- ["a", "b"] do
        Ash.create!(Place, %{title: name}).id
      end
      |> Enum.sort()

    assert [%{id: ^b}] = Ash.read!(Ash.Query.filter(Place, id > ^a))
  end
end
