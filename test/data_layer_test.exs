defmodule DataLayerTest do
  use ExUnit.Case, async: true
  require Ash.Query
  alias AshMongoDB.Sandbox

  setup do
    :ok = Sandbox.checkout()

    :ok =
      Mongo.create_indexes(
        TestRepo,
        "authors",
        [[key: [name: 1], name: "unique_name", unique: true]],
        Sandbox.options(TestRepo)
      )

    :ok
  end

  defp author(name, score \\ 1), do: Ash.create!(Author, %{name: name, score: score})

  defp seed do
    a = author("Alice", 3)
    author("Bob", 1)
    for n <- [2, 7], do: Ash.create!(Post, %{author_id: a.id, likes: n})
    a
  end

  test "create, get, update, destroy" do
    a = author("$literal")
    assert Ash.get!(Author, a.id).name == "$literal"
    assert Ash.update!(a, %{score: 9}).score == 9
    assert :ok = Ash.destroy!(a)
    assert [] == Ash.read!(Author)
  end

  test "a selective root predicate runs before lookups in either order" do
    a = seed()
    b = Ash.read_one!(Ash.Query.filter(Author, name == "Bob"))
    ids = [a.id, b.id]

    for q <- [
          Ash.Query.filter(Author, exists(posts, likes > 5) and id in ^ids),
          Ash.Query.filter(Author, id in ^ids and exists(posts, likes > 5))
        ] do
      assert {:ok, [%{"$match" => %{"_id" => %{"$in" => keys}}}, %{"$lookup" => _} | _]} =
               AshMongoDB.pipeline(q)

      assert Enum.sort(keys) == Enum.sort(ids)
      assert [%{name: "Alice"}] = Ash.read!(q)
    end

    assert length(Ash.read!(Ash.Query.filter(Author, exists(posts, likes > 5) or id == ^b.id))) ==
             2
  end

  test "multi-hop existence stops at a marker at every hop and keeps parent scope" do
    a = author("root", 4)
    b = author("first", 1)
    c = author("second", 4)

    for dest <- [b, c], do: Ash.create!(Follow, %{from_id: a.id, to_id: dest.id})
    query = Ash.Query.filter(Author, exists(following, score == 4))
    assert [%{name: "root"}] = Ash.read!(query)
    assert {:ok, [%{"$lookup" => outer} | _]} = AshMongoDB.pipeline(query)
    inner = Enum.find_value(outer["pipeline"], & &1["$lookup"])

    for stage <- [outer, inner] do
      refute Map.has_key?(stage, "let")

      assert [%{"$limit" => 1}, %{"$project" => %{"_id" => 0, "matched" => _}}] =
               Enum.take(stage["pipeline"], -2)
    end

    correlated = Ash.Query.filter(Author, exists(following, score == parent(score)))
    assert [%{name: "root"}] = Ash.read!(correlated)
    assert Ash.count!(Ash.Query.filter(Author, not exists(following, score == 4))) == 2
  end

  test "numeric ranges exclude missing and nil fields and preserve both bounds" do
    for {name, n} <- [{"low", 1}, {"mid", 2}, {"high", 3}, {"null", nil}], do: author(name, n)

    {:ok, _} =
      Mongo.insert_one(
        TestRepo,
        "authors",
        %{"_id" => Ash.UUID.generate(), "name" => "absent"},
        Sandbox.options(TestRepo)
      )

    q = Ash.Query.filter(Author, score >= 2 and score < 3)
    assert [%{name: "mid"}] = Ash.read!(q)
    assert {:ok, stages} = AshMongoDB.pipeline(q)
    assert %{"$match" => %{"score" => %{"$gte" => 2}}} in stages
    assert %{"$match" => %{"score" => %{"$lt" => 3}}} in stages
    assert Ash.count!(Ash.Query.filter(Author, score < 2)) == 1
  end

  test "multiple primary keys update and destroy every target" do
    ids = for name <- ["one", "two"], do: author(name).id
    author("untouched")
    q = Ash.Query.filter(Author, id in ^ids)
    assert %{status: :success} = Ash.bulk_update!(q, :bump, %{}, strategy: :atomic)
    assert [3, 3] = Enum.map(Ash.read!(q), & &1.score)
    assert %{status: :success} = Ash.bulk_destroy!(q, :destroy, %{}, strategy: :atomic)
    assert [%{name: "untouched"}] = Ash.read!(Author)
  end

  test "exists and nested exists" do
    seed()
    assert [%{name: "Alice"}] = Ash.read!(Ash.Query.filter(Author, exists(posts, likes > 4)))
    assert [%{name: "Bob"}] = Ash.read!(Ash.Query.filter(Author, not exists(posts, likes > 4)))

    assert length(Ash.read!(Ash.Query.filter(Post, exists(author, exists(posts, likes == 7))))) ==
             2
  end

  test "aggregates and aggregate filter" do
    seed()

    assert [%{post_count: 2, total: 9, best: 7, popular: 1}] =
             Author
             |> Ash.Query.filter(post_count > 0)
             |> Ash.Query.load([:post_count, :total, :best, :popular])
             |> Ash.read!()

    assert Ash.count!(Author) == 2
    assert Ash.sum!(Post, :likes) == 9
  end

  test "calculation, sort and filter" do
    seed()

    assert [%{double: 6}] =
             Author |> Ash.Query.filter(double > 2) |> Ash.Query.load(:double) |> Ash.read!()

    assert [%{score: 1}, %{score: 3}] = Author |> Ash.Query.sort(:double) |> Ash.read!()
  end

  test "pages" do
    seed()
    q = Author |> Ash.Query.for_read(:paged) |> Ash.Query.sort(:name)

    assert %{count: 2, results: [%{name: "Bob"}]} =
             Ash.read!(q, page: [limit: 1, offset: 1, count: true])

    q = Author |> Ash.Query.for_read(:cursor) |> Ash.Query.sort(:name)
    first = Ash.read!(q, page: [limit: 1])
    assert %Ash.Page.Keyset{results: [%{name: "Bob"}]} = Ash.page!(first, :next)
  end

  test "upsert on identity" do
    a = author("Alice")

    b =
      Ash.create!(Author, %{name: "Alice", score: 5},
        upsert?: true,
        upsert_identity: :unique_name,
        upsert_fields: [:score]
      )

    assert b.id == a.id && b.score == 5
    assert Ash.count!(Author) == 1
  end

  test "atomic update" do
    a = author("A")
    assert Ash.update!(a, %{}, action: :bump).score == 3
    assert Ash.update!(a, %{}, action: :bump).score == 5
  end

  test "bulk operations" do
    opts = [return_records?: true, return_errors?: true]

    assert %{status: :success, records: [_, _, _]} =
             Ash.bulk_create!(
               Enum.map(1..3, &%{name: "A#{&1}", score: &1}),
               Author,
               :create,
               opts
             )

    q = Ash.Query.filter(Author, score > 1)

    assert %{status: :success, records: rows} =
             Ash.bulk_update!(q, :bump, %{}, [strategy: :atomic] ++ opts)

    assert Enum.sort(Enum.map(rows, & &1.score)) == [4, 5]

    assert %{status: :success, records: [_, _]} =
             Ash.bulk_destroy!(q, :destroy, %{}, [strategy: :atomic] ++ opts)

    assert [%{score: 1}] = Ash.read!(Author)
  end

  test "transaction aborts both resources" do
    assert {:error, %Ash.Error.Unknown.UnknownError{error: "unknown error: :cancel"}} =
             Ash.transaction([Author, Post], fn ->
               seed()
               assert Ash.count!(Post) == 2
               Ash.DataLayer.rollback(Author, :cancel)
             end)

    assert [] == Ash.read!(Author)
    assert [] == Ash.read!(Post)
  end

  test "one duplicate rolls back a bulk create batch" do
    result = Ash.bulk_create([%{name: "X"}, %{name: "X"}], Author, :create, return_errors?: true)
    assert result.status == :error
    assert [] == Ash.read!(Author)
  end

  test "bulk upsert combines existing and new keys" do
    a = author("Alice")

    assert %{status: :success, records: [_, _]} =
             Ash.bulk_create!(
               [%{name: "Alice", score: 6}, %{name: "Bob", score: 8}],
               Author,
               :create,
               upsert?: true,
               upsert_identity: :unique_name,
               upsert_fields: [:score],
               return_records?: true,
               return_errors?: true
             )

    assert Ash.get!(Author, a.id).score == 6
    assert Ash.count!(Author) == 2
  end

  test "only independent first and exists stop after one qualifying row" do
    seed()
    alias AshMongoDB.Pipeline

    assert [] == Pipeline.filter(Author, %Ash.Filter{resource: Author, expression: true})
    assert [%{"$match" => _}] = Pipeline.filter(Author, false)

    for kind <- [:exists, :first] do
      opts = if kind == :first, do: [field: :score], else: []
      aggregate = Ash.Query.Aggregate.new!(Author, :result, kind, opts)

      assert [%{"$group" => _}, %{"$limit" => 1} | _] =
               Pipeline.group(Author, aggregate) |> Enum.reverse()
    end

    assert Ash.exists?(Ash.Query.filter(Author, score == 1))
    refute Ash.exists?(Ash.Query.filter(Author, score > 3))

    assert %{total: 2, any: true, lowest: 1} =
             Ash.aggregate!(Author, [
               {:total, :count},
               {:any, :exists},
               {:lowest, :first, field: :score, query: [sort: [score: :asc]]}
             ])

    query = Ash.Query.load(Author, [:has_posts, :post_count])
    assert {:ok, stages} = AshMongoDB.pipeline(query)
    assert [lookup] = for(%{"$lookup" => lookup} <- stages, do: lookup)
    refute Enum.any?(lookup["pipeline"], &Map.has_key?(&1, "$limit"))

    assert [%{post_count: 2, has_posts: true}] =
             Ash.read!(Ash.Query.filter(query, name == "Alice"))
  end

  test "aggregate defaults and sorted list" do
    seed()

    assert [
             %{likes: [7, 2], post_count: 2, has_posts: true},
             %{likes: [], post_count: 0, has_posts: false}
           ] =
             Author
             |> Ash.Query.load([:likes, :post_count, :has_posts])
             |> Ash.Query.sort(post_count: :desc)
             |> Ash.read!()
  end

  test "atomic query can target a relationship" do
    a = seed()
    q = Ash.Query.filter(Author, exists(posts, likes > 5))

    assert %{status: :success} =
             Ash.bulk_update!(q, :bump, %{}, strategy: :atomic, return_errors?: true)

    assert Ash.get!(Author, a.id).score == 5
    assert Ash.sum!(Author, :score) == 6
  end

  test "many-to-many filters and aggregates" do
    a = author("A")
    b = author("B")
    Ash.create!(Follow, %{from_id: a.id, to_id: b.id})

    assert [%{name: "A", friends: 1}] =
             Author
             |> Ash.Query.filter(exists(following, name == "B"))
             |> Ash.Query.load(:friends)
             |> Ash.read!()
  end

  test "atomic error aborts the whole update" do
    author("A", 1)
    author("B", 3)

    assert %{status: :error} =
             Ash.bulk_update(Author, :guarded, %{}, strategy: :atomic, return_errors?: true)

    assert Ash.sum!(Author, :score) == 4

    assert %{status: :success} =
             Ash.bulk_update!(Ash.Query.filter(Author, score == 1), :guarded, %{},
               strategy: :atomic
             )

    assert Ash.sum!(Author, :score) == 5
  end

  test "boolean, membership, null and contains filters" do
    seed()

    assert [%{name: "Bob"}] =
             Author
             |> Ash.Query.filter(
               (name in ["Bob", "Claire"] and contains(name, "ob")) or is_nil(score)
             )
             |> Ash.read!()

    assert [%{name: "Alice"}] =
             Author |> Ash.Query.filter(not is_nil(name) and score != 1) |> Ash.read!()
  end

  test "atomic batches accept record inputs" do
    seed()
    rows = Ash.read!(Author)

    assert %{status: :success} =
             Ash.bulk_update!(rows, :bump, %{},
               strategy: :atomic_batches,
               resource: Author,
               return_errors?: true
             )

    assert Ash.sum!(Author, :score) == 8

    assert %{status: :success} =
             Ash.bulk_destroy!(rows, :destroy, %{},
               strategy: :atomic_batches,
               resource: Author,
               return_errors?: true
             )

    assert [] == Ash.read!(Author)
  end

  test "concurrent increments read the stored score" do
    a = author("C", 0)
    tasks = for _ <- 1..8, do: Task.async(fn -> Ash.update(a, %{}, action: :bump) end)
    results = Task.await_many(tasks)
    assert Enum.all?(results, &match?({:ok, _}, &1)), inspect(results, limit: 8)
    assert Ash.get!(Author, a.id).score == 16
  end

  test "literal strings and nullable expression arguments" do
    author("$NAME", nil)

    assert [%{label: "$name!", fallback: 42}] =
             Author |> Ash.Query.load([:label, :fallback]) |> Ash.read!()

    assert [] == Author |> Ash.Query.filter(not (score > 0)) |> Ash.read!()
  end

  test "primary key upsert inserts and updates" do
    id = Ash.UUID.generate()

    for score <- [1, 4] do
      assert %{id: ^id, score: ^score} =
               Author
               |> Ash.Changeset.for_create(:create, %{name: "same", score: score})
               |> Ash.Changeset.force_change_attribute(:id, id)
               |> Ash.create!(upsert?: true, upsert_fields: [:score])
    end

    assert Ash.count!(Author) == 1
  end

  test "primary key atomic destroy returns deleted data" do
    a = author("A")

    assert %{records: [%{name: "A"}]} =
             Ash.bulk_destroy!(Ash.Query.filter(Author, id == ^a.id), :destroy, %{},
               strategy: :atomic,
               return_records?: true
             )

    assert [] == Ash.read!(Author)
  end
end
