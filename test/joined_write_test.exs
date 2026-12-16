defmodule JoinedWriteTest do
  use ExUnit.Case, async: true

  setup do
    :ok = AshMongoDB.Sandbox.checkout()
    a = Ash.create!(Author, %{name: "a", score: 7})
    b = Ash.create!(Author, %{name: "b", score: 6})

    for {row, n} <- [{a, 1}, {a, 3}, {b, 1}],
        do: Ash.create!(Post, %{author_id: row.id, likes: n})

    %{a: a, b: b}
  end

  test "atomic expressions can reference exists and aggregates", %{a: a, b: b} do
    updated = Ash.update!(a, %{}, action: :rescore)
    assert updated.score == 4
    assert AshMongoDB.write_result(updated).previous_values == %{score: 7}
    assert Ash.get!(Author, b.id).score == 6
  end

  test "bulk atomic relationship writes report changed and unchanged documents" do
    opts = [return_records?: true, return_errors?: true, strategy: :atomic]
    result = Ash.bulk_update!(Author, :rescore, %{}, opts)
    assert Enum.sort(Enum.map(result.records, & &1.score)) == [0, 4]
    assert %{updated: 2} = AshMongoDB.bulk_summary(result)

    assert %{unchanged: 2} =
             Ash.bulk_update!(Author, :rescore, %{}, opts) |> AshMongoDB.bulk_summary()

    for doc <- Mongo.find(TestRepo, "authors", %{}, AshMongoDB.Sandbox.options(TestRepo)) do
      assert Enum.sort(Map.keys(doc)) == ["_id", "name", "score"]
    end
  end

  test "a self join reads the original scores before either write", %{a: a, b: b} do
    Ash.create!(Follow, %{from_id: a.id, to_id: b.id})
    Ash.create!(Follow, %{from_id: b.id, to_id: a.id})
    Ash.bulk_update!(Author, :copy_followed_score, %{}, strategy: :atomic, return_errors?: true)
    assert Ash.get!(Author, a.id).score == b.score
    assert Ash.get!(Author, b.id).score == a.score
  end

  test "upsert expressions can combine incoming values with joined values", %{a: a} do
    :ok = AshMongoDB.Schema.ensure_indexes(Author)
    updated = Ash.create!(Author, %{name: a.name, score: 11}, action: :refresh)
    assert updated.score == 15
    assert updated.id == a.id
    assert AshMongoDB.upsert_changed?(updated)
  end

  test "direct comparisons handle nested, reversed and independent many paths", %{a: a, b: b} do
    require Ash.Query
    Ash.create!(Follow, %{from_id: a.id, to_id: b.id})
    Ash.create!(Post, %{author_id: b.id, likes: 10})
    assert [%{name: "b"}] = Ash.read!(Ash.Query.filter(Author, score < posts.likes))
    assert [%{name: "a"}] = Ash.read!(Ash.Query.filter(Author, following.posts.likes > score))
    assert [%{name: "a"}] = Ash.read!(Ash.Query.filter(Author, posts.likes < following.score))

    assert [%{name: "a"}] =
             Ash.read!(Ash.Query.filter(Author, following.posts.likes > following.score))

    assert [] = Ash.read!(Ash.Query.filter(Author, posts.likes > following.score))
    assert [%{name: "a"}] = Ash.read!(Ash.Query.filter(Author, posts.likes + 4 > following.score))
    assert [] = Ash.read!(Ash.Query.filter(Author, posts.likes + 2 > following.score))
  end

  test "arithmetic stays correlated with the same followed author", %{a: a, b: b} do
    require Ash.Query
    c = Ash.create!(Author, %{name: "c", score: 100})
    Ash.create!(Post, %{author_id: c.id, likes: 90})
    for target <- [b, c], do: Ash.create!(Follow, %{from_id: a.id, to_id: target.id})
    assert [] = Ash.read!(Ash.Query.filter(Author, following.posts.likes + 1 > following.score))

    assert [%{name: "c"}] =
             Ash.read!(
               Ash.Query.filter(
                 Author,
                 name == "c" or following.posts.likes + 1 > following.score
               )
             )

    assert [%{name: "a"}] =
             Ash.read!(Ash.Query.filter(Author, following.posts.likes + 11 > following.score))
  end
end
