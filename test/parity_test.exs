defmodule ParityTest do
  use ExUnit.Case, async: true
  require Ash.Query
  import Ash.Expr
  alias AshMongoDB.{DataLayer, Connection, Schema, Sandbox}

  setup do
    :ok = Sandbox.checkout()
  end

  defp author(name, score), do: Ash.create!(Author, %{name: name, score: score})

  test "distinct selects a representative then applies final ordering and projection" do
    for {name, score} <- [{"A", 1}, {"B", 1}, {"C", 2}], do: author(name, score)

    q =
      Author
      |> Ash.Query.distinct(:score)
      |> Ash.Query.distinct_sort(name: :desc)
      |> Ash.Query.sort(:name)
      |> Ash.Query.select([:name])
      |> Ash.Query.load(:double)

    assert [%{name: "B", double: 2}, %{name: "C", double: 4}] = Ash.read!(q)
    assert Ash.count!(q) == 2
    assert {:ok, dl} = Ash.Query.data_layer_query(Ash.Query.select(Author, [:name]))
    {pipeline, _} = AshMongoDB.Pipeline.read(dl)
    assert List.last(pipeline) == %{"$project" => %{"_id" => 1, "name" => 1}}
  end

  test "lateral loads with separate offset and limit per parent" do
    for a <- [author("A", 1), author("B", 2)],
        n <- 1..3,
        do: Ash.create!(Post, %{author_id: a.id, likes: n + a.score})

    posts = Post |> Ash.Query.sort(likes: :desc) |> Ash.Query.offset(1) |> Ash.Query.limit(1)

    assert [%{posts: [%{likes: 3}]}, %{posts: [%{likes: 4}]}] =
             Author |> Ash.Query.sort(:name) |> Ash.Query.load(posts: posts) |> Ash.read!()
  end

  test "unrelated exists and correlated aggregate" do
    author("A", 1)
    author("B", 2)
    Ash.create!(Post, %{likes: 1})

    assert [%{name: "A"}] =
             Author |> Ash.Query.filter(exists(Post, likes == parent(score))) |> Ash.read!()

    q =
      Author
      |> Ash.Query.aggregate(:matches, :count, Post,
        query: [filter: expr(likes == parent(score))]
      )
      |> Ash.Query.sort(:name)

    assert [%{aggregates: %{matches: 1}}, %{aggregates: %{matches: 0}}] = Ash.read!(q)
  end

  test "tenant databases isolate reads, bulk writes and indexes" do
    for t <- ["alpha", "beta"] do
      :ok = Schema.ensure_indexes(TenantItem, [], tenant: t)
      Ash.create!(TenantItem, %{name: "same"}, tenant: t)
    end

    assert {:error, _} = Ash.read(TenantItem)
    assert {:error, _} = Ash.create(TenantItem, %{name: "same"}, tenant: "alpha")

    assert %{status: :success} =
             Ash.bulk_update!(TenantItem, :update, %{value: 5},
               tenant: "alpha",
               strategy: :atomic,
               return_errors?: true
             )

    assert [%{value: 5}] = Ash.read!(TenantItem, tenant: "alpha")
    assert [%{value: 0}] = Ash.read!(TenantItem, tenant: "beta")

    assert %{status: :success} =
             Ash.bulk_destroy!(TenantItem, :destroy, %{},
               tenant: "alpha",
               strategy: :atomic,
               return_errors?: true
             )

    assert Ash.count!(TenantItem, tenant: "alpha") == 0
    assert Ash.count!(TenantItem, tenant: "beta") == 1
    assert_raise ArgumentError, fn -> Connection.options(TenantItem, %{}) end
  end

  test "attribute tenancy" do
    for t <- ["a", "b"], do: Ash.create!(ScopedItem, %{name: t}, tenant: t)
    assert [%{name: "b"}] = Ash.read!(ScopedItem, tenant: "b")
  end

  test "timeouts and rollback" do
    q = Ash.Query.set_context(Author, %{data_layer: %{timeout: 5000}})
    {:ok, dl} = Ash.Query.data_layer_query(q)
    assert Connection.options(Author, dl)[:max_time] == 5000
    assert [] == Ash.read!(q)

    assert {:error, %RuntimeError{message: "MongoDB transaction timed out"}} =
             DataLayer.transaction(
               Author,
               fn ->
                 author("Timed", 1)
                 Process.sleep(550)
               end,
               500,
               %{}
             )

    assert [] == Ash.read!(Author)
  end

  test "bulk upsert returns skipped when requested" do
    Ash.create!(Entry, %{account: "a", number: 1, amount: 9})

    assert %{records: [%{amount: 9}]} =
             Ash.bulk_create!([%{account: "a", number: 1, amount: 3}], Entry, :highest,
               return_skipped_upsert?: true,
               return_records?: true,
               return_errors?: true
             )
  end

  test "different changes per record with missing row detection" do
    a = author("A", 1)
    b = author("B", 2)

    result =
      Ash.update_many!([{a, %{score: 7}}, {b.id, %{score: 9}}], Author, :update,
        strategy: :atomic,
        return_records?: true,
        return_errors?: true
      )

    assert Enum.sort(Enum.map(result.records, & &1.score)) == [7, 9]
    Ash.destroy!(b)

    result =
      Ash.update_many([{b, %{score: 5}}], Author, :update,
        strategy: :atomic_batches,
        return_errors?: true
      )

    assert result.error_count == 1
  end

  test "tenant aware update_many and bulk insert" do
    opts = [tenant: "a", return_records?: true, return_errors?: true]
    assert %{records: [item]} = Ash.bulk_create!([%{name: "A"}], TenantItem, :create, opts)

    assert %{records: [%{value: 7}]} =
             Ash.update_many!([{item, %{value: 7}}], TenantItem, :update, opts)

    assert [] == Ash.read!(TenantItem, tenant: "b")
  end

  test "database casts, three-valued logic and case insensitive matching" do
    Ash.create!(Entry, %{account: "17", number: 1, amount: 2, handle: "Alice"})

    assert [%{twice: 34, amount_string: "2", nullable: nil}] =
             Entry
             |> Ash.Query.filter(handle == "ALICE")
             |> Ash.Query.load([:twice, :amount_string, :nullable])
             |> Ash.read!()

    assert [_] =
             Entry
             |> Ash.Query.filter(contains(handle, "LI") and handle in ["bob", "alice"])
             |> Ash.read!()

    assert [] =
             Entry
             |> Ash.Query.filter(not (contains(external, "abc") or amount > 3))
             |> Ash.read!()

    refute DataLayer.can?(Entry, {:filter_expr, %Ash.Query.Function.Fragment{}})
  end

  test "direct to-many comparisons include parent attributes" do
    a = author("A", 1)
    author("B", 2)
    Ash.create!(Post, %{author_id: a.id, likes: 3})
    assert [%{name: "A"}] = Ash.read!(Ash.Query.filter(Author, posts.likes > 2))
    assert [%{name: "A"}] = Ash.read!(Ash.Query.filter(Author, posts.likes > score))
  end

  test "many-to-many lateral limits apply to each author" do
    a = author("A", 1)
    b = author("B", 2)
    c = author("C", 3)

    for {from, to} <- [{a, b}, {a, c}, {b, a}, {b, c}],
        do: Ash.create!(Follow, %{from_id: from.id, to_id: to.id})

    first = Author |> Ash.Query.sort(:name) |> Ash.Query.limit(1)

    assert [%{following: [%{name: "B"}]}, %{following: [%{name: "A"}]}, %{following: []}] =
             Author |> Ash.Query.sort(:name) |> Ash.Query.load(following: first) |> Ash.read!()
  end

  test "one duplicate rolls back heterogeneous writes" do
    :ok = Schema.ensure_indexes(Author)
    a = author("A", 1)
    b = author("B", 2)

    result =
      Ash.update_many([{a, %{name: "x"}}, {b, %{name: "x"}}], Author, :update,
        strategy: :atomic,
        return_errors?: true
      )

    assert result.status == :error
    assert [%{name: "A"}, %{name: "B"}] = Author |> Ash.Query.sort(:name) |> Ash.read!()
  end

  test "attribute tenant guards on updates, indexes and unrelated lookups" do
    :ok = Schema.ensure_indexes(ScopedItem)
    a = Ash.create!(ScopedItem, %{name: "x"}, tenant: "a")
    Ash.create!(ScopedItem, %{name: "x"}, tenant: "b")
    Ash.create!(ScopedItem, %{name: "only-b"}, tenant: "b")

    assert [] =
             ScopedItem
             |> Ash.Query.filter(exists(ScopedItem, name == "only-b"))
             |> Ash.read!(tenant: "a")

    result =
      Ash.update_many([{a.id, %{name: "wrong"}}], ScopedItem, :update,
        tenant: "b",
        strategy: :atomic,
        return_errors?: true
      )

    assert result.error_count == 1
    assert [%{name: "x"}] = Ash.read!(ScopedItem, tenant: "a")
  end

  test "rollback scope, topology aliases and transaction boundaries" do
    assert :done =
             Sandbox.rollback(Author, fn ->
               author("A", 1)
               assert [_] = Ash.read!(Author)
               assert_raise ArgumentError, fn -> Connection.options(ArchivedAuthor, %{}) end
               assert_raise ArgumentError, fn -> Sandbox.rollback(Author, fn -> nil end) end
               :done
             end)

    assert [] == Ash.read!(Author)
    assert SecondaryRepo == DataLayer.repo(ArchivedAuthor)
    Ash.create!(ArchivedAuthor, %{name: "archive"})
    assert [_] = Ash.read!(ArchivedAuthor)
    assert [] == Ash.read!(Author)

    assert {:ok, 1} =
             DataLayer.transaction(
               ArchivedAuthor,
               fn -> Ash.count!(ArchivedAuthor) end,
               5000,
               %{}
             )

    assert_raise RuntimeError, fn -> Connection.options(Author, %{timeout: 0}) end
  end
end

defmodule SharedCheckoutTest do
  use ExUnit.Case
  alias AshMongoDB.Sandbox

  test "shared mode releases access on checkin" do
    assert {:error, :exclusive_checkout_required} = Sandbox.share()
    :ok = Sandbox.checkout()
    :ok = Sandbox.share()
    Ash.create!(Author, %{name: "shared"})
    caller = self()
    spawn_link(fn -> send(caller, Ash.count!(Author)) end)
    assert_receive 1, 2000
    :ok = Sandbox.checkin()
    assert_raise RuntimeError, fn -> Sandbox.options(TestRepo) end
  end
end

defmodule AdvancedReadTest do
  use ExUnit.Case, async: true
  require Ash.Query
  import Ash.Expr

  setup do
    :ok = AshMongoDB.Sandbox.checkout()
  end

  test "standalone evaluation uses a collectionless aggregate" do
    assert {:ok, [4, "9"]} =
             Ash.DataLayer.calculate(
               Author,
               [expr(fragment("$abs(?)", -4)), expr(type(9, :string))],
               %{}
             )
  end

  test "through relationships, custom accumulators and native expressions" do
    a = Ash.create!(Author, %{name: "a", score: -7})
    b = Ash.create!(Author, %{name: "b"})
    Ash.create!(Follow, %{from_id: a.id, to_id: b.id})
    for n <- [4, 6], do: Ash.create!(Post, %{author_id: a.id, likes: n})

    assert [%{linked_authors: [%{name: "b"}], custom_total: 10, magnitude: 7}] =
             Author
             |> Ash.Query.filter(exists(linked_authors, name == "b"))
             |> Ash.Query.load([:linked_authors, :custom_total, :magnitude])
             |> Ash.read!()
  end
end

defmodule LargeBatchTest do
  use ExUnit.Case, async: true
  require Ash.Query

  setup do
    :ok = AshMongoDB.Sandbox.checkout()
  end

  test "multi-batch returning changes roll back earlier chunks on validation failure" do
    inputs =
      for n <- 0..1000, do: %{name: Integer.to_string(n), score: if(n == 1000, do: 4, else: 0)}

    assert %{status: :success} = Ash.bulk_create!(inputs, Author, :create, batch_size: 500)
    q = Ash.Query.sort(Author, :score)
    opts = [strategy: :atomic, return_records?: true, return_errors?: true]
    assert %{status: :error} = Ash.bulk_update(q, :guarded, %{}, opts)
    assert Ash.sum!(Author, :score) == 4
    assert %{records: updated} = Ash.bulk_update!(q, :bump, %{}, opts)
    assert length(updated) == 1001
    assert Ash.sum!(Author, :score) == 2006
    timed = Ash.Query.set_context(Author, %{data_layer: %{timeout: 5000}})
    assert length(Ash.read!(timed)) == 1001
    assert %{records: deleted} = Ash.bulk_destroy!(q, :destroy, %{}, opts)
    assert length(deleted) == 1001
    assert [] == Ash.read!(Author)
  end
end

defmodule ExpressionTest do
  use ExUnit.Case, async: true
  require Ash.Query
  import Ash.Expr

  setup do
    :ok = AshMongoDB.Sandbox.checkout()
  end

  test "end-of-month duration and decimal tie rounding" do
    Ash.create!(Entry, %{account: "a", number: 1, posted: ~D[2024-01-31], price: "-2.25"})

    assert [%{next_month: ~D[2024-02-29], rounded: price}] =
             Entry |> Ash.Query.load([:next_month, :rounded]) |> Ash.read!()

    assert Decimal.equal?(price, Decimal.new("-2.3"))

    assert {:ok, [now, ago, later]} =
             Ash.DataLayer.calculate(
               Author,
               [expr(now()), expr(ago(1, :day)), expr(from_now(1, :day))],
               %{}
             )

    assert DateTime.diff(now, ago) == 86400
    assert DateTime.diff(later, now) == 86400
  end

  test "parent across two nested lookups" do
    a = Ash.create!(Author, %{name: "A", score: 1})
    Ash.create!(Author, %{name: "B", score: 7})
    Ash.create!(Post, %{author_id: a.id, likes: 8})

    q =
      Author
      |> Ash.Query.filter(
        exists(posts, likes > 4 and exists(author, score == parent(parent(score))))
      )

    assert [%{name: "A"}] = Ash.read!(q)
  end
end
