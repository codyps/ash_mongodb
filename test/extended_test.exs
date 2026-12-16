defmodule ExtendedTest do
  use ExUnit.Case, async: true
  require Ash.Query

  setup do
    :ok = AshMongoDB.Sandbox.checkout()
  end

  defp entry(n, amount, opts \\ []),
    do: Ash.create!(Entry, %{account: "a", number: n, amount: amount}, opts)

  defp get(n), do: Ash.get!(Entry, %{account: "a", number: n})

  test "composite key CRUD, uniqueness and upsert" do
    a = entry(1, 2)
    entry(2, 3)
    Ash.create!(Entry, %{account: "b", number: 1})
    assert {:error, _} = Ash.create(Entry, %{account: "a", number: 1})
    assert Ash.update!(a, %{amount: 5}).amount == 5
    assert get(1).amount == 5
    entry(1, 6, upsert?: true, upsert_fields: [:amount])
    assert get(1).amount == 6
    assert get(2).amount == 3
    Ash.destroy!(a)
    assert Ash.count!(Entry) == 2
  end

  test "conditional upserts compare stored and incoming data" do
    assert entry(1, 8, action: :highest).amount == 8
    assert entry(1, 4, action: :highest, return_skipped_upsert?: true).amount == 8

    assert {:error, _} =
             Ash.create(Entry, %{account: "a", number: 1, amount: 7}, action: :highest)

    assert entry(1, 12, action: :highest).amount == 12
    assert Ash.count!(Entry) == 1
  end

  test "atomic upsert expressions" do
    assert entry(1, 2, action: :add).amount == 2
    assert entry(1, 4, action: :add).amount == 6
    assert get(1).amount == 6
  end

  test "bulk upserts omit skipped rows without losing input indexes" do
    entry(1, 9)
    rows = for n <- [1, 2], do: %{account: "a", number: n, amount: 3}

    assert %{records: [%{number: 2}]} =
             Ash.bulk_create!(rows, Entry, :highest,
               return_records?: true,
               return_errors?: true,
               sorted?: true
             )

    assert get(1).amount == 9
    assert get(2).amount == 3
  end

  test "partial identity only considers active records" do
    Ash.create!(Entry, %{account: "old", number: 1, active: false})
    opts = [upsert?: true, upsert_identity: :active_number, upsert_fields: [:amount]]
    entry(1, 4, opts)
    assert entry(1, 5, opts).account == "a"
    assert get(1).amount == 5
    assert Ash.count!(Entry) == 2
  end

  test "round trips date, decimal, maps and arrays" do
    Ash.create!(Entry, %{
      account: "a",
      number: 1,
      posted: ~D[2025-01-02],
      price: "17.50",
      tags: ["a", "b"],
      data: %{"nested" => true}
    })

    assert %{posted: ~D[2025-01-02], price: price, tags: ["a", "b"], data: %{"nested" => true}} =
             get(1)

    assert Decimal.equal?(price, Decimal.new("17.50"))
  end

  test "manual relationship filter and parent-aware aggregate" do
    a = Ash.create!(Author, %{name: "Writer", score: 4})
    b = Ash.create!(Author, %{name: "Reader", score: 1})
    for likes <- [3, 6], do: Ash.create!(Post, %{author_id: a.id, likes: likes})
    Ash.create!(Follow, %{from_id: b.id, to_id: a.id})

    assert [%{high_count: 1, high_posts: [%{likes: 6}]}] =
             Author
             |> Ash.Query.filter(exists(high_posts, true))
             |> Ash.Query.load([:high_count, :high_posts])
             |> Ash.read!()

    assert [%{friend_posts: 1}] =
             Author
             |> Ash.Query.filter(id == ^b.id)
             |> Ash.Query.load(:friend_posts)
             |> Ash.read!()

    assert [%{likes: 6}] = Post |> Ash.Query.filter(author.score < likes) |> Ash.read!()
  end

  test "arrays, strings, maps, arithmetic and dates in expressions" do
    Ash.create!(Entry, %{
      account: "abc",
      number: 1,
      amount: 8,
      posted: ~D[2024-02-28],
      tags: ["new", "red"],
      data: %{"origin" => %{"country" => "CA"}}
    })

    entry(2, 0)

    q =
      Entry
      |> Ash.Query.filter(
        has(tags, "red") and intersects(tags, ["new", "blue"]) and
          string_starts_with(account, "a") and string_ends_with(account, "bc")
      )
      |> Ash.Query.load([
        :tag_count,
        :last_tag,
        :summary,
        :next_day,
        :country,
        :remainder,
        :position
      ])

    assert [
             %{
               tag_count: 2,
               last_tag: "red",
               summary: "new|red",
               next_day: ~D[2024-02-29],
               country: "CA",
               remainder: 2,
               position: 1
             }
           ] = Ash.read!(q)

    assert [%{last_tag: nil, summary: "", position: nil}] =
             Entry
             |> Ash.Query.filter(number == 2)
             |> Ash.Query.load([:last_tag, :summary, :position])
             |> Ash.read!()
  end

  test "date, string and array calculations" do
    Ash.create!(Entry, %{account: "a--b", number: 1, amount: 3})

    assert [
             %{
               parts: ["a", "b"],
               chars: 4,
               negative: -3,
               missing_tags: 0,
               tomorrow: tomorrow,
               later: later,
               earlier: earlier
             }
           ] =
             Entry
             |> Ash.Query.load([
               :parts,
               :chars,
               :negative,
               :missing_tags,
               :tomorrow,
               :later,
               :earlier
             ])
             |> Ash.read!()

    assert tomorrow == Date.add(Date.utc_today(), 1)
    assert DateTime.diff(later, earlier, :second) == 172_800
  end

  test "provisions partial and nullable identities in the checked out database" do
    assert :ok = AshMongoDB.Schema.ensure_indexes(Entry)
    assert :ok = AshMongoDB.Schema.ensure_indexes(Entry)
    assert :ok = AshMongoDB.Schema.ensure_indexes(Post)
    entry(1, 3)
    entry(2, 4)
    assert {:error, _} = Ash.create(Entry, %{account: "other", number: 1})
    Ash.create!(Entry, %{account: "other", number: 1, active: false, external: "x"})
    assert {:error, _} = Ash.create(Entry, %{account: "other", number: 3, external: "x"})
  end

  test "migration version and data commit together" do
    alias AshMongoDB.Schema
    entry(1, 0)

    increment = fn repo, opts ->
      {:ok, _} = Mongo.update_many(repo, "entries", %{}, %{"$inc" => %{"amount" => 1}}, opts)
      :ok
    end

    assert {:ok, :applied} = Schema.migrate(TestRepo, 1, increment)
    assert {:ok, :already_applied} = Schema.migrate(TestRepo, 1, increment)

    assert {:error, :cancel} =
             Schema.migrate(TestRepo, 2, fn repo, opts ->
               increment.(repo, opts)
               {:error, :cancel}
             end)

    assert get(1).amount == 1
    assert {:ok, :applied} = Schema.migrate(TestRepo, 2, increment)
    assert get(1).amount == 2
  end

  test "atomic insert assignments derive from input for individual and bulk creates" do
    assert Ash.create!(Entry, %{account: "a", number: 4}, action: :derived).amount == 40

    assert %{records: [%{amount: 50}]} =
             Ash.bulk_create!([%{account: "a", number: 5}], Entry, :derived,
               return_records?: true,
               return_errors?: true
             )
  end

  test "atomic errors retain their field and message" do
    a = Ash.create!(Author, %{name: "x", score: 5})

    assert {:error,
            %Ash.Error.Invalid{
              errors: [%Ash.Error.Changes.InvalidAttribute{field: :score, message: "too high"}]
            }} = Ash.update(a, %{}, action: :guarded)

    assert Ash.get!(Author, a.id).score == 5
  end

  test "SQL-style distinctness and BSON timestamp conversions" do
    dt = ~U[2026-03-02 15:23:01Z]
    naive = ~N[2026-03-02 10:20:00]
    Ash.create!(Entry, %{account: "a", number: 1, created: dt, scheduled: naive})
    Ash.create!(Entry, %{account: "a", number: 2, external: "a"})

    assert [
             %{created: ^dt, scheduled: ^naive, midnight: midnight, same: false, different: true},
             %{same: true, different: false}
           ] =
             Entry
             |> Ash.Query.sort(:number)
             |> Ash.Query.load([:same, :different, :midnight])
             |> Ash.read!()

    assert DateTime.to_time(midnight) == ~T[00:00:00]
  end

  test "null identity values do not conflict" do
    :ok = AshMongoDB.Schema.ensure_indexes(Entry)
    opts = [upsert?: true, upsert_identity: :external_id, upsert_fields: [:amount]]
    entry(1, 2, opts)
    entry(2, 3, opts)
    assert Ash.count!(Entry) == 2
  end

  test "simple unique index, invalid migration result and retry" do
    alias AshMongoDB.Schema
    :ok = Schema.ensure_indexes(Author, [[name: "by_score", key: [score: 1]]])
    Ash.create!(Author, %{name: "only"})
    assert {:error, _} = Ash.create(Author, %{name: "only"})
    assert {:error, :invalid_migration_result} = Schema.migrate(TestRepo, 10, fn _, _ -> nil end)
    assert {:ok, :applied} = Schema.migrate(TestRepo, 10, fn _, _ -> :ok end)

    assert {:ok, :checked} =
             Ash.transaction(Entry, fn ->
               assert_raise ArgumentError, fn ->
                 Schema.migrate(TestRepo, 11, fn _, _ -> :ok end)
               end

               :checked
             end)
  end

  test "multi-record upsert expressions see each row's incoming amount" do
    entry(1, 2)
    input = [%{account: "a", number: 1, amount: 9}, %{account: "a", number: 2, amount: 5}]
    assert %{status: :success} = Ash.bulk_create!(input, Entry, :add, return_errors?: true)
    assert get(1).amount == 11
    assert get(2).amount == 5
  end

  test "incoming row outside partial index never overwrites an active record" do
    :ok = AshMongoDB.Schema.ensure_indexes(Entry)
    entry(1, 9)

    Ash.create!(Entry, %{account: "b", number: 1, amount: 2, active: false},
      upsert?: true,
      upsert_identity: :active_number,
      upsert_fields: [:amount]
    )

    assert get(1).amount == 9
    assert Ash.count!(Entry) == 2
  end

  test "atomic multi-row writes return composite key records" do
    for n <- 1..3, do: entry(n, 0)
    q = Ash.Query.filter(Entry, number > 1)
    opts = [strategy: :atomic, return_records?: true, return_errors?: true]

    assert %{records: [%{amount: 9}, %{amount: 9}]} =
             Ash.bulk_update!(q, :update, %{amount: 9}, opts)

    assert %{records: [_, _]} = Ash.bulk_destroy!(q, :destroy, %{}, opts)
    assert [%{number: 1}] = Ash.read!(Entry)
  end
end
