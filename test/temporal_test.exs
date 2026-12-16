defmodule TemporalTest do
  use ExUnit.Case, async: true
  require Ash.Query
  @a ~U[2025-01-01 00:00:00.000001Z]
  @b ~U[2025-01-01 00:00:00.000002Z]
  @c ~U[2025-01-01 00:00:00.000003Z]
  @d ~U[2025-01-01 00:00:00.000004Z]
  setup do
    :ok = AshMongoDB.Sandbox.checkout()
    :ok = AshMongoDB.Schema.ensure_indexes(VersionedPrice)
  end

  defp at(time),
    do:
      VersionedPrice
      |> Ash.Query.as_of(time)
      |> Ash.Query.sort(:sku)
      |> Ash.read!()
      |> Enum.map(& &1.price)

  test "time travel reads, corrections, atomic changes and deletes" do
    a = Ash.create!(VersionedPrice, %{sku: "a", price: 1}, as_of: @a)
    assert at(@a) == [1]
    assert at(DateTime.add(@a, -1, :microsecond)) == []
    b = Ash.update!(a, %{price: 3}, as_of: @c)
    assert a.id == b.id
    assert at(@a) == [1]
    assert at(@c) == [3]
    Ash.update!(a, %{}, action: :bump, as_of: @b)
    assert at(@b) == [2]
    assert at(@c) == [3]
    Ash.destroy!(a, as_of: @d)
    assert at(@d) == []
    assert at(@c) == [3]
  end

  test "interval correction splits a version without overwriting either side" do
    a = Ash.create!(VersionedPrice, %{sku: "a", price: 1}, as_of: @a)
    Ash.update!(a, %{price: 2}, as_of: %Ash.Range{lower: @b, upper: @c})
    assert at(@a) == [1]
    assert at(@b) == [2]
    assert at(@c) == [1]
    Ash.destroy!(a, as_of: %Ash.Range{lower: @b, upper: @d})
    assert at(@b) == []
    assert at(@c) == []
    assert at(@d) == [1]
  end

  test "identity conflicts are scoped to overlapping versions and roll back" do
    a = Ash.create!(VersionedPrice, %{sku: "a", price: 1}, as_of: @a)
    assert {:error, _} = Ash.create(VersionedPrice, %{sku: "a", price: 2}, as_of: @b)
    b = Ash.create!(VersionedPrice, %{sku: "b", price: 2}, as_of: @a)
    assert {:error, _} = Ash.update(b, %{sku: "a"}, as_of: @b)
    assert at(@c) == [1, 2]
    Ash.destroy!(a, as_of: @c)
    Ash.create!(VersionedPrice, %{sku: "a", price: 4}, as_of: @c)
    assert at(@b) == [1, 2]
    assert at(@c) == [4, 2]
  end

  test "upserts find logical identities at the requested instant" do
    opts = [upsert?: true, upsert_identity: :unique_sku, upsert_fields: [:price]]
    a = Ash.create!(VersionedPrice, %{sku: "a", price: 1}, [as_of: @a] ++ opts)
    b = Ash.create!(VersionedPrice, %{sku: "a", price: 2}, [as_of: @b] ++ opts)
    assert a.id == b.id
    assert AshMongoDB.outcome(b) == :updated
    assert at(@a) == [1]
    assert at(@b) == [2]
    assert Ash.sum!(Ash.Query.as_of(VersionedPrice, @a), :price) == 1
    assert Ash.count!(VersionedPrice) == 1
  end

  test "bulk writes and aggregate reads use the same validity window" do
    rows = [%{sku: "a", price: 1}, %{sku: "b", price: 2}]
    opts = [return_records?: true, return_errors?: true]
    Ash.bulk_create!(rows, VersionedPrice, :create, [as_of: @a] ++ opts)
    assert at(@a) == [1, 2]
    updates = Ash.bulk_update!(VersionedPrice, :bump, %{}, [strategy: :atomic, as_of: @b] ++ opts)
    assert length(updates.records) == 2
    assert at(@a) == [1, 2]
    assert at(@b) == [2, 3]
    Ash.bulk_destroy!(VersionedPrice, :destroy, %{}, [strategy: :atomic, as_of: @c] ++ opts)
    assert at(@b) == [2, 3]
    assert at(@c) == []
  end

  test "an outer instant reaches nested exists, aggregates and relationship loads" do
    Ash.create!(CatalogItem, %{sku: "x"})
    price = Ash.create!(VersionedPrice, %{sku: "x", price: 1}, as_of: @a)
    Ash.update!(price, %{price: 2}, as_of: @b)

    q =
      CatalogItem
      |> Ash.Query.filter(exists(prices, price == 1))
      |> Ash.Query.load([:total, :prices])

    assert [%{total: 1, prices: [%{price: 1}]}] = Ash.read!(q, as_of: @a)
    assert [] = Ash.read!(q, as_of: @b)
    assert [%{total: 2}] = Ash.read!(CatalogItem, load: :total)
  end

  test "two writers cannot acquire one overlapping identity" do
    tasks =
      for n <- [1, 2],
          do:
            Task.async(fn -> Ash.create(VersionedPrice, %{sku: "race", price: n}, as_of: @a) end)

    results = Task.await_many(tasks)
    assert Enum.count(results, &match?({:ok, _}, &1)) == 1
    assert length(at(@a)) == 1
  end

  test "a future change and an explicit rollback preserve the active version" do
    a = Ash.create!(VersionedPrice, %{sku: "price", price: 4})
    future = DateTime.add(DateTime.utc_now(), 86400, :second)
    Ash.update!(a, %{price: 10}, as_of: future)
    assert Ash.get!(VersionedPrice, a.id).price == 4

    assert {:error, %Ash.Error.Unknown.UnknownError{error: "unknown error: :undo"}} =
             Ash.transaction(VersionedPrice, fn ->
               Ash.update!(a, %{price: 11}, as_of: future)
               assert at(future) == [11]
               Ash.DataLayer.rollback(VersionedPrice, :undo)
             end)

    assert at(future) == [10]
  end
end
