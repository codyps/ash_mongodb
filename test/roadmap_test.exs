defmodule RoadmapTest do
  use ExUnit.Case, async: true
  require Ash.Query

  setup do
    :ok = AshMongoDB.Sandbox.checkout()
  end

  test "distinct lists preserve sorted first occurrences, matching Ash ETS empty semantics" do
    a = Ash.create!(Author, %{name: "A"})

    q =
      Author
      |> Ash.Query.aggregate(:ordered, :list, :posts,
        field: :likes,
        uniq?: true,
        query: [sort: [likes: :desc]],
        default: [-1]
      )

    assert %{ordered: []} = Ash.read_one!(q).aggregates
    for n <- [3, 5, 3, 9, 1, 5], do: Ash.create!(Post, %{author_id: a.id, likes: n})
    assert %{ordered: [9, 5, 3, 1]} = Ash.read_one!(q).aggregates
  end

  test "related aggregates share identical inputs" do
    a = Ash.create!(Author, %{name: "A"})
    for n <- [1, 2, 3], do: Ash.create!(Post, %{author_id: a.id, likes: n})

    q =
      Author
      |> Ash.Query.aggregate(:s, :sum, :posts, field: :likes)
      |> Ash.Query.aggregate(:m, :max, :posts, field: :likes)

    {:ok, p} = AshMongoDB.pipeline(q)
    assert Enum.count(p, &Map.has_key?(&1, "$lookup")) == 1
    assert %{s: 6, m: 3} = Ash.read_one!(q).aggregates
  end

  test "optimistic locks prevent lost updates" do
    old = Ash.create!(Inventory, %{})
    assert %{revision: 2} = Ash.update!(old, %{tags: ["new"]}, action: :edit)
    assert {:error, err} = Ash.update(old, %{tags: ["stale"]}, action: :edit)
    assert Exception.message(err) =~ ~r/stale/i
    assert Ash.get!(Inventory, old.id).tags == ["new"]
  end

  test "concurrent edits can only claim a revision once" do
    row = Ash.create!(Inventory, %{})

    results =
      for i <- 1..3,
          do: Task.async(fn -> Ash.update(row, %{tags: [to_string(i)]}, action: :edit) end)

    assert Enum.count(Task.await_many(results), &match?({:ok, _}, &1)) == 1
    assert Ash.get!(Inventory, row.id).revision == 2
  end

  test "unsupported casts fail explicitly" do
    assert_raise ArgumentError, ~r/unsupported MongoDB cast/, fn ->
      AshMongoDB.Pipeline.scalar(Inventory, %Ash.Query.Function.Type{
        arguments: [1, Ash.Type.Time]
      })
    end
  end

  test "array, positional and nested map changes compose on stale inputs" do
    row =
      Ash.create!(Inventory, %{
        details: %{"keep" => 1},
        lines: [%{"sku" => "A"}, %{"sku" => "B"}, %{"sku" => "A"}]
      })

    changed = Ash.update!(row, %{tag: "$literal"}, action: :patch)
    assert changed.tags == ["$literal"]
    assert changed.details == %{"keep" => 1, "nested" => %{"status" => "$literal"}}
    assert Enum.map(changed.lines, & &1["done"]) == [true, nil, true]
    refute AshMongoDB.changed?(Ash.update!(row, %{tag: "$literal"}, action: :patch))
    assert %{tags: ["$literal", "extra"]} = Ash.update!(row, %{}, action: :append)

    assert %{tags: ["first", "extra"], details: %{"keep" => 1} = d} =
             Ash.update!(row, %{}, action: :replace)

    refute Map.has_key?(d, "nested")

    assert [%{tags: ["first"]}] =
             Ash.bulk_update!(Inventory, :remove, %{}, strategy: :atomic, return_records?: true).records
  end

  test "compound case folding preserves numeric components" do
    :ok = AshMongoDB.Schema.ensure_indexes(Inventory)
    Ash.create!(Inventory, %{label: "reserved", zone: 16})
    Ash.create!(Inventory, %{label: "reserved", zone: 17})
    assert {:error, %Ash.Error.Invalid{}} = Ash.create(Inventory, %{label: "reserved", zone: 18})
    row = Ash.create!(Inventory, %{label: "River", zone: 2})
    Ash.create!(Inventory, %{label: "river", zone: 3})

    found =
      Ash.create!(Inventory, %{label: "RIVER", zone: 2, tags: ["ok"]},
        upsert?: true,
        upsert_identity: :unique_item,
        upsert_fields: [:tags]
      )

    assert found.id == row.id
    assert found.tags == ["ok"]
    refute Ash.DataLayer.prefer_transaction?(Inventory)
  end

  test "nilification and reference messages" do
    folder = Ash.create!(Folder, %{})
    linked = Ash.create!(FolderItem, %{link_id: folder.id})
    block = Ash.create!(FolderItem, %{bookmark_id: folder.id})
    assert {:error, e} = Ash.destroy(folder)
    assert Exception.message(e) =~ "remove the bookmarks first"
    assert Ash.get!(FolderItem, linked.id).link_id == folder.id
    Ash.destroy!(block)
    Ash.destroy!(folder)
    assert is_nil(Ash.get!(FolderItem, linked.id).link_id)
  end

  test "case-insensitive literal comparisons support accents and escape metacharacters" do
    Ash.create!(Entry, %{account: "1", number: 1, handle: "Zoë.*"})
    assert [_] = Ash.read!(Ash.Query.filter(Entry, handle == "ZOË.*"))

    assert [_] =
             Ash.read!(
               Ash.Query.filter(Entry, handle in ["Z", "ZOË.*"] and contains(handle, "OË."))
             )

    assert [] = Ash.read!(Ash.Query.filter(Entry, handle == "Z.*"))
    assert [] = Ash.read!(Ash.Query.filter(Entry, handle != "zoË.*"))
  end
end
