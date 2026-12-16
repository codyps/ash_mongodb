defmodule EmbeddedQueryTest do
  use ExUnit.Case, async: true
  require Ash.Query
  import Ash.Expr

  setup do
    :ok = AshMongoDB.Sandbox.checkout()

    row =
      Ash.create!(Inventory, %{
        tags: ["a", "b"],
        details: %{"discount" => nil},
        lines: [%{"price" => 3, "qty" => 2}, %{"price" => 5, "qty" => 1}]
      })

    %{row: row}
  end

  test "same element predicates and null vs absent" do
    assert [] ==
             Ash.read!(
               Ash.Query.filter(
                 Inventory,
                 elem_match(lines, item_field("price") > 4 and item_field("qty") > 1)
               )
             )

    assert [_] = Ash.read!(Ash.Query.filter(Inventory, array_any(lines, item_field("price") > 4)))
    assert [_] = Ash.read!(Ash.Query.filter(Inventory, array_every(lines, item_field("qty") > 0)))
    assert [_] = Ash.read!(Ash.Query.filter(Inventory, contains_all(tags, ["b", "a"])))

    assert [_] =
             Ash.read!(
               Ash.Query.filter(
                 Inventory,
                 missing(details[:other]) and bson_type(details[:discount]) == "null"
               )
             )
  end

  test "scalar equality uses indexable paths without matching nested arrays" do
    Ash.create!(Inventory, %{details: %{"code" => [4]}, lines: [%{"price" => [5], "qty" => 1}]})
    Ash.create!(Inventory, %{details: %{"code" => 4}})

    q =
      Ash.Query.filter(
        Inventory,
        elem_match(lines, item_field("price") == 5 and item_field("qty") == 1)
      )

    assert {:ok, [%{"$match" => %{"lines" => %{"$elemMatch" => _}}} | _]} = AshMongoDB.pipeline(q)
    assert [_] = Ash.read!(q)

    :ok =
      AshMongoDB.Schema.ensure_indexes(Inventory, [
        [name: "item_pair", key: [{"lines.price", 1}, {"lines.qty", 1}]]
      ])

    assert %{multikey?: true} =
             AshMongoDB.Indexes.assert_uses_index(
               AshMongoDB.Native.read_options(q, hint: "item_pair"),
               "item_pair"
             )

    q = Ash.Query.filter(Inventory, details[:code] == 4)
    assert {:ok, [%{"$match" => %{"details.code" => _}} | _]} = AshMongoDB.pipeline(q)
    assert [_] = Ash.read!(q)
  end

  test "calculation over an array" do
    query =
      Inventory
      |> Ash.Query.calculate(
        :cost,
        :integer,
        expr(array_sum(lines, item_field("price") * item_field("qty")))
      )

    assert %{cost: 11} = Ash.read_one!(query).calculations
  end

  test "atomic prune, merge, bitwise and bounded sorted append", %{row: row} do
    assert %{
             lines: [%{"price" => 3}],
             tags: ["c", "b"],
             details: %{"done" => true, "discount" => nil},
             revision: 5
           } = Ash.update!(row, %{}, action: :prune)
  end

  test "project, filter and slice with scalar and document arrays" do
    q =
      Inventory
      |> Ash.Query.calculate(
        :prices,
        {:array, :integer},
        expr(array_map(lines, item_field("price")))
      )
      |> Ash.Query.calculate(
        :filtered,
        {:array, :string},
        expr(array_filter(tags, item_field([]) == "a"))
      )
      |> Ash.Query.calculate(:last, {:array, :string}, expr(array_push_bounded(tags, "z", -2)))
      |> Ash.Query.calculate(:flags, :integer, expr(bit_xor(bit_and(bit_not(revision), 7), 1)))
      |> Ash.Query.calculate(:clamped, :integer, expr(atomic_min(atomic_max(revision, 2), 5)))

    assert %{prices: [3, 5], filtered: ["a"], last: ["b", "z"], flags: 7, clamped: 2} =
             Ash.read_one!(q).calculations
  end

  test "empty arrays satisfy every and fail any" do
    row = Ash.create!(Inventory, %{})
    q = Ash.Query.filter(Inventory, id == ^row.id)
    assert [_] = Ash.read!(Ash.Query.filter(q, array_every(lines, item_field("qty") > 0)))
    assert [] = Ash.read!(Ash.Query.filter(q, array_any(lines, item_field("qty") > 0)))
  end
end
