defmodule WriteResultTest do
  use ExUnit.Case, async: true
  import AshMongoDB
  alias AshMongoDB.{Schema, Sandbox, WriteResult}

  setup do
    :ok = Sandbox.checkout()
    :ok = Schema.ensure_indexes(Author)
  end

  @opts [return_records?: true, return_errors?: true]
  @upsert [upsert?: true, upsert_identity: :unique_name, upsert_fields: [:score]]

  test "create and upsert metadata belongs to the write and disappears on reload" do
    row = Ash.create!(Author, %{name: "one", score: 4})

    assert %WriteResult{
             operation: :create,
             outcome: :inserted,
             inserted_id: id,
             acknowledged?: true,
             matched_count: 0,
             modified_count: 0,
             previous_values: nil
           } = write_result(row)

    assert row.id == id
    assert changed?(row, :name)
    refute changed?(row, :absent)
    assert is_nil(write_result(Ash.get!(Author, id)))
    change = Ash.create!(Author, %{name: "one", score: 6}, @upsert)

    assert %WriteResult{
             operation: :upsert,
             outcome: :updated,
             matched_count: 1,
             modified_count: 1,
             changed_fields: [:score],
             previous_values: %{score: 4}
           } = write_result(change)

    assert changed?(change, :name) === false
    assert changed?(change, :score)
    same = Ash.create!(Author, %{name: "one", score: 6}, @upsert)
    assert outcome(same) == :unchanged
    assert changed?(same) === false
    assert write_result(same).changed_fields == []
  end

  test "bulk outcomes preserve original input positions and distinguish missing returns" do
    Ash.create!(Author, %{name: "one"})
    rows = [%{name: "one", score: 3}, %{name: "two", score: 2}, %{name: "one", score: 3}]
    result = Ash.bulk_create!(rows, Author, :create, [sorted?: true] ++ @opts ++ @upsert)

    assert %{inserted: 1, updated: 1, unchanged: 1, skipped: 0, deleted: 0, failed: 0} =
             bulk_summary(result)

    assert Enum.map(result.records, &write_result(&1).input_index) == [0, 1, 2]

    assert %{inserted: nil, failed: 0} =
             bulk_summary(Ash.bulk_create!([%{name: "three"}], Author, :create))

    assert %{failed: 1} =
             bulk_summary(
               Ash.bulk_create([%{name: "one"}], Author, :create, return_errors?: true)
             )
  end

  test "skipped upsert includes the reason and composite identities remain structured" do
    attrs = %{account: "a", number: 2, amount: 1}
    row = Ash.create!(Entry, attrs)
    assert write_result(row).inserted_id == %{account: "a", number: 2}
    skip = Ash.create!(Entry, attrs, action: :highest, return_skipped_upsert?: true)

    assert %{
             skip_reason: :condition_not_met,
             outcome: :skipped,
             changed?: false,
             matched_count: 1,
             modified_count: 0
           } = write_result(skip)
  end
end
