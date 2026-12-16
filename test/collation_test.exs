defmodule CollationTest do
  use ExUnit.Case, async: true
  @opts [upsert?: true, upsert_identity: :unique_handle, upsert_fields: [:score]]
  setup do
    :ok = AshMongoDB.Sandbox.checkout()
    :ok = AshMongoDB.Schema.ensure_indexes(Handle)
  end

  test "uniqueness, accents and tracked conflicts" do
    row = Ash.create!(Handle, %{handle: "Zoë", score: 1})
    assert {:error, _} = Ash.create(Handle, %{handle: "ZOË"})
    Ash.create!(Handle, %{handle: "Zoe"})
    updated = Ash.create!(Handle, %{handle: "zoë", score: 2}, @opts)
    assert updated.id == row.id
    assert updated.handle == "Zoë"
    assert AshMongoDB.outcome(updated) == :updated
    assert Ash.count!(Handle) == 2
  end

  test "ordered bulk upserts recognize equivalent keys" do
    result =
      Ash.bulk_create!(
        [%{handle: "Ab", score: 1}, %{handle: "AB", score: 2}, %{handle: "ab", score: 2}],
        Handle,
        :create,
        @opts ++ [return_records?: true, sorted?: true]
      )

    assert [:inserted, :updated, :unchanged] == Enum.map(result.records, &AshMongoDB.outcome/1)
    assert Ash.count!(Handle) == 1
  end

  test "guards remain case sensitive" do
    Ash.create!(Handle, %{handle: "alpha", score: 1})

    row =
      Ash.create!(Handle, %{handle: "ALPHA", score: 2},
        action: :guarded,
        return_skipped_upsert?: true
      )

    assert row.score == 1
    assert Ash.count!(Handle) == 1
  end
end
