defmodule PreviousRecordTest do
  use ExUnit.Case, async: true
  import AshMongoDB
  @auth [authorize?: true, actor: %{level: 2, admin: false}]
  @old %{
    secret: "old-sensitive",
    guarded: "denied-guard",
    restricted: "denied-admin",
    conditional: "denied-condition",
    value: 1
  }
  setup do
    :ok = AshMongoDB.Sandbox.checkout()
    :ok
  end

  test "default snapshot contains private and sensitive attributes, with no recursive history" do
    row = Ash.create!(AuditItem, @old, authorize?: false)
    assert previous_record(row) == nil
    assert previous_record(Ash.get!(AuditItem, row.id, authorize?: false)) == nil
    updated = Ash.update!(row, %{secret: "next", guarded: "changed", value: 4}, authorize?: false)

    assert %AuditItem{
             secret: "old-sensitive",
             internal: "hidden",
             guarded: "denied-guard",
             value: 1
           } = old = previous_record(updated)

    assert old.id == row.id
    assert previous_record(old) == nil

    assert write_result(updated).previous_values == %{
             secret: "old-sensitive",
             guarded: "denied-guard",
             value: 1
           }

    for thing <- [old, updated, updated.__meta__, write_result(updated)],
        do: refute(inspect(thing) =~ "old-sensitive")

    again = Ash.update!(updated, %{value: 5}, authorize?: false)
    assert previous_record(again).value == 4
    refute_bytes(again, ["old-sensitive", "denied-guard"])
  end

  test "the stored image wins over stale input and optional lists restrict capture" do
    row = Ash.create!(Author, %{name: "first", score: 3})
    Ash.update!(row, %{score: 7})
    updated = Ash.update!(row, %{}, action: :bump)
    assert %Author{score: 7, name: %Ash.NotLoaded{}} = previous_record(updated)
    assert previous_record(updated).id == row.id
    assert write_result(updated).previous_values == %{score: 7}
  end

  test "selected attributes govern both the helper and raw metadata" do
    row = Ash.create!(AuditItem, @old, authorize?: false)

    result =
      row
      |> Ash.Changeset.for_update(:update, %{secret: "replacement", value: 4}, @auth)
      |> Ash.Changeset.select([:value])
      |> Ash.update!(@auth)

    assert %AuditItem{value: 1, secret: %Ash.NotLoaded{}, guarded: %Ash.NotLoaded{}} =
             previous_record(result)

    assert write_result(result).changed_fields == [:value]
    assert is_nil(changed?(result, :secret))
    refute_bytes(result, ["old-sensitive", "denied-guard", "denied-admin", "denied-condition"])
  end

  test "forbidden values are absent even for unchanged columns and previously unrestricted input" do
    row = Ash.create!(AuditItem, @old, authorize?: false)
    updated = Ash.update!(row, %{secret: "new-sensitive"}, @auth)

    assert %AuditItem{internal: "hidden", secret: "old-sensitive"} =
             old = previous_record(updated)

    for field <- [:guarded, :restricted, :conditional] do
      assert %Ash.ForbiddenField{original_value: nil} = Map.fetch!(old, field)
      assert %Ash.ForbiddenField{} = Map.fetch!(updated, field)
    end

    refute_bytes(updated, ["denied-guard", "denied-admin", "denied-condition"])
  end

  defp refute_bytes(row, values) do
    for term <- [row.__meta__, row.__metadata__, write_result(row), previous_record(row)],
        value <- values do
      assert :binary.match(:erlang.term_to_binary(term), value) == :nomatch
    end
  end
end
