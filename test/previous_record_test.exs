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

  test "atomic changes follow row policy transitions and expose changed private values" do
    first = Ash.create!(AuditItem, @old, authorize?: false)
    row = Ash.update!(first, %{}, [action: :promote] ++ @auth)
    assert row.internal == "revised"
    assert changed?(row, :internal)
    assert write_result(row).previous_values.internal == "hidden"
    assert row.conditional == "denied-condition"
    assert previous_record(row).conditional == row.conditional
    denied = Ash.update!(row, %{}, [action: :promote] ++ @auth)
    assert %Ash.ForbiddenField{} = denied.conditional
    assert %Ash.ForbiddenField{} = previous_record(denied).conditional
    refute_bytes(denied, ["denied-condition", "denied-guard", "denied-admin"])
  end

  test "upsert outcomes preserve the actual matched document and filter skipped results" do
    opts = [action: :higher, return_skipped_upsert?: true] ++ @auth
    attrs = Map.put(@old, :lookup, "one")
    first = Ash.create!(AuditItem, attrs, opts)
    assert previous_record(first) == nil
    skipped = Ash.create!(AuditItem, attrs, opts)
    assert outcome(skipped) == :skipped
    assert previous_record(skipped).value == 1
    assert write_result(skipped).previous_values == %{}
    refute_bytes(skipped, ["denied-condition", "denied-guard", "denied-admin"])

    updated =
      Ash.create!(
        AuditItem,
        %{attrs | guarded: "next-hidden", conditional: "next-denied", value: 3},
        opts
      )

    assert outcome(updated) == :updated
    assert previous_record(updated).id == first.id
    assert write_result(updated).previous_values == %{value: 1}

    refute_bytes(updated, [
      "denied-condition",
      "denied-guard",
      "denied-admin",
      "next-hidden",
      "next-denied"
    ])

    same =
      Ash.create!(
        AuditItem,
        %{lookup: "one", value: 3},
        [upsert?: true, upsert_identity: :lookup_key, upsert_fields: [:value]] ++ @auth
      )

    assert outcome(same) == :unchanged
    assert previous_record(same).value == 3
    refute_bytes(same, ["next-hidden", "next-denied", "denied-admin"])
  end

  @bulk [return_records?: true, return_errors?: true] ++ @auth
  test "atomic bulk updates and destroys authorize each snapshot independently" do
    for i <- [1, 2], do: Ash.create!(AuditItem, %{@old | value: i}, authorize?: false)
    opts = [strategy: :atomic] ++ @bulk

    bulk =
      Ash.bulk_update!(
        AuditItem,
        :update,
        %{guarded: "batch-hidden", conditional: "batch-condition"},
        opts
      )

    assert [denied, allowed] = Enum.sort_by(bulk.records, & &1.value)
    assert %Ash.ForbiddenField{} = previous_record(denied).conditional
    assert "denied-condition" == previous_record(allowed).conditional
    assert changed?(allowed, :conditional)

    refute_bytes(denied, [
      "denied-guard",
      "denied-admin",
      "denied-condition",
      "batch-condition",
      "batch-hidden"
    ])

    refute_bytes(allowed, ["denied-guard", "denied-admin", "batch-hidden"])
    deleted = Ash.bulk_destroy!(AuditItem, :destroy, %{}, opts)
    assert [denied, allowed] = Enum.sort_by(deleted.records, & &1.value)
    assert %Ash.ForbiddenField{} = previous_record(denied).conditional
    assert "batch-condition" == previous_record(allowed).conditional
    refute_bytes(denied, ["batch-condition", "batch-hidden", "denied-admin"])
  end

  test "bulk upserts and selected atomic updates never carry forbidden data" do
    attrs = Map.put(@old, :lookup, "one")
    Ash.create!(AuditItem, attrs, authorize?: false)

    opts =
      [
        upsert?: true,
        upsert_identity: :lookup_key,
        upsert_fields: [:guarded, :value],
        sorted?: true
      ] ++ @bulk

    assert [row, inserted] =
             Ash.bulk_create!(
               [%{attrs | value: 4, guarded: "batch-hidden"}, %{attrs | lookup: "two"}],
               AuditItem,
               :create,
               opts
             ).records

    assert previous_record(row).value == 1
    assert is_nil(previous_record(inserted))
    refute_bytes(row, ["denied-guard", "denied-condition", "denied-admin", "batch-hidden"])

    for updated <-
          Ash.bulk_update!(
            AuditItem,
            :update,
            %{secret: "changed"},
            [strategy: :atomic, select: [:value]] ++ @bulk
          ).records do
      assert %Ash.NotLoaded{} = previous_record(updated).secret

      refute_bytes(updated, [
        "denied-guard",
        "denied-condition",
        "denied-admin",
        "batch-hidden",
        "old-sensitive"
      ])
    end
  end

  test "reauthorizing an unrestricted write with Ash.load also scrubs its stored context" do
    original = Ash.create!(AuditItem, @old, authorize?: false)

    writer =
      Ash.update!(
        original,
        %{
          guarded: "other-hidden",
          restricted: "other-admin",
          conditional: "other-condition",
          secret: "ok"
        },
        authorize?: false
      )

    assert previous_record(writer).guarded == "denied-guard"
    reader = Ash.load!(writer, [:guarded, :restricted, :conditional, :secret], @auth)
    assert %Ash.ForbiddenField{} = reader.guarded
    assert %Ash.ForbiddenField{} = previous_record(reader).guarded
    assert previous_record(reader).secret == "old-sensitive"
    assert reader.__meta__.context.ash_mongodb.changed_fields == [:secret]
    refute_bytes(reader, ["denied-guard", "denied-admin", "denied-condition"])
    assert previous_record(Ash.reload!(writer, @auth)) == nil
    destroyed = Ash.destroy!(writer, [return_destroyed?: true] ++ @auth)
    refute_bytes(destroyed, ["denied-guard", "denied-admin", "denied-condition"])
  end

  test "explicit private_fields :hide applies even without an individual field policy" do
    row = Ash.create!(PrivateAuditItem, %{value: 1}, authorize?: false)
    assert row.internal == "private-policy-marker"
    updated = Ash.update!(row, %{value: 2}, @auth)

    [many] =
      Ash.update_many!(
        [{row.id, %{value: 3}}],
        PrivateAuditItem,
        :update,
        [strategy: :atomic] ++ @bulk
      ).records

    for result <- [updated, many] do
      assert %Ash.ForbiddenField{} = result.internal
      assert %Ash.ForbiddenField{} = previous_record(result).internal
      refute_bytes(result, ["private-policy-marker"])
    end
  end

  test "update_many selection also restricts the raw snapshot" do
    row = Ash.create!(AuditItem, @old, authorize?: false)

    [updated] =
      Ash.update_many!(
        [{row.id, %{value: 2}}],
        AuditItem,
        :update,
        [strategy: :atomic, select: [:value]] ++ @bulk
      ).records

    assert previous_record(updated).value == 1
    assert %Ash.NotLoaded{} = previous_record(updated).secret
    refute_bytes(updated, ["denied-guard", "denied-admin", "denied-condition", "old-sensitive"])
  end

  test "heterogeneous updates scrub each result and can change visibility independently" do
    first = Ash.create!(AuditItem, @old, authorize?: false)
    second = Ash.create!(AuditItem, @old, authorize?: false)

    rows =
      Ash.update_many!(
        [
          {first.id, %{value: 2, guarded: "never-first"}},
          {second.id, %{value: 3, guarded: "never-second"}}
        ],
        AuditItem,
        :update,
        [strategy: :atomic] ++ @bulk
      ).records

    assert [allowed, denied] = Enum.sort_by(rows, & &1.value)
    assert %Ash.ForbiddenField{} = denied.conditional
    assert %Ash.ForbiddenField{} = allowed.guarded
    assert previous_record(allowed).conditional == "denied-condition"
    assert %Ash.ForbiddenField{} = previous_record(denied).conditional
    refute_bytes(allowed, ["denied-guard", "denied-admin", "never-first"])
    refute_bytes(denied, ["denied-guard", "denied-admin", "denied-condition", "never-second"])
  end

  test "a policy whose deciding attribute is excluded cannot stash forbidden values" do
    row = Ash.create!(AuditItem, @old, authorize?: false)

    result =
      row
      |> Ash.Changeset.for_update(:update, %{conditional: "denied-next"}, @auth)
      |> Ash.Changeset.select([:conditional])
      |> Ash.update!(@auth)

    assert %Ash.ForbiddenField{} = result.conditional
    assert %Ash.ForbiddenField{} = previous_record(result).conditional
    refute_bytes(result, ["denied-guard", "denied-admin", "denied-condition", "old-sensitive"])
  end
end
