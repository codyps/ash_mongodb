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

  test "authorization disabled preserves private, sensitive and policy-protected fields" do
    first =
      Ash.create!(AuditItem, %{secret: "old-sensitive", guarded: "old-guarded", value: 2},
        authorize?: false
      )

    assert :internal in write_result(first).changed_fields
    second = Ash.update!(first, %{secret: "x", guarded: "y", value: 3}, authorize?: false)

    assert write_result(second).previous_values == %{
             secret: "old-sensitive",
             guarded: "old-guarded",
             value: 2
           }

    assert changed?(second, :secret)
    assert changed?(second, :guarded)
    refute inspect(write_result(second)) =~ "old-sensitive"
  end

  test "field policies are applied before metadata is attached, including conditions on the returned row" do
    first =
      Ash.create!(
        AuditItem,
        %{
          secret: "old-sensitive",
          guarded: "old-forbidden",
          restricted: "old-restricted",
          conditional: "old-conditional",
          value: 1
        },
        authorize?: false
      )

    attrs = %{
      guarded: "new-forbidden",
      restricted: "new-restricted",
      conditional: "new-conditional",
      secret: "new-sensitive",
      value: 2
    }

    row = Ash.update!(first, attrs, actor: %{level: 1, admin: false}, authorize?: true)

    for field <- [:guarded, :restricted, :conditional] do
      assert %Ash.ForbiddenField{} = Map.fetch!(row, field)
      assert changed?(row, field) == nil
      refute field in write_result(row).changed_fields
    end

    assert write_result(row).previous_values == %{secret: "old-sensitive", value: 1}

    refute_metadata(
      row,
      ~w(old-forbidden old-restricted old-conditional new-forbidden new-restricted new-conditional)
    )

    allowed =
      Ash.update!(row, %{restricted: "third", conditional: "third"},
        actor: %{level: 2, admin: true},
        authorize?: true
      )

    assert changed?(allowed, :restricted)
    assert changed?(allowed, :conditional)

    assert write_result(allowed).previous_values == %{
             restricted: "new-restricted",
             conditional: "new-conditional"
           }

    refute_metadata(allowed, ["new-forbidden"])
  end

  defp refute_metadata(row, values) do
    for term <- [row.__meta__, row.__metadata__, write_result(row)], value <- values do
      assert :nomatch == :binary.match(:erlang.term_to_binary(term), value)
    end
  end

  test "updates compare the stored image even when the input is stale" do
    a = Ash.create!(Author, %{name: "a", score: 1})
    b = Ash.update!(a, %{name: "b", score: 2})
    assert write_result(b).previous_values == %{score: 1}
    assert :name in write_result(b).changed_fields
    assert outcome(Ash.update!(a, %{score: 2})) == :unchanged
    row = Ash.update!(a, %{}, action: :bump)
    assert row.score == 4

    assert %{operation: :update, outcome: :updated, previous_values: %{score: 2}} =
             write_result(row)

    deleted = Ash.destroy!(row, return_destroyed?: true)
    assert %{operation: :destroy, outcome: :deleted, deleted_count: 1} = write_result(deleted)
  end

  test "integer arithmetic tracks exact pre-images across zero, negative and nullable cases" do
    row = Ash.create!(Author, %{name: "arith", score: 2_147_483_647})
    bumped = Ash.update!(row, %{}, action: :bump)
    assert bumped.score == 2_147_483_649
    same = Ash.update!(row, %{by: 0}, action: :subtract)
    assert outcome(same) == :unchanged
    assert same.score == bumped.score
    sub = Ash.update!(row, %{by: 5}, action: :subtract)
    assert sub.score == 2_147_483_644
    assert write_result(sub).previous_values == %{score: bumped.score}
    assert Ash.get!(Author, row.id).score == sub.score
    empty = Ash.create!(Author, %{name: "empty", score: nil})
    result = Ash.update!(empty, %{}, action: :bump)
    assert result.score == nil
    assert outcome(result) == :unchanged
  end

  test "returning bulk updates keep exact values, including mixed batches and no-ops" do
    opts = [strategy: :atomic] ++ @opts
    Ash.create!(Author, %{name: "large", score: 2_147_483_647})
    Ash.create!(Author, %{name: "small", score: -2})

    bumped = Ash.bulk_update!(Author, :bump, %{}, opts)

    assert Enum.sort(Enum.map(bumped.records, &{&1.name, &1.score})) ==
             [{"large", 2_147_483_649}, {"small", 0}]

    for row <- bumped.records do
      assert write_result(row).previous_values == %{score: row.score - 2}
      assert Ash.get!(Author, row.id).score == row.score
    end

    assert %{unchanged: 2} = bulk_summary(Ash.bulk_update!(Author, :subtract, %{by: 0}, opts))
    Ash.create!(Author, %{name: "empty", score: nil})
    mixed = Ash.bulk_update!(Author, :subtract, %{by: 1}, opts)
    assert %{updated: 2, unchanged: 1} = bulk_summary(mixed)

    assert Enum.sort(Enum.map(mixed.records, &{&1.name, &1.score})) ==
             [{"empty", nil}, {"large", 2_147_483_648}, {"small", -1}]

    literal = Ash.bulk_update!(Author, :update, %{score: -1}, opts)
    assert %{updated: 2, unchanged: 1} = bulk_summary(literal)

    for row <- literal.records do
      assert row.score == -1
      assert Ash.get!(Author, row.id).name == row.name
    end
  end

  test "concurrent increments each report their own pre-image" do
    a = Ash.create!(Author, %{name: "counter"})

    rows =
      1..8
      |> Enum.map(fn _ -> Task.async(fn -> Ash.update!(a, %{}, action: :bump) end) end)
      |> Task.await_many()

    assert Enum.sort(Enum.map(rows, & &1.score)) == Enum.to_list(2..16//2)
    for row <- rows, do: assert(write_result(row).previous_values == %{score: row.score - 2})
  end

  test "atomic query writes and heterogeneous batches track each stored row" do
    a = Ash.create!(Author, %{name: "a", score: 1})
    b = Ash.create!(Author, %{name: "b", score: 2})

    result =
      Ash.update_many!(
        [{b.id, %{score: 2}}, {a.id, %{score: 3}}],
        Author,
        :update,
        [strategy: :atomic] ++ @opts
      )

    assert %{updated: 1, unchanged: 1} = bulk_summary(result)
    opts = [strategy: :atomic] ++ @opts
    updates = Ash.bulk_update!(Author, :bump, %{}, opts)
    assert %{updated: 2} = bulk_summary(updates)

    for row <- updates.records,
        do: assert(write_result(row).previous_values.score == row.score - 2)

    deletes = Ash.bulk_destroy!(Author, :destroy, %{}, opts)
    assert %{deleted: 2, failed: 0} = bulk_summary(deletes)
    for row <- deletes.records, do: assert(write_result(row).previous_values.score == row.score)
  end
end
