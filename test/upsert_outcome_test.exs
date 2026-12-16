defmodule UpsertOutcomeTest do
  use ExUnit.Case, async: true
  alias AshMongoDB.{Schema, Sandbox}
  import AshMongoDB, only: [upsert_changed?: 1]

  @opts [upsert?: true, upsert_identity: :unique_name, upsert_fields: [:score]]
  @bulk [return_records?: true, return_errors?: true, sorted?: true]

  setup do
    :ok = Sandbox.checkout()
    :ok = Schema.ensure_indexes(Author)
  end

  defp outcome(row), do: {Ash.Resource.get_metadata(row, :upsert_action), upsert_changed?(row)}

  test "matches with equal values are distinguishable from updates, inserts and ordinary reads" do
    create = fn score -> Ash.create!(Author, %{name: "same", score: score}, @opts) end
    first = create.(4)
    assert {:create, true} == outcome(first)
    same = create.(4)
    assert first.id == same.id
    assert {:update, false} == outcome(same)
    assert Ash.Resource.get_metadata(same, :upsert_changed?) === false
    assert {:update, true} == outcome(create.(7))
    assert {:update, false} == outcome(create.(7))
    assert %{score: 7} = stored = Ash.get!(Author, first.id)
    assert is_nil(upsert_changed?(stored))
    assert is_nil(upsert_changed?(Ash.create!(Author, %{name: "ordinary"})))
  end

  test "compare only persisted fields, normalizing BSON dates, nested maps and decimals" do
    opts = [upsert?: true, upsert_fields: [:posted, :price, :data]]

    attrs = %{
      account: "a",
      number: 1,
      amount: 3,
      posted: ~D[2026-01-02],
      price: "12.50",
      data: %{label: "one"}
    }

    assert {:create, true} == outcome(Ash.create!(Entry, attrs, opts))
    matched = Ash.create!(Entry, %{attrs | amount: 42}, opts)
    assert {:update, false} == outcome(matched)
    assert matched.amount == 3
    assert {:update, true} == outcome(Ash.create!(Entry, %{attrs | data: %{label: "two"}}, opts))
    assert Ash.get!(Entry, %{account: "a", number: 1}).data == %{"label" => "two"}
  end

  test "unchanged primary-key upserts and omitted writes are no-ops" do
    row = Ash.create!(Author, %{name: "before", score: 10})
    attrs = %{name: "ignored", score: 10}

    result =
      Author
      |> Ash.Changeset.for_create(:create, attrs)
      |> Ash.Changeset.force_change_attribute(:id, row.id)
      |> Ash.create!(upsert?: true, upsert_fields: [:score])

    assert result.name == "before"
    assert {:update, false} == outcome(result)

    ignored =
      Ash.create!(Author, %{name: "before", score: 99}, Keyword.put(@opts, :upsert_fields, []))

    assert ignored.score == 10
    assert {:update, false} == outcome(ignored)
  end

  test "concurrent identical writes report only the one that changed the value" do
    row = Ash.create!(Author, %{name: "same", score: 1})
    # Exercise the single MongoDB operation directly. An outer Ash transaction
    # can abort competing writers with a write conflict.
    changeset =
      Author
      |> Ash.Changeset.for_create(:create, %{name: "same", score: 2})
      |> Ash.Changeset.force_change_attribute(:id, row.id)

    results =
      for _ <- 1..4 do
        Task.async(fn ->
          {:ok, record} = Ash.DataLayer.upsert(Author, changeset, [:id])
          record
        end)
      end
      |> Task.await_many()

    assert Enum.count(results, &upsert_changed?/1) == 1
    assert Enum.all?(results, &(&1.score == 2))
  end

  test "atomic results and skipped conditions use actual stored values" do
    attrs = %{account: "a", number: 1, amount: 5}
    assert {:create, true} == outcome(Ash.create!(Entry, attrs, action: :add))
    assert {:update, false} == outcome(Ash.create!(Entry, %{attrs | amount: 0}, action: :add))
    assert {:update, true} == outcome(Ash.create!(Entry, attrs, action: :add))
    skipped = Ash.create!(Entry, attrs, action: :highest, return_skipped_upsert?: true)
    assert skipped.amount == 10
    assert Ash.Resource.get_metadata(skipped, :upsert_skipped)
    assert upsert_changed?(skipped) === false
    assert {:update, true} == outcome(Ash.create!(Entry, %{attrs | amount: 11}, action: :highest))
  end

  test "nullable and out-of-scope identity inserts report creation" do
    :ok = Schema.ensure_indexes(Entry)

    for {identity, n} <- [external_id: 1, active_number: 2] do
      row =
        Ash.create!(Entry, %{account: "a", number: n, active: false},
          upsert?: true,
          upsert_identity: identity,
          upsert_fields: [:amount]
        )

      assert {:create, true} == outcome(row)
    end
  end

  test "a single batch reports insert, no-op and update independently" do
    Ash.create!(Author, %{name: "B", score: 2})
    Ash.create!(Author, %{name: "C", score: 0})
    attrs = [%{name: "A", score: 1}, %{name: "B", score: 2}, %{name: "C", score: 3}]
    %{records: rows} = Ash.bulk_create!(attrs, Author, :create, @opts ++ @bulk)
    assert Enum.map(rows, &outcome/1) == [create: true, update: false, update: true]
    %{records: rows} = Ash.bulk_create!(attrs, Author, :create, @opts ++ @bulk)
    assert Enum.map(rows, &upsert_changed?/1) == [false, false, false]
  end

  test "repeated input keys compare against the preceding write" do
    attrs = for score <- [1, 1, 2, 2], do: %{name: "same", score: score}
    %{records: rows} = Ash.bulk_create!(attrs, Author, :create, @opts ++ @bulk)

    assert Enum.map(rows, &outcome/1) == [
             create: true,
             update: false,
             update: true,
             update: false
           ]

    # Ash may reload a shared primary key to its final value after the batch.
    assert Enum.map(rows, &Ash.Resource.get_metadata(&1, :bulk_create_index)) == [0, 1, 2, 3]
    assert [%{score: 2}] = Ash.read!(Author)
  end

  test "conditional bulk upserts distinguish skipped records from writes" do
    Ash.create!(Entry, %{account: "a", number: 1, amount: 4})
    attrs = for n <- [1, 2], do: %{account: "a", number: n, amount: 2}

    %{records: [skipped, created]} =
      Ash.bulk_create!(attrs, Entry, :highest, [return_skipped_upsert?: true] ++ @bulk)

    assert upsert_changed?(skipped) === false
    assert {:create, true} == outcome(created)
  end
end
