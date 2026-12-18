defmodule OperationTest do
  use ExUnit.Case, async: true
  alias AshMongoDB.{Sandbox, Schema}
  alias Ash.Error.Changes.InvalidAttribute

  setup do
    :ok = Sandbox.checkout()
    :ok = Schema.ensure_indexes(Author)
  end

  test "unique indexes become invalid attributes on insert and atomic update" do
    Ash.create!(Author, %{name: "private value"})
    second = Ash.create!(Author, %{name: "other"})

    for result <- [
          Ash.create(Author, %{name: "private value"}),
          Ash.update(second, %{name: "private value"})
        ] do
      assert {:error, %Ash.Error.Invalid{errors: [%InvalidAttribute{field: :name} = error]}} =
               result

      refute Exception.message(error) =~ "private value"
    end

    assert Ash.get!(Author, second.id).name == "other"
  end

  test "bulk errors map identity fields and roll back earlier writes" do
    result = Ash.bulk_create([%{name: "x"}, %{name: "x"}], Author, :create, return_errors?: true)

    assert %{status: :error, error_count: 2} = result

    for error <- result.errors do
      assert %Ash.Error.Invalid{errors: [%InvalidAttribute{field: :name}]} = error
    end

    assert Ash.count!(Author) == 0
  end

  def handle_event(_, measurements, metadata, owner) when owner == self(),
    do: send(owner, {measurements, metadata})

  def handle_event(_, _, _, _), do: :ok

  test "operation telemetry reports duration and outcome without query literals" do
    handler = make_ref()

    :ok =
      :telemetry.attach(
        handler,
        [:ash_mongodb, :operation, :stop],
        &__MODULE__.handle_event/4,
        self()
      )

    on_exit(fn -> :telemetry.detach(handler) end)
    assert [] = Ash.read!(Author)

    assert_received {%{duration: duration},
                     %{operation: :read, resource: Author, status: :ok} = meta}

    assert duration > 0
    refute Map.has_key?(meta, :query)
    Ash.create!(Author, %{name: "x"})
    assert {:error, _} = Ash.create(Author, %{name: "x"})
    assert_received {_, %{operation: :create, status: :error}}
  end

  test "write observations report outcomes and retry attempts without document contents" do
    handler = make_ref()

    :ok =
      :telemetry.attach_many(
        handler,
        [[:ash_mongodb, :operation, :stop], [:ash_mongodb, :write, :retry]],
        &__MODULE__.handle_event/4,
        self()
      )

    on_exit(fn -> :telemetry.detach(handler) end)
    Ash.create!(Author, %{name: "private"})
    assert_received {%{inserted: 1}, %{operation: :create}}

    Ash.bulk_create!([%{name: "private", score: 0}, %{name: "other", score: 2}], Author, :create,
      upsert?: true,
      upsert_identity: :unique_name,
      upsert_fields: [:score],
      return_records?: true
    )

    assert_received {%{inserted: 1, unchanged: 1} = measures,
                     %{operation: :bulk_create} = metadata}

    refute inspect({measures, metadata}) =~ "private"

    alias AshMongoDB.Operation
    conflict = {:error, %Mongo.Error{code: 112, message: "private"}}
    callback = Operation.transaction_callback(Author, fn -> conflict end)
    assert ^conflict = callback.()
    refute_received {_, %{kind: :transaction}}
    assert ^conflict = Operation.run(Author, :update, callback)
    assert_received {%{attempt: 2, write_conflicts: 1}, %{kind: :transaction, resource: Author}}
    assert_received {%{write_conflicts: 1}, %{operation: :update, status: :error}}
  end

  test "required atomic attributes report the Ash field and leave the document intact" do
    a = Ash.create!(Author, %{name: "required"})

    assert {:error, %Ash.Error.Invalid{errors: [%Ash.Error.Changes.Required{field: :name}]}} =
             Ash.update(a, %{}, action: :require_name)

    assert Ash.get!(Author, a.id).name == "required"
  end

  test "fast update mode preserves the upsert outcome and returns fresh values" do
    a = Ash.create!(FastItem, %{id: 1, value: 5})

    for value <- 6..7 do
      row = Ash.update!(a, %{}, action: :bump)
      assert row.value == value
      assert is_nil(AshMongoDB.write_result(row))
    end

    upsert = Ash.create!(FastItem, %{id: 1, value: 7}, upsert?: true, upsert_fields: [:value])
    assert false == AshMongoDB.upsert_changed?(upsert)
    assert is_nil(AshMongoDB.previous_record(upsert))
    assert is_nil(AshMongoDB.write_result(upsert).previous_values)
    assert is_nil(upsert.__meta__.context.ash_mongodb.previous_record)

    result = Ash.bulk_update!(FastItem, :bump, %{}, strategy: :atomic, return_records?: true)
    assert [%{value: 8}] = result.records
    assert is_nil(AshMongoDB.bulk_summary(result).updated)
  end

  test "native counts include no-ops without returning records" do
    handler = make_ref()

    :ok =
      :telemetry.attach(
        handler,
        [:ash_mongodb, :write, :counts],
        &__MODULE__.handle_event/4,
        self()
      )

    on_exit(fn -> :telemetry.detach(handler) end)
    rows = for i <- 1..3, do: %{id: i, value: i}
    Ash.bulk_create!(rows, FastItem, :create)
    assert_received {%{inserted: 3}, %{operation: :create}}

    Ash.bulk_create!(
      [%{id: 1, value: 2}, %{id: 2, value: 2}, %{id: 4, value: 4}],
      FastItem,
      :create,
      upsert?: true,
      upsert_fields: [:value]
    )

    assert_received {%{inserted: 1, updated: 1, unchanged: 1}, %{operation: :upsert}}
    Ash.bulk_update!(FastItem, :update, %{value: 2}, strategy: :atomic)
    assert_received {%{updated: 2, unchanged: 2}, %{operation: :update}}

    changesets =
      for {id, value} <- [{1, 8}, {2, 2}],
          do: Ash.Changeset.for_update(Ash.get!(FastItem, id), :update, %{value: value})

    assert :ok = AshMongoDB.DataLayer.update_many(FastItem, changesets, return_records?: false)
    assert_received {%{updated: 1, unchanged: 1}, %{operation: :update}}
    Ash.bulk_destroy!(FastItem, :destroy, %{}, strategy: :atomic)
    assert_received {%{deleted: 4}, %{operation: :destroy}}
  end

  test "fallback counts preserve repeated upsert outcomes" do
    id = make_ref()

    :ok =
      :telemetry.attach(id, [:ash_mongodb, :write, :counts], &__MODULE__.handle_event/4, self())

    on_exit(fn -> :telemetry.detach(id) end)

    Ash.bulk_create!(
      [%{name: "A", score: 1}, %{name: "A", score: 2}, %{name: "A", score: 2}],
      Author,
      :create,
      upsert?: true,
      upsert_identity: :unique_name,
      upsert_fields: [:score]
    )

    assert_received {%{inserted: 1, updated: 1, unchanged: 1}, %{operation: :upsert}}
  end

  test "large values split commands while retaining order and rollback" do
    big = String.duplicate("x", 4_300_000)
    rows = for id <- 1..2, do: %{details: %{"payload" => big, "n" => id}}

    result =
      Ash.bulk_create!(rows, Inventory, :create,
        return_records?: true,
        sorted?: true,
        batch_size: 2
      )

    assert Enum.map(result.records, & &1.details["n"]) == [1, 2]
    same = Ash.UUID.generate()

    changesets =
      for attrs <- rows,
          do:
            Ash.Changeset.for_create(Inventory, :create, attrs)
            |> Ash.Changeset.force_change_attribute(:id, same)

    assert {:error, _} =
             AshMongoDB.DataLayer.bulk_create(Inventory, changesets, %{return_records?: false})

    assert Ash.count!(Inventory) == 2
  end

  test "validation reports public fields without disclosing rejected values" do
    Mongo.command!(
      TestRepo,
      [
        collMod: "authors",
        validator: %{"$jsonSchema" => %{"properties" => %{"score" => %{"minimum" => 5}}}}
      ],
      Sandbox.options(TestRepo)
    )

    assert {:error, %Ash.Error.Invalid{errors: [err]}} =
             Ash.create(Author, %{name: "private", score: -12345})

    assert %InvalidAttribute{field: :score} = err
    assert Exception.message(err) =~ "collection validator"
    refute Exception.message(err) =~ "12345"
  end

  test "ambiguous commits take precedence over conflict hints" do
    conflict = %Mongo.Error{code: 112, message: "private"}
    assert AshMongoDB.error_hint(conflict) =~ "entire transaction"

    assert AshMongoDB.error_hint(%{conflict | error_labels: ["UnknownTransactionCommitResult"]}) =~
             "Commit outcome unknown"

    assert AshMongoDB.error_hint(:other) == nil
  end
end
