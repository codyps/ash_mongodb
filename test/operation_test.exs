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
end
