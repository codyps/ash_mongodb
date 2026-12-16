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
end
