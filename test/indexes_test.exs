defmodule IndexesTest do
  use ExUnit.Case, async: false
  alias AshMongoDB.{Schema, Indexes, Native}
  require Ash.Query

  setup do
    :ok = AshMongoDB.Sandbox.checkout()

    :ok =
      Schema.ensure_indexes(Inventory, [
        [name: "tags", key: [tags: 1, _id: 1]],
        [name: "zones", key: [zone: 1, _id: 1]]
      ])

    Ash.create!(Inventory, %{tags: ["one", "two"], zone: 4})
    :ok
  end

  test "index usage, visibility, query comments, covered and multikey plans" do
    q =
      Inventory
      |> Ash.Query.filter(zone == 4)
      |> Ash.Query.select([:zone])
      |> Native.read_options(hint: "zones", comment: "zone-list")

    assert [_] = Ash.read!(q)
    assert %{covered?: true} = Indexes.assert_uses_index(q, :zones)
    assert %{collection_scan?: false} = Indexes.refute_collection_scan(q)
    assert {:ok, usage} = Indexes.usage(Inventory)
    assert Enum.any?(usage, &(&1.name == "details_keys"))
    assert Enum.any?(usage, &(&1.name == "zones" and &1.operations > 0))
    assert {:ok, _} = Indexes.set_hidden(Inventory, "zones", true)
    assert {:ok, usage} = Indexes.usage(Inventory)
    assert Enum.any?(usage, &(&1.name == "zones" and &1.hidden?))
    assert {:ok, _} = Indexes.set_hidden(Inventory, "zones", false)

    assert %{multikey?: true} =
             Indexes.assert_uses_index(Native.read_options(Inventory, hint: "tags"), "tags")

    scan = Ash.Query.filter(Inventory, revision > 1)
    assert {:ok, %{index_candidates: [:revision]}} = AshMongoDB.diagnostics(scan)
    assert_raise RuntimeError, fn -> Indexes.refute_collection_scan(scan) end
    assert_raise RuntimeError, fn -> Indexes.assert_uses_index(scan, :zones) end
  end

  test "slow telemetry includes timing without raw input" do
    Application.put_env(:ash_mongodb, :slow_query_ms, 0)
    event = [:ash_mongodb, :operation, :slow]
    :ok = :telemetry.attach(__MODULE__, event, &__MODULE__.notify/4, self())

    on_exit(fn ->
      Application.delete_env(:ash_mongodb, :slow_query_ms)
      :telemetry.detach(__MODULE__)
    end)

    Ash.read!(Inventory)
    assert_receive {%{duration: n}, %{resource: Inventory, operation: :read}} when n > 0
  end

  def notify(_, m, meta, pid), do: send(pid, {m, meta})
end
