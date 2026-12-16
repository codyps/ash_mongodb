defmodule WindowTest do
  use ExUnit.Case, async: true
  alias AshMongoDB.Native
  require Ash.Query

  setup do
    :ok = AshMongoDB.Sandbox.checkout()

    for n <- 1..4,
        do:
          Ash.create!(Inventory, %{
            zone: n,
            label: "all",
            expires: DateTime.add(~U[2025-01-01 00:00:00Z], n, :hour)
          })

    :ok
  end

  test "shared frame sort, partition, neighbours, moving stats and time windows" do
    q =
      Inventory
      |> Native.window(:prev, :lag, :expires, field: :zone, partition_by: :label)
      |> Native.window(:next, :lead, :expires, field: :zone, partition_by: :label)
      |> Native.window(:average, :avg, :expires, field: :zone, rows: 2)
      |> Native.window(:spread, :stddev, :expires, field: :zone, rows: 2)
      |> Native.window(:rate, :derivative, :expires, field: :zone, unit: :hour)
      |> Native.window(:area, :integral, :expires, field: :zone, unit: :hour)
      |> Ash.Query.sort(:zone)

    assert {:ok, stages} = AshMongoDB.pipeline(q)
    assert 2 == Enum.count(stages, &Map.has_key?(&1, "$setWindowFields"))
    assert [a, b, c, d] = Ash.read!(q)
    assert is_nil(a.calculations.prev)
    assert is_nil(d.calculations.next)
    assert %{prev: 1, next: 3, average: 1.5, spread: 0.5, area: 1.5} = b.calculations
    assert_in_delta b.calculations.rate, 1.0, 1.0e-9
    assert c.calculations.area == 4.0
    assert_raise ArgumentError, fn -> Native.window(q, :area, :rank, :zone) end
  end

  test "sample follows filters" do
    assert [%{zone: n}] =
             Inventory |> Ash.Query.filter(zone > 2) |> Native.sample(1) |> Ash.read!()

    assert n > 2

    assert_raise ArgumentError, fn ->
      Native.window(AuditItem, :first, :lag, :id, field: :guarded)
    end

    assert_raise ArgumentError, fn ->
      Native.window(Inventory, :first, :avg, :zone, field: :zone, rows: 0)
    end
  end
end
