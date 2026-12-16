defmodule AnalyticsTest do
  use ExUnit.Case, async: true
  alias AshMongoDB.{Analytics, TimeSeries}
  require Ash.Query

  setup do
    :ok = AshMongoDB.Sandbox.checkout()

    for {label, x} <- [{"$zone", 1}, {"$zone", 3}, {"B", 2}, {"B", 4}] do
      Ash.create!(Inventory, %{
        label: label,
        zone: x,
        expires: DateTime.add(~U[2026-01-01 00:00:00Z], x, :hour)
      })
    end

    :ok
  end

  test "grouped aggregates and trusted collection pipeline agree" do
    report =
      Inventory
      |> Analytics.group_by(:label)
      |> Analytics.measure(:n, :count)
      |> Analytics.measure(:total, :sum, :zone)
      |> Analytics.measure(:average, :avg, :zone)
      |> Analytics.measure(:std, :stddev, :zone)
      |> Analytics.measure(:low, :min, :zone)
      |> Analytics.measure(:high, :max, :zone)
      |> Analytics.measure(:highest, :top, :zone, n: 2)
      |> Analytics.measure(:lowest, :bottom, :zone, n: 1)

    assert [a, b] = Enum.sort_by(Analytics.run!(report), & &1.label)

    assert %{
             label: "$zone",
             n: 2,
             total: 4,
             average: 2.0,
             std: 1.0,
             low: 1,
             high: 3,
             highest: [3, 1],
             lowest: [1]
           } = a

    assert %{label: "B", total: 6} = b
    assert [a, b] == Enum.sort_by(Analytics.run_trusted!(report), & &1.label)
    assert [%{count: 2}] = Inventory |> Ash.Query.filter(zone > 2) |> Analytics.run!()
  end

  test "histograms and distribution measures in one set of facets" do
    report =
      Inventory
      |> Analytics.measure(:middle, :median, :zone)
      |> Analytics.measure(:p90, :percentile, :zone, p: 0.9)

    facets =
      Analytics.facets!(
        stats: report,
        bins: Analytics.histogram(Inventory, :zone, [0, 3, 6]),
        auto: Analytics.histogram(Inventory, :zone, 2)
      )

    assert [%{bucket: 0, count: 2}, %{bucket: 3, count: 2}] = facets.bins
    assert length(facets.auto) == 2
    assert [%{middle: mid, p90: p}] = facets.stats
    assert mid >= 1 and p >= mid
  end

  test "time series fills each partition without mixing adjacent groups" do
    report =
      Inventory
      |> Analytics.group_by(:label)
      |> TimeSeries.bucket(:expires, :hour)
      |> TimeSeries.average(:zone)

    for {method, expected} <- [
          linear: [1, 2, 3, 2, 3, 4],
          locf: [1, 1, 3, 2, 2, 4],
          zero: [1, 0, 3, 2, 0, 4]
        ] do
      q = TimeSeries.fill(report, method)
      rows = TimeSeries.run!(q)
      assert Enum.map(rows, & &1.average) == expected
      assert rows == TimeSeries.run_trusted!(q)
      assert Enum.at(rows, 1).bucket == ~U[2026-01-01 02:00:00.000Z]
    end

    assert length(TimeSeries.run!(report, [])) == 4
  end

  test "row and field policies, source aliases and private attributes" do
    for value <- [-1, 2],
        do: Ash.create!(AuditItem, %{value: value, guarded: "private"}, authorize?: false)

    report = Analytics.measure(AuditItem, :total, :sum, :value)
    assert [%{total: 2}] = Analytics.run!(report, actor: %{id: 1})
    assert_raise ArgumentError, fn -> Analytics.run_trusted!(report) end

    for field <- [:secret, :internal, :guarded] do
      assert_raise ArgumentError, fn ->
        Analytics.run!(Analytics.group_by(AuditItem, field), actor: %{id: 1})
      end
    end
  end

  test "pivot and time weighting over unevenly spaced samples" do
    report = Analytics.group_by(Inventory, [:label, :zone])
    assert %{"B" => %{2 => 1, 4 => 1}} = Analytics.pivot!(report, :count)
    Ash.create!(Inventory, %{label: "B", zone: 10, expires: ~U[2026-01-01 05:00:00Z]})

    weighted =
      Inventory
      |> Analytics.group_by(:label)
      |> TimeSeries.bucket(:expires, :hour)
      |> TimeSeries.average(:zone)
      |> TimeSeries.time_weighted()
      |> TimeSeries.run!()

    assert_in_delta Enum.find(weighted, &(&1.label == "B")).average, 13 / 3, 0.0001
  end

  test "invalid report definitions fail before reading" do
    assert_raise ArgumentError, fn -> Analytics.histogram(Inventory, :zone, [4, 2]) end

    assert_raise ArgumentError, fn ->
      Analytics.run!(Analytics.measure(Inventory, :x, :avg, :label))
    end

    assert_raise ArgumentError, fn ->
      Inventory
      |> Analytics.group_by(:zone)
      |> Analytics.measure(:zone, :count)
      |> Analytics.run!()
    end

    assert_raise ArgumentError, fn ->
      Analytics.run!(Analytics.measure(Inventory, :pct, :percentile, :zone, p: 2))
    end

    assert_raise ArgumentError, fn ->
      Analytics.run!(Analytics.measure(Inventory, :best, :top, :zone, n: 0))
    end

    assert_raise ArgumentError, fn ->
      TimeSeries.run!(TimeSeries.bucket(Inventory, :label, :minute))
    end

    assert_raise ArgumentError, fn ->
      Analytics.facets!(a: Analytics.new(Inventory), b: Analytics.new(Author))
    end
  end
end
