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

  test "server reports preserve actor filters, aliases, sorting, offsets and limits" do
    for {owner, amount} <- [{1, 1}, {1, 2}, {1, 3}, {2, 99}] do
      Ash.create!(ReportItem, %{owner: owner, amount: amount}, authorize?: false)
    end

    q =
      ReportItem
      |> Ash.Query.filter(amount > 0)
      |> Ash.Query.sort(amount: :desc)
      |> Ash.Query.offset(1)
      |> Ash.Query.limit(1)

    report = Analytics.measure(q, :sum, :sum, :amount)

    for mode <- [:auto, :server, :projected] do
      assert [%{sum: 2}] = Analytics.run!(report, actor: %{id: 1}, execution: mode)
      assert [] = Analytics.run!(report, actor: %{id: 2}, execution: mode)
    end

    assert %{amounts: [%{sum: 99}], counts: [%{count: 1}]} =
             Analytics.facets!(
               [
                 amounts: Analytics.measure(ReportItem, :sum, :sum, :amount),
                 counts: Analytics.new(ReportItem)
               ],
               actor: %{id: 2},
               execution: :server
             )
  end

  test "both tenancy strategies constrain reports before grouping" do
    for resource <- [ScopedItem, TenantItem] do
      for t <- ["first", "second"], do: Ash.create!(resource, %{name: t}, tenant: t)
      report = Analytics.group_by(resource, :name)

      assert [%{name: "first", count: 1}] =
               Analytics.run!(report, tenant: "first", execution: :server)

      assert [%{name: "second", count: 1}] =
               Analytics.run!(report, tenant: "second", execution: :projected)
    end
  end

  test "read hooks and field policies require projection even if server execution is requested" do
    q = Ash.Query.after_action(Inventory, fn _q, rows -> {:ok, Enum.take(rows, 1)} end)
    assert [%{count: 1}] = Analytics.run!(q)

    for source <- [q, Analytics.group_by(AuditItem, :guarded)] do
      assert_raise ArgumentError, ~r/requires an authorized/, fn ->
        Analytics.run!(source, execution: :server)
      end
    end

    assert_raise ArgumentError, fn -> Analytics.run!(Inventory, execution: :invalid) end
  end

  test "absent and null group keys agree with projected reads" do
    docs = [%{"_id" => Ash.UUID.generate()}, %{"_id" => Ash.UUID.generate(), "label" => nil}]

    {:ok, _} =
      Mongo.insert_many(TestRepo, "inventory", docs, AshMongoDB.Sandbox.options(TestRepo))

    report = Analytics.group_by(Inventory, :label)
    server = Analytics.run!(report, execution: :server)
    assert Enum.sort(server) == Enum.sort(Analytics.run!(report, execution: :projected))
    assert %{label: nil, count: 2} in server
  end

  test "server grouping handles more rows than the projection cap" do
    docs = for i <- 1..10001, do: %{"_id" => Ash.UUID.generate(), "zone" => i}

    {:ok, _} =
      Mongo.insert_many(TestRepo, "inventory", docs, AshMongoDB.Sandbox.options(TestRepo))

    assert [%{count: 10005}] = Analytics.run!(Inventory)

    assert_raise ArgumentError, ~r/10,000/, fn ->
      Analytics.run!(Inventory, execution: :projected)
    end
  end
end
