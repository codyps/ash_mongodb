defmodule TypesTest do
  use ExUnit.Case, async: true
  require Ash.Query

  setup do
    :ok = AshMongoDB.Sandbox.checkout()
  end

  test "composite tuples use declared component names and expression construction" do
    m = Ash.create!(Measurement, %{point: %{x: 3, y: 5}, amount: 7})
    assert m.point == %{x: 3, y: 5}
    point = m.point
    assert [_] = Measurement |> Ash.Query.filter(point == ^point) |> Ash.read!()

    assert [%{point: %{x: 3, y: 5}, computed: %{x: 7, y: 8}}] =
             Measurement
             |> Ash.Query.filter(point[:x] == 3)
             |> Ash.Query.load(:computed)
             |> Ash.read!()

    assert [] = Measurement |> Ash.Query.filter(point[:y] == 3) |> Ash.read!()
  end

  test "range predicates agree with Ash on inclusion, adjacency, overlap, open ends and empty values" do
    ranges =
      [Ash.Range.empty(), %Ash.Range{}, %Ash.Range{upper: 1}, %Ash.Range{lower: 3}] ++
        for bounds <- [:"[)", :"(]", :"[]", :"()"],
            do: %Ash.Range{lower: 1, upper: 3, bounds: bounds}

    rows = for range <- ranges, do: Ash.create!(Measurement, %{span: range})
    Ash.create!(Measurement, %{})

    for row <- rows do
      range = row.span
      assert %{span: ^range, lo: lo, hi: hi} = Ash.get!(Measurement, row.id, load: [:lo, :hi])
      assert {lo, hi} == {range.lower, range.upper}

      for {q, f} <- [
            {Ash.Query.filter(Measurement, range_contains(span, ^range)), &Ash.Range.contains?/2},
            {Ash.Query.filter(Measurement, range_adjacent(span, ^range)), &Ash.Range.adjacent?/2},
            {Ash.Query.filter(Measurement, range_overlaps(span, ^range)),
             &Ash.Range.intersects?/2}
          ] do
        assert MapSet.new(Ash.read!(q), & &1.id) ==
                 MapSet.new(Enum.filter(rows, &f.(&1.span, range)), & &1.id)
      end
    end

    for n <- [1, 2, 3] do
      q = Ash.Query.filter(Measurement, range_contains(span, ^n))

      assert MapSet.new(Ash.read!(q), & &1.id) ==
               MapSet.new(Enum.filter(rows, &Ash.Range.contains?(&1.span, n)), & &1.id)
    end
  end
end
