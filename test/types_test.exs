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

  test "SQL patterns match whole strings and quote regex punctuation" do
    for name <- ["A.abc", "A?abc", "a.abc", "A%abc", "A_abc"],
        do: Ash.create!(Author, %{name: name})

    pat = "A._b%"
    assert [%{name: "A.abc"}] = Author |> Ash.Query.filter(like(name, ^pat)) |> Ash.read!()
    assert 2 == Author |> Ash.Query.filter(ilike(name, "a.%")) |> Ash.count!()
    assert [%{name: "A%abc"}] = Author |> Ash.Query.filter(like(name, "A\\%%")) |> Ash.read!()
    assert [%{name: "A_abc"}] = Author |> Ash.Query.filter(like(name, "A\\_%")) |> Ash.read!()
  end

  test "trigrams count distinct padded word fragments" do
    for name <- ["Word", "two words", "unrelated"], do: Ash.create!(Author, %{name: name})

    assert [%{name: "Word"}] =
             Author |> Ash.Query.filter(trigram_similarity(name, "word") == 1.0) |> Ash.read!()

    assert 2 == Author |> Ash.Query.filter(trigram_similarity(name, "word") > 0.2) |> Ash.count!()
  end

  test "vector operators support filtering and sorting, missing and zero vectors" do
    for v <- [[1, 0], [0, 1], [-1, 0], [0, 0], nil], do: Ash.create!(Measurement, %{embedding: v})
    rows = Measurement |> Ash.Query.load([:cosine, :l2]) |> Ash.Query.sort(:l2) |> Ash.read!()
    assert Enum.map(rows, & &1.cosine) == [0.0, nil, 1.0, 2.0, nil]

    assert [%{embedding: vector}] =
             Measurement
             |> Ash.Query.filter(vector_l2_distance(embedding, [0.0, 1.0]) < 0.5)
             |> Ash.read!()

    assert Ash.Vector.to_list(vector) == [0.0, 1.0]
  end
end
