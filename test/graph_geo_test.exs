defmodule GraphGeoTest do
  use ExUnit.Case, async: true
  alias AshMongoDB.{Native, Geometry, Schema}
  require Ash.Query
  import Ash.Expr

  setup do
    :ok = AshMongoDB.Sandbox.checkout()
  end

  test "both directions, one-based depth, pruning, cycle exclusion and root selection" do
    a = Ash.create!(Folder, %{})
    b = Ash.create!(Folder, %{parent_id: a.id})
    c = Ash.create!(Folder, %{parent_id: b.id})
    Ash.create!(Folder, %{})
    query = Native.descendants(Folder, :children, from: a.id)

    assert Enum.sort(Enum.map(Ash.read!(query), &{&1.calculations.depth, &1.id})) == [
             {1, b.id},
             {2, c.id}
           ]

    assert [parent] = Ash.read!(Native.ancestors(Folder, :parent, from: c.id, max_depth: 1))
    assert parent.id == b.id
    assert [] == Ash.read!(Native.descendants(Folder, :children, from: a.id, filter: [id: c.id]))
    Ash.update!(a, %{parent_id: c.id})
    assert Enum.sort(Enum.map(Ash.read!(query), & &1.id)) == Enum.sort([b.id, c.id])

    assert_raise ArgumentError, fn ->
      AshMongoDB.Graph.build(ScopedItem, :children, :has_many, from: 1)
    end

    assert_raise ArgumentError, fn ->
      AshMongoDB.Graph.build(Folder, :children, :has_many, from: nil)
    end
  end

  test "projected nodes retain their own IDs and depth before and after filtering" do
    root = Ash.create!(Folder, %{})
    child = Ash.create!(Folder, %{parent_id: root.id})
    leaf = Ash.create!(Folder, %{parent_id: child.id})
    query = Native.descendants(Folder, :children, from: root.id) |> Ash.Query.select([:id])
    assert {:ok, stages} = AshMongoDB.pipeline(query)
    assert %{"$project" => %{"_id" => "$__ash_nodes._id"}} = List.last(stages)

    assert Enum.sort_by(Ash.read!(query), & &1.calculations.depth)
           |> Enum.map(&{&1.id, &1.calculations.depth}) == [{child.id, 1}, {leaf.id, 2}]

    filtered = Ash.Query.filter(query, parent_id == ^child.id)
    assert [row] = Ash.read!(filtered)
    assert {row.id, row.calculations.depth} == {leaf.id, 2}
  end

  test "GeoJSON collections and validation" do
    line = %{type: "LineString", coordinates: [[0, 0], [1, 1]]}

    assert {:ok, %{"geometries" => [_, _]}} =
             Geometry.cast_input(%{type: "GeometryCollection", geometries: [line, {0, 0}]}, [])

    assert :error =
             Geometry.cast_input(
               %{type: "Polygon", coordinates: [[[0, 0], [1, 1], [2, 0], [0, 3]]]},
               []
             )

    assert :error =
             Geometry.cast_input(
               %{type: "MultiLineString", coordinates: [[[0, 0], [200, 1]]]},
               []
             )

    assert_raise ArgumentError, fn -> Geometry.condition(:geo_within, line) end
  end

  test "geospatial predicates use a 2dsphere index, spherical bounds and distance" do
    :ok = Schema.ensure_indexes(Place)

    for {title, x} <- [{"A", 0}, {"B", 1}, {"C", 3}],
        do: Ash.create!(Place, %{title: title, point: {x, 0}})

    shape = %{
      "type" => "Polygon",
      "coordinates" => [[[-1, -1], [2, -1], [2, 1], [-1, 1], [-1, -1]]]
    }

    assert Ash.count!(Ash.Query.filter(Place, geo_within(point, ^shape))) == 2
    assert Ash.count!(Ash.Query.filter(Place, geo_intersects(point, ^shape))) == 2
    assert Ash.count!(Native.within_box(Place, :point, {-1, -1}, {2, 1})) == 2
    assert Ash.count!(Native.within_radius(Place, :point, {0, 0}, 1000)) == 1

    assert [%{title: "B"}] =
             Ash.read!(
               Native.near(Place, :point, {0, 0}, min_distance: 500, max_distance: 120_000)
             )

    origin = %{"type" => "Point", "coordinates" => [0, 0]}

    q =
      Place
      |> Ash.Query.filter(title == "B")
      |> Ash.Query.calculate(:dist, :float, expr(geo_distance(point, ^origin)))

    assert_in_delta Ash.read_one!(q).calculations.dist, 111_195, 1
  end
end
