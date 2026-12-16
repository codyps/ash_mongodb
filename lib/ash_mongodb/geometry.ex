defmodule AshMongoDB.Geometry do
  @moduledoc "GeoJSON geometry with longitude/latitude coordinates. MongoDB checks spherical topology."
  use Ash.Type

  def storage_type(_), do: :map
  def cast_input(nil, _), do: {:ok, nil}
  def cast_input({_, _} = p, c), do: AshMongoDB.Point.cast_input(p, c)

  def cast_input(%{type: t, coordinates: xs}, c),
    do: cast_input(%{"type" => t, "coordinates" => xs}, c)

  def cast_input(%{type: "GeometryCollection", geometries: xs}, c),
    do: cast_input(%{"type" => "GeometryCollection", "geometries" => xs}, c)

  def cast_input(%{"type" => "GeometryCollection", "geometries" => xs}, c)
      when is_list(xs) and xs != [] do
    geometries = Enum.map(xs, &cast_input(&1, c))

    if Enum.all?(geometries, &match?({:ok, %{}}, &1)),
      do:
        {:ok,
         %{"type" => "GeometryCollection", "geometries" => Enum.map(geometries, &elem(&1, 1))}},
      else: :error
  end

  def cast_input(%{"type" => t, "coordinates" => xs}, _) do
    if valid?(t, xs), do: {:ok, %{"type" => t, "coordinates" => xs}}, else: :error
  end

  def cast_input(_, _), do: :error
  def cast_stored(v, c), do: cast_input(v, c)
  def dump_to_native(v, c), do: cast_input(v, c)

  defp valid?("Point", [x, y]), do: match?({:ok, _}, AshMongoDB.Point.cast_input({x, y}, []))
  defp valid?("LineString", [_, _ | _] = xs), do: valid?("MultiPoint", xs)

  defp valid?("Polygon", [_ | _] = xs) do
    Enum.all?(xs, fn ring ->
      valid?("LineString", ring) and length(ring) >= 4 and hd(ring) == List.last(ring)
    end)
  end

  defp valid?("Multi" <> t, [_ | _] = xs) when t in ["Point", "LineString", "Polygon"],
    do: Enum.all?(xs, &valid?(t, &1))

  defp valid?(_, _), do: false

  def geometry!(shape) do
    case cast_input(shape, []) do
      {:ok, %{} = geo} -> geo
      _ -> raise ArgumentError, "invalid GeoJSON"
    end
  end

  defmodule Within do
    use Ash.Query.Function, name: :geo_within, predicate?: true
    def args, do: [[:any, :any]]
    def returns, do: [:boolean]
  end

  defmodule Intersects do
    use Ash.Query.Function, name: :geo_intersects, predicate?: true
    def args, do: [[:any, :any]]
    def returns, do: [:boolean]
  end

  defmodule Distance do
    use Ash.Query.Function, name: :geo_distance
    def args, do: [[:any, :any]]
    def returns, do: [:float]
  end

  def condition(op, shape) do
    geo = geometry!(shape)

    if op == :geo_within and geo["type"] not in ["Polygon", "MultiPolygon"],
      do: raise(ArgumentError, "geo_within requires a polygon")

    key = if op == :geo_within, do: "$geoWithin", else: "$geoIntersects"
    %{key => %{"$geometry" => geo}}
  end

  # Haversine with clamping for floating point rounding at antipodes.
  def distance(a, b) do
    [lng1, lat1, lng2, lat2] =
      for point <- [a, b], i <- [0, 1] do
        coords = %{"$getField" => %{"field" => "coordinates", "input" => point}}
        %{"$degreesToRadians" => %{"$arrayElemAt" => [coords, i]}}
      end

    sin_sq = fn x, y ->
      %{"$pow" => [%{"$sin" => %{"$divide" => [%{"$subtract" => [x, y]}, 2]}}, 2]}
    end

    h = %{
      "$add" => [
        sin_sq.(lat1, lat2),
        %{"$multiply" => [%{"$cos" => lat1}, %{"$cos" => lat2}, sin_sq.(lng1, lng2)]}
      ]
    }

    metres = %{"$multiply" => [12_742_017.6, %{"$asin" => %{"$sqrt" => %{"$min" => [1, h]}}}]}
    %{"$cond" => [%{"$eq" => [%{"$ifNull" => [h, nil]}, nil]}, nil, metres]}
  end
end
