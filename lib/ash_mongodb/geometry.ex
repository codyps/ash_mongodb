defmodule AshMongoDB.Geometry do
  @moduledoc """
  GeoJSON geometry with longitude/latitude coordinates. MongoDB checks spherical topology.

  Declare `attribute :boundary, AshMongoDB.Geometry`. See [spatial expressions](expressions.html).

  See [MongoDB geospatial queries](https://www.mongodb.com/docs/manual/geospatial-queries/).
  """
  @typedoc "String-keyed GeoJSON with a type and either coordinates or child geometries."
  @type t :: %{required(String.t()) => String.t() | list()}

  use Ash.Type

  @doc """
  Return the Ash storage type for this attribute.

      AshMongoDB.Geometry.storage_type([])
  """
  @spec storage_type(keyword()) :: :map
  def storage_type(_), do: :map

  @doc """
  Accept a coordinate pair or GeoJSON shape. Invalid values return `:error`.

      AshMongoDB.Geometry.cast_input(%{type: "Point", coordinates: [10, 20]}, [])
  """
  @spec cast_input(term(), keyword()) :: {:ok, t() | nil} | :error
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

  @doc """
  Decode a stored BSON value. Ash calls this when reading the attribute.

      AshMongoDB.Geometry.cast_stored(document["value"], [])
  """
  @spec cast_stored(term(), keyword()) :: {:ok, t() | nil} | :error
  def cast_stored(v, c), do: cast_input(v, c)

  @doc """
  Convert a cast attribute to its MongoDB representation. Nil stays nil.

      {:ok, value} = AshMongoDB.Geometry.cast_input(%{type: "Point", coordinates: [10, 20]}, [])
      AshMongoDB.Geometry.dump_to_native(value, [])
  """
  @spec dump_to_native(t() | nil, keyword()) :: {:ok, t() | nil} | :error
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

  @doc """
  Normalize a shape to string-keyed GeoJSON or raise for invalid input. Close polygon rings by repeating the first position.

      AshMongoDB.Geometry.geometry!(%{type: "LineString", coordinates: [[0, 0], [1, 1]]})
  """
  @spec geometry!(map() | AshMongoDB.Native.point()) :: t()
  def geometry!(shape) do
    case cast_input(shape, []) do
      {:ok, %{} = geo} -> geo
      _ -> raise ArgumentError, "invalid GeoJSON"
    end
  end

  defmodule Within do
    @moduledoc false
    use Ash.Query.Function, name: :geo_within, predicate?: true
    def args, do: [[:any, :any]]
    def returns, do: [:boolean]
  end

  defmodule Intersects do
    @moduledoc false
    use Ash.Query.Function, name: :geo_intersects, predicate?: true
    def args, do: [[:any, :any]]
    def returns, do: [:boolean]
  end

  defmodule Distance do
    @moduledoc false
    use Ash.Query.Function, name: :geo_distance
    def args, do: [[:any, :any]]
    def returns, do: [:float]
  end

  @doc """
  Build a MongoDB field predicate. Containment requires a Polygon or MultiPolygon. Use `geo_within` or `geo_intersects` in Ash filters.

      AshMongoDB.Geometry.condition(:geo_intersects, {-73.98, 40.75})
  """
  @spec condition(:geo_within | :geo_intersects, map() | AshMongoDB.Native.point()) :: map()
  def condition(op, shape) do
    geo = geometry!(shape)

    if op == :geo_within and geo["type"] not in ["Polygon", "MultiPolygon"],
      do: raise(ArgumentError, "geo_within requires a polygon")

    key = if op == :geo_within, do: "$geoWithin", else: "$geoIntersects"
    %{key => %{"$geometry" => geo}}
  end

  # Haversine with clamping for floating point rounding at antipodes.
  @doc """
  Build a MongoDB expression for spherical distance in metres. Pass two point expressions or field references. Use `geo_distance` in an Ash calculation.

      AshMongoDB.Geometry.distance("$pickup", "$destination")
  """
  @spec distance(String.t() | map(), String.t() | map()) :: map()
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
