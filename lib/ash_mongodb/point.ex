defmodule AshMongoDB.Point do
  @moduledoc "A GeoJSON Point stored as longitude and latitude in WGS84 degrees."
  use Ash.Type
  def storage_type(_), do: :map
  def cast_input(nil, _), do: {:ok, nil}
  def cast_input(%{"type" => "Point", "coordinates" => [x, y]}, c), do: cast_input({x, y}, c)
  def cast_input(%{type: "Point", coordinates: [x, y]}, c), do: cast_input({x, y}, c)

  def cast_input({x, y}, _)
      when is_number(x) and is_number(y) and x >= -180 and x <= 180 and y >= -90 and y <= 90,
      do: {:ok, %{"type" => "Point", "coordinates" => [x, y]}}

  def cast_input(_, _), do: :error
  def cast_stored(v, c), do: cast_input(v, c)
  def dump_to_native(v, c), do: cast_input(v, c)
end
