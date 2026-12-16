defmodule AshMongoDB.Point do
  @moduledoc """
  A GeoJSON Point stored as longitude and latitude in WGS84 degrees.

  Declare `attribute :location, AshMongoDB.Point`. Both a coordinate tuple and a GeoJSON point are accepted. Use `AshMongoDB.Native.near/4` with a 2dsphere index.

      Ash.create!(Place, %{location: {-73.98, 40.75}})

  See [MongoDB geospatial queries](https://www.mongodb.com/docs/manual/geospatial-queries/).
  """
  @typedoc "GeoJSON Point containing a longitude and latitude pair under the coordinates key."
  @type t :: %{required(String.t()) => String.t() | [number()]}

  use Ash.Type

  @doc """
  Return the Ash storage type for this attribute.

      AshMongoDB.Point.storage_type([])
  """
  @spec storage_type(keyword()) :: :map
  def storage_type(_), do: :map

  @doc """
  Accept a longitude and latitude pair or a GeoJSON point. Invalid values return `:error`.

      AshMongoDB.Point.cast_input({-73.98, 40.75}, [])
  """
  @spec cast_input(term(), keyword()) :: {:ok, t() | nil} | :error
  def cast_input(nil, _), do: {:ok, nil}
  def cast_input(%{"type" => "Point", "coordinates" => [x, y]}, c), do: cast_input({x, y}, c)
  def cast_input(%{type: "Point", coordinates: [x, y]}, c), do: cast_input({x, y}, c)

  def cast_input({x, y}, _)
      when is_number(x) and is_number(y) and x >= -180 and x <= 180 and y >= -90 and y <= 90,
      do: {:ok, %{"type" => "Point", "coordinates" => [x, y]}}

  def cast_input(_, _), do: :error

  @doc """
  Decode a stored BSON value. Ash calls this when reading the attribute.

      AshMongoDB.Point.cast_stored(document["value"], [])
  """
  @spec cast_stored(term(), keyword()) :: {:ok, t() | nil} | :error
  def cast_stored(v, c), do: cast_input(v, c)

  @doc """
  Convert a cast attribute to its MongoDB representation. Nil stays nil.

      {:ok, value} = AshMongoDB.Point.cast_input({-73.98, 40.75}, [])
      AshMongoDB.Point.dump_to_native(value, [])
  """
  @spec dump_to_native(t() | nil, keyword()) :: {:ok, t() | nil} | :error
  def dump_to_native(v, c), do: cast_input(v, c)
end
