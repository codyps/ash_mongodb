defmodule AshMongoDB.ObjectId do
  @moduledoc """
  An Ash type for BSON ObjectIds. Accepts BSON structs and 24-character hex strings.

  Use a generated primary key in the attributes block. Records contain `BSON.ObjectId` values.

      attribute :id, AshMongoDB.ObjectId, primary_key?: true, allow_nil?: false, default: &Mongo.object_id/0

  See [MongoDB BSON types](https://www.mongodb.com/docs/manual/reference/bson-types/).
  """
  @typedoc "A 12-byte BSON identifier. Convert it with `BSON.ObjectId.encode!/1` for display."
  @type t :: BSON.ObjectId.t()

  use Ash.Type

  @doc """
  Return the Ash storage type for this attribute.

      AshMongoDB.ObjectId.storage_type([])
  """
  @spec storage_type(keyword()) :: :binary
  def storage_type(_), do: :binary

  @doc """
  Accept a BSON ObjectId or a 24-character hexadecimal ID. Invalid values return `:error`.

      AshMongoDB.ObjectId.cast_input("507f1f77bcf86cd799439011", [])
  """
  @spec cast_input(term(), keyword()) :: {:ok, t() | nil} | :error
  def cast_input(nil, _), do: {:ok, nil}
  def cast_input(%BSON.ObjectId{value: <<_::96>>} = id, _), do: {:ok, id}
  def cast_input(v, _) when is_binary(v), do: BSON.ObjectId.decode(v)
  def cast_input(_, _), do: :error

  @doc """
  Decode a stored BSON value. Ash calls this when reading the attribute.

      AshMongoDB.ObjectId.cast_stored(document["value"], [])
  """
  @spec cast_stored(term(), keyword()) :: {:ok, t() | nil} | :error
  def cast_stored(value, c), do: cast_input(value, c)

  @doc """
  Convert a cast attribute to its MongoDB representation. Nil stays nil.

      {:ok, value} = AshMongoDB.ObjectId.cast_input("507f1f77bcf86cd799439011", [])
      AshMongoDB.ObjectId.dump_to_native(value, [])
  """
  @spec dump_to_native(t() | nil, keyword()) :: {:ok, t() | nil} | :error
  def dump_to_native(value, c), do: cast_input(value, c)
  def dump_to_embedded(nil, _), do: {:ok, nil}
  def dump_to_embedded(id, _), do: BSON.ObjectId.encode(id)
end
