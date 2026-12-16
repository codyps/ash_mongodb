defmodule AshMongoDB.ObjectId do
  @moduledoc "An Ash type for BSON ObjectIds. Accepts BSON structs and 24-character hex strings."
  use Ash.Type

  def storage_type(_), do: :binary
  def cast_input(nil, _), do: {:ok, nil}
  def cast_input(%BSON.ObjectId{value: <<_::96>>} = id, _), do: {:ok, id}
  def cast_input(v, _) when is_binary(v), do: BSON.ObjectId.decode(v)
  def cast_input(_, _), do: :error
  def cast_stored(value, c), do: cast_input(value, c)
  def dump_to_native(value, c), do: cast_input(value, c)
  def dump_to_embedded(nil, _), do: {:ok, nil}
  def dump_to_embedded(id, _), do: BSON.ObjectId.encode(id)
end
