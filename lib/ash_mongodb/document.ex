defmodule AshMongoDB.Document do
  @moduledoc false
  alias Ash.Resource.Info

  def field(r, name) do
    a = Info.attribute(r, name) || raise ArgumentError, "unknown attribute #{inspect(name)}"
    if a.primary_key?, do: "_id", else: to_string(a.source || a.name)
  end

  def dump(r, attrs) do
    Map.new(attrs, fn {k, v} ->
      a = Info.attribute(r, k)
      {field(r, k), encode(a, v)}
    end)
  end

  defp encode(_, nil), do: nil
  defp encode(%{type: t}, v) when t in [Ash.Type.UUID, Ash.Type.UUIDv7], do: v

  defp encode(a, v) do
    {:ok, value} = Ash.Type.dump_to_native(a.type, v, a.constraints)
    value
  end

  def cast(_, nil), do: nil
  def cast(%{type: t}, v) when t in [Ash.Type.UUID, Ash.Type.UUIDv7], do: v

  def cast(a, v) do
    {:ok, value} = Ash.Type.cast_stored(a.type, v, a.constraints || [])
    value
  end

  def load(r, doc, extras \\ []) do
    attrs = Enum.map(Info.attributes(r), fn a -> {a.name, cast(a, doc[field(r, a.name)])} end)
    record = struct(r, attrs) |> put_in([Access.key!(:__meta__), Access.key!(:state)], :loaded)

    Enum.reduce(extras, record, fn {key, kind, a}, rec ->
      value = cast(a, doc[key])

      if a.load,
        do: Map.put(rec, a.load, value),
        else: Map.update!(rec, kind, &Map.put(&1, a.name, value))
    end)
  end
end
