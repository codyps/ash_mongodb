defmodule AshMongoDB.Document do
  @moduledoc false
  alias Ash.Resource.Info

  def field(r, name) do
    a = Info.attribute(r, name) || raise ArgumentError, "unknown attribute #{inspect(name)}"

    if a.primary_key? and Info.primary_key(r) == [a.name],
      do: "_id",
      else: to_string(a.source || a.name)
  end

  # Keep composite fields individually addressable. A fixed key order also
  # gives Mongo's unique _id index the same identity as Ash.
  def identity(r, record) do
    keys = Info.primary_key(r)

    if keys == [] or Enum.any?(keys, &is_nil(Map.fetch!(record, &1))),
      do: raise(ArgumentError, "all primary key values must be provided")

    case keys do
      [name] ->
        encode(Info.attribute(r, name), Map.fetch!(record, name))

      _ ->
        Enum.with_index(keys, fn name, i ->
          {"k#{i}", encode(Info.attribute(r, name), Map.fetch!(record, name))}
        end)
    end
  end

  def primary_key(r, doc) do
    Map.new(Info.primary_key(r), fn name ->
      {name, cast(Info.attribute(r, name), doc[field(r, name)])}
    end)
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
  def cast(%{type: Ash.Type.Date}, %DateTime{} = d), do: DateTime.to_date(d)

  def cast(%{type: Ash.Type.NaiveDatetime}, %DateTime{} = d),
    do: NaiveDateTime.truncate(DateTime.to_naive(d), :second)

  def cast(%{type: Ash.Type.UtcDatetime}, %DateTime{} = d), do: DateTime.truncate(d, :second)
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
