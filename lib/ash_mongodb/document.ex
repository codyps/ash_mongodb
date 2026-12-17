defmodule AshMongoDB.Document do
  @moduledoc false
  alias Ash.Resource.Info

  def field(r, %Ash.Resource.Attribute{} = a) do
    if a.primary_key? and Info.primary_key(r) == [a.name] and not Info.temporal?(r),
      do: "_id",
      else: to_string(a.source || a.name)
  end

  def field(r, name) do
    attr = Info.attribute(r, name) || raise ArgumentError, "unknown attribute #{inspect(name)}"
    field(r, attr)
  end

  # A complete create candidate already has all attributes. Encode directly
  # from the resource definitions, including source aliases and defaults.
  def dump_record(r, record) do
    doc =
      Map.new(Info.attributes(r), fn a ->
        {field(r, a), encode(a, Map.fetch!(record, a.name))}
      end)

    case Info.primary_key(r) do
      [key] ->
        if Info.temporal?(r) or is_nil(Map.fetch!(record, key)),
          do: Map.put(doc, "_id", identity(r, record)),
          else: doc

      _ ->
        Map.put(doc, "_id", identity(r, record))
    end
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
      {field(r, a), encode(a, v)}
    end)
  end

  defp encode(_, nil), do: nil
  defp encode(%{type: t}, v) when t in [Ash.Type.UUID, Ash.Type.UUIDv7], do: v

  defp encode(a, v) do
    {:ok, value} = Ash.Type.dump_to_native(a.type, v, a.constraints)
    native(a.type, a.constraints, value)
  end

  def composite_fields(type, constraints) do
    Ash.Type.composite_types(type, constraints)
    |> Enum.map(fn
      {k, t, c} -> {k, to_string(k), Ash.Type.get_type(t), c}
      {k, source, t, c} -> {k, to_string(source), Ash.Type.get_type(t), c}
    end)
  end

  defp native(_, _, nil), do: nil
  defp native(_, _, %Ash.Vector{} = v), do: Ash.Vector.to_list(v)
  defp native(_, _, %Ash.Range{} = value), do: AshMongoDB.Ranges.dump(value)
  defp native({:array, t}, c, vs), do: Enum.map(vs, &native(t, c[:items] || [], &1))

  defp native(t, c, v) when is_tuple(v) do
    fields = composite_fields(t, c)
    if length(fields) != tuple_size(v), do: raise(ArgumentError, "wrong composite arity")

    Enum.zip(fields, Tuple.to_list(v))
    |> Map.new(fn {{_, key, type, opts}, item} -> {key, native(type, opts, item)} end)
  end

  defp native(_, _, v), do: v

  defp stored(_, _, nil), do: nil
  defp stored(Ash.Type.Range, c, v), do: AshMongoDB.Ranges.load(v, c)
  defp stored({:array, t}, c, vs), do: Enum.map(vs, &stored(t, c[:items] || [], &1))

  defp stored(t, c, v) when is_map(v) and not is_struct(v) do
    if Ash.Type.composite?(t, c) do
      composite_fields(t, c)
      |> Enum.map(fn {_, key, type, opts} -> stored(type, opts, v[key]) end)
      |> List.to_tuple()
    else
      v
    end
  end

  defp stored(_, _, v), do: v

  def cast(_, nil), do: nil
  def cast(%{type: Ash.Type.Date}, %DateTime{} = d), do: DateTime.to_date(d)

  def cast(%{type: Ash.Type.NaiveDatetime}, %DateTime{} = d),
    do: NaiveDateTime.truncate(DateTime.to_naive(d), :second)

  def cast(%{type: Ash.Type.UtcDatetime}, %DateTime{} = d), do: DateTime.truncate(d, :second)
  def cast(%{type: t}, v) when t in [Ash.Type.UUID, Ash.Type.UUIDv7], do: v

  def cast(a, v) do
    {:ok, value} =
      Ash.Type.cast_stored(a.type, stored(a.type, a.constraints || [], v), a.constraints || [])

    value
  end

  def load(r, doc, extras \\ []) do
    attrs = Enum.map(Info.attributes(r), fn a -> {a.name, cast(a, doc[field(r, a)])} end)
    record = struct(r, attrs) |> put_in([Access.key!(:__meta__), Access.key!(:state)], :loaded)

    Enum.reduce(extras, record, fn {key, kind, a}, rec ->
      value = cast(a, doc[key])

      if a.load,
        do: Map.put(rec, a.load, value),
        else: Map.update!(rec, kind, &Map.put(&1, a.name, value))
    end)
  end
end
