defmodule AshMongoDB.Collection do
  @moduledoc """
  Route an Ash resource to an explicitly declared collection. Keep the default
  `collection "notes"` and add `collections posts: "post_notes", photos: "photo_notes"`.
  An alias is routing information, not authorization. Select it in trusted code.

      ctx = AshMongoDB.Collection.context(Note, :photos)
      Ash.create!(Note, %{body: "hello"}, context: ctx)
      Ash.read!(Note, context: ctx)

  Loaded records retain the selected alias for subsequent writes. Use a static
  relationship context for joins. Provision each physical collection separately.
  """
  @doc """
  Build the Ash context for reads, changesets or bulk actions.
  Unknown aliases raise before a database command can run.

      AshMongoDB.Collection.context(Note, :photos)
  """
  @spec context(Ash.Resource.t(), atom()) :: map()
  def context(r, key) do
    resolve(r, key)
    %{data_layer: %{mongo_collection: key}}
  end

  @doc """
  Resolve a declared alias to its physical collection name.

      AshMongoDB.Collection.resolve(Note, :photos)
  """
  @spec resolve(Ash.Resource.t(), atom() | String.t() | nil) :: String.t()
  def resolve(r, key) when key in [nil, :default], do: AshMongoDB.DataLayer.source(r)

  def resolve(r, key) when is_binary(key) do
    names = Spark.Dsl.Extension.get_opt(r, [:mongodb], :collections, [])

    case Enum.find(names, fn {k, _} -> Atom.to_string(k) == key end) do
      {alias_name, _} -> resolve(r, alias_name)
      nil -> raise ArgumentError, "unknown MongoDB collection alias for #{inspect(r)}"
    end
  end

  def resolve(r, key) do
    names = Spark.Dsl.Extension.get_opt(r, [:mongodb], :collections, [])

    unless is_atom(key) && Keyword.has_key?(names, key),
      do: raise(ArgumentError, "unknown MongoDB collection alias for #{inspect(r)}")

    name = Keyword.fetch!(names, key)

    unless is_binary(name) and name != "" and
             !String.starts_with?(name, ["system.", "__ash_", "$"]) and
             !String.contains?(name, ["\0", "$"]) and name != AshMongoDB.DataLayer.source(r),
           do: raise(ArgumentError, "invalid MongoDB collection name")

    name
  end

  @doc false
  def key(%Ash.Changeset{context: ctx, data: data}) do
    stored =
      if is_struct(data) and Map.has_key?(data, :__metadata__),
        do: Ash.Resource.get_metadata(data, :mongo_collection)

    requested = get_in(ctx, [:data_layer, :mongo_collection])
    combine(stored, requested)
  end

  def key(%{mongo_collection: key}), do: key
  def key(%{context: ctx}) when is_map(ctx), do: get_in(ctx, [:data_layer, :mongo_collection])
  def key(_), do: nil

  @doc false
  def combine(a, b) do
    if !is_nil(a) and !is_nil(b) and a != b,
      do: raise(ArgumentError, "conflicting MongoDB collections")

    if is_nil(a), do: b, else: a
  end

  @doc false
  def source(r, %{lateral_source: {r, key}}), do: resolve(r, key)
  def source(r, %{resource: other}) when r != other, do: resolve(r, nil)
  def source(r, scope), do: resolve(r, key(scope))

  @doc false
  def tag(%r{} = row, scope) do
    case Spark.Dsl.Extension.get_opt(r, [:mongodb], :collections, []) do
      [] -> row
      _ -> Ash.Resource.put_metadata(row, :mongo_collection, key(scope) || :default)
    end
  end
end
