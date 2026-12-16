defmodule AshMongoDB.SearchIndex do
  @moduledoc "Explicit Atlas Search index operations for deployment scripts. Builds complete asynchronously."
  alias AshMongoDB.{DataLayer, Connection}

  def list(r, opts \\ []) do
    case Mongo.aggregate(
           Connection.repo(r),
           DataLayer.source(r),
           [%{"$listSearchIndexes" => %{}}],
           Connection.options(r, Map.new(opts))
         ) do
      {:error, _} = error -> error
      rows -> {:ok, Enum.to_list(rows)}
    end
  end

  def create(r, name, type, definition, opts \\ [])
      when type in [:search, :vectorSearch] and is_binary(name) and is_map(definition) do
    command(
      r,
      :createSearchIndexes,
      [indexes: [%{name: name, type: to_string(type), definition: definition}]],
      opts
    )
  end

  def update(r, name, definition, opts \\ []) when is_map(definition),
    do: command(r, :updateSearchIndex, [name: name, definition: definition], opts)

  def drop(r, name, opts \\ []) when is_binary(name) and name != "",
    do: command(r, :dropSearchIndex, [name: name], opts)

  defp command(r, op, args, opts) do
    if Mongo.get_session([]),
      do: raise(ArgumentError, "search index commands require a separate deployment step")

    AshMongoDB.Migrations.with_lock(r, opts, fn ->
      Mongo.command(
        Connection.repo(r),
        [{op, DataLayer.source(r)} | args],
        Connection.options(r, Map.new(opts))
      )
    end)
  end
end
