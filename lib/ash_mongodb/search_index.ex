defmodule AshMongoDB.SearchIndex do
  @moduledoc "Explicit Atlas Search index operations for deployment scripts. Builds complete asynchronously."
  alias AshMongoDB.{DataLayer, Connection}

  @doc "Build a vector index definition with optional quantization and scalar filter paths."
  def vector_definition(r, field, dimensions, opts \\ [])
      when is_integer(dimensions) and dimensions > 0 do
    opts = Keyword.validate!(opts, similarity: :cosine, quantization: :none, filters: [])

    unless opts[:similarity] in [:cosine, :euclidean, :dotProduct] and
             opts[:quantization] in [:none, :scalar, :binary] and
             (opts[:quantization] != :binary or rem(dimensions, 8) == 0),
           do: raise(ArgumentError, "invalid vector index options")

    path = &AshMongoDB.Document.field(r, &1)

    spec = %{
      "type" => "vector",
      "path" => path.(field),
      "numDimensions" => dimensions,
      "similarity" => to_string(opts[:similarity]),
      "quantization" => to_string(opts[:quantization])
    }

    filters = for key <- opts[:filters], do: %{"type" => "filter", "path" => path.(key)}
    %{"fields" => [spec | filters]}
  end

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

  @doc """
  Applies a reviewed definition change under the collection migration lock.

  Use string keys as returned in `latestDefinition`. Pass nil for absence.
  Swap the definitions for rollback. Atlas builds are asynchronous.
  """
  def migrate(r, name, type, before, target, opts \\ [])
      when is_binary(name) and name != "" and type in [:search, :vectorSearch] and
             (is_nil(before) or is_map(before)) and (is_nil(target) or is_map(target)) do
    locked(r, opts, fn ->
      with {:ok, indexes} <- list(r, opts) do
        index = Enum.find(indexes, &(&1["name"] == name))

        case plan(index, type, before, target) do
          :drop ->
            run(r, :dropSearchIndex, [name: name], opts)

          :create ->
            run(
              r,
              :createSearchIndexes,
              [indexes: [%{name: name, type: to_string(type), definition: target}]],
              opts
            )

          :update ->
            run(r, :updateSearchIndex, [name: name, definition: target], opts)

          :unchanged ->
            {:ok, :unchanged}

          {:error, _} = error ->
            error
        end
      end
    end)
  end

  @doc "Preview a migration against one list entry or nil without writing to Atlas."
  def plan(index, type, before, target) do
    live = if index, do: index["latestDefinition"]

    cond do
      index && (Map.get(index, "type", "search") != to_string(type) or not is_map(live)) ->
        {:error, :incompatible_index}

      live == target ->
        :unchanged

      live != before ->
        {:error, :index_drift}

      is_nil(target) ->
        :drop

      is_nil(live) ->
        :create

      true ->
        :update
    end
  end

  defp command(r, op, args, opts), do: locked(r, opts, fn -> run(r, op, args, opts) end)

  defp locked(r, opts, fun) do
    if Mongo.get_session([]),
      do: raise(ArgumentError, "search index commands require a separate deployment step")

    AshMongoDB.Migrations.with_lock(r, opts, fun)
  end

  defp run(r, op, args, opts) do
    Mongo.command(
      Connection.repo(r),
      [{op, DataLayer.source(r)} | args],
      Connection.options(r, Map.new(opts))
    )
  end
end
