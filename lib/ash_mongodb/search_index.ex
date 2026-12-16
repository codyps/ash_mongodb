defmodule AshMongoDB.SearchIndex do
  @moduledoc """
  Explicit Atlas Search index operations for deployment scripts. Builds complete asynchronously.

  See [search and reports](reports.html) for query examples.

  See [MongoDB Search](https://www.mongodb.com/docs/atlas/atlas-search/).
  """
  @typedoc "Use `:search` for Atlas text indexes and `:vectorSearch` for vector indexes."
  @type kind :: :search | :vectorSearch
  @typedoc "The proposed change after comparing live, expected and desired search definitions."
  @type action :: :create | :drop | :update | :unchanged

  alias AshMongoDB.{DataLayer, Connection}

  @typedoc "Dimensions for binary quantization must be divisible by eight."
  @type vector_options :: [
          similarity: :cosine | :euclidean | :dotProduct,
          quantization: :none | :scalar | :binary,
          filters: [atom()]
        ]

  @doc """
  Build a vector index definition with optional quantization and scalar filter paths. Similarity defaults to `:cosine`. Use `:euclidean` or `:dotProduct` to change it. Binary quantization requires dimensions divisible by eight.

      AshMongoDB.SearchIndex.vector_definition(Item, :embedding, 384, filters: [:category])
  """
  @spec vector_definition(Ash.Resource.t(), atom(), pos_integer(), vector_options()) :: map()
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

  @doc """
  Fetch the server's search index documents. Inspect the queryable flag before sending traffic.

      AshMongoDB.SearchIndex.list(Item)
  """
  @spec list(Ash.Resource.t(), keyword()) :: AshMongoDB.result([map()])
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

  @doc """
  Start building a named index. Use `list/2` to check readiness.

      AshMongoDB.SearchIndex.create(Item, "titles", :search, %{mappings: %{dynamic: true}})
  """
  @spec create(Ash.Resource.t(), String.t(), kind(), map(), keyword()) :: AshMongoDB.result(map())
  def create(r, name, type, definition, opts \\ [])
      when type in [:search, :vectorSearch] and is_binary(name) and is_map(definition) do
    command(
      r,
      :createSearchIndexes,
      [indexes: [%{name: name, type: to_string(type), definition: definition}]],
      opts
    )
  end

  @doc """
  Submit the full replacement definition. Use `migrate/6` to check the previous definition.

      AshMongoDB.SearchIndex.update(Item, "titles", definition)
  """
  @spec update(Ash.Resource.t(), String.t(), map(), keyword()) :: AshMongoDB.result(map())
  def update(r, name, definition, opts \\ []) when is_map(definition),
    do: command(r, :updateSearchIndex, [name: name, definition: definition], opts)

  @doc """
  Remove a named search index. Stop dependent queries first.

      AshMongoDB.SearchIndex.drop(Item, "old_titles")
  """
  @spec drop(Ash.Resource.t(), String.t(), keyword()) :: AshMongoDB.result(map())
  def drop(r, name, opts \\ []) when is_binary(name) and name != "",
    do: command(r, :dropSearchIndex, [name: name], opts)

  @doc """
  Applies a reviewed definition change under the collection migration lock.

  Use string keys as returned in `latestDefinition`. Pass nil for absence.
  Swap the definitions for rollback. Atlas builds are asynchronous.

      AshMongoDB.SearchIndex.migrate(Item, "titles", :search, nil, definition)
  """
  @spec migrate(Ash.Resource.t(), String.t(), kind(), map() | nil, map() | nil, keyword()) ::
          AshMongoDB.result(map() | :unchanged)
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

  @doc """
  Preview a migration against one list entry or nil without writing to Atlas. Pass the expected previous and desired definitions in that order.

      :create = AshMongoDB.SearchIndex.plan(nil, :search, nil, %{"mappings" => %{"dynamic" => true}})
  """
  @spec plan(map() | nil, kind(), map() | nil, map() | nil) :: action() | {:error, term()}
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
