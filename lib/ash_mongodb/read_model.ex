defmodule AshMongoDB.ReadModel do
  @moduledoc """
  Explicit read-only views and materialized projections. Only for trusted deployment code.

  Declare the source and pipeline in the target resource. See [read models](streams.html).

  See [MongoDB materialized views](https://www.mongodb.com/docs/manual/core/materialized-views/).
  """

  alias AshMongoDB.{Connection, DataLayer, Migrations, Consumer}
  alias Ash.Resource.Info

  defp definition!(r) do
    spec =
      Spark.Dsl.Extension.get_opt(r, [:mongodb], :read_model) ||
        raise ArgumentError, "missing read_model"

    spec = Keyword.validate!(spec, [:source, :pipeline, mode: :view])
    source = Keyword.fetch!(spec, :source)
    pipeline = Keyword.fetch!(spec, :pipeline)

    unless DataLayer.repo(source) == DataLayer.repo(r) and
             DataLayer.source(source) != DataLayer.source(r) and
             Enum.all?(Info.actions(r), &(&1.type == :read)) and Info.authorizers(source) == [] and
             is_nil(Info.base_filter(source)) and
             !Info.temporal?(source) and !Info.temporal?(r) and
             Info.multitenancy_strategy(source) == Info.multitenancy_strategy(r) and
             Info.multitenancy_strategy(r) != :attribute and spec[:mode] in [:view, :materialized] and
             is_list(pipeline) and
             Enum.all?(pipeline, fn stage ->
               is_map(stage) and map_size(stage) == 1 and
                 hd(Map.keys(stage)) not in ["$out", "$merge"]
             end),
           do:
             raise(
               ArgumentError,
               "expected read-only target and dedicated source on the same topology with a read pipeline"
             )

    {spec[:mode], source, pipeline}
  end

  defp driver(r, opts) do
    if Mongo.get_session([]),
      do: raise(ArgumentError, "read model deployment requires a separate session")

    Connection.options(r, Map.new(opts))
  end

  @doc """
  Create a read-only view, or update it if the supplied previous definition matches. Pass the previous pipeline in `:previous` to update an existing view. Drift returns `{:error, :view_drift}`.

      AshMongoDB.ReadModel.migrate(AuthorView, previous: old_pipeline)
  """
  @spec migrate(Ash.Resource.t(), keyword()) :: AshMongoDB.result(map() | :unchanged)
  def migrate(r, opts \\ []) do
    {:view, source, pipeline} = definition!(r)
    db = driver(r, opts)
    repo = DataLayer.repo(r)
    name = DataLayer.source(r)
    from = DataLayer.source(source)

    Migrations.with_lock(r, opts, fn ->
      with {:ok, %{"cursor" => %{"firstBatch" => entries}}} <-
             Mongo.command(repo, [listCollections: 1, filter: %{name: name}], db) do
        case entries do
          [] ->
            Mongo.command(repo, [create: name, viewOn: from, pipeline: pipeline], db)

          [%{"type" => "view", "options" => %{"viewOn" => ^from, "pipeline" => ^pipeline}}] ->
            {:ok, :unchanged}

          [%{"type" => "view", "options" => %{"viewOn" => ^from, "pipeline" => old}}] ->
            if old == opts[:previous],
              do: Mongo.command(repo, [collMod: name, viewOn: from, pipeline: pipeline], db),
              else: {:error, :view_drift}

          _ ->
            {:error, :incompatible_collection}
        end
      end
    end)
  end

  @doc """
  Replace the entire declared target via $out. With mode: :merge, retain unrelated target IDs. Use a dedicated target. See [MongoDB $merge](https://www.mongodb.com/docs/manual/reference/operator/aggregation/merge/).

      AshMongoDB.ReadModel.refresh!(AuthorSummary, mode: :merge)
  """
  @spec refresh!(Ash.Resource.t(), keyword()) :: :ok
  def refresh!(r, opts \\ []) do
    {:materialized, source, pipeline} = definition!(r)
    db = driver(r, opts)
    name = DataLayer.source(r)

    terminal =
      case Keyword.get(opts, :mode, :replace) do
        :replace ->
          %{"$out" => name}

        :merge ->
          %{
            "$merge" => %{
              "into" => name,
              "on" => "_id",
              "whenMatched" => "replace",
              "whenNotMatched" => "insert"
            }
          }
      end

    Migrations.with_lock(r, opts, fn ->
      case Mongo.aggregate(
             DataLayer.repo(r),
             DataLayer.source(source),
             pipeline ++ [terminal],
             db
           ) do
        {:error, e} -> raise e
        stream -> Enum.to_list(stream)
      end

      :ok
    end)
  end

  @doc """
  Refresh dependencies before downstream materializations. Reject cycles before writing. Returns resources in execution order. Pause followers before rebuilding.

      AshMongoDB.ReadModel.rebuild!([AuthorSummary])
  """
  @spec rebuild!([Ash.Resource.t()], keyword()) :: [Ash.Resource.t()]
  def rebuild!(resources, opts \\ []) do
    order = Enum.reduce(resources, [], &visit(&1, &2, []))

    Enum.each(order, fn r ->
      case definition!(r) do
        {:materialized, _, _} -> refresh!(r, opts)
        {:view, _, _} -> {:ok, _} = migrate(r, opts)
      end
    end)

    order
  end

  defp visit(r, order, path) do
    if r in path, do: raise(ArgumentError, "cyclic read model")

    if r in order do
      order
    else
      {_, source, _} = definition!(r)

      deps =
        if Spark.Dsl.Extension.get_opt(source, [:mongodb], :read_model),
          do: visit(source, order, [r | path]),
          else: order

      deps ++ [r]
    end
  end

  @doc """
  Initialize and follow an ID-preserving, document-local materialization. Runs continuously unless bounded by `:limit`. Uses `AshMongoDB.Consumer` for checkpointing.

      AshMongoDB.ReadModel.follow!(AuthorSummary, limit: 50)
  """
  @spec follow!(Ash.Resource.t(), keyword()) :: :ok | :busy
  def follow!(r, opts \\ []) do
    {:materialized, source, pipeline} = definition!(r)
    db = driver(r, opts)

    unless Enum.all?(pipeline, fn stage ->
             case Map.to_list(stage) do
               [{"$match", _}] ->
                 true

               [{op, fields}] when op in ["$project", "$set", "$addFields"] ->
                 is_map(fields) and
                   Enum.all?(
                     Map.keys(fields),
                     &(is_binary(&1) and &1 != "_id" and !String.starts_with?(&1, "_id."))
                   )

               _ ->
                 false
             end
           end),
           do:
             raise(
               ArgumentError,
               "incremental materialization requires ID-preserving projections, sets or filters"
             )

    target = DataLayer.source(r)
    repo = DataLayer.repo(r)

    handler = fn e ->
      id = e.metadata.key["_id"]
      selector = %{"_id" => %{"$eq" => id}}

      case DataLayer.fetch(source, [%{"$match" => selector} | pipeline], Map.new(opts)) do
        {:ok, [%{"_id" => ^id} = row]} ->
          {:ok, _} = Mongo.replace_one(repo, target, selector, row, [upsert: true] ++ db)

        {:ok, []} ->
          {:ok, _} = Mongo.delete_one(repo, target, selector, db)

        {:error, error} ->
          raise error
      end

      :ok
    end

    Consumer.run!(
      source,
      "read_model:" <> target,
      handler,
      [initialize: fn -> refresh!(r, opts) end, operations: [:insert, :update, :replace, :delete]] ++
        Keyword.take(opts, [:tenant, :limit, :lease_ms])
    )
  end
end
