defmodule AshMongoDB do
  @moduledoc """
  Combined aggregates and inspection helpers for MongoDB queries.

  Start with [Getting started](getting-started.html) to define a resource, write a document
  and read it back. Most operations go through Ash. Use this module to inspect writes,
  preserve combined queries in aggregates and inspect query plans.

  * [Queries and writes](queries.html) covers filters, relationships, upserts and history.
  * [Expressions](expressions.html) lists the functions available in filters and atomic changes.
  * [Search and reports](reports.html) covers proximity, vectors, windows and grouped results.
  * [Deployment](deployment.html) covers indexes, validators, migrations and sharding.
  * [Streams and storage](streams.html) covers change feeds, read models and GridFS.
  * [Transactions and tests](transactions.html) covers consistency, tenancy and the sandbox.

  Examples use resource modules such as `Item` and `Order` from your application.
  Pass an actor to Ash for policy checks. Plan inspection and driver operations are for trusted code.

  See [MongoDB aggregation pipelines](https://www.mongodb.com/docs/manual/core/aggregation-pipeline/).
  """

  @doc """
  Get a value-free diagnostic for a driver failure, or nil for unknown errors.
  Transaction labels take priority over numeric codes. The driver still handles
  retries. See [MongoDB transactions](https://www.mongodb.com/docs/manual/core/transactions/).

      AshMongoDB.error_hint(%Mongo.Error{code: 112})
  """
  @spec error_hint(term()) :: String.t() | nil
  defdelegate error_hint(error), to: AshMongoDB.Operation, as: :hint

  @typedoc "An Ash resource module or an existing query."
  @type queryable :: Ash.Resource.t() | Ash.Query.t()
  @typedoc "A successful value or an Ash or driver error."
  @type result(value) :: {:ok, value} | {:error, term()}
  @typedoc "Winning plan and cursor statistics. MongoDB may omit counters."
  @type plan :: %{
          indexes: [String.t()],
          collection_scan?: boolean(),
          stages: [String.t()],
          multikey?: boolean(),
          covered?: boolean(),
          index_candidates: [atom()],
          returned: non_neg_integer() | nil,
          examined: non_neg_integer() | nil,
          keys_examined: non_neg_integer() | nil,
          milliseconds: non_neg_integer() | nil
        }

  alias AshMongoDB.{Connection, DataLayer, Pipeline}

  @doc """
  Return per-document write metadata, or nil for an ordinary read. Use the record returned by the action before reloading.

      AshMongoDB.write_result(item)
  """
  @spec write_result(Ash.Resource.Record.t()) :: AshMongoDB.WriteResult.t() | nil
  defdelegate write_result(record), to: AshMongoDB.WriteResult, as: :get

  @doc """
  Return the stored attributes immediately before a tracked write.
  Unchanged and returned skipped upserts also have a previous record. Inserts,
  ordinary reads and writes without an observed previous document return nil.

      updated = Ash.update!(item, %{score: 42})
      previous = AshMongoDB.previous_record(updated)
      previous.score

  The snapshot has no loaded relationships or prior write history. Ash field
  policies and selection apply. Sensitive values are accessible to authorized
  code. The optional `previous_values` list limits capture to those attributes
  and the primary key. An empty list disables capture.
  """
  @spec previous_record(Ash.Resource.Record.t()) :: Ash.Resource.Record.t() | nil
  def previous_record(record),
    do: with(%{} = result <- write_result(record), do: result.previous_record)

  @doc """
  The document outcome, or nil when unavailable. Use this to distinguish an insert from a changed match.

      AshMongoDB.outcome(item)
  """
  @spec outcome(Ash.Resource.Record.t()) :: AshMongoDB.WriteResult.outcome() | nil
  def outcome(record), do: with(%{} = result <- write_result(record), do: result.outcome)

  @doc """
  Whether the write changed the stored document. Returns nil when the record carries no result.

      AshMongoDB.changed?(item)
  """
  @spec changed?(Ash.Resource.Record.t()) :: boolean() | nil
  def changed?(record), do: with(%{} = result <- write_result(record), do: result.changed?)

  @doc """
  Whether a visible attribute changed. Pass its Ash name. Returns nil for unknown or hidden fields.

      AshMongoDB.changed?(item, :sku)
  """
  @spec changed?(Ash.Resource.Record.t(), atom()) :: boolean() | nil
  def changed?(record, field) do
    with %{changed_fields: fields} when is_list(fields) <- write_result(record),
         %Ash.Resource.Attribute{} <-
           Ash.Resource.Info.attribute(record.__struct__, field),
         true <- Ash.Resource.selected?(record, field) do
      field in fields
    else
      _ -> nil
    end
  end

  @doc """
  Count returned document outcomes and report the Ash bulk error count. Request records with tracked results or outcome counts will be nil.

      result = Ash.bulk_create!([%{sku: "book"}], Item, :create, return_records?: true)
      AshMongoDB.bulk_summary(result)
  """
  @spec bulk_summary(Ash.BulkResult.t()) :: AshMongoDB.WriteResult.summary()
  defdelegate bulk_summary(result), to: AshMongoDB.WriteResult, as: :summary

  @doc """
  Whether this upsert inserted a document or changed a stored value.

  Returns false for an unchanged match or a returned skipped upsert, and nil
  for records without an upsert outcome. Check the returned record before
  reloading it. Bulk upserts need `return_records?: true`.

      row = Ash.create!(Item, %{sku: "book", tags: []}, upsert?: true, upsert_identity: :sku_key, upsert_fields: [:tags])
      AshMongoDB.upsert_changed?(row)
  """
  @spec upsert_changed?(Ash.Resource.Record.t()) :: boolean() | nil
  def upsert_changed?(record) do
    case write_result(record) do
      %{operation: :upsert, changed?: changed} -> changed
      _ -> nil
    end
  end

  @doc """
  Preserve combined branches through Ash's standalone aggregate dispatch.
  Call after building the combination and before Ash.count/2, Ash.sum/3 or
  Ash.aggregate/3. The outer query still runs through Ash aggregate actions.

      combined |> AshMongoDB.for_aggregate() |> Ash.sum!(:score)
  """
  @spec for_aggregate(Ash.Query.t()) :: Ash.Query.t()
  def for_aggregate(%Ash.Query{combination_of: []} = query) do
    if get_in(query.context, [:data_layer, :mongo_aggregate_branches]) do
      Ash.Query.set_context(query, %{data_layer: %{mongo_aggregate_branches: nil}})
    else
      query
    end
  end

  def for_aggregate(%Ash.Query{} = query) do
    Ash.Query.set_context(query, %{data_layer: %{mongo_aggregate_branches: query.combination_of}})
  end

  @doc """
  Count results, retaining duplicate rows in union_all branches. Options pass through to Ash.

      AshMongoDB.count(combined, actor: actor)
  """
  @spec count(AshMongoDB.queryable(), keyword()) :: result(non_neg_integer())
  def count(query, opts \\ []), do: Ash.count(for_aggregate(Ash.Query.new(query)), opts)

  @doc """
  Like `count/2`, raising on failure.

      AshMongoDB.count!(Item)
  """
  @spec count!(AshMongoDB.queryable(), keyword()) :: non_neg_integer()
  def count!(query, opts \\ []), do: Ash.count!(for_aggregate(Ash.Query.new(query)), opts)

  @doc """
  Run standalone aggregates on a MongoDB query, including combined reads. Pass one Ash aggregate definition or a list.

      AshMongoDB.aggregate(Order, [{:total, :sum, [field: :amount]}])
  """
  @spec aggregate(AshMongoDB.queryable(), Ash.aggregate() | [Ash.aggregate()], keyword()) ::
          result(map())
  def aggregate(query, aggregates, opts \\ []),
    do: Ash.aggregate(for_aggregate(Ash.Query.new(query)), aggregates, opts)

  @doc """
  Like `aggregate/3`, raising on failure.

      AshMongoDB.aggregate!(Order, [{:orders, :count}])
  """
  @spec aggregate!(AshMongoDB.queryable(), Ash.aggregate() | [Ash.aggregate()], keyword()) ::
          map()
  def aggregate!(query, aggregates, opts \\ []),
    do: Ash.aggregate!(for_aggregate(Ash.Query.new(query)), aggregates, opts)

  @doc """
  Compile a query without executing it. This does not run Ash action authorization. Treat literal filter values in the output as private.

      Item |> Ash.Query.limit(5) |> AshMongoDB.pipeline()
  """
  @spec pipeline(Ash.Query.t()) :: result([map()])
  def pipeline(%Ash.Query{} = query) do
    with {:ok, q} <- Ash.Query.data_layer_query(query) do
      {stages, _} = Pipeline.read(q)
      {:ok, stages}
    end
  end

  @doc """
  Compile standalone aggregate tuples without executing an action or authorizing
  a read. Treat the pipeline as private. Multiple aggregates use positional
  keys such as `a0` and `a1` in the supplied order.

      AshMongoDB.aggregate_pipeline(query, [{:rows, :count}, {:total, :sum, field: :score}])
  """
  @spec aggregate_pipeline(Ash.Query.t(), Ash.aggregate() | [Ash.aggregate()]) :: result([map()])
  def aggregate_pipeline(%Ash.Query{} = query, aggregates) do
    with {:ok, q} <- Ash.Query.data_layer_query(query),
         {:ok, aggs} <- compile_aggregates(query.resource, List.wrap(aggregates)) do
      {p, _} = Pipeline.aggregate_input(q, aggs)

      stages =
        AshMongoDB.Temporal.with_instant(q.as_of, fn ->
          case aggs do
            [a] ->
              Pipeline.group(q.resource, a)

            many ->
              indexed = Enum.with_index(many, fn a, i -> {a, "a#{i}"} end)
              elem(Pipeline.groups(q.resource, indexed), 1)
          end
        end)

      {:ok, p ++ stages}
    end
  end

  defp compile_aggregates(_, []),
    do: {:error, ArgumentError.exception("supply at least one aggregate")}

  defp compile_aggregates(r, aggs) do
    Enum.reduce_while(aggs, {:ok, []}, fn spec, {:ok, acc} ->
      result =
        case spec do
          {name, kind} ->
            Ash.Query.Aggregate.new(r, name, kind)

          {name, kind, opts} ->
            Ash.Query.Aggregate.new(r, name, kind, opts)

          %Ash.Query.Aggregate{resource: ^r} = a ->
            {:ok, a}

          _ ->
            {:error, ArgumentError.exception("expected a standalone aggregate for #{inspect(r)}")}
        end

      case result do
        {:ok, %{relationship_path: []} = a} ->
          {:cont, {:ok, [a | acc]}}

        {:ok, _} ->
          {:halt, {:error, ArgumentError.exception("query the related resource directly")}}

        error ->
          {:halt, error}
      end
    end)
    |> case do
      {:ok, reversed} -> {:ok, Enum.reverse(reversed)}
      error -> error
    end
  end

  @typedoc "Target selection and value computation before a query write. No database commands are issued."
  @type write_plan :: %{
          operation: :update | :destroy,
          collection: String.t(),
          selection: [map()],
          assignments: [map()],
          snapshot?: boolean(),
          temporal?: boolean(),
          integrity?: boolean()
        }

  @doc """
  Inspect a bulk write's selection and assignment stages without applying changes.
  Use a prepared atomic changeset for an update or a filtered destroy. A bare
  `:destroy` uses the query alone. This preview skips Ash authorization and hooks.
  It contains literal values. Never execute it as an authorized command.

      changeset = Ash.Changeset.fully_atomic_changeset(Item, :bump, %{})
      AshMongoDB.write_plan(query, changeset)
      AshMongoDB.write_plan(query, :destroy)

  Snapshot assignments may include lookups evaluated before any mutation.
  Command batching, history records and integrity side effects happen at runtime.
  """
  @spec write_plan(Ash.Query.t(), Ash.Changeset.t() | :destroy) :: result(write_plan())
  def write_plan(%Ash.Query{resource: r} = query, :destroy) do
    write_plan(query, %{Ash.Changeset.new(r) | action_type: :destroy})
  end

  def write_plan(
        %Ash.Query{resource: r} = query,
        %Ash.Changeset{resource: r, valid?: true, action_type: kind} = c
      )
      when kind in [:update, :destroy] do
    with {:ok, q} <- Ash.Query.data_layer_query(query) do
      {:ok, DataLayer.preview_write(q, c, kind)}
    end
  end

  def write_plan(_, _),
    do:
      {:error,
       ArgumentError.exception(
         "expected a valid update or destroy changeset for the query resource"
       )}

  @doc """
  Ask MongoDB to explain a compiled query. Execution statistics run the read on the server. The default requests the planner only. See [explain results](https://www.mongodb.com/docs/manual/reference/explain-results/).

      AshMongoDB.explain(Ash.Query.new(Item), :execution_stats)
  """
  @spec explain(Ash.Query.t(), :query_planner | :execution_stats | :all_plans_execution) ::
          result(map())
  def explain(%Ash.Query{resource: r} = query, verbosity \\ :query_planner) do
    mode =
      Map.fetch!(
        %{
          query_planner: "queryPlanner",
          execution_stats: "executionStats",
          all_plans_execution: "allPlansExecution"
        },
        verbosity
      )

    with {:ok, stages} <- pipeline(query) do
      opts = get_in(query.context, [:data_layer, :mongo_read_options]) || []

      cmd =
        [aggregate: AshMongoDB.Collection.source(r, query), pipeline: stages, cursor: %{}] ++
          Keyword.take(opts, [:hint, :comment])

      Mongo.command(
        Connection.repo(r),
        [explain: cmd, verbosity: mode],
        Connection.options(r, query)
      )
    end
  end

  @doc """
  Summarize winning plans and execution totals for a trusted query. This executes the read. The cursor count can differ from the final number of rows after grouping.

      {:ok, plan} = AshMongoDB.diagnostics(Ash.Query.new(Item))
      plan.indexes
  """
  @spec diagnostics(Ash.Query.t()) :: result(plan())
  def diagnostics(q) do
    with {:ok, doc} <- explain(q, :execution_stats) do
      cursor = Enum.find_value(doc["stages"] || [], doc, & &1["$cursor"])
      stats = cursor["executionStats"] || %{}
      plans = [get_in(cursor, ["queryPlanner", "winningPlan"]), stats["executionStages"]]
      stages = collect(plans, "stage")

      scans =
        "COLLSCAN" in stages or Enum.any?(collect(doc["stages"], "collectionScans"), &(&1 > 0))

      indexes = Enum.uniq(collect(plans, "indexName") ++ collect(doc["stages"], "indexesUsed"))
      fields = (q.filter && Ash.Filter.list_refs(q.filter)) || []

      candidates =
        for %Ash.Query.Ref{attribute: %Ash.Resource.Attribute{name: name}, relationship_path: []} <-
              fields,
            uniq: true,
            do: name

      {:ok,
       %{
         indexes: indexes,
         collection_scan?: scans,
         stages: Enum.uniq(stages),
         multikey?: true in collect(plans, "isMultiKey"),
         covered?: "PROJECTION_COVERED" in stages and not scans and "FETCH" not in stages,
         index_candidates: if(scans, do: candidates, else: []),
         returned: stats["nReturned"],
         examined: stats["totalDocsExamined"],
         keys_examined: stats["totalKeysExamined"],
         milliseconds: stats["executionTimeMillis"]
       }}
    end
  end

  defp collect(map, k) when is_map(map),
    do:
      List.wrap(map[k]) ++
        collect(
          Map.values(
            Map.drop(map, ["rejectedPlans", "allPlansExecution", "command", "parsedQuery"])
          ),
          k
        )

  defp collect(list, k) when is_list(list), do: Enum.flat_map(list, &collect(&1, k))
  defp collect(_, _), do: []
end
