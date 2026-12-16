defmodule AshMongoDB do
  @moduledoc "Combined aggregates and inspection helpers for MongoDB queries."
  alias AshMongoDB.{Connection, DataLayer, Pipeline}

  @doc "Return per-document write metadata, or nil for an ordinary read."
  defdelegate write_result(record), to: AshMongoDB.WriteResult, as: :get

  @doc "The document outcome, or nil when unavailable."
  def outcome(record), do: with(%{} = result <- write_result(record), do: result.outcome)

  @doc "Whether the write changed the stored document."
  def changed?(record), do: with(%{} = result <- write_result(record), do: result.changed?)

  @doc "Whether a visible attribute changed. Returns nil when unknown or hidden."
  def changed?(record, field) do
    with %{changed_fields: fields} when is_list(fields) <- write_result(record),
         %{public?: true, sensitive?: false} <-
           Ash.Resource.Info.attribute(record.__struct__, field),
         false <- field in Ash.Resource.Info.protected_fields(record.__struct__),
         true <- Ash.Resource.selected?(record, field) do
      field in fields
    else
      _ -> nil
    end
  end

  @doc "Count returned document outcomes and report the Ash bulk error count."
  defdelegate bulk_summary(result), to: AshMongoDB.WriteResult, as: :summary

  @doc """
  Whether this upsert inserted a document or changed a stored value.

  Returns false for an unchanged match or a returned skipped upsert, and nil
  for records without an upsert outcome. Check the returned record before
  reloading it. Bulk upserts need `return_records?: true`.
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
  """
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

  @doc "Count results, retaining duplicate rows in union_all branches."
  def count(query, opts \\ []), do: Ash.count(for_aggregate(Ash.Query.new(query)), opts)
  def count!(query, opts \\ []), do: Ash.count!(for_aggregate(Ash.Query.new(query)), opts)

  @doc "Run standalone aggregates on a MongoDB query, including combined reads."
  def aggregate(query, aggregates, opts \\ []),
    do: Ash.aggregate(for_aggregate(Ash.Query.new(query)), aggregates, opts)

  def aggregate!(query, aggregates, opts \\ []),
    do: Ash.aggregate!(for_aggregate(Ash.Query.new(query)), aggregates, opts)

  @doc "Compile a query without executing it. This does not run Ash action authorization."
  def pipeline(%Ash.Query{} = query) do
    with {:ok, q} <- Ash.Query.data_layer_query(query) do
      {stages, _} = Pipeline.read(q)
      {:ok, stages}
    end
  end

  @doc "Ask MongoDB to explain a compiled query. Execution statistics run the read on the server."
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
        [aggregate: DataLayer.source(r), pipeline: stages, cursor: %{}] ++
          Keyword.take(opts, [:hint, :comment])

      Mongo.command(
        Connection.repo(r),
        [explain: cmd, verbosity: mode],
        Connection.options(r, query)
      )
    end
  end

  @doc "Summarize winning plans and execution totals for a trusted query."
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
