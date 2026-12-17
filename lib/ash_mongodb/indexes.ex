defmodule AshMongoDB.Indexes do
  @moduledoc """
  Index administration for trusted backend and test code. Assertions execute the
  query via explain without running Ash actions. Usage counters are per server.

  See [deployment](deployment.html) for index definitions and plan checks.

  See [MongoDB hidden indexes](https://www.mongodb.com/docs/manual/core/index-hidden/).
  """

  alias AshMongoDB.{Connection, DataLayer, Migrations}

  @typedoc "Ordered stored keys, matching declared index names and any limits on the suggestion."
  @type recommendation :: %{
          key: [{String.t(), 1 | -1}],
          declared: [String.t()],
          warnings: [:partial_filter | :transformed_sort | :stage_boundary | :key_limit]
        }

  @doc """
  Suggest a compound index from the leading match and sort stages without reading
  the database. Use `keyset?: true` to include Ash's stable pagination order.
  Only direct equality, sort and range fields are considered, in that order.
  No filter values appear in the result. An empty key means no suggestion.

      query = Post |> Ash.Query.filter(author_id == ^id) |> Ash.Query.sort(likes: :desc_nils_last)
      {:ok, recommendation} = AshMongoDB.Indexes.recommend(query, keyset?: true)
      recommendation.key

  Declared names indicate compatible key prefixes in the resource, not live
  planner choices. Check with `AshMongoDB.diagnostics/1` on representative data.
  See the [MongoDB ESR guideline](https://www.mongodb.com/docs/manual/tutorial/equality-sort-range-guideline/).
  """
  @spec recommend(Ash.Query.t(), keyword()) :: AshMongoDB.result(recommendation())
  def recommend(%Ash.Query{} = query, opts \\ []) do
    opts = Keyword.validate!(opts, keyset?: false)

    query =
      if opts[:keyset?] and not Ash.Actions.Sort.sorting_on_identity?(query) do
        pagination = query.action && query.action.pagination
        stable = if pagination, do: pagination.stable_sort
        Ash.Query.sort(query, stable || Ash.Resource.Info.primary_key(query.resource))
      else
        query
      end

    with {:ok, pipeline} <- AshMongoDB.pipeline(query) do
      {matches, rest} = Enum.split_while(pipeline, &Map.has_key?(&1, "$match"))
      terms = Enum.flat_map(matches, &terms(&1["$match"]))
      eq = for {:eq, name} <- terms, do: {name, 1}
      ranges = for {:range, name} <- terms, do: {name, 1}

      sort =
        case rest do
          [%{"$sort" => fields} | _] -> fields
          _ -> []
        end

      key = Enum.uniq_by(eq ++ sort ++ ranges, &elem(&1, 0))

      warnings =
        for {true, reason} <- [
              {:unsupported in terms, :partial_filter},
              {sort == [] and Enum.any?(rest, &Map.has_key?(&1, "$sort")), :transformed_sort},
              {match?([%{"$lookup" => _} | _], rest) or
                 (matches == [] and sort == [] and not match?([%{"$project" => _}], rest)),
               :stage_boundary},
              {length(key) > 32, :key_limit}
            ],
            do: reason

      key = if length(key) > 32, do: [], else: key

      {:ok,
       %{
         key: key,
         declared: declared(query.resource, key, length(Enum.uniq(eq))),
         warnings: warnings
       }}
    end
  end

  defp terms(match) do
    Enum.flat_map(match, fn
      {"$and", children} ->
        Enum.flat_map(children, &terms/1)

      {"$" <> _, _} ->
        [:unsupported]

      {field, %{"$eq" => _}} ->
        [{:eq, field}]

      {field, ops} when is_map(ops) ->
        if Enum.any?(~w($gt $gte $lt $lte $in), &Map.has_key?(ops, &1)),
          do: [{:range, field}],
          else: [:unsupported]

      _ ->
        [:unsupported]
    end)
  end

  defp declared(_, [], _), do: []

  defp declared(resource, key, n) do
    specs = [[name: "_id_", key: [_id: 1]] | AshMongoDB.Schema.indexes(resource)]
    {equal, order} = Enum.split(key, n)

    for spec <- specs,
        !Enum.any?([:hidden, :sparse, :partialFilterExpression, :collation], &spec[&1]),
        prefix = Enum.take(spec[:key], length(key)),
        Enum.all?(prefix, fn {_, d} -> d in [1, -1] end),
        {fixed, suffix} = Enum.split(Enum.map(prefix, fn {f, d} -> {to_string(f), d} end), n),
        Enum.sort(Enum.map(fixed, &elem(&1, 0))) == Enum.sort(Enum.map(equal, &elem(&1, 0))),
        suffix == order or suffix == Enum.map(order, fn {k, d} -> {k, -d} end),
        do: spec[:name]
  end

  @doc """
  Read per-host index access counters and their start times. Compare over a representative workload before removing an index.

      AshMongoDB.Indexes.usage(Item)
  """
  @spec usage(Ash.Resource.t(), keyword()) ::
          AshMongoDB.result([
            %{
              name: String.t(),
              host: String.t(),
              operations: non_neg_integer(),
              since: DateTime.t(),
              hidden?: boolean()
            }
          ])
  def usage(resource, opts \\ []) do
    case DataLayer.fetch(resource, [%{"$indexStats" => %{}}], Map.new(opts)) do
      {:ok, rows} ->
        {:ok,
         Enum.map(rows, fn row ->
           %{
             name: row["name"],
             host: row["host"],
             operations: row["accesses"]["ops"],
             since: row["accesses"]["since"],
             hidden?: row["spec"]["hidden"] || false
           }
         end)}

      error ->
        error
    end
  end

  @doc """
  Hide or unhide an index for planner experiments. This changes live collection metadata. Pass false to restore visibility. The primary index cannot be hidden.

      AshMongoDB.Indexes.set_hidden(Item, "by_title", false)
  """
  @spec set_hidden(Ash.Resource.t(), String.t(), boolean(), keyword()) :: AshMongoDB.result(map())
  def set_hidden(resource, name, hidden?, opts \\ [])
      when is_binary(name) and name != "_id_" and is_boolean(hidden?) do
    Migrations.with_lock(resource, opts, fn ->
      Mongo.command(
        Connection.repo(resource),
        [collMod: DataLayer.source(resource), index: %{name: name, hidden: hidden?}],
        Connection.options(resource, Map.new(opts))
      )
    end)
  end

  @doc """
  Return the plan or raise if the winning plan did not use this index.

      AshMongoDB.Indexes.assert_uses_index(query, "by_title")
  """
  @spec assert_uses_index(Ash.Query.t(), String.t() | atom()) :: AshMongoDB.plan()
  def assert_uses_index(query, name) do
    plan = plan!(query)

    unless to_string(name) in plan.indexes,
      do: raise(RuntimeError, "expected index #{name}, used #{inspect(plan.indexes)}")

    plan
  end

  @doc """
  Return the plan or raise if a scan occurs or no plan stages are available.

      AshMongoDB.Indexes.refute_collection_scan(query)
  """
  @spec refute_collection_scan(Ash.Query.t()) :: AshMongoDB.plan()
  def refute_collection_scan(query) do
    plan = plan!(query)

    if plan.collection_scan? or plan.stages == [],
      do: raise(RuntimeError, "collection scan or unavailable plan: #{inspect(plan.stages)}")

    plan
  end

  defp plan!(query) do
    case AshMongoDB.diagnostics(query) do
      {:ok, plan} -> plan
      {:error, reason} -> raise reason
    end
  end
end
