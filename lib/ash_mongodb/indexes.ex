defmodule AshMongoDB.Indexes do
  @moduledoc """
  Index administration for trusted backend and test code. Assertions execute the
  query via explain without running Ash actions. Usage counters are per server.

  See [deployment](deployment.html) for index definitions and plan checks.

  See [MongoDB hidden indexes](https://www.mongodb.com/docs/manual/core/index-hidden/).
  """

  alias AshMongoDB.{Connection, DataLayer, Migrations}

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
