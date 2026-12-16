defmodule AshMongoDB.Indexes do
  @moduledoc """
  Index administration for trusted backend and test code. Assertions execute the
  query via explain without running Ash actions. Usage counters are per server.
  """
  alias AshMongoDB.{Connection, DataLayer, Migrations}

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

  @doc "Hide or unhide an index for planner experiments. This changes live collection metadata."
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

  def assert_uses_index(query, name) do
    plan = plan!(query)

    unless to_string(name) in plan.indexes,
      do: raise(RuntimeError, "expected index #{name}, used #{inspect(plan.indexes)}")

    plan
  end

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
