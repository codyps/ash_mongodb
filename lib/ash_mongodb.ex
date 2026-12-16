defmodule AshMongoDB do
  @moduledoc "Inspection helpers for trusted Ash queries."
  alias AshMongoDB.{Connection, DataLayer, Pipeline}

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
      cmd = [aggregate: DataLayer.source(r), pipeline: stages, cursor: %{}]

      Mongo.command(
        Connection.repo(r),
        [explain: cmd, verbosity: mode],
        Connection.options(r, query)
      )
    end
  end
end
