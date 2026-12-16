defmodule AshMongoDB.PrepareAggregate do
  @moduledoc false
  use Ash.Resource.Preparation

  # Ash 3.42 rebuilds the query for standalone aggregates. Carry the fields
  # omitted by that reconstruction through the action's data layer context.
  def prepare(%{action: %{preparations: [_ | _]}} = query, [], _), do: query
  def prepare(query, _, _), do: AshMongoDB.for_aggregate(query)
end

defmodule AshMongoDB.InstallAggregatePreparation do
  @moduledoc false
  use Spark.Dsl.Transformer
  alias Spark.Dsl.Transformer

  def after?(Ash.Resource.Transformers.SetPrimaryActions), do: true
  def after?(_), do: false

  def transform(state) do
    # Append after user preparations so combinations assembled by the read
    # action are captured too.
    with {:ok, state} <- Ash.Resource.Builder.add_preparation(state, AshMongoDB.PrepareAggregate),
         {:ok, prep} <-
           Ash.Resource.Builder.build_preparation(
             {AshMongoDB.PrepareAggregate, after_action_preparations?: true}
           ) do
      state =
        for %{type: :read, preparations: [_ | _]} = action <-
              Transformer.get_entities(state, [:actions]),
            reduce: state do
          state ->
            updated = %{action | preparations: action.preparations ++ [prep]}

            Transformer.replace_entity(
              state,
              [:actions],
              updated,
              &(&1.type == :read and &1.name == action.name)
            )
        end

      {:ok, state}
    end
  end
end
