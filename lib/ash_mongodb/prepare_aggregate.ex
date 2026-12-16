defmodule AshMongoDB.PrepareAggregate do
  @moduledoc false
  use Ash.Resource.Preparation
  def temporal_safe?(_), do: true

  # Ash 3.42 rebuilds the query for standalone aggregates. Carry the fields
  # omitted by that reconstruction through the action's data layer context.
  def prepare(%{action: %{preparations: [_ | _]}} = query, [], _), do: query

  def prepare(query, _, _) do
    query = AshMongoDB.for_aggregate(query)

    cond do
      query.lock == :for_update ->
        query
        |> Ash.Query.set_context(%{data_layer: %{mongo_lock: :requested}})
        |> Ash.Query.before_transaction(&prepare_lock/1)

      is_map(query.action.pagination) ->
        # A caller can add a lock after for_read/4 has run preparations.
        Ash.Query.before_transaction(query, &prepare_lock/1)

      true ->
        query
    end
  end

  # Standalone aggregates skip before_transaction and lose the lock field. The
  # page-count query runs after this hook, so it can safely count without locks.
  defp prepare_lock(%{lock: nil} = query), do: query

  defp prepare_lock(query) do
    limit = if query.page, do: query.page[:limit]
    Ash.Query.set_context(query, %{data_layer: %{mongo_lock: {:read, limit}}})
  end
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
