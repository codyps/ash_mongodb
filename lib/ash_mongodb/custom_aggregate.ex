defmodule AshMongoDB.CustomAggregate do
  @moduledoc """
  Implements a trusted MongoDB accumulator for an Ash custom aggregate.
  Use stored field names and trusted options.

      defmodule MyApp.PopulationDeviation do
        @behaviour AshMongoDB.CustomAggregate
        def accumulator(_resource, _opts), do: %{"$stdDevPop" => "$score"}
      end

  See [MongoDB $group](https://www.mongodb.com/docs/manual/reference/operator/aggregation/group/).
  """

  @doc "Return a single MongoDB accumulator for the destination resource."
  @callback accumulator(Ash.Resource.t(), keyword()) :: map()
end
