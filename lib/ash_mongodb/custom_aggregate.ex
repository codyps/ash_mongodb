defmodule AshMongoDB.CustomAggregate do
  @moduledoc """
  Implements a trusted MongoDB accumulator for an Ash custom aggregate.
  Return a single $group accumulator, for example
  `%{"$stdDevPop" => "$" <> AshMongoDB.Document.field(resource, opts[:field])}`.
  """
  @callback accumulator(Ash.Resource.t(), keyword()) :: map()
end
