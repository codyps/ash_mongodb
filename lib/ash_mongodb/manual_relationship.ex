defmodule AshMongoDB.ManualRelationship do
  @moduledoc """
  Optional database representation for an Ash manual relationship.

  Implement alongside Ash.Resource.ManualRelationship. Return an Ash expression
  over the destination using parent(field) to reference the source record.
  The predicate must implement the same selection as the module's load/3.

  In the manual relationship module, import `Ash.Expr` and implement the filter alongside `load/3`.

      @behaviour AshMongoDB.ManualRelationship
      import Ash.Expr
      def mongo_filter(_opts), do: expr(author_id == parent(id))

  See [MongoDB $lookup](https://www.mongodb.com/docs/manual/reference/operator/aggregation/lookup/).
  """

  @doc "Build the destination predicate using the relationship options."
  @callback mongo_filter(keyword()) :: Ash.Expr.t()
end
