defmodule AshMongoDB.ManualRelationship do
  @moduledoc """
  Optional database representation for an Ash manual relationship.

  Implement alongside Ash.Resource.ManualRelationship. Return an Ash expression
  over the destination using parent(field) to reference the source record.
  The predicate must implement the same selection as the module's load/3.
  """
  @callback mongo_filter(keyword()) :: Ash.Expr.t()
end
