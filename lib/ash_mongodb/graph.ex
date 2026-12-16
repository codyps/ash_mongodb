defmodule AshMongoDB.Graph do
  @moduledoc """
  Recursive self-relationships over dedicated collections.

  Build a query with `AshMongoDB.Native.descendants/3` or `AshMongoDB.Native.ancestors/3`. The relationship must point back to the same resource.

      Category |> AshMongoDB.Native.descendants(:children, from: parent.id) |> Ash.read!()

  See [MongoDB $graphLookup](https://www.mongodb.com/docs/manual/reference/operator/aggregation/graphLookup/).
  """

  alias Ash.Resource.Info
  alias AshMongoDB.{Document, DataLayer}

  @doc """
  Compile a direct self-relationship into aggregation stages, starting at `:from`. The root is excluded. Use `AshMongoDB.Native.descendants/3` to apply these stages to an Ash query.

      AshMongoDB.Graph.build(Category, :children, :has_many, from: root.id, max_depth: 2)
  """
  @spec build(Ash.Resource.t(), atom(), :has_many | :belongs_to, AshMongoDB.Native.traversal()) ::
          [map()]
  def build(r, relation, kind, opts) do
    opts = Keyword.validate!(opts, [:from, :max_depth, :filter])
    depth = Keyword.get(opts, :max_depth, 10)
    rel = Info.relationship(r, relation)

    unless rel && rel.type == kind && rel.destination == r && is_nil(rel.filter) &&
             !Map.get(rel, :no_attributes?) && is_nil(Map.get(rel, :manual)) &&
             is_nil(rel.read_action) && is_nil(Info.base_filter(r)) &&
             Info.authorizers(r) == [] && Info.multitenancy_strategy(r) != :attribute &&
             !Info.temporal?(r) && length(Info.primary_key(r)) == 1 && is_integer(depth) &&
             depth >= 1 do
      raise ArgumentError,
            "expected a direct unfiltered self relationship, positive depth and a dedicated non-temporal collection without authorizers"
    end

    [pk] = Info.primary_key(r)
    id = Keyword.fetch!(opts, :from)
    if is_nil(id), do: raise(ArgumentError, "expected a starting primary key")
    source = Document.field(r, rel.source_attribute)
    dest = Document.field(r, rel.destination_attribute)

    restrict =
      for {field, value} <- Document.dump(r, opts[:filter] || []), into: %{} do
        {field, %{"$eq" => value}}
      end

    root = Document.identity(r, %{pk => id})

    [
      %{"$match" => %{"_id" => %{"$eq" => root}}},
      %{
        "$graphLookup" => %{
          "from" => DataLayer.source(r),
          "startWith" => "$" <> source,
          "connectFromField" => source,
          "connectToField" => dest,
          "maxDepth" => depth - 1,
          "as" => "__ash_nodes",
          "depthField" => "__ash_depth",
          "restrictSearchWithMatch" => %{"$and" => [restrict, %{"_id" => %{"$ne" => root}}]}
        }
      },
      %{"$unwind" => "$__ash_nodes"},
      %{"$replaceWith" => "$__ash_nodes"},
      %{"$set" => %{"__ash_depth" => %{"$add" => ["$__ash_depth", 1]}}}
    ]
  end
end
