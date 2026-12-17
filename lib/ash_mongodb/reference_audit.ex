defmodule AshMongoDB.ReferenceAudit do
  @moduledoc """
  Trusted, read-only orphan audit and repair planning. This bypasses Ash policies.
  Counts are complete and the sample is bounded per relationship. Treat IDs as
  private. Recheck candidates before repairing them through authorized actions.
  See [MongoDB lookup](https://www.mongodb.com/docs/manual/reference/operator/aggregation/lookup/).
  """
  alias AshMongoDB.{Connection, Document, DataLayer, Integrity}
  alias Ash.Resource.Info

  @typedoc "Candidate repairs for a single reference. No writes are executed."
  @type finding :: %{
          relationship: atom(),
          count: non_neg_integer(),
          sample_ids: [term()],
          actions: [:restore_parent | :reassign | :nilify]
        }
  @doc """
  Check every enforced reference, or select belongs-to relationships explicitly
  for an audit before enabling enforcement. Pass `tenant` for tenant resources.

      AshMongoDB.ReferenceAudit.plan(Branch, relationships: [:region], limit: 10)
  """
  @spec plan(Ash.Resource.t(), keyword()) :: [finding()]
  def plan(r, opts \\ []) do
    refs = Spark.Dsl.Extension.get_opt(r, [:mongodb], :references, [])
    opts = Keyword.validate!(opts, [:tenant, relationships: refs, limit: 25])
    unless opts[:limit] in 1..1000, do: raise(ArgumentError, "limit must be 1..1000")
    db = Connection.options(r, Map.new(opts))

    for name <- opts[:relationships] do
      {parent, pairs} = Integrity.mapping(r, name)
      fields = Enum.map(Keyword.keys(pairs), &Info.attribute(r, &1))
      optional = Enum.all?(fields, &(&1.allow_nil? and !&1.primary_key?))
      {scope, joined} = scope(r, parent, pairs, opts[:tenant])
      present = for {a, _} <- pairs, do: %{Document.field(r, a) => %{"$ne" => nil}}
      selector = if optional, do: Map.put(scope, "$or", present), else: scope

      vars =
        Enum.with_index(joined, fn {a, b}, i ->
          {"key#{i}", Document.field(r, a), Document.field(parent, b)}
        end)

      comparisons = for {var, _, b} <- vars, do: %{"$eq" => ["$" <> b, "$$" <> var]}

      lookup = %{
        "from" => DataLayer.source(parent),
        "as" => "__ash_match",
        "let" => Map.new(vars, fn {var, a, _} -> {var, "$" <> a} end),
        "pipeline" => [
          %{"$match" => %{"$expr" => %{"$and" => comparisons}}},
          %{"$limit" => 1},
          %{"$project" => %{"_id" => 1}}
        ]
      }

      pipeline = [
        %{"$match" => selector},
        %{"$lookup" => lookup},
        %{"$match" => %{"__ash_match" => []}},
        %{"$project" => %{"_id" => 1}},
        %{
          "$facet" => %{
            "counts" => [%{"$count" => "n"}],
            "sample" => [%{"$limit" => opts[:limit]}]
          }
        }
      ]

      [%{"counts" => counts, "sample" => docs}] =
        Mongo.aggregate(Connection.repo(r), DataLayer.source(r), pipeline, db) |> Enum.to_list()

      count =
        case counts do
          [] -> 0
          [%{"n" => n}] -> n
        end

      actions =
        if count == 0,
          do: [],
          else: [:restore_parent, :reassign] ++ if(optional, do: [:nilify], else: [])

      %{
        relationship: name,
        count: count,
        sample_ids: Enum.map(docs, & &1["_id"]),
        actions: actions
      }
    end
  end

  defp scope(r, parent, pairs, tenant) do
    if Info.multitenancy_strategy(r) == :attribute do
      attr = Info.multitenancy_attribute(r)
      if is_nil(tenant), do: raise(ArgumentError, "tenant is required")
      {m, f, a} = Info.multitenancy_parse_attribute(r)
      value = apply(m, f, [Ash.ToTenant.to_tenant(tenant, r) | a])
      stored = Document.dump(r, %{attr => value})

      {Map.new(stored, fn {k, v} -> {k, %{"$eq" => v}} end),
       [{attr, Info.multitenancy_attribute(parent)} | pairs]}
    else
      {%{}, pairs}
    end
  end
end
