defmodule AshMongoDB.Atlas do
  @moduledoc """
  Atlas search clauses and reciprocal rank fusion over authorized Ash reads.

  Build queries with `AshMongoDB.Native.atlas/5` and `AshMongoDB.Native.vector/7`.

  See [MongoDB Search](https://www.mongodb.com/docs/atlas/atlas-search/).
  """

  alias AshMongoDB.Document
  alias Ash.Resource.Info

  @typedoc "The two positive weights correspond to the queries in argument order."
  @type fusion_options :: [
          actor: term(),
          tenant: term(),
          domain: module(),
          limit: pos_integer(),
          candidates: pos_integer(),
          weights: [number()]
        ]

  @doc """
  Build the body of a `$search` stage using stored field names. To execute through Ash use `AshMongoDB.Native.atlas/5`.

      AshMongoDB.Atlas.text(Item, :title, "titles", "book", fuzzy: 1)
  """
  @spec text(Ash.Resource.t(), atom(), String.t(), String.t(), AshMongoDB.Native.search_options()) ::
          map()
  def text(r, field, index, text, opts) do
    opts =
      Keyword.validate!(opts, [
        :autocomplete?,
        :fuzzy,
        :synonyms,
        :boost,
        :filter,
        :should,
        :must_not,
        :highlight?,
        :score_details?,
        :after,
        :token?,
        :prefilter_fields
      ])

    if opts[:fuzzy] && opts[:synonyms],
      do: raise(ArgumentError, "fuzzy and synonyms cannot be combined")

    if opts[:autocomplete?] && opts[:synonyms],
      do: raise(ArgumentError, "synonyms require text search")

    if opts[:highlight?] || opts[:score_details?] do
      a = Info.attribute(r, field)

      unless a && a.public? && !a.sensitive? && field not in Info.protected_fields(r),
        do: raise(ArgumentError, "cannot expose search metadata on a protected field")
    end

    op = if opts[:autocomplete?], do: "autocomplete", else: "text"
    path = Document.field(r, field)

    clause =
      Enum.reduce(opts, %{"query" => text, "path" => path}, fn
        {:boost, b}, acc when is_number(b) and b > 0 ->
          Map.put(acc, "score", %{"boost" => %{"value" => b}})

        {:fuzzy, n}, acc when n in [1, 2] ->
          Map.put(acc, "fuzzy", %{"maxEdits" => n})

        {:synonyms, s}, acc when is_binary(s) ->
          Map.put(acc, "synonyms", s)

        {key, _}, _ when key in [:boost, :fuzzy, :synonyms] ->
          raise ArgumentError, "invalid text option #{key}"

        _, acc ->
          acc
      end)

    spec = %{"index" => index, op => clause}
    spec = if opts[:highlight?], do: Map.put(spec, "highlight", %{"path" => path}), else: spec
    spec = if opts[:score_details?], do: Map.put(spec, "scoreDetails", true), else: spec
    spec = if token = opts[:after], do: Map.put(spec, "searchAfter", token), else: spec

    other =
      for {key, name} <- [should: "should", must_not: "mustNot"], opts[key], into: %{} do
        {name,
         for {attr, words} <- opts[key] do
           a = Info.attribute(r, attr)

           unless a && a.public? && !a.sensitive? && attr not in Info.protected_fields(r) &&
                    is_binary(words),
                  do: raise(ArgumentError, "invalid search clause")

           %{"text" => %{"path" => Document.field(r, attr), "query" => words}}
         end}
      end

    compound(spec, other, scalars(r, opts[:filter] || []))
  end

  @doc """
  Convert attribute equalities to BSON search filters. Raises for values such as lists, nested maps and nil.

      AshMongoDB.Atlas.scalars(Item, stock: 5)
  """
  @spec scalars(Ash.Resource.t(), keyword() | map()) :: map()
  def scalars(r, filters) do
    map = Document.dump(r, filters)

    unless Enum.all?(map, fn {_, v} -> scalar?(v) end),
      do: raise(ArgumentError, "search filters require scalar equalities")

    map
  end

  defp scalar?(v),
    do:
      is_number(v) or is_boolean(v) or is_binary(v) or is_struct(v, BSON.ObjectId) or
        is_struct(v, DateTime)

  defp compound(spec, other, filters) when other == %{} and filters == %{}, do: spec

  defp compound(spec, other, filters) do
    op = if spec["text"], do: "text", else: "autocomplete"
    base = spec["compound"] || %{"must" => [Map.take(spec, [op])]}
    terms = for {key, value} <- filters, do: %{"equals" => %{"path" => key, "value" => value}}
    base = if terms == [], do: base, else: Map.update(base, "filter", terms, &(&1 ++ terms))
    spec |> Map.delete(op) |> Map.put("compound", Map.merge(base, other))
  end

  @doc """
  Attach eligible equality filters and any required attribute tenant to a compiled Atlas stage. This does not run Ash authorization.

      query = AshMongoDB.Native.atlas(Item, :title, "titles", "book")
      {:ok, compiled} = Ash.Query.data_layer_query(query)
      AshMongoDB.Atlas.prepare(compiled, compiled.search)
  """
  @spec prepare(map(), map()) :: map()
  def prepare(q, stage) do
    r = q.resource
    attrs = Keyword.get(q.search_options, :prefilter_fields, [])
    filters = equalities(q.filter, attrs)

    filters =
      if Info.multitenancy_strategy(r) == :attribute do
        tenant = q.tenant || raise ArgumentError, "search requires a tenant"
        {m, f, a} = Info.multitenancy_parse_attribute(r)
        Map.put(filters, Info.multitenancy_attribute(r), apply(m, f, [tenant | a]))
      else
        filters
      end

    fields = scalars(r, filters)

    case stage do
      %{"$search" => spec} ->
        %{"$search" => compound(spec, %{}, fields)}

      %{"$vectorSearch" => spec} when fields != %{} ->
        filter = if spec["filter"], do: %{"$and" => [spec["filter"], fields]}, else: fields
        %{"$vectorSearch" => Map.put(spec, "filter", filter)}

      _ ->
        stage
    end
  end

  defp equalities(%Ash.Filter{expression: e}, attrs), do: equalities(e, attrs)

  defp equalities(%Ash.Query.BooleanExpression{op: :and, left: l, right: r}, attrs),
    do: Map.merge(equalities(l, attrs), equalities(r, attrs))

  defp equalities(
         %{
           operator: :==,
           left: %Ash.Query.Ref{
             relationship_path: [],
             attribute: %Ash.Resource.Attribute{name: key}
           },
           right: v
         },
         attrs
       ) do
    if key in attrs and scalar?(v), do: %{key => v}, else: %{}
  end

  defp equalities(_, _), do: %{}

  @doc """
  Describe optional search metadata as stored key, calculation name, MongoDB metadata name and Ash type. Use a compiled query.

      query = AshMongoDB.Native.atlas(Item, :title, "titles", "book", token?: true)
      {:ok, compiled} = Ash.Query.data_layer_query(query)
      AshMongoDB.Atlas.metadata(compiled)
  """
  @spec metadata(map()) :: [{String.t(), atom(), String.t(), term()}]
  def metadata(q) do
    case q.search do
      %{"$search" => spec} ->
        for {enabled, key, meta, type} <- [
              {spec["highlight"], :highlights, "searchHighlights", {:array, Ash.Type.Map}},
              {spec["scoreDetails"], :score_details, "searchScoreDetails", Ash.Type.Map},
              {q.search_options[:token?] || spec["searchAfter"], :search_token,
               "searchSequenceToken", Ash.Type.String}
            ],
            enabled,
            do: {"__ash_" <> to_string(key), key, meta, type}

      _ ->
        []
    end
  end

  @doc """
  Fuse two bounded Ash queries on the same resource and tenant using weighted reciprocal ranks. Scores are stored in `record.calculations.fusion_score`. By default both weights are 1 and the top 10 rows are returned. Both reads require visible primary keys.

      AshMongoDB.Atlas.hybrid!(text_query, vector_query, weights: [2, 1], actor: actor)
  """
  @spec hybrid!(Ash.Query.t(), Ash.Query.t(), fusion_options()) :: [Ash.Resource.Record.t()]
  def hybrid!(%Ash.Query{resource: r} = a, %Ash.Query{resource: r} = b, opts \\ []) do
    opts = Keyword.validate!(opts, [:actor, :tenant, :domain, :limit, :candidates, :weights])
    limit = Keyword.get(opts, :limit, 10)
    n = Keyword.get(opts, :candidates, max(50, limit))
    weights = Keyword.get(opts, :weights, [1, 1])
    keys = Info.primary_key(r)

    unless a.tenant == b.tenant and keys != [] and is_integer(limit) and limit > 0 and
             is_integer(n) and n >= limit and length(weights) == 2 and
             Enum.all?(weights, &(is_number(&1) and &1 > 0)),
           do: raise(ArgumentError, "invalid fusion parameters")

    read = [authorize?: true, page: false] ++ Keyword.take(opts, [:actor, :tenant, :domain])

    Enum.zip([a, b], weights)
    |> Enum.reduce(%{}, fn {q, weight}, acc ->
      Ash.read!(Ash.Query.limit(q, min(n, q.limit || n)), read)
      |> Enum.with_index(1)
      |> Enum.reduce(acc, fn {row, rank}, scores ->
        key = Map.take(row, keys)

        if Enum.any?(
             Map.values(key),
             &(is_nil(&1) or is_struct(&1, Ash.ForbiddenField) or is_struct(&1, Ash.NotLoaded))
           ),
           do: raise(ArgumentError, "fusion requires visible keys")

        points = weight / (60 + rank)
        Map.update(scores, key, {row, points}, fn {record, prev} -> {record, prev + points} end)
      end)
    end)
    |> Enum.sort_by(fn {key, {_, score}} -> {-score, key} end)
    |> Enum.take(limit)
    |> Enum.map(fn {_, {row, score}} ->
      %{row | calculations: Map.put(row.calculations, :fusion_score, score)}
    end)
  end
end
