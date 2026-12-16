defmodule AshMongoDB.Pipeline do
  @moduledoc false
  alias AshMongoDB.{DataLayer, Document}
  alias Ash.Query.{Ref, Calculation, Aggregate, Exists, BooleanExpression, Not}
  alias Ash.Resource.Info

  def build(q) do
    r = q.resource
    p = filter(r, q.filter) ++ sort(r, q.sort) ++ page(q)

    entries =
      Enum.map(q.aggregates, &{:aggregates, &1, &1}) ++
        Enum.map(q.calculations, fn {c, e} -> {:calculations, c, hydrate(r, e)} end)

    Enum.reduce(entries, {p, []}, fn {kind, a, e}, {p, extras} ->
      {steps, value} = expr(r, e)
      key = fresh()
      {p ++ steps ++ [%{"$set" => %{key => value}}], [{key, kind, a} | extras]}
    end)
  end

  defp fresh, do: "__ash_" <> Integer.to_string(System.unique_integer([:positive]))

  defp hydrate(r, e) do
    {:ok, e} = Ash.Filter.hydrate_refs(e, %{resource: r, public?: false})
    e
  end

  defp page(q) do
    skip = if q.offset in [nil, 0], do: [], else: [%{"$skip" => q.offset}]

    skip ++
      case q.limit do
        nil -> []
        0 -> [%{"$match" => %{"$expr" => false}}]
        n -> [%{"$limit" => n}]
      end
  end

  defp sort(_, s) when s in [nil, []], do: []

  defp sort(r, s) do
    {order, steps} =
      Enum.map_reduce(s, [], fn {f, d}, steps ->
        dir = if d in [:desc, :desc_nils_first, :desc_nils_last], do: -1, else: 1
        {st, v} = field_expr(r, f)
        key = fresh()
        null_key = key <> "_nil"
        null_dir = if d in [:asc, :asc_nils_last, :desc_nils_last], do: 1, else: -1
        values = %{key => v, null_key => %{"$eq" => [nullable(v), nil]}}
        {[{null_key, null_dir}, {key, dir}], steps ++ st ++ [%{"$set" => values}]}
      end)

    steps ++ [%{"$sort" => List.flatten(order)}]
  end

  defp field_expr(r, f) when is_atom(f), do: {[], "$" <> Document.field(r, f)}
  defp field_expr(r, f), do: expr(r, f)
  def filter(_, nil), do: []

  def filter(r, %Ash.Filter{expression: e}), do: filter(r, e)
  # Keep scalar lookups indexable and data separate from Mongo operators.
  def filter(r, %{
        operator: :==,
        left: %Ref{relationship_path: [], attribute: %Ash.Resource.Attribute{name: name}},
        right: v
      })
      when is_binary(v) or is_number(v) or is_boolean(v) do
    [%{"$match" => %{Document.field(r, name) => %{"$eq" => v}}}]
  end

  def filter(r, f) do
    {steps, value} = expr(r, f)
    steps ++ [%{"$match" => %{"$expr" => value}}]
  end

  def scalar(r, e) do
    case expr(r, e) do
      {[], v} -> v
      _ -> raise ArgumentError, "relationships require a read pipeline"
    end
  end

  defp nullable(v), do: %{"$ifNull" => [v, nil]}
  defp literal(v), do: %{"$literal" => v}
  defp expr(r, %Ash.Filter{expression: e}), do: expr(r, e)
  defp expr(r, %Ref{relationship_path: [], attribute: a}), do: field_expr(r, a)
  defp expr(r, %Ash.Resource.Attribute{name: n}), do: field_expr(r, n)

  defp expr(r, %Calculation{} = c),
    do: expr(r, hydrate(r, c.module.expression(c.opts, c.context)))

  defp expr(r, %Aggregate{} = a) do
    ensure_supported(a)
    dest = Info.related(r, a.relationship_path)
    {steps, key} = lookup(r, a.relationship_path, group(dest, a))

    {steps,
     %{"$ifNull" => [%{"$arrayElemAt" => ["$" <> key <> ".value", 0]}, literal(default(a))]}}
  end

  defp expr(r, %Exists{at_path: at, path: path, expr: e, related?: true}) do
    path = at ++ path
    dest = Info.related(r, path)
    {steps, key} = lookup(r, path, filter(dest, e) ++ [%{"$limit" => 1}])
    {steps, %{"$gt" => [%{"$size" => "$" <> key}, 0]}}
  end

  defp expr(r, %BooleanExpression{op: op, left: x, right: y}), do: operation(r, op, [x, y])
  defp expr(r, %Not{expression: e}), do: operation(r, :not, [e])

  defp expr(r, %{__operator__?: true, operator: op, left: x, right: y}),
    do: operation(r, op, [x, y])

  # A document-dependent conversion fails only when Mongo evaluates the error branch.
  defp expr(_, %{__function__?: true, name: :error, arguments: [exception, _]}) do
    {[],
     %{"$toInt" => %{"$concat" => ["Ash error #{inspect(exception)} ", %{"$type" => "$_id"}]}}}
  end

  defp expr(r, %{__function__?: true, name: :type, arguments: [x | _]}), do: expr(r, x)
  defp expr(r, %{__function__?: true, name: op, arguments: args}), do: operation(r, op, args)
  defp expr(_, %MapSet{} = set), do: {[], literal(MapSet.to_list(set))}
  defp expr(_, %t{} = v) when t in [DateTime, Date, NaiveDateTime, Decimal], do: {[], literal(v)}
  defp expr(_, %t{}), do: raise(ArgumentError, "unsupported Mongo expression #{inspect(t)}")
  defp expr(_, v), do: {[], literal(v)}

  @operators %{
    :+ => "$add",
    :- => "$subtract",
    :* => "$multiply",
    :/ => "$divide",
    :<> => "$concat",
    :== => "$eq",
    :!= => "$ne",
    :> => "$gt",
    :< => "$lt",
    :>= => "$gte",
    :<= => "$lte",
    :in => "$in",
    :and => "$and",
    :or => "$or",
    :not => "$not",
    :if => "$cond",
    :string_downcase => "$toLower",
    :string_upcase => "$toUpper",
    :string_length => "$strLenCP"
  }
  defp operation(r, op, args) do
    {vs, p} =
      Enum.map_reduce(args, [], fn x, p ->
        {s, v} = expr(r, x)
        {v, p ++ s}
      end)

    value =
      case {op, vs} do
        {:||, [x, y]} ->
          %{"$cond" => [%{"$in" => [nullable(x), [nil, false]]}, y, x]}

        {:&&, [x, y]} ->
          %{"$cond" => [%{"$in" => [nullable(x), [nil, false]]}, x, y]}

        {:not, [x]} ->
          %{"$cond" => [%{"$eq" => [nullable(x), nil]}, nil, %{"$not" => [x]}]}

        {:is_nil, [x, y]} ->
          %{"$eq" => [%{"$eq" => [nullable(x), nil]}, y]}

        {:is_nil, [x]} ->
          %{"$eq" => [nullable(x), nil]}

        {:contains, [x, y]} ->
          %{"$gte" => [%{"$indexOfCP" => [x, y]}, 0]}

        {op, [x, y]} when op in [:>, :<, :>=, :<=, :==, :!=, :in] ->
          %{
            "$cond" => [
              %{"$in" => [nil, [nullable(x), nullable(y)]]},
              nil,
              %{Map.fetch!(@operators, op) => vs}
            ]
          }

        _ ->
          %{Map.fetch!(@operators, op) => vs}
      end

    {p, value}
  end

  # Each hop flattens its children before the terminal aggregate runs.
  defp lookup(r, [name | rest], tail) do
    rel = if is_atom(name), do: Info.relationship(r, name), else: name

    if rel.type == :many_to_many do
      target = %{
        type: :belongs_to,
        destination: rel.destination,
        source_attribute: rel.destination_attribute_on_join_resource,
        destination_attribute: rel.destination_attribute,
        filter: rel.filter
      }

      lookup(r, [rel.join_relationship, target | rest], tail)
    else
      join(r, rel, rest, tail)
    end
  end

  defp join(r, rel, rest, tail) do
    dest = rel.destination

    if Map.get(rel, :manual) || Map.get(rel, :no_attributes?) ||
         DataLayer.repo(r) != DataLayer.repo(dest),
       do: raise(ArgumentError, "unsupported Mongo relationship to #{inspect(dest)}")

    local = Document.field(r, rel.source_attribute)
    foreign = Document.field(dest, rel.destination_attribute)

    conditions =
      Enum.flat_map([Info.base_filter(dest), rel.filter], fn
        nil -> []
        f -> filter(dest, hydrate(dest, f))
      end)

    more =
      case rest do
        [] ->
          []

        _ ->
          {st, k} = lookup(dest, rest, [])
          st ++ [%{"$unwind" => "$" <> k}, %{"$replaceWith" => "$" <> k}]
      end

    key = fresh()

    stage = %{
      "$lookup" => %{
        "from" => DataLayer.source(dest),
        "localField" => local,
        "foreignField" => foreign,
        "as" => key,
        "pipeline" => [%{"$match" => %{foreign => %{"$ne" => nil}}}] ++ conditions ++ more ++ tail
      }
    }

    {[stage], key}
  end

  defp ensure_supported(a) do
    if a.join_filters not in [nil, %{}],
      do: raise(ArgumentError, "aggregate join filters are unsupported")
  end

  def default(a) do
    case a.kind do
      :count -> 0
      :exists -> false
      :list -> []
      _ -> a.default_value
    end
  end

  def group(r, a) do
    ensure_supported(a)
    q = a.query || %{}
    p = filter(r, Map.get(q, :filter)) ++ sort(r, Map.get(q, :sort))
    {st, v} = if a.field, do: field_expr(r, a.field), else: {[], 1}
    skip_nil = if a.field && !a.include_nil?, do: filter_nil(v), else: []
    distinct = if a.uniq?, do: [%{"$group" => %{"_id" => v}}], else: []
    v = if a.uniq?, do: "$_id", else: v

    op =
      case a.kind do
        :exists -> %{"$first" => true}
        :count -> %{"$sum" => 1}
        :list -> %{"$push" => v}
        kind -> %{("$" <> to_string(kind)) => v}
      end

    p ++ st ++ skip_nil ++ distinct ++ [%{"$group" => %{"_id" => nil, "value" => op}}]
  end

  defp filter_nil(v), do: [%{"$match" => %{"$expr" => %{"$ne" => [nullable(v), nil]}}}]
end
