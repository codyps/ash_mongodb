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

  def expression(r, e), do: expr(r, e)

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

  defp expr(_, %Ash.Query.Parent{expr: %Ref{resource: parent, relationship_path: []} = ref}) do
    {[], "$$ash_parent." <> Document.field(parent, Ref.name(ref))}
  end

  defp expr(r, %Ref{relationship_path: [_ | _] = path, attribute: a}) do
    dest =
      Enum.reduce(path, r, fn name, source ->
        rel = Info.relationship(source, name)

        if rel.cardinality != :one,
          do: raise(ArgumentError, "use exists() for to-many relationship filters")

        rel.destination
      end)

    {st, v} = field_expr(dest, a)
    {steps, key} = lookup(r, path, st ++ [%{"$project" => %{"value" => v}}, %{"$limit" => 1}])
    {steps, nullable(%{"$arrayElemAt" => ["$" <> key <> ".value", 0]})}
  end

  defp expr(r, %Ash.Resource.Attribute{name: n}), do: field_expr(r, n)

  defp expr(r, %Calculation{} = c),
    do: expr(r, hydrate(r, c.module.expression(c.opts, c.context)))

  defp expr(r, %Aggregate{} = a) do
    dest = Info.related(r, a.relationship_path)
    {steps, key} = lookup(r, a.relationship_path, group(dest, a), a.join_filters || %{})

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

  # Keep exception details local. Mongo only sees an opaque expression tag.
  defp expr(_, %Ash.Query.Function.Error{} = e), do: {[], failure(e)}

  defp expr(r, %Ash.Query.Function.RequiredError{arguments: [x, _]} = e) do
    {steps, v} = expr(r, x)
    {steps, %{"$ifNull" => [v, failure(e)]}}
  end

  defp expr(r, %{__function__?: true, name: :type, arguments: [x | _]}), do: expr(r, x)
  defp expr(r, %{__function__?: true, name: op, arguments: args}), do: operation(r, op, args)
  defp expr(_, %MapSet{} = set), do: {[], literal(MapSet.to_list(set))}
  defp expr(_, %t{} = v) when t in [DateTime, Date, NaiveDateTime, Decimal], do: {[], literal(v)}
  defp expr(_, %t{}), do: raise(ArgumentError, "unsupported Mongo expression #{inspect(t)}")
  defp expr(_, v), do: {[], literal(v)}

  defp tag(e), do: "ash_" <> Base.encode16(:crypto.hash(:sha256, :erlang.term_to_binary(e)))
  defp failure(e), do: %{"$toInt" => %{"$concat" => [tag(e), %{"$type" => "$_id"}]}}

  def translate_error({:error, err} = result, atomics) when is_exception(err) do
    msg = Exception.message(err)

    expr =
      Enum.find_value(atomics, fn {_, expr} ->
        Ash.Filter.find(expr, fn
          %mod{} = e when mod in [Ash.Query.Function.Error, Ash.Query.Function.RequiredError] ->
            String.contains?(msg, tag(e))

          _ ->
            false
        end)
      end)

    case expr do
      %Ash.Query.Function.Error{} ->
        Ash.Query.Function.Error.evaluate(expr)

      %Ash.Query.Function.RequiredError{arguments: [_, attr]} ->
        Ash.Query.Function.RequiredError.evaluate(%{expr | arguments: [nil, attr]})

      _ ->
        result
    end
  end

  def translate_error(result, _), do: result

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
    :if => "$cond"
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

        {:-, [_]} ->
          AshMongoDB.Functions.compile(op, vs)

        _ ->
          case Map.fetch(@operators, op) do
            {:ok, mongo} -> %{mongo => vs}
            :error -> AshMongoDB.Functions.compile(op, vs)
          end
      end

    {p, value}
  end

  # Each hop flattens its children before the terminal aggregate runs.
  defp lookup(r, path, tail), do: lookup(r, path, tail, %{})

  defp lookup(r, path, tail, filters) do
    {hops, _} =
      Enum.map_reduce(path, {r, []}, fn name, {source, prefix} ->
        rel = Info.relationship(source, name)
        prefix = prefix ++ [name]
        extra = Map.get(filters, prefix)

        hops =
          if rel.type == :many_to_many do
            target = %{
              destination: rel.destination,
              source_attribute: rel.destination_attribute_on_join_resource,
              destination_attribute: rel.destination_attribute,
              filter: rel.filter
            }

            [{Info.relationship(source, rel.join_relationship), nil}, {target, extra}]
          else
            [{rel, extra}]
          end

        {hops, {rel.destination, prefix}}
      end)

    join(r, List.flatten(hops), tail)
  end

  defp join(r, [{rel, extra} | rest], tail) do
    dest = rel.destination
    if DataLayer.repo(r) != DataLayer.repo(dest), do: raise(ArgumentError, "cross-topology join")
    {fields, prefix} = join_fields(r, rel)

    conditions =
      Enum.flat_map([Info.base_filter(dest), rel.filter, extra], fn
        nil -> []
        %Ash.Filter{} = f -> filter(dest, f)
        f -> filter(dest, Ash.Filter.parse!(dest, f, %{parent_stack: [r]}))
      end)

    more =
      case rest do
        [] ->
          []

        _ ->
          {st, k} = join(dest, rest, [])
          st ++ [%{"$unwind" => "$" <> k}, %{"$replaceWith" => "$" <> k}]
      end

    key = fresh()

    stage =
      Map.merge(fields, %{
        "from" => DataLayer.source(dest),
        "as" => key,
        "let" => %{"ash_parent" => "$$ROOT"},
        "pipeline" => prefix ++ conditions ++ more ++ tail
      })

    {[%{"$lookup" => stage}], key}
  end

  defp join_fields(r, %{manual: {mod, opts}} = rel) do
    unless Code.ensure_loaded?(mod) and function_exported?(mod, :mongo_filter, 1),
      do: raise(ArgumentError, "#{inspect(mod)} must implement mongo_filter/1 for database joins")

    f = Ash.Filter.parse!(rel.destination, mod.mongo_filter(opts), %{parent_stack: [r]})
    {%{}, filter(rel.destination, f)}
  end

  defp join_fields(_, %{no_attributes?: true}), do: {%{}, []}

  defp join_fields(r, rel) do
    local = Document.field(r, rel.source_attribute)
    foreign = Document.field(rel.destination, rel.destination_attribute)

    {%{"localField" => local, "foreignField" => foreign},
     [%{"$match" => %{foreign => %{"$ne" => nil}}}]}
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
