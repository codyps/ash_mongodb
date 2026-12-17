defmodule AshMongoDB.Pipeline do
  @moduledoc false
  alias AshMongoDB.{DataLayer, Document}
  alias Ash.Query.{Ref, Calculation, Aggregate, Exists, BooleanExpression, Not}
  alias Ash.Resource.Info

  def build(q), do: AshMongoDB.Temporal.with_instant(q.as_of, fn -> build_at(q) end)

  # Only a plain row count or existence check can discard the selected
  # representative of a distinct group. Keep the input filter and page bounds.
  def aggregate_input(q, [%{kind: kind, field: nil, uniq?: false, query: inner}])
      when kind in [:count, :exists] and q.window in [nil, []] and q.sample == nil and
             q.aggregates == [] and q.calculations == [] do
    order = (q.sort || []) ++ (q.distinct_sort || [])

    if unfiltered?(inner) and Enum.all?(order, fn {field, _} -> is_atom(field) end) do
      AshMongoDB.Temporal.with_instant(q.as_of, fn ->
        build_at(%{q | sort: []}, :cardinality)
      end)
    else
      build(q)
    end
  end

  def aggregate_input(q, _), do: build(q)

  defp unfiltered?(nil), do: true

  defp unfiltered?(%{filter: filter, sort: order}) do
    order in [nil, []] and
      (filter in [nil, true] or match?(%Ash.Filter{expression: true}, filter))
  end

  defp build_at(q, mode \\ :records) do
    r = q.resource

    window = AshMongoDB.Window.stages(q.window || [])
    sample = if q.sample, do: [%{"$sample" => %{"size" => q.sample}}], else: []

    p =
      AshMongoDB.Native.stages(q) ++
        combinations(q) ++
        AshMongoDB.Temporal.scope(r, q.as_of) ++
        filter(r, q.filter) ++ distinct(q, mode) ++ sample ++ window ++ sort(r, q.sort) ++ page(q)

    entries =
      aggregate_entries(r, q.aggregates) ++
        Enum.map(q.calculations, fn {c, e} -> {:calculations, c, hydrate(r, e)} end)

    outputs =
      case q.combinations do
        [] ->
          []

        [{_, base} | _] ->
          for {calc, _} <- base.calculations,
              !Info.attribute(r, calc.name),
              do: {branch_field(r, calc.name), :calculations, calc}
      end

    Enum.reduce(entries, {p, outputs}, fn
      {:shared, path, filters, members}, {p, extras} ->
        {keys, accumulators} =
          Enum.map(members, fn {a, _, op} -> {{fresh(), :aggregates, a}, op} end) |> Enum.unzip()

        group =
          Enum.zip_with(keys, accumulators, fn {key, _, _}, op -> {key, op} end)
          |> Map.new()
          |> Map.put("_id", nil)

        {_, prefix, _} = hd(members)
        {steps, k} = lookup(r, path, prefix ++ [%{"$group" => group}], filters)

        values =
          Map.new(keys, fn {key, _, a} ->
            {key,
             %{
               "$ifNull" => [
                 %{"$arrayElemAt" => ["$" <> k <> "." <> key, 0]},
                 literal(default(a))
               ]
             }}
          end)

        {p ++ steps ++ [%{"$set" => values}], keys ++ extras}

      {kind, a, e}, {p, extras} ->
        {steps, value} = expr(r, e)
        key = fresh()
        {p ++ steps ++ [%{"$set" => %{key => value}}], [{key, kind, a} | extras]}
    end)
  end

  # Only merge identical input pipelines. Different filters, sorting or
  # null handling must not alter the set of records seen by another aggregate.
  defp aggregate_entries(_, [a]), do: [{:aggregates, a, a}]

  defp aggregate_entries(r, aggs) do
    aggs
    |> Enum.group_by(fn a ->
      if a.related? and !a.uniq? and a.kind not in [:custom, :list] do
        {last, prefix} = List.pop_at(group(Info.related(r, a.relationship_path), a, :shared), -1)

        if match?(%{"$group" => %{"value" => _}}, last),
          do: {a.relationship_path, a.join_filters || %{}, prefix}
      end
    end)
    |> Enum.flat_map(fn
      {{path, filters, prefix}, [_, _ | _] = members} ->
        dest = Info.related(r, path)

        [
          {:shared, path, filters,
           Enum.map(members, fn a ->
             {a, prefix, List.last(group(dest, a, :shared))["$group"]["value"]}
           end)}
        ]

      {_, members} ->
        Enum.map(members, &{:aggregates, &1, &1})
    end)
  end

  defp branch_field(r, name) do
    if Info.attribute(r, name),
      do: Document.field(r, name),
      else: "__ash_branch_" <> Base.url_encode64(to_string(name), padding: false)
  end

  defp branch_stages(branch, at) do
    {stages, outputs} = build(%{branch | as_of: at})

    assignments =
      Map.new(outputs, fn {key, _, calc} ->
        {branch_field(branch.resource, calc.name), "$" <> key}
      end)

    if outputs == [], do: stages, else: stages ++ [%{"$set" => assignments}]
  end

  defp branch_keys(branch) do
    [
      "_id"
      | Enum.map(branch.calculations, fn {calc, _} -> branch_field(branch.resource, calc.name) end)
    ]
    |> Enum.sort()
  end

  defp combinations(%{combinations: []}), do: []

  defp combinations(%{resource: r, combinations: branches, tenant: tenant} = q) do
    for {_, branch} <- branches,
        branch.mongo_collection && branch.mongo_collection != q.mongo_collection,
        do: raise(ArgumentError, "cannot combine different physical collections")

    scope =
      if tenant && Info.multitenancy_strategy(r) == :attribute do
        {m, f, a} = Info.multitenancy_parse_attribute(r)
        guard = Document.dump(r, [{Info.multitenancy_attribute(r), apply(m, f, [tenant | a])}])
        [%{"$match" => guard}]
      else
        []
      end

    if DataLayer.in_transaction?(r) do
      # $unionWith is forbidden inside a transaction. Materialize the
      # IDs and computed fields, then recover full documents from the same snapshot.
      {facets, ids} =
        branches
        |> Enum.with_index()
        |> Enum.reduce({%{}, nil}, fn {{op, branch}, i}, {facets, left} ->
          key = "branch#{i}"
          stages = branch_stages(branch, q.as_of)
          right = "$" <> key
          fields = Map.new(branch_keys(branch), &{&1, 1})

          combined =
            case op do
              :base -> right
              :union_all -> %{"$concatArrays" => [left, right]}
              :union -> %{"$setUnion" => [left, right]}
              :intersect -> %{"$setIntersection" => [left, right]}
              :except -> %{"$setDifference" => [left, right]}
            end

          {Map.put(facets, key, stages ++ [%{"$project" => fields}]), combined}
        end)

      scope ++
        [
          %{"$facet" => facets},
          %{"$project" => %{"ids" => ids}},
          %{"$unwind" => "$ids"},
          %{
            "$lookup" => %{
              "from" => AshMongoDB.Collection.source(r, q),
              "localField" => "ids._id",
              "foreignField" => "_id",
              "as" => "rows"
            }
          },
          %{"$unwind" => "$rows"},
          %{"$replaceWith" => %{"$mergeObjects" => ["$rows", "$ids"]}}
        ]
    else
      union_stages(q, scope)
    end
  end

  # Branches retain the source row for outer filters, ordering and calculations.
  # Track membership separately so repeated rows on one side cannot fake an intersection.
  defp union_stages(%{resource: r, as_of: at, combinations: [{:base, base} | rest]} = q, scope) do
    start = branch_stages(base, at)
    key_fields = Enum.map(branch_keys(base), &("$" <> &1))

    Enum.reduce(rest, scope ++ start, fn {op, branch}, left ->
      right = scope ++ branch_stages(branch, at)
      collection = AshMongoDB.Collection.source(r, q)

      if op == :union_all do
        left ++ [%{"$unionWith" => %{coll: collection, pipeline: right}}]
      else
        key = fresh()
        mark = fn side -> %{"$set" => %{key => side}} end

        match =
          case op do
            :union -> []
            :intersect -> [%{"$match" => %{"sides" => %{"$size" => 2}}}]
            :except -> [%{"$match" => %{"sides" => [0]}}]
          end

        left ++
          [
            mark.(0),
            %{"$unionWith" => %{coll: collection, pipeline: right ++ [mark.(1)]}},
            %{
              "$group" => %{
                "_id" => key_fields,
                "row" => %{"$first" => "$$ROOT"},
                "sides" => %{"$addToSet" => "$" <> key}
              }
            }
          ] ++ match ++ [%{"$replaceWith" => "$row"}, %{"$unset" => key}]
      end
    end)
  end

  def read(q) do
    {p, extras} = build(q)

    extras =
      if match?({:graph, _, _, _}, q.search),
        do: [
          {"__ash_depth", :calculations,
           %{name: :depth, load: nil, type: Ash.Type.Integer, constraints: []}}
          | extras
        ],
        else: extras

    extras =
      if match?(%{"$geoNear" => _}, q.search) do
        [
          {"__ash_distance", :calculations,
           %{name: :distance_meters, load: nil, type: Ash.Type.Float, constraints: []}}
          | extras
        ]
      else
        extras
      end

    extras =
      if is_map(q.search) and
           (Map.has_key?(q.search, "$vectorSearch") or Map.has_key?(q.search, "$search")) do
        [
          {"__ash_score", :calculations,
           %{name: :search_score, load: nil, type: Ash.Type.Float, constraints: []}}
          | extras
        ]
      else
        extras
      end

    extras =
      Enum.reduce(AshMongoDB.Atlas.metadata(q), extras, fn {key, name, _, type}, acc ->
        [{key, :calculations, %{name: name, load: nil, type: type, constraints: []}} | acc]
      end)

    extras =
      Enum.reduce(q.window || [], extras, fn {_, key, name, type}, acc ->
        [{key, :calculations, %{name: name, load: nil, type: type, constraints: []}} | acc]
      end)

    fields =
      if q.select,
        do: q.select ++ Info.primary_key(q.resource),
        else: Enum.map(Info.attributes(q.resource), & &1.name)

    keys = Enum.map(fields, &Document.field(q.resource, &1)) ++ Enum.map(extras, &elem(&1, 0))
    projection = Map.new(keys, &{&1, 1})

    stages =
      if match?({:graph, _, _, _}, q.search),
        do: AshMongoDB.Graph.project(p, projection),
        else: p ++ [%{"$project" => projection}]

    {stages, extras}
  end

  def lateral(q, parents, path),
    do: AshMongoDB.Temporal.with_instant(q.as_of, fn -> lateral_at(q, parents, path) end)

  defp lateral_at(q, parents, [{source, _, _, rel} | rest]) do
    r = source.resource

    parent_scope =
      if Info.temporal?(r) do
        ids = Enum.map(parents, &Document.dump(r, Map.take(&1, Info.primary_key(r))))
        [%{"$match" => %{"$or" => ids}}] ++ AshMongoDB.Temporal.scope(r, q.as_of)
      else
        [%{"$match" => %{"_id" => %{"$in" => Enum.map(parents, &Document.identity(r, &1))}}}]
      end

    {tail, extras} = read(q)

    hops =
      case rest do
        [] ->
          [{rel, nil}]

        [{through, local, foreign, _}] when rel.type == :many_to_many ->
          target = %{
            destination: q.resource,
            source_attribute: local,
            destination_attribute: foreign,
            filter: rel.filter
          }

          [{Info.relationship(r, rel.join_relationship), through.filter}, {target, nil}]

        _ ->
          links = [{source, nil, nil, rel} | rest]

          Enum.zip_with(links, rest ++ [nil], fn {_, _, _, hop}, next ->
            step = if next, do: elem(next, 0)
            {Map.put(hop, :filter, nil), step}
          end)
      end

    {st, k} = join(r, hops, tail)

    p =
      parent_scope ++
        st ++
        [
          %{"$unwind" => "$" <> k},
          %{
            "$replaceWith" => %{
              "$mergeObjects" => [
                "$" <> k,
                %{
                  "__ash_source" =>
                    Map.new(Info.primary_key(r), fn name ->
                      f = Document.field(r, name)
                      {f, "$" <> f}
                    end)
                }
              ]
            }
          }
        ]

    {r, p, extras}
  end

  defp distinct(%{distinct: d}, _) when d in [nil, []], do: []

  defp distinct(q, mode) do
    order = if q.distinct_sort in [nil, []], do: q.sort, else: q.distinct_sort

    {keys, steps} =
      Enum.map_reduce(q.distinct, [], fn field, p ->
        f =
          case field do
            {key, _} -> key
            key -> key
          end

        {st, v} = field_expr(q.resource, f)
        {nullable(v), p ++ st}
      end)

    if mode == :cardinality do
      steps ++ [%{"$group" => %{"_id" => keys}}]
    else
      steps ++
        sort(q.resource, order) ++
        [
          %{"$group" => %{"_id" => keys, "row" => %{"$first" => "$$ROOT"}}},
          %{"$replaceWith" => "$row"}
        ]
    end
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
        attr = if is_atom(f), do: Info.attribute(r, f)

        if attr && attr.type != Ash.Type.CiString &&
             (!attr.allow_nil? || d in [:asc_nils_first, :desc_nils_last]) do
          {[{Document.field(r, f), dir}], steps}
        else
          {st, v} = field_expr(r, f)
          v = if attr && attr.type == Ash.Type.CiString, do: fold_case(v), else: v
          key = fresh()
          null_key = key <> "_nil"
          null_dir = if d in [:asc, :asc_nils_last, :desc_nils_last], do: 1, else: -1
          values = %{key => v, null_key => %{"$eq" => [nullable(v), nil]}}
          {[{null_key, null_dir}, {key, dir}], steps ++ st ++ [%{"$set" => values}]}
        end
      end)

    steps ++ [%{"$sort" => List.flatten(order)}]
  end

  defp field_expr(r, f) when is_atom(f), do: {[], "$" <> Document.field(r, f)}
  defp field_expr(r, f), do: expr(r, f)
  def filter(_, nil), do: []
  def filter(_, true), do: []

  def filter(r, %Ash.Filter{expression: e}), do: filter(r, e)
  # Filter on local attributes before materializing lookup arrays. Splitting is
  # valid for a top-level AND only.
  def filter(r, %BooleanExpression{op: :and} = e) do
    parts = Enum.map(conjuncts(e), &filter(r, &1))
    {local, joined} = Enum.split_with(parts, &match?([%{"$match" => _}], &1))
    Enum.concat(local ++ joined)
  end

  # A query equality also matches an element of a nested array. Exclude
  # arrays here so it agrees with the scalar aggregation expression.
  def filter(
        r,
        %{
          name: fun,
          arguments: [
            %Ref{
              relationship_path: [],
              attribute: %Ash.Resource.Attribute{name: attr, type: {:array, Ash.Type.Map}}
            },
            predicate
          ]
        } = e
      )
      when fun in [:elem_match, :array_any] do
    terms = Enum.map(conjuncts(predicate), &element_equality/1)

    if Enum.all?(terms) do
      selector = if length(terms) == 1, do: hd(terms), else: %{"$and" => terms}
      [%{"$match" => %{Document.field(r, attr) => %{"$elemMatch" => selector}}}]
    else
      expression_filter(r, e)
    end
  end

  def filter(
        r,
        %{
          operator: :==,
          left: %Ash.Query.Function.GetPath{
            arguments: [
              %Ref{
                relationship_path: [],
                attribute: %Ash.Resource.Attribute{name: attr, type: Ash.Type.Map}
              },
              [key]
            ]
          },
          right: value
        } = e
      )
      when is_binary(value) or is_number(value) or is_boolean(value) do
    if index_key?(key) do
      [
        %{
          "$match" => %{(Document.field(r, attr) <> "." <> to_string(key)) => scalar_match(value)}
        }
      ]
    else
      expression_filter(r, e)
    end
  end

  def filter(
        r,
        %{
          operator: :in,
          left: %Ref{
            relationship_path: [],
            attribute: %Ash.Resource.Attribute{name: name, type: t}
          },
          right: values
        } = e
      )
      when t != Ash.Type.CiString and (is_list(values) or is_struct(values, MapSet)) do
    if Enum.all?(values, &(is_binary(&1) or is_number(&1) or is_boolean(&1))) do
      [%{"$match" => %{Document.field(r, name) => %{"$in" => Enum.to_list(values)}}}]
    else
      expression_filter(r, e)
    end
  end

  # Query comparisons use type bracketing, so null and missing numeric
  # attributes stay excluded without wrapping the indexed key in $expr.
  @ranges %{:> => "$gt", :< => "$lt", :>= => "$gte", :<= => "$lte"}
  def filter(r, %{
        operator: op,
        left: %Ref{relationship_path: [], attribute: %Ash.Resource.Attribute{name: name, type: t}},
        right: v
      })
      when is_map_key(@ranges, op) and t in [Ash.Type.Integer, Ash.Type.Float] and is_number(v) do
    [%{"$match" => %{Document.field(r, name) => %{Map.fetch!(@ranges, op) => v}}}]
  end

  # Keep scalar lookups indexable and data separate from Mongo operators.
  def filter(r, %{
        operator: :==,
        left: %Ref{relationship_path: [], attribute: %Ash.Resource.Attribute{name: name, type: t}},
        right: v
      })
      when t != Ash.Type.CiString and
             (is_binary(v) or is_number(v) or is_boolean(v) or is_struct(v, BSON.ObjectId)) do
    [%{"$match" => %{Document.field(r, name) => %{"$eq" => v}}}]
  end

  def filter(r, %{
        __function__?: true,
        name: op,
        arguments: [
          %Ref{relationship_path: [], attribute: %Ash.Resource.Attribute{name: n}},
          shape
        ]
      })
      when op in [:geo_within, :geo_intersects] do
    [%{"$match" => %{Document.field(r, n) => AshMongoDB.Geometry.condition(op, shape)}}]
  end

  def filter(r, e) do
    case selector(r, e) do
      nil -> expression_filter(r, e)
      match -> [%{"$match" => match}]
    end
  end

  # Ash expands a compound keyset into an OR of equality prefixes and
  # range comparisons. At match boundaries only true passes, so a positive
  # AND/OR tree can use native predicates. Never push through NOT or split
  # off a branch that needs expression or relationship semantics.
  defp selector(r, %BooleanExpression{op: op, left: l, right: h}) when op in [:and, :or] do
    with left when not is_nil(left) <- selector(r, l),
         right when not is_nil(right) <- selector(r, h) do
      key = if op == :or, do: "$or", else: "$and"
      %{key => [left, right]}
    end
  end

  defp selector(r, %{
         operator: op,
         left: %Ref{relationship_path: [], attribute: %Ash.Resource.Attribute{} = attr},
         right: v
       }) do
    field = Document.field(r, attr)

    cond do
      op == :is_nil and v == true and not is_tuple(attr.type) and attr.type != Ash.Type.CiString ->
        %{field => scalar_match(nil)}

      (is_map_key(@ranges, op) or op == :==) and comparable?(attr.type, v) ->
        # A native comparison can match an array element. Keep scalar
        # semantics even if a legacy document contains an unexpected array.
        comparison = Map.get(@ranges, op, "$eq")
        %{field => %{comparison => v, "$not" => %{"$type" => "array"}}}

      true ->
        nil
    end
  end

  defp selector(_, _), do: nil

  defp comparable?(t, v) when t in [Ash.Type.Integer, Ash.Type.Float], do: is_number(v)

  defp comparable?(t, v) when t in [Ash.Type.String, Ash.Type.UUID, Ash.Type.UUIDv7],
    do: is_binary(v)

  defp comparable?(t, v) when t in [Ash.Type.UtcDatetime, Ash.Type.UtcDatetimeUsec],
    do: is_struct(v, DateTime)

  defp comparable?(Ash.Type.Date, v), do: is_struct(v, Date)
  defp comparable?(Ash.Type.NaiveDatetime, v), do: is_struct(v, NaiveDateTime)
  defp comparable?(AshMongoDB.ObjectId, v), do: is_struct(v, BSON.ObjectId)
  defp comparable?(_, _), do: false

  defp index_key?(key) when is_binary(key) or is_atom(key),
    do: Regex.match?(~r/^[A-Za-z_][A-Za-z_0-9]*$/, to_string(key))

  defp index_key?(_), do: false
  defp scalar_match(v), do: %{"$eq" => v, "$not" => %{"$type" => "array"}}

  defp element_equality(%{
         operator: :==,
         left: %{name: :item_field, arguments: [key]},
         right: value
       })
       when is_binary(value) or is_number(value) or is_boolean(value) do
    if index_key?(key), do: %{to_string(key) => scalar_match(value)}
  end

  defp element_equality(_), do: nil

  defp conjuncts(%BooleanExpression{op: :and, left: left, right: right}),
    do: conjuncts(left) ++ conjuncts(right)

  defp conjuncts(e), do: [e]

  defp expression_filter(r, f) do
    {steps, value} = predicate(r, f)
    steps ++ [%{"$match" => %{"$expr" => value}}]
  end

  defmodule Bound do
    @moduledoc false
    defstruct [:value]
  end

  # Bind each independent path once, even when the same child field occurs
  # more than once inside an arithmetic or function expression.
  defp predicate(r, %{__operator__?: true, operator: op, left: l, right: h} = e)
       when op in [:==, :!=, :>, :<, :>=, :<=, :in] do
    refs = Ash.Filter.list_refs(e)

    paths =
      refs
      |> Enum.map(& &1.relationship_path)
      |> Enum.reject(&(&1 == []))
      |> Enum.uniq()

    cond do
      (is_struct(l, Ref) and is_struct(h, Ref)) or
          Enum.any?(refs, &(!is_struct(&1.attribute, Ash.Resource.Attribute))) ->
        expr(r, e)

      !Enum.any?(paths, &many_path?(r, &1)) ->
        expr(r, e)

      length(paths) > 1 and shared_hop?(paths) ->
        [[hop | _] | _] = paths

        inner =
          Ash.Filter.map(e, fn
            %Ref{relationship_path: [^hop | tail]} = ref -> %{ref | relationship_path: tail}
            %Ref{relationship_path: []} = ref -> {:halt, %Ash.Query.Parent{expr: ref}}
            x -> x
          end)

        expr(r, %Exists{path: [hop], expr: inner})

      length(paths) == 1 and
          (match?(%Ref{relationship_path: [_ | _]}, l) or
             match?(%Ref{relationship_path: [_ | _]}, h)) ->
        expr(r, e)

      true ->
        bindings =
          for path <- paths do
            dest = Info.related(r, path)
            {stages, key} = lookup(r, path, [])
            {path, {dest, stages, key, "row" <> fresh()}}
          end

        by_path = Map.new(bindings)

        mapped =
          Ash.Filter.map(e, fn
            %Ref{relationship_path: [_ | _] = path, attribute: %Ash.Resource.Attribute{} = a} ->
              {dest, _, _, name} = Map.fetch!(by_path, path)
              {:halt, %Bound{value: "$$" <> name <> "." <> Document.field(dest, a.name)}}

            x ->
              x
          end)

        {steps, v} = expr(r, mapped)

        Enum.reduce(bindings, {steps, v}, fn {_, {_, stages, key, name}}, {p, value} ->
          {stages ++ p, any_value(key, name, value)}
        end)
    end
  end

  defp predicate(r, e), do: expr(r, e)

  defp shared_hop?([[hop | _] | paths]), do: Enum.all?(paths, &match?([^hop | _], &1))

  def expression(r, e), do: expr(r, e)

  def scalar(r, e) do
    case expr(r, e) do
      {[], v} -> v
      _ -> raise ArgumentError, "relationships require a read pipeline"
    end
  end

  defp nullable(v), do: %{"$ifNull" => [v, nil]}
  # For multi-hop traversals pass only a marker back to the previous hop.
  # A single hop already stops with $limit and needs no extra projection.
  @exists_marker [
    %{"$limit" => 1},
    %{"$project" => %{"_id" => 0, "matched" => %{"$literal" => true}}}
  ]

  defp literal(v), do: %{"$literal" => v}
  defp expr(_, %Bound{value: value}), do: {[], value}
  defp expr(r, %Ash.Filter{expression: e}), do: expr(r, e)
  defp expr(r, %Ref{relationship_path: [], attribute: a}), do: field_expr(r, a)

  defp expr(_, %Ash.Query.Parent{expr: %Ref{resource: parent, relationship_path: []} = ref}) do
    {[], "$$ash_parent." <> Document.field(parent, Ref.name(ref))}
  end

  defp expr(_, %Ash.Query.Parent{} = parent), do: {[], ancestor(parent, 0)}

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

  defp expr(r, %Ash.Query.CombinationAttr{name: n}), do: {[], "$" <> branch_field(r, n)}
  defp expr(r, %Ash.Resource.Attribute{name: n}), do: field_expr(r, n)

  defp expr(r, %Calculation{} = c),
    do: expr(r, hydrate(r, c.module.expression(c.opts, c.context)))

  defp expr(r, %Exists{related?: false, resource: dest, expr: e}) do
    {steps, k} = unrelated(r, dest, filter(dest, e) ++ [%{"$limit" => 1}])
    {steps, %{"$gt" => [%{"$size" => "$" <> k}, 0]}}
  end

  defp expr(r, %Aggregate{} = a) do
    {steps, key} =
      if a.related? do
        dest = Info.related(r, a.relationship_path)
        lookup(r, a.relationship_path, group(dest, a), a.join_filters || %{})
      else
        unrelated(r, a.resource, group(a.resource, a))
      end

    {steps,
     %{"$ifNull" => [%{"$arrayElemAt" => ["$" <> key <> ".value", 0]}, literal(default(a))]}}
  end

  defp expr(r, %Exists{at_path: at, path: path, expr: e, related?: true}) do
    path = at ++ path
    dest = Info.related(r, path)
    tail = filter(dest, e)
    hops = hops(r, path, %{})

    {steps, key} =
      if length(hops) > 1 and not correlated?(tail),
        do: exists_join(r, hops, tail),
        else: join(r, hops, tail ++ [%{"$limit" => 1}])

    {steps, %{"$gt" => [%{"$size" => "$" <> key}, 0]}}
  end

  defp expr(r, %BooleanExpression{op: op, left: x, right: y}), do: operation(r, op, [x, y])
  defp expr(r, %Not{expression: e}), do: operation(r, :not, [e])

  defp expr(
         r,
         %{
           __operator__?: true,
           operator: op,
           left: %Ref{relationship_path: [_ | _] = path} = x,
           right: y
         } = e
       )
       when op in [:==, :!=, :>, :<, :>=, :<=, :in, :is_nil] do
    cond do
      match?(%Ref{relationship_path: [_ | _]}, y) and path != y.relationship_path and
          (many_path?(r, path) or many_path?(r, y.relationship_path)) ->
        compare_paths(r, e, x, y)

      many_path?(r, path) ->
        inner = %{e | left: %{x | relationship_path: []}, right: relative(y, path)}
        expr(r, %Exists{path: path, expr: inner})

      true ->
        operation(r, op, [x, y])
    end
  end

  defp expr(
         r,
         %{
           __operator__?: true,
           operator: op,
           left: x,
           right: %Ref{relationship_path: [_ | _] = path} = y
         } = e
       )
       when op in [:==, :!=, :>, :<, :>=, :<=, :in] do
    if many_path?(r, path) do
      inner = %{e | left: relative(x, path), right: %{y | relationship_path: []}}
      expr(r, %Exists{path: path, expr: inner})
    else
      operation(r, op, [x, y])
    end
  end

  defp expr(r, %{
         __operator__?: true,
         operator: op,
         left: %Ref{attribute: %{type: t, constraints: c}} = ref,
         right: v
       })
       when op in [:==, :!=] and is_atom(t) and is_map(v) and not is_struct(v) do
    if Ash.Type.composite?(t, c) do
      operation(r, op, [ref, %Ash.Query.Function.CompositeType{arguments: [v, t, c]}])
    else
      operation(r, op, [ref, v])
    end
  end

  defp expr(r, %{__operator__?: true, operator: op, left: x, right: y}),
    do: operation(r, op, [x, y])

  # Keep exception details local. Mongo only sees an opaque expression tag.
  defp expr(_, %Ash.Query.Function.Error{} = e), do: {[], failure(e)}

  defp expr(r, %Ash.Query.Function.RequiredError{arguments: [x, _]} = e) do
    {steps, v} = expr(r, x)
    {steps, %{"$ifNull" => [v, failure(e)]}}
  end

  defp expr(r, %Ash.Query.Function.Fragment{arguments: parts}) do
    op =
      fragment_operator(parts) || raise ArgumentError, "expected a Mongo operator such as $abs(?)"

    {args, steps} =
      Enum.map_reduce(for({:expr, arg} <- parts, do: arg), [], fn arg, p ->
        {st, v} = expr(r, arg)
        {v, p ++ st}
      end)

    {steps, %{op => args}}
  end

  defp expr(r, %Ash.Query.Function.CompositeType{arguments: [values, t, c]}) do
    {pairs, stages} =
      Document.composite_fields(t, c)
      |> Enum.with_index()
      |> Enum.map_reduce([], fn {{name, key, _, _}, i}, acc ->
        item = if is_tuple(values), do: elem(values, i), else: Map.fetch!(values, name)
        {steps, value} = expr(r, item)
        {{key, value}, acc ++ steps}
      end)

    {stages, Map.new(pairs)}
  end

  defp expr(r, %Ash.Query.Function.GetPath{
         arguments: [%Ref{attribute: %{type: t, constraints: c}} = ref, [key | rest]]
       })
       when is_atom(t) do
    key =
      if Ash.Type.composite?(t, c) do
        {_, source, _, _} = List.keyfind(Document.composite_fields(t, c), key, 0)
        source
      else
        key
      end

    operation(r, :get_path, [ref, [key | rest]])
  end

  defp expr(r, %Ash.Query.Function.RangeContains{arguments: [x, %DateTime{} = date]}),
    do: operation(r, :range_contains, [x, AshMongoDB.Ranges.bound(date)])

  defp expr(_, %BSON.ObjectId{} = id), do: {[], literal(id)}
  defp expr(_, %Ash.Vector{} = v), do: {[], literal(Ash.Vector.to_list(v))}
  defp expr(_, %Ash.Range{} = v), do: {[], literal(AshMongoDB.Ranges.dump(v))}

  defp expr(r, %Ash.Query.Function.Type{arguments: [x, t | _]}) do
    {st, v} = expr(r, x)
    {st, cast(v, Ash.Type.get_type(t))}
  end

  defp expr(r, %{__function__?: true, name: op, arguments: [date, %Duration{} = duration]})
       when op in [:date_add, :datetime_add] do
    {steps, value} = expr(r, date)
    {steps, AshMongoDB.Functions.shift(op, value, duration)}
  end

  defp expr(_, %{__function__?: true, name: op, arguments: [%Duration{} = duration]})
       when op in [:ago, :from_now] do
    offset = if op == :ago, do: Duration.negate(duration), else: duration
    {[], AshMongoDB.Functions.shift(:datetime_add, "$$NOW", offset)}
  end

  defp expr(r, %{__function__?: true, name: op, arguments: args}), do: operation(r, op, args)
  defp expr(_, %Ash.CiString{} = v), do: {[], literal(Ash.CiString.value(v))}

  defp expr(_, %MapSet{} = set),
    do:
      {[],
       literal(
         Enum.map(set, fn
           %Ash.CiString{} = v -> Ash.CiString.value(v)
           v -> v
         end)
       )}

  defp expr(_, %t{} = v) when t in [DateTime, Date, NaiveDateTime, Decimal], do: {[], literal(v)}

  defp expr(_, %t{}),
    do:
      raise(
        ArgumentError,
        "unsupported Mongo expression #{inspect(t)}. Use a supported expression from the Expressions guide or compute the value before building the query."
      )

  defp expr(_, v), do: {[], literal(v)}

  defp ancestor(%Ash.Query.Parent{expr: e}, n), do: ancestor(e, n + 1)

  defp ancestor(%Ref{resource: r, relationship_path: []} = ref, n) do
    %{
      "$getField" => %{
        "field" => Document.field(r, Ref.name(ref)),
        "input" => %{"$arrayElemAt" => ["$$ash_ancestors", n - 1]}
      }
    }
  end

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
  # Keep references with a shared prefix on the same related record.
  defp compare_paths(
         r,
         e,
         %Ref{relationship_path: [hop | xs]} = x,
         %Ref{relationship_path: [hop | ys]} = y
       ) do
    inner = %{e | left: %{x | relationship_path: xs}, right: %{y | relationship_path: ys}}
    expr(r, %Exists{path: [hop], expr: inner})
  end

  # Independent paths match when any pair satisfies the comparison.
  # Project only the compared values and keep the Cartesian product virtual.
  defp compare_paths(r, e, x, y) do
    {left, l} = path_values(r, x)
    {right, k} = path_values(r, y)

    [a, b] =
      if ci?(x) or ci?(y),
        do: Enum.map(["$$a.value", "$$b.value"], &fold_case/1),
        else: ["$$a.value", "$$b.value"]

    check = %{
      "$cond" => [
        %{"$in" => [nil, [nullable(a), nullable(b)]]},
        false,
        %{Map.fetch!(@operators, e.operator) => [a, b]}
      ]
    }

    {left ++ right, any_value(l, "a", any_value(k, "b", check))}
  end

  defp path_values(r, %Ref{relationship_path: path, attribute: attr}) do
    {stages, v} = field_expr(Info.related(r, path), attr)
    lookup(r, path, stages ++ [%{"$project" => %{"_id" => 0, "value" => v}}])
  end

  defp any_value(key, name, test),
    do: %{
      "$anyElementTrue" => [%{"$map" => %{"input" => "$" <> key, "as" => name, "in" => test}}]
    }

  defp many_path?(_, []), do: false

  defp many_path?(r, [name | rest]) do
    rel = Info.relationship(r, name)
    rel.cardinality == :many or many_path?(rel.destination, rest)
  end

  defp relative(e, path) do
    Ash.Filter.map(e, fn
      %Ref{relationship_path: ^path} = ref ->
        %{ref | relationship_path: []}

      %Ref{relationship_path: []} = ref ->
        {:halt, %Ash.Query.Parent{expr: ref}}

      %Ref{} ->
        raise ArgumentError, "use explicit exists() for cross-path comparisons"

      x ->
        x
    end)
  end

  @casts %{
    Ash.Type.Integer => "long",
    Ash.Type.Float => "double",
    Ash.Type.Decimal => "decimal",
    Ash.Type.String => "string",
    Ash.Type.CiString => "string",
    Ash.Type.Date => "date",
    Ash.Type.UtcDatetime => "date",
    Ash.Type.UtcDatetimeUsec => "date"
  }
  defp cast(v, Ash.Type.Boolean) do
    %{
      "$switch" => %{
        "branches" => [
          %{"case" => %{"$in" => [v, ["false", "0", 0, false]]}, "then" => false},
          %{"case" => %{"$in" => [v, ["true", "1", 1, true]]}, "then" => true}
        ],
        "default" => nil
      }
    }
  end

  defp cast(v, t) when is_map_key(@casts, t),
    do: %{"$convert" => %{"input" => v, "to" => Map.fetch!(@casts, t)}}

  defp cast(v, t)
       when t in [
              Ash.Type.Map,
              Ash.Type.UUID,
              Ash.Type.UUIDv7,
              Ash.Type.Vector,
              Ash.Type.Range,
              AshMongoDB.Point,
              AshMongoDB.ObjectId,
              :any
            ],
       do: v

  defp cast(v, {:array, _}), do: v

  defp cast(v, t) do
    if Ash.Type.composite?(t, []),
      do: v,
      else:
        raise(
          ArgumentError,
          "unsupported MongoDB cast to #{inspect(t)}. Use a supported expression from the Expressions guide or compute the value before building the query."
        )
  end

  defp ci?(%Ref{attribute: %{type: Ash.Type.CiString}}), do: true
  defp ci?(%Ash.CiString{}), do: true
  defp ci?(_), do: false
  defp fold_case(v), do: AshMongoDB.Functions.compile(:string_downcase, [v])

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

  @supported [:geo_within, :geo_intersects, :geo_distance] ++
               AshMongoDB.Embedded.names() ++
               Map.keys(@operators) ++
               ~w(like ilike vector_cosine_distance vector_l2_distance trigram_similarity composite_type range_lower range_upper range_contains range_overlaps range_adjacent || && round is_nil contains type required! error now today start_of_day ago from_now date_add datetime_add is_distinct_from is_not_distinct_from get_path string_split rem length at has intersects overlaps count_nils string_trim string_length string_downcase string_upcase string_starts_with string_ends_with string_position string_join)a
  defp fragment_operator([{:raw, "($" <> _} | _] = parts) do
    template =
      Enum.map_join(parts, fn
        {:raw, s} -> s
        {:expr, _} -> "?"
      end)

    case Regex.run(~r/^\((\$[a-zA-Z][a-zA-Z0-9]*)\(\?([ ]*,[ ]*\?)*\)\)$/, template) do
      [_, op | _] -> op
      _ -> nil
    end
  end

  defp fragment_operator(_), do: nil

  def supported?(%Ash.Query.Function.Fragment{arguments: parts}),
    do: !is_nil(fragment_operator(parts))

  def supported?(%{__function__?: true, name: op}), do: op in @supported
  def supported?(%{__operator__?: true, operator: op}), do: op in @supported

  def supported?(%t{})
      when t in [
             Ash.Query.CombinationAttr,
             Ref,
             Exists,
             Aggregate,
             Calculation,
             Not,
             BooleanExpression,
             Ash.Query.Parent,
             Ash.Filter,
             Date,
             DateTime,
             NaiveDateTime,
             Decimal,
             Ash.Range,
             Ash.Vector,
             BSON.ObjectId,
             Ash.CiString,
             MapSet,
             Duration
           ],
      do: true

  def supported?(%_{}), do: false
  def supported?(_), do: true

  # Use server Unicode case matching for literal operands. Quote pattern
  # fragments so a value cannot change the comparison into a regex query.
  defp operation(r, op, [%Ref{attribute: %{type: Ash.Type.CiString}} = ref, value] = args)
       when op in [:==, :!=, :contains, :string_starts_with, :string_ends_with, :in] do
    values =
      if op == :in and (is_list(value) or is_struct(value, MapSet)),
        do: Enum.to_list(value),
        else: [value]

    if Enum.all?(values, &(is_binary(&1) or is_struct(&1, Ash.CiString))) do
      {steps, field} = expr(r, ref)

      patterns =
        Enum.map(values, fn v ->
          text = Regex.escape(to_string(v))

          pattern =
            case op do
              :contains -> text
              :string_starts_with -> "\\A" <> text
              :string_ends_with -> text <> "\\z"
              _ -> "\\A" <> text <> "\\z"
            end

          %{"$regexMatch" => %{"input" => field, "regex" => literal(pattern), "options" => "i"}}
        end)

      check =
        case patterns do
          [] -> false
          [single] when op == :!= -> %{"$not" => [single]}
          [single] -> single
          many -> %{"$or" => many}
        end

      {steps, %{"$cond" => [%{"$eq" => [nullable(field), nil]}, nil, check]}}
    else
      general_operation(r, op, args)
    end
  end

  defp operation(r, op, args), do: general_operation(r, op, args)

  defp general_operation(r, op, args) do
    {vs, p} =
      Enum.map_reduce(args, [], fn x, p ->
        {s, v} = if op in [:and, :or, :not], do: predicate(r, x), else: expr(r, x)
        {v, p ++ s}
      end)

    vs =
      if Enum.any?(args, &ci?/1) do
        case {op, vs} do
          {:in, [x, ys]} ->
            [fold_case(x), %{"$map" => %{"input" => ys, "in" => fold_case("$$this")}}]

          {k, _}
          when k in [
                 :==,
                 :!=,
                 :>,
                 :<,
                 :>=,
                 :<=,
                 :contains,
                 :string_position,
                 :string_starts_with,
                 :string_ends_with,
                 :is_distinct_from,
                 :is_not_distinct_from
               ] ->
            Enum.map(vs, &fold_case/1)

          _ ->
            vs
        end
      else
        vs
      end

    value =
      case {op, vs} do
        {op, [x, y]} when op in [:and, :or] ->
          decisive = op == :or
          values = [nullable(x), nullable(y)]

          %{
            "$cond" => [
              %{"$in" => [decisive, values]},
              decisive,
              %{"$cond" => [%{"$in" => [nil, values]}, nil, !decisive]}
            ]
          }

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

        {:geo_distance, [x, y]} ->
          AshMongoDB.Geometry.distance(x, y)

        {geo, _} when geo in [:geo_within, :geo_intersects] ->
          raise ArgumentError, "geometry predicates require top-level attribute filters"

        {:contains, [x, y]} ->
          %{
            "$cond" => [
              %{"$in" => [nil, [nullable(x), nullable(y)]]},
              nil,
              %{"$gte" => [%{"$indexOfCP" => [x, y]}, 0]}
            ]
          }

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
  defp unrelated(r, dest, tail) do
    join(r, [{%{destination: dest, filter: nil, no_attributes?: true}, nil}], tail)
  end

  defp lookup(r, path, tail), do: lookup(r, path, tail, %{})

  defp lookup(r, path, tail, filters) do
    join(r, hops(r, path, filters), tail)
  end

  defp hops(r, path, filters) do
    {hops, _} =
      Enum.map_reduce(path, {r, []}, fn name, {source, prefix} ->
        rel = Info.relationship(source, name)
        prefix = prefix ++ [name]
        extra = Map.get(filters, prefix)

        hops =
          cond do
            is_list(Map.get(rel, :through)) ->
              hops(source, rel.through, %{})
              |> List.update_at(-1, fn {hop, _} -> {hop, extra} end)

            rel.type == :many_to_many ->
              target = %{
                destination: rel.destination,
                source_attribute: rel.destination_attribute_on_join_resource,
                destination_attribute: rel.destination_attribute,
                filter: rel.filter
              }

              [{Info.relationship(source, rel.join_relationship), nil}, {target, extra}]

            true ->
              [{rel, extra}]
          end

        {hops, {rel.destination, prefix}}
      end)

    List.flatten(hops)
  end

  # For an uncorrelated terminal predicate, each hop can stop at the first
  # descendant that satisfies the rest of the path. Moving parent references
  # would change their scope, so those use the ordinary flattened join.
  defp exists_join(r, [hop], tail), do: join(r, [hop], tail ++ @exists_marker)

  defp exists_join(r, [{rel, _} = hop | rest], tail) do
    {steps, key} = exists_join(rel.destination, rest, tail)
    matched = %{"$match" => %{(key <> ".0") => %{"$exists" => true}}}
    join(r, [hop], steps ++ [matched | @exists_marker])
  end

  defp correlated?("$$ash_parent" <> _), do: true
  defp correlated?("$$ash_ancestors" <> _), do: true
  defp correlated?(items) when is_list(items), do: Enum.any?(items, &correlated?/1)

  defp correlated?(doc) when is_map(doc) and not is_struct(doc),
    do: Enum.any?(doc, fn {_, value} -> correlated?(value) end)

  defp correlated?(_), do: false

  defp join(r, [{rel, extra} | rest], tail) do
    dest = rel.destination
    unless DataLayer.can?(r, {:join, dest}), do: raise(ArgumentError, "cross-topology join")
    {fields, prefix} = join_fields(r, rel)

    prefix =
      if Info.multitenancy_strategy(r) == :attribute do
        local = Document.field(r, Info.multitenancy_attribute(r))
        foreign = Document.field(dest, Info.multitenancy_attribute(dest))

        [
          %{"$match" => %{"$expr" => %{"$eq" => ["$" <> foreign, "$$ash_parent." <> local]}}}
          | prefix
        ]
      else
        prefix
      end

    prefix = AshMongoDB.Temporal.scope(dest, AshMongoDB.Temporal.instant()) ++ prefix

    conditions =
      Enum.flat_map([Info.base_filter(dest), rel.filter, extra], fn
        nil -> []
        %Ash.Query{} = q -> filter(dest, q.filter) ++ sort(dest, q.sort) ++ page(q)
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

    pipeline =
      Enum.map(prefix ++ conditions ++ more ++ tail, fn
        %{"$lookup" => %{"let" => %{"ash_ancestors" => _}}} = nested ->
          put_in(nested, ["$lookup", "let", "ash_ancestors"], %{
            "$concatArrays" => [["$$ROOT"], "$$ash_ancestors"]
          })

        stage ->
          stage
      end)

    stage =
      Map.merge(fields, %{
        "from" => AshMongoDB.Collection.source(dest, rel),
        "as" => key,
        "pipeline" => pipeline
      })

    # Capturing $$ROOT forces the whole parent document into the lookup even
    # when the child only needs the indexed localField/foreignField pair.
    stage =
      if correlated?(pipeline),
        do: Map.put(stage, "let", %{"ash_parent" => "$$ROOT", "ash_ancestors" => ["$$ROOT"]}),
        else: stage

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

  # A common prefix includes each aggregate's filter, sort, null handling
  # and distinct stages. Only merge terminal single-row groups on identical inputs.
  def groups(r, indexed) do
    facets = Map.new(indexed, fn {a, key} -> {key, group(r, a)} end)

    parts =
      for {key, stages} <- facets,
          {%{"$group" => %{"_id" => nil, "value" => op}}, prefix} <- [List.pop_at(stages, -1)],
          do: {prefix, {key, op}}

    case Enum.uniq(Enum.map(parts, &elem(&1, 0))) do
      [prefix] when length(parts) == length(indexed) ->
        accumulators = Map.new(parts, &elem(&1, 1))
        {:group, prefix ++ [%{"$group" => Map.put(accumulators, "_id", nil)}]}

      _ ->
        {:facet, [%{"$facet" => facets}]}
    end
  end

  def group(r, a), do: group(r, a, :single)

  defp group(r, a, mode) do
    q = a.query || %{}
    p = filter(r, Map.get(q, :filter)) ++ sort(r, Map.get(q, :sort))
    {st, v} = if a.field, do: field_expr(r, a.field), else: {[], 1}
    skip_nil = if a.field && !a.include_nil?, do: filter_nil(v), else: []
    distinct = if a.uniq? and a.kind != :list, do: [%{"$group" => %{"_id" => v}}], else: []
    v = if distinct != [], do: "$_id", else: nullable(v)

    op =
      case a.kind do
        :custom ->
          {mod, opts} = a.implementation
          mod.accumulator(r, opts)

        :exists ->
          %{"$first" => true}

        :count ->
          %{"$sum" => 1}

        :list ->
          %{"$push" => v}

        kind ->
          %{("$" <> to_string(kind)) => v}
      end

    # A shared group can also count or sum the remaining rows.
    limit = if mode == :single and a.kind in [:exists, :first], do: [%{"$limit" => 1}], else: []

    stages =
      p ++ st ++ skip_nil ++ distinct ++ limit ++ [%{"$group" => %{"_id" => nil, "value" => op}}]

    if a.uniq? and a.kind == :list do
      # Grouping on the value before $push loses the requested sort order.
      fold = %{
        "input" => "$value",
        "initialValue" => [],
        "in" => %{
          "$cond" => [
            %{"$in" => ["$$this", "$$value"]},
            "$$value",
            %{"$concatArrays" => ["$$value", ["$$this"]]}
          ]
        }
      }

      stages ++ [%{"$set" => %{"value" => %{"$reduce" => fold}}}]
    else
      stages
    end
  end

  defp filter_nil(v), do: [%{"$match" => %{"$expr" => %{"$ne" => [nullable(v), nil]}}}]
end
