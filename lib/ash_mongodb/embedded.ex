defmodule AshMongoDB.Embedded do
  @moduledoc """
  MongoDB expression functions for atomic changes to arrays and nested maps.

  See the [expression reference](expressions.html) for argument types and examples.

      require Ash.Query
      Ash.Query.filter(Item, contains_all(tags, ["sale"]))

  See [MongoDB array mapping](https://www.mongodb.com/docs/manual/reference/operator/aggregation/map/).
  """

  @returns [
    missing: :boolean,
    bson_type: :string,
    contains_all: :boolean,
    elem_match: :boolean,
    array_any: :boolean,
    array_every: :boolean,
    array_sum: :any,
    array_map: {:array, :any},
    item_field: :any,
    merge_objects: :map
  ]
  @functions [
    missing: [:any],
    bson_type: [:any],
    contains_all: [{:array, :any}, {:array, :any}],
    elem_match: [{:array, :any}, :boolean],
    array_any: [{:array, :any}, :boolean],
    array_every: [{:array, :any}, :boolean],
    array_filter: [{:array, :any}, :boolean],
    array_map: [{:array, :any}, :any],
    array_sum: [{:array, :any}, :any],
    item_field: [:any],
    merge_objects: [:map, :map],
    array_remove_where: [{:array, :any}, :boolean],
    array_push_bounded: [{:array, :any}, :any, :integer],
    array_push_sorted: [{:array, :any}, :any, :integer, :integer],
    bit_and: [:integer, :integer],
    bit_or: [:integer, :integer],
    bit_xor: [:integer, :integer],
    bit_not: [:integer],
    atomic_max: [:any, :any],
    atomic_min: [:any, :any],
    array_append: [{:array, :any}, :any],
    array_add_unique: [{:array, :any}, :any],
    array_remove: [{:array, :any}, :any],
    array_replace_at: [{:array, :any}, :integer, :any],
    array_patch_where: [{:array, :map}, :string, :any, :map],
    map_put: [:map, :any, :any],
    map_remove: [:map, :any]
  ]
  for {name, args} <- @functions do
    result = Keyword.get(@returns, name, :same)

    defmodule Module.concat(__MODULE__, Macro.camelize(to_string(name))) do
      @fn_name name
      @predicate result == :boolean
      @moduledoc false
      use Ash.Query.Function, name: @fn_name, predicate?: @predicate
      def args, do: [unquote(Macro.escape(args))]
      def returns, do: [unquote(Macro.escape(result))]
    end
  end

  @doc """
  Return Ash function modules for data layer registration. Use the expression names in application code.

      AshMongoDB.Embedded.functions()
  """
  @spec functions() :: [module()]
  def functions,
    do:
      for({name, _} <- @functions, do: Module.concat(__MODULE__, Macro.camelize(to_string(name))))

  @doc """
  List supported embedded expression names.

      :array_map in AshMongoDB.Embedded.names()
  """
  @spec names() :: [atom()]
  def names, do: Keyword.keys(@functions)
  defp array(a), do: %{"$ifNull" => [a, []]}
  defp object(a), do: %{"$ifNull" => [a, %{}]}

  defp path(%{"$literal" => value}) do
    keys = List.wrap(value)

    unless keys != [] and
             Enum.all?(keys, fn k ->
               (is_atom(k) or is_binary(k)) and not is_nil(k) and to_string(k) != ""
             end),
           do: raise(ArgumentError, "expected nonempty field path")

    Enum.map(keys, &%{"$literal" => to_string(&1)})
  end

  defp path(_), do: raise(ArgumentError, "map keys must be literal paths")
  defp put(m, [k], v), do: %{"$setField" => %{"input" => object(m), "field" => k, "value" => v}}

  defp put(m, [k | rest], v) do
    item = %{"$getField" => %{"field" => k, "input" => object(m)}}
    put(m, [k], put(item, rest, v))
  end

  @doc """
  Translate an embedded expression to MongoDB syntax. Inputs are already compiled BSON expressions. Use only trusted field references. See [expressions](expressions.html) for the Ash syntax.

      AshMongoDB.Embedded.compile(:atomic_max, ["$score", %{"$literal" => 1}])
  """
  @spec compile(atom(), list()) :: map() | String.t()
  def compile(:missing, [x]), do: %{"$eq" => [%{"$type" => x}, "missing"]}
  def compile(:bson_type, [x]), do: %{"$type" => x}
  def compile(:merge_objects, [x, y]), do: %{"$mergeObjects" => [x, y]}
  def compile(:contains_all, [x, y]), do: %{"$setIsSubset" => [array(y), array(x)]}
  def compile(:bit_and, args), do: %{"$bitAnd" => args}
  def compile(:bit_or, args), do: %{"$bitOr" => args}
  def compile(:bit_xor, args), do: %{"$bitXor" => args}
  def compile(:bit_not, [x]), do: %{"$bitNot" => x}
  def compile(:atomic_max, [x, y]), do: %{"$max" => [x, y]}
  def compile(:atomic_min, [x, y]), do: %{"$min" => [x, y]}
  def compile(:item_field, [%{"$literal" => []}]), do: "$$ash_item"

  def compile(:item_field, [k]) do
    Enum.reduce(path(k), "$$ash_item", fn key, item ->
      %{"$getField" => %{"field" => key, "input" => item}}
    end)
  end

  def compile(op, [a, cond]) when op in [:array_filter, :array_remove_where] do
    keep = if op == :array_filter, do: cond, else: %{"$not" => [cond]}
    %{"$filter" => %{"input" => array(a), "as" => "ash_item", "cond" => keep}}
  end

  def compile(op, [a, expr])
      when op in [:elem_match, :array_any, :array_every, :array_map, :array_sum] do
    mapped = %{"$map" => %{"input" => array(a), "as" => "ash_item", "in" => expr}}

    case op do
      :array_map -> mapped
      :array_sum -> %{"$sum" => mapped}
      :array_every -> %{"$allElementsTrue" => [mapped]}
      _ -> %{"$anyElementTrue" => [mapped]}
    end
  end

  def compile(:array_push_bounded, [a, v, n]),
    do: %{"$slice" => [compile(:array_append, [a, v]), n]}

  def compile(:array_push_sorted, [a, v, %{"$literal" => direction}, n])
      when direction in [-1, 1] do
    sorted = %{
      "$sortArray" => %{"input" => compile(:array_append, [a, v]), "sortBy" => direction}
    }

    %{"$slice" => [sorted, n]}
  end

  def compile(:array_push_sorted, _),
    do: raise(ArgumentError, "expected literal sort direction 1 or -1")

  def compile(:map_put, [m, k, v]), do: put(m, path(k), v)
  def compile(:map_remove, [m, k]), do: put(m, path(k), "$$REMOVE")
  def compile(:array_append, [a, v]), do: %{"$concatArrays" => [array(a), [v]]}

  def compile(:array_add_unique, [a, v]),
    do: %{"$cond" => [%{"$in" => [v, array(a)]}, a, compile(:array_append, [a, v])]}

  def compile(:array_remove, [a, v]),
    do: %{"$filter" => %{"input" => array(a), "cond" => %{"$ne" => ["$$this", v]}}}

  def compile(:array_replace_at, [a, i, v]) do
    %{
      "$map" => %{
        "input" => %{"$range" => [0, %{"$size" => array(a)}]},
        "in" => %{"$cond" => [%{"$eq" => ["$$this", i]}, v, %{"$arrayElemAt" => [a, "$$this"]}]}
      }
    }
  end

  def compile(:array_patch_where, [a, k, v, patch]) do
    [key] = path(k)
    field = %{"$getField" => %{"field" => key, "input" => "$$this"}}

    %{
      "$map" => %{
        "input" => array(a),
        "in" => %{
          "$cond" => [%{"$eq" => [field, v]}, %{"$mergeObjects" => ["$$this", patch]}, "$$this"]
        }
      }
    }
  end
end
