defmodule AshMongoDB.Embedded do
  @moduledoc "MongoDB expression functions for atomic changes to arrays and nested maps."

  @functions [
    array_append: [{:array, :any}, :any],
    array_add_unique: [{:array, :any}, :any],
    array_remove: [{:array, :any}, :any],
    array_replace_at: [{:array, :any}, :integer, :any],
    array_patch_where: [{:array, :map}, :string, :any, :map],
    map_put: [:map, :any, :any],
    map_remove: [:map, :any]
  ]
  for {name, args} <- @functions do
    defmodule Module.concat(__MODULE__, Macro.camelize(to_string(name))) do
      @fn_name name
      use Ash.Query.Function, name: @fn_name
      def args, do: [unquote(Macro.escape(args))]
      def returns, do: [:same]
    end
  end

  def functions,
    do:
      for({name, _} <- @functions, do: Module.concat(__MODULE__, Macro.camelize(to_string(name))))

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
