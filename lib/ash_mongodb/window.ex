defmodule AshMongoDB.Window do
  @moduledoc false
  alias Ash.Resource.Info
  alias AshMongoDB.Document

  def build(r, name, kind, order, opts, index) do
    opts = Keyword.validate!(opts, [:partition_by, :field, :rows, :offset, :unit])

    {order, dir} =
      case order do
        {field, :desc} -> {field, -1}
        {field, :asc} -> {field, 1}
        field when is_atom(field) -> {field, 1}
      end

    key = "__ash_window_#{index}"
    sort_field = field!(r, order)
    {acc, type} = accumulator(r, kind, sort_field, opts)
    spec = %{"sortBy" => %{Document.field(r, order) => dir}, "output" => %{key => acc}}

    spec =
      if partition = opts[:partition_by] do
        field!(r, partition)
        Map.put(spec, "partitionBy", "$" <> Document.field(r, partition))
      else
        spec
      end

    {spec, key, name, type}
  end

  defp field!(r, field) do
    a = Info.attribute(r, field)

    unless a && a.public? && !a.sensitive? && field not in Info.protected_fields(r),
      do: raise(ArgumentError, "window requires an unprotected public attribute")

    a
  end

  defp accumulator(_, kind, _, _) when kind in [:rank, :dense_rank, :row_number] do
    op = %{rank: "$rank", dense_rank: "$denseRank", row_number: "$documentNumber"}[kind]
    {%{op => %{}}, Ash.Type.Integer}
  end

  defp accumulator(r, kind, order, opts) do
    attr = field!(r, Keyword.fetch!(opts, :field))
    field = "$" <> Document.field(r, attr.name)

    if kind not in [:lag, :lead] and attr.type not in [Ash.Type.Integer, Ash.Type.Float],
      do: raise(ArgumentError, "expected numeric window field")

    case kind do
      k when k in [:lag, :lead] ->
        n = Keyword.get(opts, :offset, 1)
        unless is_integer(n) and n > 0, do: raise(ArgumentError, "expected positive offset")
        {%{"$shift" => %{"output" => field, "by" => if(k == :lag, do: -n, else: n)}}, attr.type}

      k when k in [:sum, :avg, :min, :max, :stddev] ->
        op = if k == :stddev, do: "$stdDevPop", else: "$" <> to_string(k)

        {%{op => field, "window" => bounds(opts)},
         if(k in [:avg, :stddev], do: Ash.Type.Float, else: attr.type)}

      k when k in [:derivative, :integral] ->
        unit = Keyword.get(opts, :unit, :second)

        unless order.type in [
                 Ash.Type.UtcDatetime,
                 Ash.Type.UtcDatetimeUsec,
                 Ash.Type.NaiveDatetime
               ] and unit in [:millisecond, :second, :minute, :hour, :day, :week],
               do: raise(ArgumentError, "expected date sort and time unit")

        opts = if k == :derivative, do: Keyword.put_new(opts, :rows, 2), else: opts

        {%{
           ("$" <> to_string(k)) => %{"input" => field, "unit" => to_string(unit)},
           "window" => bounds(opts)
         }, Ash.Type.Float}
    end
  end

  defp bounds(opts) do
    start =
      case opts[:rows] do
        nil -> "unbounded"
        n when is_integer(n) and n > 0 -> 1 - n
        _ -> raise ArgumentError, "expected positive rows"
      end

    %{"documents" => [start, "current"]}
  end

  def stages(windows) do
    windows
    |> Enum.group_by(fn {spec, _, _, _} -> Map.delete(spec, "output") end)
    |> Enum.map(fn {spec, members} ->
      outputs = Map.new(members, fn {s, key, _, _} -> {key, s["output"][key]} end)
      %{"$setWindowFields" => Map.put(spec, "output", outputs)}
    end)
  end
end
