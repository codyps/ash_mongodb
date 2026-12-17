defmodule AshMongoDB.Functions do
  @moduledoc false

  def shift(op, date, duration) do
    {micros, _} = duration.microsecond

    parts = [
      month: duration.year * 12 + duration.month,
      day: duration.week * 7 + duration.day,
      hour: duration.hour,
      minute: duration.minute,
      second: duration.second,
      millisecond: div(micros, 1000)
    ]

    dt =
      Enum.reduce(parts, date, fn
        {_, 0}, value -> value
        {unit, count}, value -> compile(:datetime_add, [value, count, to_string(unit)])
      end)

    if op == :date_add, do: compile(:start_of_day, [dt]), else: dt
  end

  @embedded AshMongoDB.Embedded.names()
  def compile(op, args) when op in @embedded, do: AshMongoDB.Embedded.compile(op, args)

  def compile(op, args)
      when op in [:range_lower, :range_upper, :range_adjacent, :range_overlaps, :range_contains],
      do: AshMongoDB.Ranges.compile(op, args)

  def compile(:now, []), do: "$$NOW"
  def compile(:today, []), do: compile(:start_of_day, ["$$NOW"])

  def compile(:start_of_day, [date | zone]) do
    %{"$dateTrunc" => %{"date" => date, "unit" => "day", "timezone" => List.first(zone, "UTC")}}
  end

  def compile(op, [amount, unit]) when op in [:ago, :from_now] do
    offset = if op == :ago, do: %{"$multiply" => [-1, amount]}, else: amount
    compile(:datetime_add, ["$$NOW", offset, unit])
  end

  def compile(op, [date, amount, unit]) when op in [:date_add, :datetime_add] do
    value = %{"$dateAdd" => %{"startDate" => date, "amount" => amount, "unit" => unit}}
    if op == :date_add, do: compile(:start_of_day, [value]), else: value
  end

  def compile(:is_distinct_from, [x, y]), do: %{"$ne" => [nullable(x), nullable(y)]}
  def compile(:is_not_distinct_from, [x, y]), do: %{"$eq" => [nullable(x), nullable(y)]}

  def compile(:get_path, [x, %{"$literal" => path}]) do
    Enum.reduce(List.wrap(path), x, fn
      index, v when is_integer(index) -> %{"$arrayElemAt" => [v, index]}
      key, v -> %{"$getField" => %{"field" => %{"$literal" => to_string(key)}, "input" => v}}
    end)
  end

  def compile(:string_split, [x, delimiter, %{"$literal" => opts}]) do
    parts = %{"$split" => [x, delimiter]}
    if opts[:trim?], do: reject(parts, ""), else: parts
  end

  def compile(op, args) do
    # Mongo's array and string operators can raise on null. Ash propagates nil.
    %{"$cond" => [%{"$in" => [nil, Enum.map(args, &nullable/1)]}, nil, strict(op, args)]}
  end

  defp nullable(x), do: %{"$ifNull" => [x, nil]}

  defp reject(list, value),
    do: %{"$filter" => %{"input" => list, "cond" => %{"$ne" => ["$$this", value]}}}

  defp strict(op, args)
       when op in [
              :like,
              :ilike,
              :trigram_similarity,
              :vector_l2_distance,
              :vector_cosine_distance
            ],
       do: AshMongoDB.Search.compile(op, args)

  defp strict(:round, [x]), do: strict(:round, [x, 0])

  defp strict(:round, [x, precision]) do
    # Ash rounds ties away from zero. Mongo's $round uses ties-to-even.
    scale = %{"$pow" => [10, precision]}
    magnitude = %{"$multiply" => [%{"$abs" => x}, scale]}
    rounded = %{"$floor" => %{"$add" => [magnitude, Decimal.new("0.5")]}}
    signed = %{"$cond" => [%{"$lt" => [x, 0]}, %{"$multiply" => [-1, rounded]}, rounded]}

    %{
      "$cond" => [
        %{"$in" => [%{"$type" => x}, ["int", "long"]]},
        x,
        %{"$convert" => %{"input" => %{"$divide" => [signed, scale]}, "to" => %{"$type" => x}}}
      ]
    }
  end

  defp strict(:-, [x]), do: %{"$multiply" => [-1, x]}
  defp strict(:rem, args), do: %{"$mod" => args}
  defp strict(:length, [x]), do: %{"$size" => x}
  defp strict(:at, args), do: nullable(%{"$arrayElemAt" => args})
  defp strict(:has, [x, y]), do: %{"$in" => [y, x]}

  defp strict(op, args) when op in [:intersects, :overlaps],
    do: %{"$gt" => [%{"$size" => %{"$setIntersection" => args}}, 0]}

  defp strict(:count_nils, [x]),
    do: %{"$subtract" => [%{"$size" => x}, %{"$size" => reject(x, nil)}]}

  defp strict(:string_trim, [x]), do: %{"$trim" => %{"input" => x}}
  defp strict(:string_length, [x]), do: %{"$strLenCP" => x}
  defp strict(:string_downcase, [x]), do: %{"$toLower" => x}
  defp strict(:string_upcase, [x]), do: %{"$toUpper" => x}
  defp strict(:string_starts_with, args), do: %{"$eq" => [%{"$indexOfCP" => args}, 0]}

  defp strict(:string_ends_with, [x, y]) do
    offset = %{"$subtract" => [%{"$strLenCP" => x}, %{"$strLenCP" => y}]}

    %{
      "$cond" => [
        %{"$lt" => [offset, 0]},
        false,
        %{"$eq" => [%{"$indexOfCP" => [x, y, offset]}, offset]}
      ]
    }
  end

  defp strict(:string_position, args) do
    index = %{"$indexOfCP" => args}
    %{"$cond" => [%{"$lt" => [index, 0]}, nil, index]}
  end

  defp strict(:string_join, [items | rest]) do
    separator = List.first(rest, "")

    joined = %{
      "$reduce" => %{
        "input" => reject(items, nil),
        "initialValue" => nil,
        "in" => %{
          "$cond" => [
            %{"$eq" => ["$$value", nil]},
            "$$this",
            %{"$concat" => ["$$value", separator, "$$this"]}
          ]
        }
      }
    }

    %{"$ifNull" => [joined, ""]}
  end

  defp strict(op, args),
    do:
      raise(
        ArgumentError,
        "Unsupported Mongo expression #{op}/#{length(args)}. Use a supported expression from the Expressions guide or compute the value before building the query."
      )
end
