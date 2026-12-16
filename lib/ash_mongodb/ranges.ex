defmodule AshMongoDB.Ranges do
  @moduledoc false

  # A BSON date loses microseconds. Period boundaries must distinguish
  # successive writes even when they fall in the same millisecond.
  def dump(%Ash.Range{} = range) do
    %{
      "lower" => bound(range.lower),
      "upper" => bound(range.upper),
      "bounds" => Atom.to_string(range.bounds),
      "empty?" => Ash.Range.empty?(range),
      "utc" => is_struct(range.lower, DateTime) or is_struct(range.upper, DateTime)
    }
  end

  def bound(%DateTime{} = value), do: DateTime.to_unix(value, :microsecond)
  def bound(value), do: value

  def load(%{"utc" => true} = doc, _) do
    for key <- ["lower", "upper"], reduce: doc do
      doc -> Map.update!(doc, key, fn v -> v && DateTime.from_unix!(v, :microsecond) end)
    end
  end

  def load(doc, constraints) do
    if Ash.Type.get_type(constraints[:inner_type]) == Ash.Type.Date do
      for key <- ["lower", "upper"], reduce: doc do
        doc ->
          Map.update!(doc, key, fn
            %DateTime{} = v -> DateTime.to_date(v)
            v -> v
          end)
      end
    else
      doc
    end
  end

  def compile(op, [x]) do
    key = if op == :range_lower, do: "lower", else: "upper"
    v = "$$a." <> key

    %{
      "$let" => %{
        "vars" => %{"a" => x},
        "in" => %{
          "$cond" => ["$$a.utc", %{"$toDate" => %{"$toLong" => %{"$divide" => [v, 1000]}}}, v]
        }
      }
    }
  end

  def compile(op, [x, y]) do
    result =
      case op do
        :range_overlaps ->
          all([present("a"), present("b"), cross("a", "b"), cross("b", "a")])

        :range_adjacent ->
          all([present("a"), present("b"), any([touch("a", "b"), touch("b", "a")])])

        :range_contains ->
          point = %{
            "$cond" => [
              all(["$$a.utc", eq(%{"$type" => "$$b"}, "date")]),
              %{"$multiply" => [%{"$toLong" => "$$b"}, 1000]},
              "$$b"
            ]
          }

          %{
            "$cond" => [
              eq(%{"$type" => "$$b"}, "object"),
              any(["$$b.empty?", all([present("a"), covers("lower"), covers("upper")])]),
              all([present("a"), inside("lower", point), inside("upper", point)])
            ]
          }
      end

    %{
      "$let" => %{
        "vars" => %{"a" => x, "b" => y},
        "in" => %{"$cond" => [any([eq("$$a", nil), eq("$$b", nil)]), nil, result]}
      }
    }
  end

  defp present(x), do: eq("$$" <> x <> ".empty?", false)
  defp all(xs), do: %{"$and" => xs}
  defp any(xs), do: %{"$or" => xs}
  defp eq(x, y), do: %{"$eq" => [x, y]}

  defp inc(x, side) do
    bounds = if side == "lower", do: ["[)", "[]"], else: ["(]", "[]"]
    %{"$in" => ["$$" <> x <> ".bounds", bounds]}
  end

  defp inside(side, point) do
    x = "$$a." <> side
    op = if side == "lower", do: "$lt", else: "$gt"
    any([eq(x, nil), %{op => [x, point]}, all([eq(x, point), inc("a", side)])])
  end

  defp covers(side) do
    x = "$$a." <> side
    y = "$$b." <> side

    any([
      eq(x, nil),
      all([
        %{"$ne" => [y, nil]},
        any([inside(side, y), all([eq(x, y), eq(inc("b", side), false)])])
      ])
    ])
  end

  defp cross(a, b) do
    x = "$$" <> a <> ".lower"
    y = "$$" <> b <> ".upper"

    any([
      eq(x, nil),
      eq(y, nil),
      %{"$lt" => [x, y]},
      all([eq(x, y), inc(a, "lower"), inc(b, "upper")])
    ])
  end

  defp touch(a, b) do
    x = "$$" <> a <> ".upper"
    y = "$$" <> b <> ".lower"
    all([%{"$ne" => [x, nil]}, eq(x, y), %{"$ne" => [inc(a, "upper"), inc(b, "lower")]}])
  end
end
