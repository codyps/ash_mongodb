defmodule AshMongoDB.Search do
  @moduledoc false
  defmodule Like do
    @moduledoc false
    use Ash.Query.Function, name: :like, predicate?: true
    def args, do: Ash.Query.Function.Contains.args()
    def returns, do: List.duplicate(:boolean, 4)
  end

  defmodule ILike do
    @moduledoc false
    use Ash.Query.Function, name: :ilike, predicate?: true
    def args, do: Ash.Query.Function.Contains.args()
    def returns, do: List.duplicate(:boolean, 4)
  end

  defmodule TrigramSimilarity do
    @moduledoc false
    use Ash.Query.Function, name: :trigram_similarity
    def args, do: Ash.Query.Function.Contains.args()
    def returns, do: List.duplicate(:float, 4)
  end

  defmodule L2Distance do
    @moduledoc false
    use Ash.Query.Function, name: :vector_l2_distance
    def args, do: [[:vector, :vector]]
    def returns, do: [:float]
  end

  defmodule CosineDistance do
    @moduledoc false
    use Ash.Query.Function, name: :vector_cosine_distance
    def args, do: [[:vector, :vector]]
    def returns, do: [:float]
  end

  def functions, do: [Like, ILike, TrigramSimilarity, L2Distance, CosineDistance]

  def compile(op, [text, pattern]) when op in [:like, :ilike] do
    regex = pattern_regex(pattern)

    %{
      "$regexMatch" => %{
        "input" => text,
        "regex" => regex,
        "options" => if(op == :ilike, do: "is", else: "s")
      }
    }
  end

  def compile(:trigram_similarity, [x, y]) do
    union = %{"$size" => %{"$setUnion" => ["$$x", "$$y"]}}
    common = %{"$size" => %{"$setIntersection" => ["$$x", "$$y"]}}

    %{
      "$let" => %{
        "vars" => %{"x" => grams(x), "y" => grams(y)},
        "in" => %{"$cond" => [%{"$eq" => [union, 0]}, 0.0, %{"$divide" => [common, union]}]}
      }
    }
  end

  def compile(op, [x, y]) when op in [:vector_l2_distance, :vector_cosine_distance] do
    distance =
      case op do
        :vector_l2_distance ->
          %{"$sqrt" => pair_sum(x, y, fn a, b -> %{"$pow" => [%{"$subtract" => [a, b]}, 2]} end)}

        :vector_cosine_distance ->
          denom = %{"$sqrt" => %{"$multiply" => [dot(x, x), dot(y, y)]}}

          %{
            "$cond" => [
              %{"$eq" => [denom, 0]},
              nil,
              %{"$subtract" => [1, %{"$divide" => [dot(x, y), denom]}]}
            ]
          }
      end

    %{"$cond" => [%{"$eq" => [%{"$size" => x}, %{"$size" => y}]}, distance, nil]}
  end

  # Quote every regular expression metacharacter except SQL wildcards.
  defp pattern_regex(%{"$literal" => s}) when is_binary(s) do
    %{"$literal" => "\\A" <> pattern(s) <> "\\z"}
  end

  defp pattern_regex(_) do
    raise ArgumentError, "like and ilike expect a literal or pinned string pattern"
  end

  defp pattern(""), do: ""

  defp pattern(<<"\\", char::utf8, rest::binary>>),
    do: Regex.escape(<<char::utf8>>) <> pattern(rest)

  defp pattern(<<"%", rest::binary>>), do: ".*" <> pattern(rest)
  defp pattern(<<"_", rest::binary>>), do: "." <> pattern(rest)
  defp pattern(<<char::utf8, rest::binary>>), do: Regex.escape(<<char::utf8>>) <> pattern(rest)

  defp grams(text) do
    words = %{
      "$regexFindAll" => %{"input" => %{"$toLower" => text}, "regex" => "[\\p{L}\\p{N}]+"}
    }

    padded = %{"$concat" => ["  ", "$$this.match", " "]}

    pieces = %{
      "$map" => %{
        "input" => %{"$range" => [0, %{"$add" => [%{"$strLenCP" => "$$this.match"}, 1]}]},
        "as" => "position",
        "in" => %{"$substrCP" => [padded, "$$position", 3]}
      }
    }

    %{
      "$reduce" => %{
        "input" => words,
        "initialValue" => [],
        "in" => %{"$setUnion" => ["$$value", pieces]}
      }
    }
  end

  defp dot(x, y), do: pair_sum(x, y, fn a, b -> %{"$multiply" => [a, b]} end)

  defp pair_sum(x, y, term) do
    pairs = %{"$zip" => %{"inputs" => [x, y]}}
    value = term.(%{"$arrayElemAt" => ["$$this", 0]}, %{"$arrayElemAt" => ["$$this", 1]})
    %{"$sum" => %{"$map" => %{"input" => pairs, "in" => value}}}
  end
end
