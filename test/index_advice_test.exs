defmodule IndexAdviceTest do
  use ExUnit.Case, async: true
  require Ash.Query
  alias AshMongoDB.Indexes

  test "equality, stable order and range are deduplicated and use stored names" do
    id = Ash.UUID.generate()

    q =
      Post
      |> Ash.Query.filter(author_id == ^id and likes > 0)
      |> Ash.Query.sort(likes: :desc_nils_last)

    assert {:ok, %{key: [{"author_id", 1}, {"likes", -1}], declared: ["by_author"]}} =
             Indexes.recommend(q)

    assert {:ok,
            %{key: [{"author_id", 1}, {"likes", -1}, {"_id", 1}], declared: [], warnings: []} =
              advice} = Indexes.recommend(q, keyset?: true)

    refute inspect(advice) =~ id
    assert {:ok, %{declared: ["_id_"]}} = Indexes.recommend(Ash.Query.new(Author), keyset?: true)
  end

  test "computed sort keys and disjunctions are not suggested as physical fields" do
    q = Author |> Ash.Query.filter(name == "A" or score > 1) |> Ash.Query.sort(:score)
    assert {:ok, %{key: [], warnings: warnings}} = Indexes.recommend(q)
    assert :partial_filter in warnings
    assert :transformed_sort in warnings
  end
end
