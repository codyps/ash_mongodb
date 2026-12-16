defmodule VectorIndexTest do
  use ExUnit.Case, async: false
  alias AshMongoDB.{Native, Sandbox}
  require Ash.Query

  @tag :vector_index
  @tag timeout: 120_000
  test "nearest neighbors from a live vector index with an Ash filter" do
    :ok = Sandbox.checkout()

    for {embedding, amount} <- [{[1.0, 0.0], 1}, {[0.8, 0.2], 2}, {[0.0, 1.0], 3}] do
      Ash.create!(Measurement, %{embedding: embedding, amount: amount})
    end

    index = %{
      name: "emb",
      type: "vectorSearch",
      definition: %{
        fields: [%{type: "vector", path: "embedding", numDimensions: 2, similarity: "cosine"}]
      }
    }

    assert {:ok, _} =
             Mongo.command(
               TestRepo,
               [createSearchIndexes: "measurements", indexes: [index]],
               Sandbox.options(TestRepo)
             )

    q = Native.vector(Measurement, :embedding, "emb", [1.0, 0.0], 2, 20)
    assert [1, 2] == await_index(q, 90)
    assert [%{amount: 2}] = q |> Ash.Query.filter(amount > 1) |> Ash.read!()
  end

  defp await_index(q, attempts) do
    case Ash.read(q) do
      {:ok, [_, _] = rows} ->
        Enum.map(rows, & &1.amount)

      _ when attempts > 0 ->
        Process.sleep(1000)
        await_index(q, attempts - 1)

      result ->
        flunk("vector index did not become ready: #{inspect(result)}")
    end
  end
end
