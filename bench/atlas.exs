# MIX_ENV=test MONGODB_URL=... mix run bench/atlas.exs
Logger.configure(level: :warning)
Application.put_env(:ash, :validate_domain_config_inclusion?, false)
Application.put_env(:ash, :default_string_length_count, :codepoints)
collection = "ash_search_" <> Base.encode16(:crypto.strong_rand_bytes(10), case: :lower)
Application.put_env(:ash_mongodb, :search_bench_collection, collection)

defmodule SearchBench.Domain do
  use Ash.Domain, validate_config_inclusion?: false

  resources do
    resource(SearchBench.Item)
  end
end

defmodule SearchBench.Item do
  use Ash.Resource, domain: SearchBench.Domain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(SearchBench.Repo)
    collection(Application.compile_env!(:ash_mongodb, :search_bench_collection))
  end

  attributes do
    attribute(:id, :integer, primary_key?: true, allow_nil?: false, public?: true)
    attribute(:title, :string, public?: true)
    attribute(:embedding, :vector, public?: true, constraints: [dimensions: 16])
  end

  actions do
    defaults([:read])
  end
end

defmodule SearchBench do
  alias SearchBench.{Item, Repo}
  alias AshMongoDB.{Native, Atlas, SearchIndex}
  def vector(n), do: for(i <- 1..16, do: :math.cos(i * n / 10))

  def run(collection, n, samples) when n >= 200 and samples > 0 do
    for batch <- Enum.chunk_every(1..n, 200) do
      docs =
        for i <- batch,
            do: %{
              "_id" => i,
              "title" => if(rem(i, 2) == 0, do: "river #{i}", else: "forest #{i}"),
              "embedding" => vector(i)
            }

      {:ok, _} = Mongo.insert_many(Repo, collection, docs)
    end

    {:ok, _} =
      SearchIndex.create(Item, "words", :search, %{
        mappings: %{dynamic: false, fields: %{title: %{type: "string"}}}
      })

    {:ok, _} =
      SearchIndex.create(
        Item,
        "vectors",
        :vectorSearch,
        SearchIndex.vector_definition(Item, :embedding, 16)
      )

    text = Native.atlas(Item, :title, "words", "river") |> Ash.Query.limit(10)
    fuzzy = Native.atlas(Item, :title, "words", "rivir", fuzzy: 1) |> Ash.Query.limit(10)
    ann = Native.vector(Item, :embedding, "vectors", vector(2), 10, 200)
    exact = Native.vector(Item, :embedding, "vectors", vector(2), 10, 200, exact?: true)
    ready(text, ann, 120)
    IO.puts("operation,rows,samples,p50_us,p95_us")

    for {name, fun} <- [
          text: fn -> Ash.read!(text) end,
          fuzzy: fn -> Ash.read!(fuzzy) end,
          ann: fn -> Ash.read!(ann) end,
          exact: fn -> Ash.read!(exact) end,
          hybrid: fn -> Atlas.hybrid!(text, ann, limit: 10) end
        ] do
      times =
        for i <- 1..(samples + 5), reduce: [] do
          acc ->
            {us, rows} = :timer.tc(fun)
            10 = length(Enum.uniq_by(rows, & &1.id))
            if name in [:text, :fuzzy], do: true = Enum.all?(rows, &(rem(&1.id, 2) == 0))
            if name == :exact, do: 2 = hd(rows).id
            if i > 5, do: [us | acc], else: acc
        end
        |> Enum.sort()

      IO.puts(
        Enum.join(
          [
            name,
            n,
            samples,
            Enum.at(times, ceil(samples * 0.5) - 1),
            Enum.at(times, ceil(samples * 0.95) - 1)
          ],
          ","
        )
      )
    end
  end

  defp ready(_, _, 0), do: raise("search indexes not ready")

  defp ready(text, ann, n) do
    with {:ok, a} when length(a) == 10 <- Ash.read(text),
         {:ok, b} when length(b) == 10 <- Ash.read(ann) do
      :ok
    else
      _ ->
        Process.sleep(1000)
        ready(text, ann, n - 1)
    end
  end
end

{:ok, _} = Mongo.start_link(name: SearchBench.Repo, url: System.fetch_env!("MONGODB_URL"))

try do
  SearchBench.run(
    collection,
    String.to_integer(System.get_env("ROWS", "1000")),
    String.to_integer(System.get_env("SAMPLES", "50"))
  )
after
  Mongo.drop_collection(SearchBench.Repo, collection)
end
