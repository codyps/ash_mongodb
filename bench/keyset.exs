# Run from the repository root against a disposable replica set.
Logger.configure(level: :warning)
Application.put_env(:ash, :validate_domain_config_inclusion?, false)
Application.put_env(:ash, :default_string_length_count, :codepoints)
name = "ash_keyset_" <> Base.encode16(:crypto.strong_rand_bytes(10), case: :lower)
Application.put_env(:ash_mongodb, :keyset_collection, name)

defmodule KeysetBench.Domain do
  use Ash.Domain, validate_config_inclusion?: false

  resources do
    resource(KeysetBench.Row)
  end
end

defmodule KeysetBench.Row do
  use Ash.Resource, domain: KeysetBench.Domain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(KeysetBench.Repo)
    collection(Application.compile_env!(:ash_mongodb, :keyset_collection))
  end

  attributes do
    attribute(:id, :integer, primary_key?: true, allow_nil?: false, public?: true)
    attribute(:rank, :integer, allow_nil?: false, public?: true)
  end

  actions do
    read :read do
      primary?(true)
      pagination(keyset?: true, required?: false)
    end
  end
end

defmodule KeysetBench do
  alias KeysetBench.Row
  require Ash.Query

  def run(n, samples) when n >= 100 and samples > 0 do
    sort = [rank: :asc, id: :asc]
    q = Ash.Query.sort(Row, sort)
    pivot = div(n * 9, 10)
    first = q |> Ash.Query.filter(id == ^pivot) |> Ash.read!(page: [limit: 1])
    token = hd(first.results).__metadata__.keyset
    IO.puts("direction,rows,samples,keys_examined,docs_examined,p50_us,p95_us")

    for direction <- [:after, :before] do
      opts = [page: [{direction, token}, limit: 10]]

      expected =
        if direction == :after,
          do: Enum.to_list((pivot + 1)..(pivot + 10)),
          else: Enum.to_list((pivot - 10)..(pivot - 1))

      {:ok, filter} = Ash.Page.Keyset.filter(q, token, sort, direction)
      plan_query = q |> Ash.Query.filter(^filter) |> Ash.Query.limit(11)

      plan_query =
        if direction == :before,
          do: plan_query |> Ash.Query.unset(:sort) |> Ash.Query.sort(rank: :desc, id: :desc),
          else: plan_query

      {:ok, plan} = AshMongoDB.diagnostics(plan_query)

      times =
        for _ <- 1..(samples + 5) do
          {us, page} = :timer.tc(fn -> Ash.read!(q, opts) end)
          ^expected = Enum.map(page.results, & &1.id)
          us
        end
        |> Enum.drop(5)
        |> Enum.sort()

      IO.puts(
        Enum.join(
          [
            direction,
            n,
            samples,
            plan.keys_examined,
            plan.examined,
            Enum.at(times, ceil(samples * 0.5) - 1),
            Enum.at(times, ceil(samples * 0.95) - 1)
          ],
          ","
        )
      )
    end
  end
end

{:ok, _} = Mongo.start_link(name: KeysetBench.Repo, url: System.fetch_env!("MONGODB_URL"))
n = String.to_integer(System.get_env("ROWS", "10000"))

try do
  :ok = Mongo.create_indexes(KeysetBench.Repo, name, [[name: "rank_id", key: [rank: 1, _id: 1]]])

  for batch <- Enum.chunk_every(1..n, 500) do
    docs = for id <- batch, do: %{"_id" => id, "rank" => div(id, 17)}
    {:ok, _} = Mongo.insert_many(KeysetBench.Repo, name, docs)
  end

  KeysetBench.run(n, String.to_integer(System.get_env("SAMPLES", "100")))
after
  Mongo.drop_collection(KeysetBench.Repo, name)
end
