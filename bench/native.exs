# Run from the library root with MIX_ENV=test mix run bench/native.exs.
Logger.configure(level: :warning)
Application.put_env(:ash, :validate_domain_config_inclusion?, false)
Application.put_env(:ash, :default_string_length_count, :codepoints)
collection = "ash_native_" <> Base.encode16(:crypto.strong_rand_bytes(10), case: :lower)
Application.put_env(:ash_mongodb, :native_bench_collection, collection)

defmodule NativeBench.Domain do
  use Ash.Domain, validate_config_inclusion?: false

  resources do
    resource(NativeBench.Row)
  end
end

defmodule NativeBench.Row do
  use Ash.Resource, domain: NativeBench.Domain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(NativeBench.Repo)
    collection(Application.compile_env!(:ash_mongodb, :native_bench_collection))
    indexes([[name: "by_parent", key: [parent: 1]]])
  end

  attributes do
    attribute(:id, :integer, primary_key?: true, allow_nil?: false, public?: true)
    attribute(:parent, :integer, public?: true)
    attribute(:score, :integer, public?: true)
    attribute(:bucket, :integer, public?: true)
    attribute(:items, {:array, :map}, public?: true)
    attribute(:recorded, :utc_datetime, public?: true)
  end

  relationships do
    has_many :children, __MODULE__ do
      destination_attribute(:parent)
    end
  end

  actions do
    defaults([:read])

    update :bump do
      change(atomic_update(:score, expr(score + 1)))
    end
  end
end

defmodule NativeBench do
  alias NativeBench.Row
  alias AshMongoDB.{Native, Analytics, TimeSeries}
  require Ash.Query
  import Ash.Expr

  def run(rows, n, width) when rows >= 31 and rows <= 10000 and n > 0 and width >= 2 do
    IO.puts("operation,rows,array_width,samples,p50_us,p95_us")
    config = {rows, n, width}

    q =
      Row
      |> Ash.Query.filter(id == 1)
      |> Ash.Query.select([:id])
      |> Ash.Query.calculate(:total, :integer, expr(array_sum(items, item_field("value"))))

    match =
      Ash.Query.filter(
        Row,
        elem_match(items, item_field("value") == ^width and item_field("last") == true)
      )

    graph = Native.descendants(Row, :children, from: 1, max_depth: 4) |> Ash.Query.select([:id])
    grouped = Row |> Analytics.group_by(:bucket) |> Analytics.measure(:total, :sum, :score)
    series = Row |> TimeSeries.bucket(:recorded, :minute, step: 5) |> TimeSeries.average(:score)
    total = div(rows * (rows + 1), 2)

    checks = [
      {:array_sum, fn -> Ash.read_one!(q).calculations.total end, div(width * (width + 1), 2)},
      {:element_count, fn -> Ash.count!(match) end, rows},
      {:graph_depth_4, fn -> length(Ash.read!(graph)) end, 30},
      {:grouped_authorized, fn -> sum(Analytics.run!(grouped)) end, total},
      {:grouped_direct, fn -> sum(Analytics.run_trusted!(grouped)) end, total},
      {:five_minute_buckets, fn -> length(TimeSeries.run_trusted!(series)) end, ceil(rows / 5)}
    ]

    checks =
      cond do
        System.get_env("BULK_GRAPH") == "1" ->
          if rows < 35, do: raise(ArgumentError, "BULK_GRAPH requires at least 35 rows")
          measure_bulk(config)
          expected = for id <- 2..31, do: {id, floor(:math.log2(id))}

          measure(config, :graph_depth_4, fn -> Ash.read!(graph) end, fn nodes, _ ->
            ^expected = Enum.sort(Enum.map(nodes, &{&1.id, &1.calculations.depth}))
          end)

          []

        System.get_env("STATS") == "1" ->
          sorted = Ash.Query.sort(Row, score: :desc)
          distinct = Ash.Query.distinct(sorted, :bucket)
          metrics = for kind <- [:sum, :min, :max, :avg], do: {kind, kind, field: :score}
          expected = %{sum: total, min: 1, max: rows, avg: (rows + 1) / 2}

          [
            {:sorted_count, fn -> Ash.count!(sorted) end, rows},
            {:distinct_count, fn -> Ash.count!(distinct) end, 10},
            {:summary, fn -> Ash.aggregate!(Row, metrics) end, expected}
          ]

        System.get_env("AGGREGATES") == "1" ->
          bucket = Ash.Query.filter(Row, bucket == 3)
          first = {:lowest, :first, field: :score, query: [sort: [id: :asc]]}

          [
            {:count, fn -> Ash.count!(bucket) end, div(rows + 7, 10)},
            {:exists, fn -> Ash.exists?(bucket) end, true},
            {:first, fn -> Ash.aggregate!(bucket, first).lowest end, 3}
          ]

        true ->
          checks
      end

    for {name, fun, expected} <- checks do
      measure(config, name, fun, fn result, _ -> ^expected = result end)
    end
  end

  defp measure({rows, n, width}, name, fun, check) do
    times =
      for i <- 1..(n + 5), reduce: [] do
        acc ->
          {us, result} = :timer.tc(fun)
          check.(result, i)
          if i > 5, do: [us | acc], else: acc
      end
      |> Enum.sort()

    IO.puts(
      Enum.join(
        [
          name,
          rows,
          width,
          n,
          Enum.at(times, ceil(n * 0.5) - 1),
          Enum.at(times, ceil(n * 0.95) - 1)
        ],
        ","
      )
    )
  end

  defp measure_bulk(config) do
    query = Ash.Query.filter(Row, id > 10 and id <= 35)
    opts = [strategy: :atomic, return_records?: true, return_errors?: true]

    measure(config, :update25, fn -> Ash.bulk_update!(query, :bump, %{}, opts) end, fn %{
                                                                                         status:
                                                                                           :success,
                                                                                         records:
                                                                                           records
                                                                                       },
                                                                                       i ->
      expected = Enum.map(11..35, &{&1, &1 + i, :updated})
      ^expected = Enum.sort(Enum.map(records, &{&1.id, &1.score, AshMongoDB.outcome(&1)}))
    end)
  end

  defp sum(rows), do: Enum.sum(Enum.map(rows, & &1.total))
end

url = System.get_env("MONGODB_URL", "mongodb://127.0.0.1:27019/ash_bench?replicaSet=rs0")
{:ok, _} = Mongo.start_link(name: NativeBench.Repo, url: url)
rows = String.to_integer(System.get_env("ROWS", "1000"))
width = String.to_integer(System.get_env("WIDTH", "32"))
items = for i <- 1..width, do: %{"value" => i, "last" => i == width}
:ok = AshMongoDB.Schema.ensure_indexes(NativeBench.Row)

try do
  if System.get_env("AGGREGATES") == "1" do
    :ok =
      Mongo.create_indexes(NativeBench.Repo, collection, [
        [name: "bucket_id", key: [bucket: 1, _id: 1]]
      ])
  end

  for batch <- Enum.chunk_every(1..rows, 100) do
    docs =
      for i <- batch,
          do: %{
            "_id" => i,
            "parent" => div(i, 2),
            "score" => i,
            "bucket" => rem(i, 10),
            "recorded" => DateTime.add(~U[2026-01-01 00:00:00Z], i - 1, :minute),
            "items" => items
          }

    {:ok, _} = Mongo.insert_many(NativeBench.Repo, collection, docs)
  end

  NativeBench.run(rows, String.to_integer(System.get_env("SAMPLES", "100")), width)
after
  :ok = Mongo.drop_collection(NativeBench.Repo, collection)
end
