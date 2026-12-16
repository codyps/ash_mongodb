Logger.configure(level: :warning)
Application.put_env(:ash, :validate_domain_config_inclusion?, false)
Application.put_env(:ash, :default_string_length_count, :codepoints)
table = "ash_bench_" <> Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)
Application.put_env(:ash_mongodb_bench, :table, table)

defmodule Bench.Repo do
  use AshPostgres.Repo, warn_on_missing_ash_functions?: false, otp_app: :ash_mongodb_bench
  def min_pg_version, do: %Version{major: 16, minor: 0, patch: 0}
end

defmodule Bench.Domain do
  use Ash.Domain, validate_config_inclusion?: false

  resources do
    resource(Bench.MongoDB)
    resource(Bench.Postgres)
    resource(Bench.ETS)
  end
end

defmodule Bench.Model do
  defmacro __using__(opts) do
    quote do
      use Ash.Resource, domain: Bench.Domain, data_layer: unquote(opts[:layer])

      attributes do
        attribute(:id, :integer, primary_key?: true, allow_nil?: false, public?: true)
        attribute(:bucket, :integer, allow_nil?: false, public?: true)
        attribute(:score, :integer, allow_nil?: false, public?: true)
      end

      relationships do
        has_many :members, __MODULE__ do
          destination_attribute(:bucket)
        end
      end

      actions do
        default_accept(:*)
        defaults([:read, :create, :destroy])

        update :bump do
          change(atomic_update(:score, expr(unquote(Macro.var(:score, nil)) + 1)))
        end
      end

      calculations do
        calculate(:double, :integer, expr(unquote(Macro.var(:score, nil)) * 2))
      end
    end
  end
end

defmodule Bench.MongoDB do
  use Bench.Model, layer: AshMongoDB.DataLayer

  mongodb do
    collection(Application.compile_env!(:ash_mongodb_bench, :table))
    repo(Bench.Mongo)
  end
end

defmodule Bench.Postgres do
  use Bench.Model, layer: AshPostgres.DataLayer

  postgres do
    table(Application.compile_env!(:ash_mongodb_bench, :table))
    repo(Bench.Repo)
  end
end

defmodule Bench.ETS do
  use Bench.Model, layer: Ash.DataLayer.Ets

  ets do
    private?(true)
  end
end

defmodule Bench do
  require Ash.Query
  @resources [Bench.MongoDB, Bench.Postgres, Bench.ETS]
  def run(n, samples) when n >= 1000 and rem(n, 10) == 0 and samples > 0 do
    data = for i <- 1..n, do: %{id: i, bucket: rem(i, 10), score: i}

    for r <- @resources do
      data
      |> Enum.chunk_every(500)
      |> Enum.each(fn chunk ->
        %{status: :success} = Ash.bulk_create!(chunk, r, :create, return_errors?: true)
      end)

      ^n = Ash.count!(r)
    end

    measure("get", samples, fn r, _ -> Ash.get!(r, 500) end, fn %{score: 500}, _ -> :ok end)
    expected = Enum.take_every(3..n, 10) |> Enum.reverse() |> Enum.take(25)

    measure(
      "page",
      samples,
      fn r, _ ->
        r
        |> Ash.Query.filter(bucket == 3)
        |> Ash.Query.sort(id: :desc)
        |> Ash.Query.limit(25)
        |> Ash.Query.load(:double)
        |> Ash.read!()
      end,
      fn rows, _ ->
        true = Enum.map(rows, &{&1.id, &1.double}) == Enum.map(expected, &{&1, &1 * 2})
      end
    )

    measure(
      "count",
      samples,
      fn r, _ -> r |> Ash.Query.filter(bucket == 3) |> Ash.count!() end,
      fn count, _ -> true = count == div(n, 10) end
    )

    # The self-join can materialize a very large intermediate in Ash ETS.
    # Keep the same workload set across adapters at each size.
    if n <= 1000 or System.get_env("LARGE_JOIN") == "1" do
      measure(
        "exists",
        samples,
        fn r, _ ->
          r |> Ash.Query.filter(id in [2, 3] and exists(members, score == 993)) |> Ash.read!()
        end,
        fn [%{id: 3}], _ -> :ok end
      )
    end

    measure(
      "upsert",
      samples,
      fn r, i ->
        Ash.create!(r, %{id: 2, bucket: 2, score: 100 + i},
          upsert?: true,
          upsert_fields: [:score]
        )
      end,
      fn row, i -> true = row.id == 2 and row.score == 100 + i end
    )

    measure(
      "increment",
      samples,
      fn r, _ -> Ash.update!(struct(r, id: 1, score: 1, bucket: 1), %{}, action: :bump) end,
      fn row, i -> true = row.score == i + 1 end
    )

    measure(
      "bulk25",
      samples,
      fn r, i ->
        rows = for j <- 1..25, do: %{id: n + 25 * (i - 1) + j, bucket: 0, score: j}
        Ash.bulk_create!(rows, r, :create, return_errors?: true, return_records?: true)
      end,
      fn %{status: :success, records: records}, i ->
        true =
          Enum.sort(Enum.map(records, & &1.id)) ==
            Enum.to_list((n + 25 * (i - 1) + 1)..(n + 25 * i))
      end
    )

    measure(
      "update25",
      samples,
      fn r, _ ->
        r
        |> Ash.Query.filter(id > 10 and id <= 35)
        |> Ash.bulk_update!(:bump, %{},
          strategy: :atomic,
          return_records?: true,
          return_errors?: true
        )
      end,
      fn %{status: :success, records: rows}, i ->
        true = Enum.sort(Enum.map(rows, &{&1.id, &1.score})) == Enum.map(11..35, &{&1, &1 + i})
      end
    )

    measure(
      "destroy25",
      samples,
      fn r, i ->
        low = n + 25 * (i - 1)
        high = low + 25

        r
        |> Ash.Query.filter(id > ^low and id <= ^high)
        |> Ash.bulk_destroy!(:destroy, %{},
          strategy: :atomic,
          return_records?: true,
          return_errors?: true
        )
      end,
      fn %{status: :success, records: rows}, i ->
        true =
          Enum.sort(Enum.map(rows, & &1.id)) == Enum.to_list((n + 25 * (i - 1) + 1)..(n + 25 * i))
      end
    )

    for r <- @resources do
      true = Ash.count!(r) == n
      true = Ash.get!(r, 1).score == samples + 11
      true = Ash.get!(r, 2).score == samples + 110
    end
  end

  defp measure(name, n, run, check) do
    times =
      for i <- 1..(n + 10),
          r <- Enum.drop(@resources, rem(i, 3)) ++ Enum.take(@resources, rem(i, 3)),
          reduce: %{} do
        acc ->
          {us, result} = :timer.tc(fn -> run.(r, i) end)
          check.(result, i)
          if i > 10, do: Map.update(acc, r, [us], &[us | &1]), else: acc
      end

    for r <- @resources do
      sorted = Enum.sort(times[r])
      ^n = length(sorted)

      IO.puts(
        Enum.join(
          [
            name,
            List.last(Module.split(r)),
            n,
            Enum.at(sorted, ceil(n * 0.5) - 1),
            Enum.at(sorted, ceil(n * 0.95) - 1),
            round(n * 1_000_000 / Enum.sum(sorted))
          ],
          ","
        )
      )
    end
  end
end

{:ok, _} = Bench.Repo.start_link(url: System.fetch_env!("POSTGRES_URL"), log: false)
{:ok, _} = Mongo.start_link(name: Bench.Mongo, url: System.fetch_env!("MONGODB_URL"))

Bench.Repo.query!(
  "CREATE TABLE #{table} (id bigint PRIMARY KEY, bucket bigint NOT NULL, score bigint NOT NULL)"
)

try do
  Bench.Repo.query!("CREATE INDEX ON #{table} (bucket, id)")
  :ok = Mongo.create_indexes(Bench.Mongo, table, [[name: "bucket_id", key: [bucket: 1, _id: 1]]])

  try do
    IO.puts("operation,adapter,samples,p50_us,p95_us,ops_per_second")

    Bench.run(
      String.to_integer(System.get_env("ROWS", "1000")),
      String.to_integer(System.get_env("SAMPLES", "200"))
    )
  after
    :ok = Mongo.drop_collection(Bench.Mongo, table)
  end
after
  Bench.Repo.query!("DROP TABLE #{table}")
end
