Logger.configure(level: :warning)
Application.put_env(:ash, :validate_domain_config_inclusion?, false)
Application.put_env(:ash, :default_string_length_count, :codepoints)
Application.put_env(:ash_mongodb_bench, :private_ets, is_nil(System.get_env("CLIENTS")))
Application.put_env(:ash_mongodb_bench, :track, System.get_env("TRACK_UPDATES", "1") != "0")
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

        read :cursor do
          pagination(keyset?: true, required?: true)
        end

        update :adjust do
          argument(:delta, :integer, allow_nil?: false)
          change(atomic_update(:score, expr(unquote(Macro.var(:score, nil)) + ^arg(:delta))))
        end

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
    track_updates?(Application.compile_env!(:ash_mongodb_bench, :track))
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
    private?(Application.compile_env!(:ash_mongodb_bench, :private_ets))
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

    if runs = System.get_env("PROPERTIES"), do: differential(n, String.to_integer(runs))

    if clients = System.get_env("CLIENTS") do
      clients = String.to_integer(clients)
      true = clients in 1..min(n, 100)

      for workload <- [:get, :increment, :contended], r <- @resources do
        concurrent(r, workload, clients, samples)
      end
    else
      serial(n, samples)
    end
  end

  defp differential(n, runs) do
    generator =
      StreamData.tuple(
        {StreamData.integer(0..9), StreamData.integer(0..n), StreamData.integer(1..25),
         StreamData.integer(0..10), StreamData.member_of([:asc, :desc]),
         StreamData.member_of([:intersection, :union, :negation]), StreamData.integer(-100..100)}
      )

    case StreamData.check_all(generator, [initial_seed: {43, 71, 52}, max_runs: runs], fn input ->
           results = Map.new(@resources, &{&1, compare_case(&1, n, input)})

           if length(Enum.uniq(Map.values(results))) == 1,
             do: {:ok, input},
             else: {:error, {input, results}}
         end) do
      {:ok, _} -> :ok
      {:error, failure} -> raise "adapter disagreement: #{inspect(failure, limit: :infinity)}"
    end
  end

  defp compare_case(r, n, {bucket, minimum, limit, offset, dir, shape, delta}) do
    q =
      case shape do
        :intersection -> Ash.Query.filter(r, bucket == ^bucket and score >= ^minimum)
        :union -> Ash.Query.filter(r, bucket == ^bucket or score < ^minimum)
        :negation -> Ash.Query.filter(r, not (bucket == ^bucket or score < ^minimum))
      end

    stats =
      Ash.aggregate!(q, [
        {:rows, :count},
        {:high, :max, field: :score},
        {:low, :min, field: :score}
      ])

    sorted = Ash.Query.sort(q, bucket: dir, id: dir)

    rows =
      sorted
      |> Ash.Query.offset(offset)
      |> Ash.Query.limit(limit)
      |> Ash.Query.load(:double)
      |> Ash.read!()

    first = Ash.read!(sorted, action: :cursor, page: [limit: limit])
    pages = if first.more?, do: [first, Ash.page!(first, :next)], else: [first]

    # Restore every generated change before the next case or shrink attempt.
    start = minimum + 1
    target = Ash.Query.filter(r, id >= ^start and id < ^start + ^limit)
    opts = [strategy: :atomic, return_records?: true, return_errors?: true]

    %{status: :success, records: changed} =
      Ash.bulk_update!(target, :adjust, %{delta: delta}, opts)

    writes =
      try do
        {scores(changed), scores(Ash.read!(target))}
      after
        %{status: :success} = Ash.bulk_update!(target, :adjust, %{delta: -delta}, opts)
      end

    expected = for id <- start..(start + limit - 1), id <= n, do: {id, id + delta}
    {^expected, ^expected} = writes
    restored = scores(Ash.read!(target))
    true = Enum.all?(restored, fn {id, score} -> id == score end)

    {stats, Enum.map(rows, &{&1.id, &1.double}),
     Enum.map(pages, &{&1.more?, Enum.map(&1.results, fn row -> row.id end)}), writes}
  end

  defp scores(rows), do: Enum.sort(Enum.map(rows, &{&1.id, &1.score}))

  defp concurrent(r, op, clients, n) do
    inputs = for i <- 1..clients, do: Ash.get!(r, if(op == :contended, do: 1, else: i))
    targets = Enum.uniq_by(inputs, & &1.id)
    before = Enum.sum(Enum.map(targets, & &1.score))
    owner = self()

    workers =
      for row <- inputs do
        Task.async(fn ->
          call =
            case op do
              :get -> fn -> Ash.get(r, row.id) end
              _ -> fn -> Ash.update(row, %{}, action: :bump) end
            end

          send(owner, :ready)

          receive do
            :start -> :ok
          end

          for _ <- 1..n do
            {us, result} = :timer.tc(call)

            case result do
              {:ok, %{id: id, score: score}}
              when id == row.id and (op != :get or score == row.score) ->
                us

              {:error, _} when op == :contended ->
                nil
            end
          end
        end)
      end

    for _ <- workers do
      receive do
        :ready -> :ok
      end
    end

    baseline = :erlang.memory(:total)
    monitor = Task.async(fn -> peak(baseline) end)

    {elapsed, groups} =
      :timer.tc(fn ->
        Enum.each(workers, &send(&1.pid, :start))
        Task.await_many(workers, :infinity)
      end)

    send(monitor.pid, :stop)
    growth = Task.await(monitor) - baseline
    times = groups |> List.flatten() |> Enum.reject(&is_nil/1) |> Enum.sort()
    count = length(times)
    actual = Enum.sum(for row <- targets, do: Ash.get!(r, row.id).score) - before
    delta = if op == :get, do: 0, else: count

    if actual != delta and !(r == Bench.ETS and op == :contended and actual in 0..delta),
      do: raise("stored increment mismatch #{actual} vs #{delta}")

    percentiles = for p <- [0.5, 0.95, 0.99], do: Enum.at(times, ceil(count * p) - 1)

    IO.puts(
      Enum.join(
        [
          op,
          List.last(Module.split(r)),
          clients,
          count,
          n * clients - count,
          delta - actual,
          round((count - (delta - actual)) * 1_000_000 / elapsed)
        ] ++ percentiles ++ [growth],
        ","
      )
    )
  end

  defp peak(bytes) do
    receive do
      :stop -> max(bytes, :erlang.memory(:total))
    after
      10 -> peak(max(bytes, :erlang.memory(:total)))
    end
  end

  defp serial(n, samples) do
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

    if System.get_env("DEEP_JOIN") in ["1", "db"] do
      measure(
        "deep_exists",
        samples,
        fn r, _ ->
          r
          |> Ash.Query.filter(id == 3 and exists(members, exists(members, score == 993)))
          |> Ash.read!()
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
    resources =
      if name == "deep_exists" and System.get_env("DEEP_JOIN") == "db",
        do: [Bench.MongoDB, Bench.Postgres],
        else: @resources

    times =
      for i <- 1..(n + 10),
          r <-
            Enum.drop(resources, rem(i, length(resources))) ++
              Enum.take(resources, rem(i, length(resources))),
          reduce: %{} do
        acc ->
          {us, result} = :timer.tc(fn -> run.(r, i) end)
          check.(result, i)
          if i > 10, do: Map.update(acc, r, [us], &[us | &1]), else: acc
      end

    for r <- resources do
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
    if System.get_env("CLIENTS") do
      IO.puts(
        "operation,adapter,clients,acknowledged,errors,missing_increments,effective_ops_per_second,p50_us,p95_us,p99_us,beam_growth_bytes"
      )
    else
      IO.puts("operation,adapter,samples,p50_us,p95_us,ops_per_second")
    end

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
