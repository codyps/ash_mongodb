# Run against a disposable replica set with MIX_ENV=test.
Application.put_env(:ash, :default_string_length_count, :codepoints)
Application.put_env(:ash, :validate_domain_config_inclusion?, false)
name = "ash_fanout_" <> Base.encode16(:crypto.strong_rand_bytes(10), case: :lower)
Application.put_env(:ash_mongodb, :fanout_collection, name)

defmodule Fanout.Domain do
  use Ash.Domain, validate_config_inclusion?: false

  resources do
    resource(Fanout.Node)
  end
end

defmodule Fanout.Node do
  use Ash.Resource, domain: Fanout.Domain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(Fanout.Mongo)
    collection(Application.compile_env!(:ash_mongodb, :fanout_collection))
    indexes([[name: "parent", key: [parent: 1]]])
  end

  attributes do
    attribute(:id, :integer, primary_key?: true, allow_nil?: false, public?: true)
    attribute(:parent, :integer, public?: true)
    attribute(:score, :integer, public?: true)
    attribute(:text, :string, public?: true)
  end

  relationships do
    has_many :children, __MODULE__ do
      destination_attribute(:parent)
    end

    has_many :grandchildren, __MODULE__ do
      through([:children, :children])
    end
  end

  actions do
    defaults([:read])
  end
end

defmodule Fanout do
  alias Fanout.Node
  require Ash.Query

  def run(n, samples) when n > 0 and samples > 0 do
    root = Ash.Query.filter(Node, id == 1)
    IO.puts("operation,grandchildren,samples,p50_us,p95_us")

    for {label, target, expected} <- [{"first", 1, [1]}, {"last", n, [1]}, {"absent", n + 1, []}] do
      query = Ash.Query.filter(root, exists(grandchildren, score == ^target))

      times =
        for _ <- 1..(samples + 5) do
          {time, rows} = :timer.tc(fn -> Ash.read!(query) end)
          ^expected = Enum.map(rows, & &1.id)
          time
        end
        |> Enum.drop(5)
        |> Enum.sort()

      IO.puts(
        Enum.join(
          [
            label,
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
end

{:ok, _} = Mongo.start_link(name: Fanout.Mongo, url: System.fetch_env!("MONGODB_URL"))
n = String.to_integer(System.get_env("ROWS", "1000"))
samples = String.to_integer(System.get_env("SAMPLES", "100"))

try do
  :ok = AshMongoDB.Schema.ensure_indexes(Fanout.Node)
  {:ok, _} = Mongo.insert_many(Fanout.Mongo, name, [%{"_id" => 1}, %{"_id" => 2, "parent" => 1}])
  payload = String.duplicate("x", 1024)

  for batch <- Enum.chunk_every(1..n, 500) do
    rows = for i <- batch, do: %{"_id" => i + 2, "parent" => 2, "score" => i, "text" => payload}
    {:ok, _} = Mongo.insert_many(Fanout.Mongo, name, rows)
  end

  Fanout.run(n, samples)
after
  Mongo.command!(Fanout.Mongo, drop: name)
end
