# Getting started

Add `{:ash_mongodb, "~> 0.2.0"}` to your dependencies and run `mix deps.get`. Use a MongoDB replica set and a connection URL specifying your database. From a checkout, try the [inventory example](https://github.com/codyps/ash_mongodb/blob/v0.2.0/examples/inventory.exs).

```sh
MONGODB_URL='mongodb://127.0.0.1:27019/shop?replicaSet=rs0' mix run examples/inventory.exs
```

The example uses a temporary sandbox database. It demonstrates a unique SKU, an atomic array change and an unchanged upsert.

## Run a complete example

Start with Elixir 1.18 or later and a disposable MongoDB replica set. The examples
assume MongoDB 7 or later. See [MongoDB replica sets](https://www.mongodb.com/docs/manual/replication/).
Save this as `inventory.exs` in a Mix project with `ash_mongodb` installed.
Run it with `MONGODB_URL='mongodb://127.0.0.1:27019/shop?replicaSet=rs0' mix run --no-start inventory.exs`
after adjusting the URL. The script starts dependencies and a dedicated test sandbox.

```elixir
{:ok, _} = Application.ensure_all_started(:ash_mongodb)
Application.put_env(:ash, :default_string_length_count, :codepoints)
Application.put_env(:ash_mongodb, :sandbox, true)
{:ok, _} = Mongo.start_link(name: Shop.Mongo, url: System.fetch_env!("MONGODB_URL"))
{:ok, _} = AshMongoDB.Sandbox.start_link(repo: Shop.Mongo)
:ok = AshMongoDB.Sandbox.checkout()

defmodule Shop do
  use Ash.Domain, validate_config_inclusion?: false

  resources do
    resource(Shop.Item)
  end
end

defmodule Shop.Item do
  use Ash.Resource, domain: Shop, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(Shop.Mongo)
    collection("items")
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:sku, :string, public?: true, allow_nil?: false)
    attribute(:tags, {:array, :string}, public?: true, default: [])
  end

  identities do
    identity(:sku_key, [:sku])
  end

  actions do
    default_accept(:*)
    defaults([:read, :create])

    update :tag do
      argument(:value, :string, allow_nil?: false)

      change(
        atomic_update(:tags, expr(array_add_unique(tags, ^arg(:value))), cast_atomic?: false)
      )
    end
  end
end

try do
  :ok = AshMongoDB.Schema.ensure_indexes(Shop.Item)
  item = Ash.create!(Shop.Item, %{sku: "book"})
  tagged = Ash.update!(item, %{value: "sale"}, action: :tag)
  ["sale"] = tagged.tags

  unchanged =
    Ash.create!(Shop.Item, %{sku: "book", tags: ["sale"]},
      upsert?: true,
      upsert_identity: :sku_key,
      upsert_fields: [:tags]
    )

  false = AshMongoDB.upsert_changed?(unchanged)
  IO.inspect(AshMongoDB.write_result(unchanged))
  require Ash.Query
  [%{sku: "book"}] = Shop.Item |> Ash.Query.filter(contains_all(tags, ["sale"])) |> Ash.read!()
after
  AshMongoDB.Sandbox.checkin()
end
```

The script prints a write result with `outcome: :unchanged`. The second create
matches the unique SKU and writes the same tags. The final read checks the
stored value. The checkout is released even if an assertion fails.

If Mix warns that the `Inspect` protocol has already been consolidated, the
script defined `Shop.Item` after Mix compiled the project. The assertions still
run. Defining the resource in `lib/` as described below lets Mix compile its
custom inspection code along with the application.

## Use it in an application

Move the domain and resource into `lib/`. Register the domain with
`config :my_app, ash_domains: [Shop]` and remove `validate_config_inclusion?: false`.
Start the driver once in your application's supervisor children.

```elixir
{Mongo, name: Shop.Mongo, url: System.fetch_env!("MONGODB_URL")}
```

Keep sandbox configuration in tests. Provision indexes in a deployment step before upserts.
See `AshMongoDB.DataLayer` for all `mongodb do` options.

| Goal | Guide |
| --- | --- |
| Filter by relationships, page results or inspect an upsert | [Queries and writes](queries.md) |
| Change arrays and nested fields atomically | [Expressions](expressions.md) |
| Find nearby documents, search vectors or group data | [Search and reports](reports.md) |
| Configure tenants, transactions and ExUnit isolation | [Transactions and tests](transactions.md) |
| Watch changes, build projections or store files | [Streams and storage](streams.md) |
| Deploy indexes, migrations and sharding | [Deployment](deployment.md) |

## Installation and discovery

With Igniter installed, run `mix igniter.install ash_mongodb --repo MyApp.Mongo` for a release containing the installer. From a source dependency with Igniter available, use `mix ash_mongodb.install --repo MyApp.Mongo`. Review the supervisor diff. The connection reads `MONGODB_URL` at runtime.

For existing collections, use a trusted database and inspect the generated file before adding it to your domain.

```sh
mix ash_mongodb.gen.resource MyApp.Item --repo MyApp.Mongo --domain MyApp.Shop --collection items --sample 100
```

The generator samples top-level fields, keeps attributes private and generates only a read action. Mixed values, empty arrays and unusual field names require manual modeling. Review identities, field types, relationships, validation rules and policies yourself.

## Inspection and tracing

`AshMongoDB.diagnostics(query)` summarizes execution statistics including scan status, winning indexes, documents and keys examined. Like `explain/2`, this runs a trusted query outside Ash action authorization. Cursor statistics for a multi-stage pipeline can differ from the final result count.

Add `{:opentelemetry_api, "~> 1.3"}` and your chosen SDK and exporter to the consuming project. Enable spans with `config :ash_mongodb, opentelemetry: true`. Spans use the action kind and collection and omit query values. Regular Telemetry events remain available without the optional library.
