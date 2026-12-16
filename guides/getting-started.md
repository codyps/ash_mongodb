# Getting started

Add `{:ash_mongodb, "~> 0.1.0"}` for the first published release. To try the features described here before the next release, use `{:ash_mongodb, github: "codyps/ash_mongodb", branch: "main"}` and commit your lockfile. Use a MongoDB replica set and a connection URL specifying your database. From a checkout, try the [inventory example](https://github.com/codyps/ash_mongodb/blob/main/examples/inventory.exs).

```sh
MONGODB_URL='mongodb://127.0.0.1:27019/shop?replicaSet=rs0' mix run examples/inventory.exs
```

The example uses a temporary sandbox database. It demonstrates a unique SKU, an atomic array change and an unchanged upsert.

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
