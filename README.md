# ash_mongodb

An Elixir data layer for Ash 3, backed by `mongodb_driver`. This initial release was tested with Elixir 1.18.4, OTP 27, Ash 3.42.1, mongodb_driver 1.6.4 and MongoDB 7.0.14 on a single-node replica set.

## Run the integration tests

Use a dedicated MongoDB replica set. The test user needs permission to create indexes and create and drop databases named `ash_test_*`. The suite uses a real server. To start a fresh local instance with `mongod` and `mongosh` installed, run the following in one terminal.

```sh
# On Linux, allow enough open files for repeated sandbox runs.
ulimit -Sn 64000
mkdir -p /tmp/ash-mongodb-rs0
mongod --dbpath /tmp/ash-mongodb-rs0 --replSet rs0 --port 27019 --bind_ip 127.0.0.1
```

In another terminal, initialize the new replica set once and wait for it to elect a primary.

```sh
mongosh --port 27019 --eval 'rs.initiate({_id:"rs0",members:[{_id:0,host:"127.0.0.1:27019"}]})'
mongosh --port 27019 --eval 'while (!db.hello().isWritablePrimary) sleep(250)'
mix deps.get
mix test --cover
```

For an existing test replica set, set `MONGODB_URL` instead. Its default is `mongodb://127.0.0.1:27019/ash_test?replicaSet=rs0`. Inspect the complete example resources in [test/resources.exs](test/resources.exs) and the working queries in [test/data_layer_test.exs](test/data_layer_test.exs).

## Use in an application

Add `{:ash_mongodb, path: "../ash_mongodb"}` to your dependencies, adjusting the path to the extracted directory. Add a named driver topology to the application supervisor.

```elixir
{Mongo, name: MyApp.Mongo, url: System.fetch_env!("MONGODB_URL")}
```

Register your resource in the Ash domain. A minimal resource looks like this.

```elixir
defmodule MyApp.Counter do
  use Ash.Resource, domain: MyApp.Domain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo MyApp.Mongo
    collection "counters"
  end

  attributes do
    uuid_primary_key :id
    attribute :score, :integer, default: 0, public?: true
  end

  actions do
    default_accept [:score]
    defaults [:create, :update, :destroy]

    read :read do
      primary? true
      pagination keyset?: true, offset?: true, required?: false, countable: true
    end

    update :bump do
      change atomic_update(:score, expr(score + 2))
    end
  end

  calculations do
    calculate :double, :integer, expr(score * 2)
  end
end
```

Supply all primary key values through Ash. A single key maps to MongoDB `_id`. Composite keys keep their individual attributes and use an ordered embedded `_id` document with fields `k0`, `k1`, and so on in Ash primary key order. Treat the key order and values as immutable. UUIDs are stored as strings. Other attributes use their configured source. Reserve the `__ash_` field prefix for generated pipeline fields. Configure Ash's string length setting in the application, for example `config :ash, default_string_length_count: :codepoints`.

## Queries and writes

* Relationship `exists()` compiles to `$lookup` pipelines, including nested and many-to-many relationships within a topology. Use explicit `exists(posts, likes > 5)` for to-many predicates. To-one paths also support direct references such as `author.score < likes`. Index foreign join keys.
* Aggregate `join_filter` predicates apply at the specified hop. For example, use `join_filter [:posts], expr(likes > parent(score))` to compare each post against its author. An Ash manual relationship can implement `AshMongoDB.ManualRelationship` and return an equivalent Ash expression from `mongo_filter/1`. See `HighPosts` in [test/resources.exs](test/resources.exs). Ash uses `load/3` to load the records and MongoDB uses the expression for joins.
* Count, sum, min, max, average, first, list and exists use aggregation pipelines. Expression calculations can be loaded, filtered and sorted. Offset and keyset paging use Ash's page API. Use a keyset-only action when you want cursor paging from the first page.
* Single and bulk upserts support primary keys, attribute identities, partial identities and nullable keys. Provision matching unique indexes before accepting writes.
* Bulk create uses transactional `insert_many` per Ash batch. Insert expressions supplied with `atomic_set` are evaluated by Ash against the same candidate before insertion. Use `Ash.transaction/2` for an explicit outer transaction. Keep all transactional work in the same process and topology.
* Query updates and deletes support `strategy: :atomic`. Record inputs support `:atomic_batches` with a streamable read action. Atomicity is per transaction or batch. Updates targeting a single scalar primary key use `findAndModify`. Mongo evaluates updates against stored values with a pipeline `$set`. Multi-record actions use `update_many` or `delete_many`. Returning rows and complex filters can require selecting IDs inside the transaction. Bound those batches to fit MongoDB command size and transaction lifetime limits.
* Multi-record transaction conflicts are returned to the caller. The adapter disables automatic transaction replay to avoid duplicating application side effects.

## Conditional and atomic upserts

A field reference reads the persisted value. `upsert_conflict(:amount)` reads the incoming value. These examples are separate create actions on the `Entry` resource in the tests.

```elixir
create :highest do
  upsert? true
  upsert_fields [:amount]
  upsert_condition expr(amount < upsert_conflict(:amount))
end

create :add do
  upsert? true
  upsert_fields [:amount]
  change atomic_update(:amount, expr(amount + upsert_conflict(:amount)))
end
```

A failed condition returns a stale-record error by default. Pass `return_skipped_upsert?: true` to get the existing record. Bulk creates omit skipped rows. Simple upserts use `findAndModify`. Conditional upserts, partial identities and expression updates use a transaction to distinguish inserts, updates and skipped conflicts.

## Indexes and data migrations

Run index provisioning explicitly, outside a transaction. The helper creates unique indexes for attribute identities, including nil-distinct keys and simple equality predicates. It accepts additional driver index definitions. It never drops or replaces indexes. More complex partial predicates require custom index provisioning.

```elixir
:ok = AshMongoDB.Schema.ensure_indexes(MyApp.Author)
:ok = AshMongoDB.Schema.ensure_indexes(MyApp.Post, [[name: "by_author", key: [author_id: 1]]])
```

Use a unique positive version per database for each data migration. Run versions in order from one process. The callback receives the named topology and database options. Returning `:ok` commits the writes and version together. Returning `{:error, reason}` rolls both back. Repeating a successful version returns `{:ok, :already_applied}`. The history collection is `__ash_migrations`.

```elixir
AshMongoDB.Schema.migrate(MyApp.Mongo, 2026121501, fn repo, opts ->
  with {:ok, _} <- Mongo.update_many(repo, "counters", %{"score" => nil},
                    %{"$set" => %{"score" => 0}}, opts) do
    :ok
  end
end)
```

## ExUnit sandbox

Enable `config :ash_mongodb, sandbox: true` in the test environment and supervise `{AshMongoDB.Sandbox, repo: MyApp.Mongo}` after the driver. The sandbox currently manages one topology. Check out once per test.

```elixir
use ExUnit.Case, async: true

setup do
  :ok = AshMongoDB.Sandbox.checkout()
  :ok
end
```

Each checkout gets a fresh database. Set up indexes and fixtures after checkout. Tasks inherit access through Elixir's caller chain. For independent workers, call `AshMongoDB.Sandbox.allow(self(), worker_pid)` before their first query. Finish workers before the owner exits. For raw driver commands pass `AshMongoDB.Sandbox.options(MyApp.Mongo)` as the driver options. Unowned adapter access raises in sandbox mode.

The sandbox monitors the owner and drops its database on exit. Call `checkin/0` in the owner process for synchronous cleanup. Transactions can commit normally inside a test. An abrupt VM shutdown may leave test databases behind.

## Expression and storage boundaries

In addition to arithmetic, comparisons and boolean logic, the compiler supports array membership, intersection and indexing, map paths, string search and splitting, nil-aware comparisons and date arithmetic. See [the extended integration tests](test/extended_test.exs) for examples. MongoDB dates retain millisecond precision. The tests cover UTC and naive timestamps, dates, decimals, arrays, maps, UUIDs and scalar attributes.

Unsupported functions can raise. Type wrappers rely on Ash input casting. A manual relationship needs an explicit database predicate for query use. Parent references support direct attributes on the immediate parent. Atomic updates use scalar expressions on the current document. A tagged conversion error aborts a failing atomic validation and lets the adapter recover the Ash exception from the original expression. Unrecognized errors propagate from the driver. MongoDB must preserve the tag in its error message for this translation to work.
