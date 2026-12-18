# ash_mongodb

An Elixir data layer for Ash 3, backed by `mongodb_driver`. Version 0.4.0 was tested with Elixir 1.18.4, OTP 27, Ash 3.42.1, mongodb_driver 1.6.4 and MongoDB 7.0.14 on a single-node replica set.

## Documentation

See the [0.4.0 changelog](CHANGELOG.md) for upgrade instructions and release highlights.

Start with the [runnable inventory tutorial](guides/getting-started.md).
The guides also cover [queries and writes](guides/queries.md),
[expressions](guides/expressions.md), [search and reports](guides/reports.md),
[transactions and tests](guides/transactions.md), [streams and storage](guides/streams.md)
and [deployment](guides/deployment.md).

## Unreleased features on main

- [Previous records and field policies on write results](guides/queries.md#read-the-previous-record)
- [Document migrations, backfills, check constraints, reference audits and tenant provisioning](guides/deployment.md)
- [Polymorphic collections and relationship routing](guides/queries.md#route-a-polymorphic-resource)

These features are available from the repository. The installation instructions below use the latest published release.

## AshPostgres feature comparison

The comparison uses Ash 3.42.1 and AshPostgres 2.16.0 from the benchmark lockfile. These tests exercise the corresponding MongoDB behavior.

| Feature | MongoDB implementation and tests |
|---|---|
| Relationship joins, calculations, aggregates, multitenancy and paging | [Aggregation pipelines and lateral joins](test/parity_test.exs) |
| Query combinations and branch calculations | [Set operations, transaction snapshots and tenant isolation](test/combination_test.exs) |
| Atomic writes using related data | [Joined changes and upserts](test/joined_write_test.exs) |
| Write outcomes and validation | [Per-record results](test/write_result_test.exs), [errors and telemetry](test/operation_test.exs) |
| Composite types, ranges, patterns, trigrams and vectors | [BSON encoding and expression tests](test/types_test.exs) |
| Temporal resources | [Historical reads, period splits, uniqueness and rollback](test/temporal_test.exs) |
| Locking and sandboxing | [Transactional write conflicts](test/lock_test.exs), [isolated databases](test/sandbox_test.exs) |
| Schema changes | [Index snapshots and rollback](test/migrations_test.exs) |

PostgreSQL-specific behavior still differs. MongoDB does not offer SQL shared row locks, `SKIP LOCKED`, SQL bindings, extension indexes or foreign-key constraints. Use Ash's `in` operator for membership and MongoDB expressions for fragments. Index migrations manage indexes and validators. Generate document migrations separately for collection shape changes. The sandbox isolates databases and does not share one transaction across test processes.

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

For an existing test replica set, set `MONGODB_URL` instead. Its default is `mongodb://127.0.0.1:27019/ash_test?replicaSet=rs0`. Inspect the complete example resources in [test/resources.ex](test/resources.ex) and the working queries in [test/data_layer_test.exs](test/data_layer_test.exs).

## Use in an application

See the [installation and discovery guide](guides/getting-started.md) and [runnable example](examples/inventory.exs). Add `{:ash_mongodb, "~> 0.4.0"}` to your dependencies. Add a named driver topology to the application supervisor.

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

See [integration examples](test/parity_test.exs) for the following features.

* `Ash.Query.select` projects fields while preserving primary keys. Use `distinct_sort` to pick a representative for each `distinct` group before the final sort. Relationship loads can apply offsets and limits per parent, including through and many-to-many paths. Declare a unique identity on the pair of join keys for many-to-many pagination.
* Use `exists(Post, likes == parent(score))` for an unrelated resource, or `Ash.Query.aggregate(:matches, :count, Post, query: [filter: expr(likes == parent(score))])` to count matches. Implement `AshMongoDB.CustomAggregate.accumulator/2` to supply a trusted MongoDB `$group` accumulator.

* Relationship `exists()` compiles to `$lookup` pipelines, including nested and many-to-many relationships within a topology. Direct to-many comparisons support either operand, nested paths and independent paths such as `posts.likes < following.score`. Independent paths match when any pair satisfies the comparison. Use `exists(posts, likes > 5 and published)` when several predicates must match the same post. To-one paths also support direct references such as `author.score < likes`. Index foreign join keys. For multi-hop existence checks with no parent references in the terminal predicate, each hop stops at the first qualifying descendant and passes back a small marker. Correlated predicates keep their original parent scope.
* Aggregate `join_filter` predicates apply at the specified hop. For example, use `join_filter [:posts], expr(likes > parent(score))` to compare each post against its author. An Ash manual relationship can implement `AshMongoDB.ManualRelationship` and return an equivalent Ash expression from `mongo_filter/1`. See `HighPosts` in [test/resources.ex](test/resources.ex). Ash uses `load/3` to load the records and MongoDB uses the expression for joins.
* Count, sum, min, max, average, first, list and exists use aggregation pipelines. Expression calculations can be loaded, filtered and sorted. Offset and keyset paging use Ash's page API. Use a keyset-only action when you want cursor paging from the first page.
* Single and bulk upserts support primary keys, attribute identities, partial identities and nullable keys. Provision matching unique indexes before accepting writes.
* Bulk create uses transactional `insert_many` per Ash batch. Insert expressions supplied with `atomic_set` are evaluated by Ash against the same candidate before insertion. Use `Ash.transaction/2` for an explicit outer transaction. Keep all transactional work in the same process and topology.
* Query updates and deletes support `strategy: :atomic`. Record inputs support `:atomic_batches` with a streamable read action. Atomicity is per transaction or batch. Updates targeting a single scalar primary key use `findAndModify`. Mongo evaluates updates against stored values with a pipeline `$set`. Multi-record actions use `update_many` or `delete_many`. Returning rows and complex filters can require selecting IDs inside the transaction. The adapter retains those IDs in memory and chunks mutations into groups of 1,000. Bound the overall batch to fit BSON and transaction lifetime limits.
* Use `Ash.update_many!([{a, %{score: 7}}, {b.id, %{score: 9}}], Author, :update, strategy: :atomic, return_records?: true)` for different changes per record. The driver sends grouped updates inside a transaction.
* Transaction conflicts propagate by default. Set `write_retry_seconds` to a positive value to allow driver retries for adapter-owned writes. The adapter disables replay of application transaction callbacks.

### Locking documents for update

```elixir
require Ash.Query
Ash.transaction(MyApp.Counter, fn ->
  counter = MyApp.Counter |> Ash.Query.filter(id == ^id) |> Ash.Query.lock(:for_update) |> Ash.read_one!()
  Ash.update!(counter, %{}, action: :bump)
end)
```

Use `:for_update` or `"FOR UPDATE"` on record reads inside a process-local Ash transaction. The adapter requests write access for each selected document by setting and removing a temporary `__ash_lock_` field in the same transaction. This costs two writes per document, can produce change stream events and requires collection validators to allow the field. Competing transactions can fail with a write conflict. Retry the entire transaction only when its side effects are safe to repeat.

Ordinary reads can still see the last committed data. Locks cover returned documents, including limits, and do not prevent new matching inserts. The extra row fetched to detect the next page stays unlocked. Use locks only on record reads. Standalone aggregates reject locks present during action preparation. Ash can discard a lock added after `for_read` on standalone aggregates. Aggregate-only calls, `SKIP LOCKED` and other SQL lock modes are unsupported for locking.

### Combined reads and query plans

Use `Ash.Query.combination_of/2` with a base and `union`, `union_all`, `intersect` or `except` branches. Branches select primary keys and may have independent filters, sorting and limits. Use `calculations: %{rank: calc(score + 10, type: :integer)}` on a branch and `Ash.Query.filter(query, ^combinations(:rank) > 15)` on the result. Branches may replace non-key attributes. Set operations compare document identities and calculated values. Outside transactions the adapter uses `$unionWith`. Inside transactions it uses `$facet` to collect branch IDs and calculated values and reads matching documents from the same snapshot. Bound branch sizes to fit MongoDB facet memory limits. Attribute tenant filters apply before branch paging. Combined queries support `:for_update` and atomic bulk mutations. Repeated IDs are mutated once.

Use `Ash.count!(query)`, `Ash.sum!(query, :score)` or `Ash.aggregate!(query, [{:rows, :count}, {:total, :sum, field: :score}])` on combined queries. The adapter installs a read preparation that preserves branches through Ash 3.42's aggregate dispatch. Build the combination before `Ash.Query.for_read/4` or in a read preparation. If you change branches after the action has already been prepared, use `AshMongoDB.count!`, `AshMongoDB.aggregate!` or pipe through `AshMongoDB.for_aggregate()` immediately before the aggregate call to refresh the branches. For paginated totals use a countable read with `page: [limit: 25, count: true]`.

For trusted diagnostics, pass an Ash query to `AshMongoDB.pipeline(query)` or `AshMongoDB.explain(query, :execution_stats)`. The default explain mode is `:query_planner`. These helpers compile the supplied query directly and skip action preparation, policy checks and automatic attribute tenant filtering. Execution statistics run the underlying read. Avoid exposing plans or pipeline literals to end users.

### Errors and instrumentation

MongoDB duplicate key errors (11000) map to Ash validation errors. A primary key or named identity supplies the field names. Identities can customize `field_names` and `message`. Other indexes produce a general invalid change. The error message omits conflicting values.

Subscribe to `[:ash_mongodb, :operation, :stop]` with `:telemetry.attach/4`. The duration is in native time units. Metadata includes `:resource`, `:operation` and `:status` (`:ok` or `:error`). The span also emits `:start` and `:exception` events. Bulk operations can contain nested spans. Avoid summing their durations.

Write spans add counts for observed outcomes such as `:inserted` and `:unchanged` to stop measurements. Missing counts can indicate that records were not requested. MongoDB error 112 contributes to `:write_conflicts`. Subscribe to `[:ash_mongodb, :write, :retry]` for retries of a transaction callback or an atomic update guard. Metadata gives the resource and kind (`:transaction` or `:guard`). Measurements give the new attempt number (starting at 2) and the previous attempt's write conflict count. These events omit field names and values.

## Inspecting a write

Add `track_updates?(false)` in a resource’s `mongodb` block to skip per-record update metadata and the guarded read on single computed updates. The default is true. Creates, upserts and deletes retain their outcomes. Simple bulk upserts reconstruct literal assignments from one pre-image read.

Subscribe to `[:ash_mongodb, :write, :counts]` for native insert, distinct-key upsert, update and delete batch counts when the data layer receives a non-returning write. Ash may request records internally even if the caller discards them. Measurements are per command or ordered fallback batch before commit. Joined and temporal writes report available outcomes. Retries may emit multiple events. An untracked update may omit counts. Use returned records for a complete per-input summary.

```elixir
result = AshMongoDB.write_result(record)
AshMongoDB.outcome(record)          # :inserted, :updated, :unchanged, :skipped or :deleted
AshMongoDB.changed?(record)         # true for inserts, changes and deletes
AshMongoDB.changed?(record, :score) # nil if hidden or unknown

# With return_records?: true
AshMongoDB.bulk_summary(bulk_result)
# %{inserted: 1, updated: 2, unchanged: 3, skipped: 0, deleted: 0, failed: 0}
```

`%AshMongoDB.WriteResult{}` includes the operation, outcome, change flag, changed fields, per-document matched, modified and deleted counts, and acknowledgement. An insert has zero matches and modifications. Its `inserted_id` is the visible Ash primary key, a map for composite keys. A skipped upsert has one match, zero modifications and `skip_reason: :condition_not_met`. Use `input_index` when Ash supplies a bulk input position. The summary counts only returned records, plus Ash's error count. Outcome totals are `nil` when records are unavailable.

### Read the previous record

By default, a tracked update returns the stored attributes from immediately before the write. This works even if the input record was stale.

```elixir
updated = Ash.update!(counter, %{score: 10}, actor: actor, authorize?: true)
before = AshMongoDB.previous_record(updated)
{before.score, updated.score}                         # {4, 10}
AshMongoDB.write_result(updated).previous_values      # %{score: 4}
```

The snapshot is an Ash record without loaded relationships or earlier write history. It follows the returned record's field policies, including policies that depend on the new attribute values. Denied attributes become `%Ash.ForbiddenField{}` and unselected attributes become `%Ash.NotLoaded{}`. If the adapter cannot resolve a protected field's visibility, it withholds the previous value. Hidden attributes are omitted from `changed_fields` and `previous_values`. Their changes still count toward the overall outcome.

Private and sensitive attributes remain available to authorized application code. With `authorize?: false`, field policies are bypassed. Ash redacts sensitive attributes when inspecting a record. **Avoid logging the extracted `previous_values` map** because it contains the actual values of visible changed attributes.

To limit capture, set `previous_values([:score])` in the resource's `mongodb` block. The snapshot retains the primary key and the listed visible attributes. Set `previous_values([])` to disable capture. Setting `track_updates?(false)` disables update results altogether.

Matched upserts can return a snapshot even when unchanged or skipped. Inserts and fresh reads have no previous record. Returned atomic bulk deletes include the previous attributes. For a single destroy, request `return_destroyed?: true`. When Ash reuses the input record, the previous record and field details are unavailable.

These results describe the last data-layer write on the returned record. Fresh reads have no write result. If Ash skips an action's data-layer call entirely, the input may retain its prior result. Acknowledgement does not guarantee a later outer transaction commit.

Literal updates reconstruct the result from MongoDB's pre-image. Single-field integer additions and subtractions by a literal also use one command when the stored value and result fit signed 64-bit integers. The adapter computes the result from the returned pre-image. Other computed single-record updates read their target fields first. Outside transactions the write checks those fields and retries a missed guard up to 128 times with a randomized backoff after the first retry. Returning multi-record updates keeps before and after documents in the transaction, so bound batch sizes for large documents.

## Did the upsert change anything?

Read `AshMongoDB.upsert_changed?/1` on the record returned by the write. The data layer sets `Ash.Resource.get_metadata(record, :upsert_changed?)` on that result. It keeps Ash's existing `:upsert_action` and `:upsert_skipped` metadata.

```elixir
record =
  MyApp.Counter
  |> Ash.Changeset.for_create(:create, %{score: 10})
  |> Ash.Changeset.force_change_attribute(:id, id)
  |> Ash.create!(upsert?: true, upsert_fields: [:score])

AshMongoDB.upsert_changed?(record)
```

| Outcome | `upsert_changed?` | Other metadata |
|---|---|---|
| Inserted | `true` | `upsert_action: :create` |
| Matched and changed a stored value | `true` | `upsert_action: :update` |
| Matched with identical stored values | `false` | `upsert_action: :update` |
| Condition skipped the write and returned the existing record | `false` | `upsert_skipped: true` |
| Fresh read or ordinary create | `nil` | No upsert outcome |

Only fields actually written count. An updated timestamp counts as a change. An atomic increment by zero does not change an existing integer. The flag describes this document write, excluding related writes and any later rollback of an enclosing transaction. It is never stored in MongoDB.

For bulk upserts, request `return_records?: true` and check each record. Use `sorted?: true` to keep input order and `return_skipped_upsert?: true` to include skipped records. For repeated keys the flag describes each input in sequence, even if Ash reloads the final values for that key. Grouped upserts returning records read the previous values once per batch inside the write transaction. MongoDB's batch modified count alone cannot identify which inputs changed.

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

A failed condition returns a stale-record error by default. Pass `return_skipped_upsert?: true` to get the existing record. Bulk creates omit skipped rows by default. Request both `return_skipped_upsert?: true` and `return_records?: true` to include them. Simple bulk upserts with distinct scalar keys can share a driver command. Repeated keys and complex conditions use sequential handling. Simple upserts use `findAndModify`. Conditional upserts, partial identities and expression updates use a transaction to distinguish inserts, updates and skipped conflicts.

## Temporal resources

Add a temporal block to a resource, then use Ash's `as_of` option for historical reads and writes.

```elixir
temporal do
  strategy :context
  attribute :valid_at
end
```

```elixir
original = Ash.create!(Price, %{sku: "A", price: 10}, as_of: start)
Ash.update!(original, %{price: 12}, as_of: change)
Ash.get!(Price, original.id, as_of: start)
Ash.update!(original, %{price: 11}, as_of: %Ash.Range{lower: start, upper: change})
```

The adapter keeps one physical document per version. The Ash primary key is a normal field and MongoDB generates a separate `_id`. Use a new collection or explicitly migrate existing data before enabling this on a resource. Validity periods include the start and exclude the end. An instant update preserves later versions. A bounded correction or deletion splits the affected periods. An upsert must match at most one version. See [the historical read and write tests](test/temporal_test.exs).

Use generated indexes for version lookup. MongoDB unique indexes cannot enforce non-overlapping periods by themselves. The adapter checks overlaps transactionally and serializes competing claims with a counter per distinct key in `__ash_temporal_guards`. Writes outside the adapter bypass those checks. Temporal batches process each version inside the transaction and cost more than in-place updates.

## Tenants, repositories and timeouts

```elixir
config :ash_mongodb,
  repos: %{ArchiveRepo => SecondaryRepo},
  tenant_prefix: "myapp_dev",
  timeout: 5000,
  write_retry_seconds: 0
```

The optional `repos` map resolves a resource's configured name to a supervised topology. Keep joined resources on the same topology and tenancy strategy. A transaction cannot switch topologies.

With Ash `:context` multitenancy, a tenant is required. Each database name combines the prefix (default `ash`), an underscore and the unpadded URL-safe Base64 SHA-256 hash of the normalized tenant's Erlang external term. Choose a stable, distinct prefix per application and environment using 1–18 ASCII letters, digits or underscores. Use `AshMongoDB.Connection.database(resource, normalized_tenant)` to inspect the name. Provision indexes for each tenant with `AshMongoDB.Schema.ensure_indexes(TenantItem, [], tenant: "alpha")`. With `:attribute` tenancy, rows share a collection and tenant-scoped identity indexes include the tenant attribute.

The adapter supports Ash's async engine. Set a driver timeout in milliseconds globally, on an action, or with `Ash.Query.set_context(%{data_layer: %{timeout: 5000}})` in a query pipeline. Finite transaction deadlines are checked at driver operations and before commit. They cannot interrupt arbitrary application code.

## Indexes and data migrations

### Generated index migrations

Set `validate_documents?(true)` in the resource’s `mongodb` section to include MongoDB JSON Schema validation in generated snapshots. `AshMongoDB.Validator.definition(Resource)` shows the rules. Migrations enforce required fields, BSON types for recognized attributes and integer bounds on subsequent writes. Existing rows are not backfilled. Removing a validator requires `--allow-drop`. Applying and rolling back refuse unmanaged validators and restore the previous rules on a failed step. Index provisioning alone does not install validators.

Declare additional indexes inside `mongodb do` using stored field names, for example `indexes([[name: "by_author", key: [author_id: 1, likes: -1]]])`. Identity indexes are included automatically. With `:ash_domains` configured, run

```sh
mix ash_mongodb.generate_migrations add_author_index --dry-run
mix ash_mongodb.generate_migrations add_author_index
mix ash_mongodb.generate_migrations --check
mix ash_mongodb.status
mix ash_mongodb.migrate
mix ash_mongodb.rollback --resource MyApp.Post
```

Commit the generated Elixir snapshots under `priv/ash_mongodb`. Treat them as trusted application code. The check fails on missing additions and the runner rejects changes to applied snapshots. You can limit discovery with `--resource MyApp.Post` or `--domains MyApp.Domain` and override the directory with `--path`. Ash's `ash.codegen`, `ash.setup` and `ash.migrate` also call the adapter. Run status and migration commands with `--tenant alpha` for a single context tenant or `--all-tenants` for registered tenants. The CLI treats tenant identifiers as strings.

Additions are automatic. To replace or remove indexes, run `mix ash_mongodb.generate_migrations change_indexes --allow-drop --dry-run`, review the snapshot against its predecessor, then generate without `--dry-run`. Apply with `mix ash_mongodb.migrate --allow-drop`. Only indexes previously created by this resource's migrations can be dropped. The runner verifies their live definitions before dropping them. Rollback recreates the previous definitions. Schedule a maintenance window for replacements, especially unique indexes. If MongoDB rejects a replacement, the runner attempts to restore the old indexes. Concurrent writes can prevent restoration or make a later rollback fail. Document transformations use explicit data migrations.

Rollback reverses the latest applied snapshot for one resource and preserves indexes that predate that migration. Schema runs take a collection lock. Avoid concurrent changes outside this adapter. MongoDB index changes and history writes are separate operations. If interrupted, inspect live indexes before retrying. An index created before a failed history write may be treated as pre-existing on retry. Status compares applied snapshots with live validators and managed index signatures. Missing indexes are reported even when they predate migration history.

### Direct provisioning and data migrations

Run index provisioning explicitly, outside a transaction. The helper creates unique indexes for attribute identities, including nil-distinct keys and simple equality predicates. It accepts additional driver index definitions. It never drops or replaces indexes. More complex partial predicates require custom index provisioning.

```elixir
:ok = AshMongoDB.Schema.ensure_indexes(MyApp.Author)
:ok = AshMongoDB.Schema.ensure_indexes(MyApp.Post, [[name: "by_author", key: [author_id: 1]]])
```

Use a unique positive version per database for each data migration. Run versions in order from one process. The callback receives the named topology and database options. Returning `:ok` commits the writes and version together. Returning `{:error, reason}` rolls both back. Repeating a successful version returns `{:ok, :already_applied}`. The history collection is `__ash_migrations`. Use `AshMongoDB.Schema.migrate_resource(MyApp.Item, version, fun, tenant: "alpha")` to resolve repository aliases and context tenants.

```elixir
AshMongoDB.Schema.migrate(MyApp.Mongo, 2026121501, fn repo, opts ->
  with {:ok, _} <- Mongo.update_many(repo, "counters", %{"score" => nil},
                    %{"$set" => %{"score" => 0}}, opts) do
    :ok
  end
end)
```

## ExUnit sandbox

Enable `config :ash_mongodb, sandbox: true` in the test environment and supervise `{AshMongoDB.Sandbox, repo: MyApp.Mongo}` after the driver. For multiple topologies, supervise `{AshMongoDB.Sandbox, repos: [MyApp.Mongo, SecondaryRepo]}`. Check out once per test.

```elixir
use ExUnit.Case, async: true

setup do
  :ok = AshMongoDB.Sandbox.checkout()
  :ok
end
```

Each checkout gets a fresh database per topology and context tenant. Set up indexes and fixtures after checkout. Tasks inherit access through Elixir's caller chain. For independent workers, call `AshMongoDB.Sandbox.allow(self(), worker_pid)` before their first query. Finish workers before the owner exits. For raw driver commands pass `AshMongoDB.Sandbox.options(MyApp.Mongo)` as the driver options. For tenant-aware raw commands use `AshMongoDB.Connection.options(resource, %{tenant: tenant})`. Unowned adapter access raises in sandbox mode.

In synchronous tests with a single checkout, `AshMongoDB.Sandbox.share()` gives all processes access. For a process-local rollback scope, `AshMongoDB.Sandbox.rollback(Author, fn -> ... end)` returns the callback result and aborts the transaction. Run it outside any existing transaction.

The sandbox monitors the owner and drops its databases on exit. Add the following to `test/test_helper.exs` after starting the sandbox so short test runs wait for the final database drops.

```elixir
ExUnit.after_suite(fn _ -> :ok = AshMongoDB.Sandbox.drain() end)
```

`drain/0` leaves active checkouts alone. Call `checkin/0` in the owner process for synchronous cleanup. Transactions can commit normally inside a test. An abrupt VM shutdown may leave test databases behind.

## Expression and storage boundaries

Use `like(name, "A_%")` or `ilike(name, ^pattern)` with literal or pinned SQL wildcard patterns. A backslash quotes the next character. `trigram_similarity/2` compares sets of padded word trigrams using MongoDB lowercasing. `vector_l2_distance/2` and `vector_cosine_distance/2` operate on Ash vectors stored as numeric arrays. Both compute exact distances per document. Unequal dimensions and cosine distance from a zero vector return nil. These expressions do not create or require a vector search index.

Composite Ash types store tuples as BSON documents using their declared component names and storage aliases. Use `point[:x]` in filters and `composite_type(%{x: amount, y: amount + 1}, Coordinates)` in calculations. Ash ranges support `range_contains`, `range_overlaps`, `range_adjacent`, `range_lower` and `range_upper`. UTC range boundaries use integer microseconds. Extracting an endpoint as a BSON date has millisecond precision.

In addition to arithmetic, comparisons and boolean logic, the compiler supports array membership, intersection and indexing, map paths, string search and splitting, nil-aware comparisons and date arithmetic. See [the extended integration tests](test/extended_test.exs) for examples. MongoDB dates retain millisecond precision. The tests cover UTC and naive timestamps, dates, decimals, arrays, maps, UUIDs and scalar attributes.

Standalone calculations can use a collectionless aggregation. Supported `type` expressions such as `type(amount, :string)` use database conversions. Literal equality, membership, substring, prefix and suffix checks on a left-hand `:ci_string` field use escaped, case-insensitive MongoDB regular expressions. Sorting and field-to-field comparisons still use MongoDB lowercasing with ASCII semantics. For case-insensitive unique indexes, set `identity_collations(unique_handle: %{"locale" => "en", "strength" => 2})` in the MongoDB block and migrate the index. Strength 2 distinguishes accents, while strength 1 also folds accents for English. This option applies to unique indexes and upsert conflict lookup only. Use unconditional scalar keys including at least one string (all string components share the collation) on a non-temporal resource without attribute tenancy. Bulk upserts use input order for collated keys. Trusted expression fragments can use a single operator and placeholders, for example `fragment("$abs(?)", score)`. Keep operator templates in application code.

Unsupported functions and casts can raise. A manual relationship needs an explicit database predicate for query use. Use `parent(parent(score))` to access a grandparent attribute in nested lookups. Document-local atomic updates run in a MongoDB update pipeline. Atomic updates and conflict upserts can also use relationships, aggregates and `exists()`. The adapter evaluates joined assignments against a transaction snapshot before applying any changes to the selected documents. It freezes the target IDs and computed assignments in memory. Large joined updates fetch the original documents one batch at a time when returning records. Temporal resources and relationship integrity rules can require all original documents. Keep these batches bounded. See [joined write examples](test/joined_write_test.exs). A tagged conversion error aborts a failing atomic validation and lets the adapter recover the Ash exception from the original expression. Unrecognized errors propagate from the driver. MongoDB must preserve the tag in its error message for this translation to work.

## License

Copyright © 2026 ash_mongodb contributors

Licensed under the Open Software License version 3.0

See [LICENSE](LICENSE) (SPDX identifier `OSL-3.0`).

## Performance

See the [reproducible benchmarks](bench/README.md) for AshPostgres and Ash ETS comparisons.

## Native MongoDB queries and streams

Use `AshMongoDB.ObjectId` with `default: &Mongo.object_id/0` for a BSON primary key. It accepts 24-character hexadecimal IDs and returns BSON structs. Use `AshMongoDB.Point` for GeoJSON points, including coordinate tuples in longitude, latitude order. See [the Place resource](test/resources.ex) for text and 2dsphere indexes.

```elixir
alias AshMongoDB.Native
Native.text(Place, "river") |> Ash.read!()
Native.near(Place, :point, {-73.98, 40.75}, max_distance: 500) |> Ash.read!()
Native.vector(Item, :embedding, "similar", vector, 10, 100) |> Ash.read!()
```

Proximity results include `record.calculations.distance_meters`. Indexed vector search requires a compatible server and an existing vector index. It retrieves candidates before outer Ash filters, which can reduce the result count. It excludes temporal resources. Attribute tenants require an indexed tenant filter. These initial stages cannot be combined with one another or set operations.

For authorized streaming reads, use an Ash read action with keyset pagination. For ongoing changes, `watch_records!` looks up each changed record through its primary Ash read action with authorization enabled. Both paths apply row and field policies.

```elixir
Ash.stream!(Item, actor: actor, authorize?: true, batch_size: 100)
Native.watch_records!(Item, actor: actor)
```

The change feed emits current records. Deletes and filtered-out records are omitted. Read errors stop enumeration. Multiple updates can yield the same current version. The feed requires a non-temporal, dedicated collection, inherits the raw cursor tenancy restrictions below and omits raw event metadata. A change to a hidden field can still trigger a fresh read of a visible record. Use the result as a record refresh signal.

**Trusted backend use only.** `Native.raw_stream!(query, batch_size: 250)` lazily decodes one driver batch at a time and accepts a hint and allow_disk_use. `Native.watch!(Place, resume_after: token)` opens a change stream of `Ash.Notifier.Notification` values with operation, document key and resume token in metadata. Consume the cursor in the opening process. Save tokens after processing. Update lookup can return a later version, deletes have no data and locks can generate events. These are physical changes, including writes outside Ash. Dispatch to your chosen notifier explicitly to avoid double delivery. Both cursor APIs bypass Ash actions, loads and field policies. They reject attribute tenancy and resource base filters. Use context tenant selection for dedicated databases.

## Transactional relationship checks

On the child resource set `references([:folder])` in the MongoDB block. On the parent set `on_delete(items: :restrict)` , `on_delete(items: :nilify)` or `on_delete(items: :cascade)` for the corresponding direct has-many or has-one relationship. See [the integration tests](test/integrity_test.exs).

References can target a primary key or an unconditional, non-null identity on the same topology with matching tenancy. Use fixed, non-temporal collections. Composite keys use matching relationship filters on reads and explicit reference fields on writes. Child writes lock the referenced parent inside their transaction, so conflicting deletes can require a retry. Restrictions run before cascades at each level. Cascades follow nested rules in the same transaction. Cycles and blocked descendants roll back the operation. A cascade physically deletes matching documents without executing Ash child actions, policies or notifications. Use only for exclusively owned records and index the foreign key. For application-level side effects use explicit Ash actions. External writes bypass these checks.

### Live vector index test

CI runs the indexed nearest-neighbor test separately on MongoDB Atlas Local 8.0. With a disposable Atlas Local server on port 27189, run the following command. The test creates a search index inside its own sandbox database and waits for indexing before checking ranking and filtering.

```sh
MONGODB_URL='mongodb://127.0.0.1:27189/ash_vector?directConnection=true' mix test --include vector_index test/vector_index_test.exs
```

### Driver options on Ash operations

```elixir
Author
|> AshMongoDB.Native.read_options(
  hint: "unique_name",
  batch_size: 100,
  allow_disk_use: true,
  read_preference: :primary
)
|> Ash.read!()
```

Read options apply to the aggregation command, including ordinary Ash reads and counts. Hints name an existing index. Batch size limits cursor batches, while Ash still collects the result. Supported read preferences are `:primary`, `:primary_preferred`, `:secondary`, `:secondary_preferred` and `:nearest`. Use primary reads in transactions. Secondary reads may return stale data. Database and session selection stay under adapter control.

To request acknowledged write concern on resource writes and transaction commits, configure the adapter in the application.

```elixir
config :ash_mongodb, write_concern: [w: :majority, j: true, wtimeout: 5_000]
```

The default leaves write concern to the driver and server. Use a positive integer or `:majority` for `:w` and milliseconds for `:wtimeout`. The adapter rejects unacknowledged writes. Driver acknowledgements and outcome metadata describe individual commands and do not independently verify replication.

## Publishing releases

The [release workflow](https://github.com/codyps/ash_mongodb/actions/workflows/release.yml) publishes the package and HexDocs on a pushed `v<version>` tag. **Run workflow** in GitHub Actions always performs a dry run, even on a tag. Run `mix hex.publish --dry-run --yes` locally in the default dev environment to preview the package and docs.

### First release

[Hex Workload Identity](https://hex.pm/docs/workload-identity) requires an existing public package. A full owner with two-factor authentication must complete these steps once.

1. Run the release workflow manually on the intended commit on main. Confirm both integration jobs and the package preview pass.
2. From a clean checkout of that commit, run `mix deps.get --check-locked`, `mix hex.user auth` and `mix hex.publish`. Review the contents and confirm publication interactively. See [Hex publishing](https://hex.pm/docs/publish).
3. On the Hex package page, open **Settings → Workload identities**. Set repository owner to `codyps`, repository to `ash_mongodb`, workflow to `release.yml` and environment to `hexpm`. Leave `HEX_API_KEY` unset in GitHub Actions.
4. Once the version is visible on Hex, push its matching Git tag as below. The workflow skips versions already published.

### Later releases

Update `@version` in `mix.exs` and merge the change into main. From the exact release commit, create and push the matching tag. For example, for version 0.4.0 run the following commands.

```sh
git tag -a v0.4.0 -m "Release 0.4.0"
git push origin refs/tags/v0.4.0
```

The workflow verifies main ancestry and version equality, checks the Hex registry, builds package and documentation, and runs the complete integration suite. Only the publish job can request an OIDC token. The GitHub environment `hexpm` allows deployments from tags matching `v*` only. Keep release tag creation restricted to trusted maintainers. For an additional human approval step, enable staged publishing on Hex. If publication fails, check the registry and rerun the failed tag workflow after resolving the cause. The workflow never uses `--replace`.

## Atomic document updates

Use typed action arguments and `cast_atomic?: false` for these changes. Ash's built-in array and map types reject nonliteral atomic casts. Validate the inputs on the action because this option skips the normal atomic type checks.

```elixir
update :patch do
  argument :tag, :string, allow_nil?: false
  change atomic_update(:tags, expr(array_add_unique(tags, ^arg(:tag))), cast_atomic?: false)
  change atomic_update(:details, expr(map_put(details, ["nested", "status"], "paid")), cast_atomic?: false)
  change atomic_update(:lines, expr(array_patch_where(lines, "sku", "A", %{"done" => true})), cast_atomic?: false)
end
```

`array_patch_where` merges a patch into every matching document. `array_replace_at(array, index, value)` uses zero-based positions and ignores out-of-bounds positions. `array_append` allows duplicates and `array_remove` removes all equal values. `map_remove` takes a key or key path. Null containers start empty. Map keys are literal. See [integration tests](test/roadmap_test.exs) for stale inputs and bulk changes.

Sorted distinct list aggregates retain first occurrences in the requested order. Empty lists, counts and existence checks follow Ash ETS semantics and return `[]`, `0` and `false`. Numeric aggregates such as sum use their configured fallback on empty input.

Use `reference_messages(bookmarks: "remove bookmarks first")` on a parent or the belongs-to name on a child to customize errors. Nilification requires a nullable, non-key field. Primary key updates are rejected on every reference policy. Set `prefer_transaction?(false)` to opt out of Ash's default transaction preference or `write_retry_seconds(1)` to set the retry budget for adapter-managed transactions. Explicit Ash transactions retain their own boundaries.

## Storage and maintenance

* Add `ttl(expires_at: 0)` to the MongoDB section for an expiry date, or supply a positive lifetime in seconds. Migrate to create the index. Expiry deletes bypass Ash actions and reference checks.
* Validators include array and vector lengths, enum and atom values, nested map fields, numeric bounds and string lengths. MongoDB counts Unicode code points. Avoid server-side string bounds if the application counts graphemes instead.
* Run `mix ash_mongodb.squash --output priv/fresh_install` to export version-one snapshots for empty databases. Keep existing databases on their original paths. Schema locks use `__ash_schema_locks`. A process crash leaves a lock. Check for an active migrator and reconcile live indexes before manually clearing a stale lock.
* `AshMongoDB.Storage.create(Event, timeseries: %{timeField: "recorded"}, expireAfterSeconds: 86400)` and `Storage.create(Log, capped: true, size: 1048576)` provision native collections. Use stored names. Provisioning does not lift MongoDB restrictions on updates or transactions for special collections.
* `Storage.bucket(Item)` returns a driver GridFS bucket using the resource's database. Use `Mongo.GridFs.Upload` and `Mongo.GridFs.Download` as in [the storage tests](test/storage_test.exs).
* `Storage.claim(Job, 30_000, filter: %{"state" => "pending"})` returns `{:ok, lease}` or `:empty`. Renew with `Storage.renew(Job, lease.token, 30_000)` and release with `Storage.release(Job, lease.token)`. The token controls the lease only. Use idempotent workers and guard business writes separately against expired claims. Reserve the field `__ash_lease` for this API.

Storage helpers are for trusted backend code. They bypass Ash actions and policies. Use a dedicated non-temporal collection and pass `tenant: tenant` for context tenancy.

## Search indexes and windows

Use `AshMongoDB.SearchIndex.create(Place, "titles", :search, %{mappings: %{dynamic: true}})` in a deployment step outside transactions. Manage definitions with `list/1`, `update/3` and `drop/2`. Builds are asynchronous. Wait for readiness before routing traffic. [Live Atlas tests](test/vector_index_test.exs) show both index kinds.

```elixir
alias AshMongoDB.Native
Native.atlas(Place, :title, "titles", "river") |> Ash.read!()
Native.vector(Measurement, :embedding, "emb", [1.0, 0.0], 5, 50, filter: [amount: 2]) |> Ash.read!()
Native.window(Item, :running, :sum, :id, field: :amount, partition_by: :group_id) |> Ash.read!()
```

Atlas results expose `record.calculations.search_score`. Vector prefilters use scalar equalities on fields configured as filters in the index. Outer Ash filters still apply. A window runs over filtered, distinct rows before final ordering and pagination. Use `:rank`, `:dense_rank`, `:row_number`, `:sum` or `:avg`. Specify final ordering separately. Select fields in trusted application code and only expose derived values the caller may see.

For reviewed deployment scripts, use `AshMongoDB.SearchIndex.migrate(Place, "titles", :search, before, target)`. Pass `nil` for absence and use the server's string-keyed `latestDefinition` format. The collection lock serializes cooperating migrators. The operation skips matching definitions and rejects unexpected drift. Wait for Atlas to report the new definition and readiness before the next operation. For rollback, use the observed deployed definition as the expected value and the previous definition as the target.

## Recoverable change feeds

Use `AshMongoDB.Feed.resume!(Item, "billing")` in a trusted backend. After processing each raw notification successfully, call `AshMongoDB.Feed.acknowledge("billing", notification)`. Use one consumer per name and make processing idempotent. Unacknowledged events can replay once a checkpoint exists. Checkpoints live in `__ash_checkpoints` in the same database and remain usable while the oplog retains the token. The initial subscription starts at the current time.

For user-facing changes, use `AshMongoDB.Feed.subscribe!(Item, actor: actor)`. It re-reads through Ash and emits `{:record, record}` or `{:removed, primary_key}`. A removal only references a key already delivered to this subscriber. It contains no old document and may also signal loss of visibility. The stream retains a key per visible record in memory until removal or disconnect. Rebuild state from an authorized read after reconnecting. Never expose raw resume streams to users.

## Bulk command sizes

Bulk creates and per-record updates split ordered command batches at 1,000 inputs or approximately 8 MiB of encoded attributes. A single item may exceed the batching target but must still fit MongoDB limits. The estimate excludes expressions and envelope overhead. Atomic bulk operations preserve a single transaction across commands within a data-layer call. Query-based writes that need the original match set still retain matching IDs or projections. Joined updates also freeze the computed assignments before any write, then split update commands at 1,000 assignments or approximately 8 MiB. A large joined update without temporal history or relationship integrity checks reads original records by batch for returned results. Non-returning joined updates use driver counts when possible. Returning records still requires memory for the output list. Use bounded Ash action batches when transactions can be independent.

### Embedded predicates and transformations

```elixir
require Ash.Query
import Ash.Expr

Order
|> Ash.Query.filter(elem_match(lines, item_field("price") > 4 and item_field("qty") > 1))
|> Ash.Query.calculate(:subtotal, :integer,
  expr(array_sum(lines, item_field("price") * item_field("qty"))))
|> Ash.read!()
```

Use `item_field([])` for the element itself or a literal list of keys for a nested path. Predicates run on one element at a time. Top-level scalar equality conditions on simple keys in arrays of maps use MongoDB’s indexable `$elemMatch`. Other conditions use aggregation expressions. `elem_match` and `array_any` are equivalent. `array_every` succeeds for empty arrays. Null arrays behave like empty arrays. Use `array_filter`, `array_remove_where`, `array_map` and `contains_all` to select or transform elements. `missing(details[:key])` distinguishes absent keys from BSON null. `bson_type` returns the MongoDB type name.

For atomic updates, `merge_objects` is a shallow merge with the right side winning. `array_push_bounded(tags, "new", -5)` retains the last five entries. `array_push_sorted(scores, 42, -1, 3)` keeps the three highest scores. Positive slice counts take the first entries. Use `atomic_min`, `atomic_max` or MongoDB 7 integer expressions `bit_and`, `bit_or`, `bit_xor` and `bit_not` for numeric changes. See [integration tests](test/embedded_query_test.exs).

## Query plans and index administration

Set `wildcard_indexes(details_keys: :details)` in the MongoDB section to index keys under a map, or use `:all_fields` for a collection wildcard. Migrate as usual. For covered queries, use `Ash.Query.select/2` and include the stored primary key in the index. The adapter projects selected attributes and primary keys. Scalar equalities on a simple map key also compile to an indexable dotted path.

```elixir
import AshMongoDB.Indexes
query = AshMongoDB.Native.read_options(query, comment: "inventory-by-zone")
assert_uses_index(query, "zones")
refute_collection_scan(query)
```

These helpers run execution-statistics explain on the supplied query outside Ash actions. Use trusted queries. Diagnostics include multikey status, covered projections, winning stages and candidate filter fields for investigating scans. Candidates are starting points, not ordered index definitions. `AshMongoDB.Indexes.usage(Resource)` returns per-server counters with start times. `set_hidden(Resource, "zones", true)` changes live planner visibility. Pass false to restore it. Permanent hidden indexes can use `hidden: true` in a custom index specification. Restore experimental changes before checking migration drift.

Set `config :ash_mongodb, slow_query_ms: 100` to receive `[:ash_mongodb, :operation, :slow]` telemetry with native duration, resource and operation. Keep query comments free of personal data.

## Recursive and spatial reads

```elixir
alias AshMongoDB.Native
Native.descendants(Folder, :children, from: folder.id, max_depth: 5) |> Ash.read!()
Native.ancestors(Folder, :parent, from: folder.id) |> Ash.read!()
Native.within_radius(Place, :point, {-73.98, 40.75}, 500) |> Ash.read!()
Native.within_box(Place, :point, {-74, 40}, {-73, 41}) |> Ash.read!()
```

The root is excluded even for cycles. Direct neighbours have `record.calculations.depth == 1`. Maximum depth defaults to ten. Pass equality conditions in `filter: [active: true]` to prune traversal at each hop. Ordinary Ash filters select returned nodes after traversal. Sort explicitly. Traversal requires a direct, unfiltered self relationship on a non-temporal collection with one primary key, no base filter, no authorizers and no attribute tenancy. Use dedicated collections because intermediate nodes bypass read actions.

Use `AshMongoDB.Geometry` for GeoJSON lines, polygons, multi-geometries and collections. The type checks coordinate ranges and ring closure. MongoDB validates spherical topology when indexing. Use top-level Ash predicates `geo_within(point, ^polygon)` and `geo_intersects(shape, ^geometry)` with a 2dsphere index. Box bounds form a GeoJSON polygon with spherical edges. `geo_distance(point, destination)` calculates approximate great-circle metres between two points. `Native.near` accepts both `min_distance` and `max_distance` in metres.

### Multiple windows

Chain `Native.window` calls with distinct names. Windows sharing ordering and partition keys use one MongoDB stage. Pass `rows: 5` for the current row and up to four preceding rows on `:avg`, `:sum`, `:min`, `:max` or population `:stddev`. Use `:lag` and `:lead` with optional positive `offset`. For a date ordering field, `:derivative` and `:integral` take a time `unit` (default `:second`) and use two rows and a cumulative frame respectively by default. Window attributes must be public, non-sensitive and unprotected. `Native.sample(query, 10)` samples filtered rows before windows. Set an explicit final sort when order matters.

## Grouped reports and time series

```elixir
alias AshMongoDB.{Analytics, TimeSeries}

sales = Order
|> Analytics.group_by([:region, :product])
|> Analytics.measure(:orders, :count)
|> Analytics.measure(:revenue, :sum, :amount)

Analytics.run!(sales, actor: actor)
Analytics.pivot!(sales, :revenue, actor: actor)
Analytics.facets!([sales: sales, amounts: Analytics.histogram(Order, :amount, [0, 10, 50, 100])], actor: actor)

Reading
|> Analytics.group_by(:sensor)
|> TimeSeries.bucket(:recorded_at, :minute, step: 15)
|> TimeSeries.average(:temperature)
|> TimeSeries.fill(:linear)
|> TimeSeries.run!(actor: actor)
```

Reports return maps. Measures include count (the default), sum, avg, min, max, population stddev, top or bottom values with `n: 3`, and approximate MongoDB 7 median or percentile with `p: 0.95`. Histograms take a bucket count or increasing lower-inclusive, upper-exclusive boundaries plus an overflow group called `"other"`. Facets share one source query. A pivot uses exactly two grouping fields. Group order is unspecified.

Time series downsample in UTC and omit missing timestamps. Fill missing intervals between each group's first and last bucket with `:linear`, `:locf` (carry forward) or `:zero`. Bound the time range before densifying. Use `TimeSeries.time_weighted/1` after `average/2` to integrate bucket averages using trapezoids divided by elapsed time. A single observation has no elapsed interval and returns nil. Retention is configured separately through TTL or time-series collection expiry.

### Choosing how a report runs

`Analytics.run!(report, actor: actor)` defaults to `execution: :auto`.
For eligible queries Ash authorizes a standalone aggregate and MongoDB groups
the filtered rows before returning results. This path supports ordinary scalar
attributes and filter-based row policies. Query limits apply before grouping.

Use `execution: :server` to require this path. It raises if the query needs
record processing. Field policies, read hooks, manual reads, custom authorizers,
loaded relationships and nonstandard types use the projected path in automatic
mode. An authorization failure propagates without retrying in another mode.

`execution: :projected` explicitly selects the original authorized read.
It rejects unavailable fields, more than 10,000 input rows or an encoded
pipeline over 12 MiB. Server execution avoids these transfer limits.
Bound the source query and the number of output groups for large reports.

`Analytics.run_trusted!/1` and `TimeSeries.run_trusted!/1` skip Ash actions,
preparations and authorization. Reserve these for trusted jobs on resources
without authorizers or attribute tenancy.

## Advanced search

```elixir
alias AshMongoDB.{Native, Atlas}
words = Native.atlas(Item, :description, "words", "river",
  fuzzy: 1, boost: 2, should: [title: "lake"], must_not: [title: "closed"],
  highlight?: true, token?: true, score_details?: true)
nearest = Native.vector(Item, :embedding, "similar", embedding, 50, 200,
  prefilter_fields: [:status])
Atlas.hybrid!(words, nearest, weights: [1, 2], limit: 10, actor: actor)
```

Use `autocomplete?: true` with an autocomplete mapping or `synonyms: "name"` on a text index without fuzzy matching. Optional record calculations include `highlights`, `score_details` and `search_token`. Pass the last token as `after: token` on the same search without an outer sort. Use trusted search fields. Filter paths require compatible index mappings, including token mappings for string equality. Attribute tenancy adds an index filter automatically. Both search types accept scalar `filter:` equalities and `prefilter_fields:` to copy eligible top-level Ash equality filters into the index query. Outer Ash filters remain in place. Use `exact?: true` on vector reads for exhaustive search. `SearchIndex.vector_definition/4` builds definitions with `:none`, `:scalar` or `:binary` quantization.

Hybrid search merges two independently authorized reads in Elixir using weighted reciprocal ranks, with a constant of 60 and a default candidate pool of at least 50 per branch. It returns `calculations.fusion_score`. Use the same actor, resource and tenant. The reads can observe different moments. For authorized counts and grouped facets, use the search query as input to `Analytics.facets!/2`. Its input bounds apply.

## Change data capture

`Native.watch!(Event, operations: [:update, :delete], images: :required)` requests physical images from a collection provisioned with `changeStreamPreAndPostImages: %{enabled: true}`. Use `:when_available` to tolerate missing images. The default remains update lookup. Metadata includes `before`, `updated_fields`, `changed_paths`, `removed_paths`, `truncated_arrays`, session and transaction identifiers and timestamps when present. `Native.watch_database!(Event)` yields raw database events, including internal writes. These APIs are for trusted consumers and bypass authorization.

```elixir
AshMongoDB.Consumer.run!(Event, "billing", fn event ->
  deliver_idempotently(event)
  :ok
end, operations: [:insert, :update], lease_ms: 60_000)
```

A named group has a single active owner per collection and database. Competing callers get `:busy`. The consumer renews its server-time lease and checks ownership at acknowledgement. Stop and restart with the same group and filters to replay from the checkpoint. Handle duplicates. The driver attempts cursor recovery, followed by bounded exponential backoff when the cursor closes. Supervise the worker for raised errors. History loss requires rebuilding state. The first run starts at the current operation time.

Return `{:dead_letter, "reason"}` to store a resume token, key and diagnostic in `__ash_dead_letters` and advance. Other failures leave the event unacknowledged. Keep reasons free of sensitive data. For trusted listeners use `Consumer.dispatch(event, {:notifier, MyNotifier})` or `Consumer.dispatch(event, {:pubsub, MyApp.PubSub, "internal"})` with Phoenix PubSub installed. These are physical notifications with no Ash action. Only send user-visible records through an authorized read.

## Views and materialized read models

Declare a separate resource with read actions only and the projected attributes. The target collection belongs exclusively to this resource. Use stored field names in trusted pipelines.

```elixir
mongodb do
  repo(MyApp.Mongo)
  collection("author_summary")
  read_model(
    source: Author,
    mode: :materialized,
    pipeline: [%{"$match" => %{"score" => %{"$gt" => 0}}},
               %{"$project" => %{"score" => 1}}]
  )
end
```

For a MongoDB view, use `mode: :view` and `AshMongoDB.ReadModel.migrate(AuthorSummary)`. Pass the exact old pipeline with `previous:` for reviewed changes or rollback. For materializations, `ReadModel.refresh!(AuthorSummary)` replaces the entire target via `$out`. With `mode: :merge` the operation upserts results via `$merge` and leaves unrelated IDs in place. Run `mix ash_mongodb.rebuild MyApp.AuthorSummary` for a full rebuild in dependency order. Use `--tenant` for context tenancy. Pause followers before rebuilding or changing definitions.

`ReadModel.follow!(AuthorSummary)` initializes a baseline and follows source changes with a durable consumer checkpoint. It supports document-local, ID-preserving match, set, addFields and project stages. Only use deterministic expressions on the current source document. It re-queries the current projection for every changed ID and removes rows that leave the filter. Rebuild grouped models explicitly. Provisioning and refresh bypass source actions, so use dedicated non-temporal sources without authorizers, attribute tenancy or base filters. Apply access controls on the target.

## Read and write consistency

```elixir
alias AshMongoDB.{Consistency, Native}

Native.read_options(Author, read_concern: :majority) |> Ash.read!()

Consistency.with_options(Author, [write_concern: [w: :majority, j: true], max_commit_time_ms: 5000], fn ->
  Ash.create!(Author, %{name: "River"})
end)

Consistency.causal(Author, fn ->
  author = Ash.create!(Author, %{name: "Lake"})
  Consistency.await(fn -> Ash.get!(Author, author.id) end)
end)

Consistency.snapshot(Author, fn -> {:ok, Ash.count!(Author)} end,
  timeout: 5000, max_commit_time_ms: 2000, retry_seconds: 0)
```

Scope options before an action starts a transaction. Causal sessions use majority reads and writes on one topology. Keep calls serial in the opening process or use the awaited task helper. Independent tasks do not inherit the session. Snapshot transactions establish the snapshot at entry, including when the callback writes first. Pass a context tenant for the initial snapshot read. Return `:ok` or `{:ok, result}` to commit or `{:error, reason}` to roll back. Callback deadlines and commit limits are separate. A positive retry window may repeat a callback, so only enable it for idempotent work.

Migration locks normally fail closed. Set `config :ash_mongodb, recover_after_ms: 60_000` to allow a local monitor to release the exact owner token after the owner process dies and a grace period elapses. Choose a grace period that allows outstanding server commands to finish. A lost VM still requires manual inspection and cleanup.

## Collection settings, file references and schema evolution

```elixir
mongodb do
  repo(MyApp.Mongo)
  collection("assets")
  collection_options(collation: %{locale: "en", strength: 2})
  document_upgrades([
    [%{"$set" => %{"title" => "$old_title"}}, %{"$unset" => "old_title"}]
  ])
end

attributes do
  uuid_primary_key :id
  attribute :title, :string
  attribute :file, AshMongoDB.GridFile
end
```

Run `AshMongoDB.Storage.provision(Asset)` before creating indexes or writing the first document. Collection collation applies to the entire collection. Use `GridFile.upload!(Asset, "report", File.stream!(path))` to obtain a file reference for an Ash action, then enumerate `GridFile.stream!(Asset, record.file)` on download. Pass the same context tenant each time. The helpers are for trusted code. Authorize access before streaming. Uploads are separate from record writes. Clean up unused files with `GridFile.delete(Asset, file)`.

Document upgrades are append-only lists of trusted MongoDB update pipelines. Reserve `__ash_version`. New inserts receive the current version. Existing unversioned records start at zero. `AshMongoDB.Versioning.upgrade(Asset)` advances outdated records one atomic step per document and returns the count of applied steps. `Versioning.get!(Asset, id)` upgrades a single key then calls Ash. Ordinary reads and updates leave old versions untouched. Upgrade stored data before querying or upserting on changed fields. This trusted migration path requires a dedicated non-temporal collection without authorizers, base filters or attribute tenancy.

## Sharding

Declare `shard_key(org: 1, id: :hashed)` in the MongoDB block using ordered Ash attributes. Index generation checks that declared unique indexes begin with those fields. Cluster administration is explicit. Run `AshMongoDB.Sharding.status(Resource)` through mongos to compare the ordered live key. The operation reads config.collections. `apply_key/1` shards an unsharded collection and refuses key drift. Provision required indexes and the database first. Context tenancy takes a `tenant:` option.

`Sharding.assign_zone(Resource, "second", "east")` changes cluster-wide membership. Use `zone_range(Resource, lower, upper, "east")` for a half-open range on an already sharded collection or pass nil to remove it. Supply native key values in declared order, including hashed values for hashed fields. See the [two-shard test](integration/shards.exs).

The pinned MongoDB driver does not support the encrypted BSON subtype used by native client-side field encryption and Queryable Encryption. Those features are unavailable.
