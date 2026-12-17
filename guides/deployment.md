# Deployment and indexes

See the [MongoDB manual on index management](https://www.mongodb.com/docs/manual/core/indexes/).

## Choose a deployment strategy

For a disposable database use `AshMongoDB.Schema.ensure_indexes/3` in setup.
For a shared environment generate snapshots and review the diff before deploying.
For data changes use `AshMongoDB.Schema.migrate_resource/4` to record the version
in the correct database.

In a resource with `:author_id`, `:likes` and a date attribute `:expires_at`,
the following options declare a compound index and a TTL index. MongoDB
removes expired documents asynchronously. See [TTL indexes](https://www.mongodb.com/docs/manual/core/index-ttl/).

```elixir
mongodb do
  repo MyApp.Mongo
  collection "posts"
  indexes [[name: "by_author", key: [author_id: 1, likes: -1]]]
  ttl expires_at: 0
  validate_documents? true
end
```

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

### Preview a deployment or rollback

```bash
mix ash_mongodb.migrate --resource MyApp.Post --dry-run
mix ash_mongodb.rollback --resource MyApp.Post --dry-run
```

```elixir
plan = AshMongoDB.Migrations.run(MyApp.Post, :up, dry_run: true)
Enum.filter(plan.steps, &(&1.destructive? or &1.conflicts != []))
```

The preview reads history and live definitions without acquiring the migration
lock or writing to MongoDB. Later steps assume earlier steps succeed. Review
`drop`, `replace`, validator changes and `conflicts` before deployment.
`requires_allow_drop?` indicates when the forward migration needs explicit
permission. The server checks `verify_existing` definitions during execution.

Use `stats` from [collStats](https://www.mongodb.com/docs/manual/reference/command/collStats/)
to gauge the documents and data bytes a build may scan. `totalIndexSize` is current
index storage in bytes. These live measurements can be unavailable or change
before execution. They do not predict build time or additional disk space.
Check for duplicates before unique builds and review [TTL indexes](https://www.mongodb.com/docs/manual/core/index-ttl/)
because they can expire existing documents.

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

## Sharding

Declare `shard_key(org: 1, id: :hashed)` in the MongoDB block using ordered Ash attributes. Index generation checks that declared unique indexes begin with those fields. Cluster administration is explicit. Run `AshMongoDB.Sharding.status(Resource)` through mongos to compare the ordered live key. The operation reads config.collections. `apply_key/1` shards an unsharded collection and refuses key drift. Provision required indexes and the database first. Context tenancy takes a `tenant:` option.

`Sharding.assign_zone(Resource, "second", "east")` changes cluster-wide membership. Use `zone_range(Resource, lower, upper, "east")` for a half-open range on an already sharded collection or pass nil to remove it. Supply native key values in declared order, including hashed values for hashed fields. See the [two-shard test](integration/shards.exs).

The pinned MongoDB driver does not support the encrypted BSON subtype used by native client-side field encryption and Queryable Encryption. Those features are unavailable.

## Recommend a compound index

Start with the same Ash filter and sort as the application. Include the
stable sort used for keyset navigation when the read action is paginated.

```elixir
require Ash.Query
query =
  Post
  |> Ash.Query.filter(author_id == ^author_id)
  |> Ash.Query.sort(likes: :desc_nils_last)

{:ok, suggestion} = AshMongoDB.Indexes.recommend(query, keyset?: true)
# For an ordinary single ID and default pagination order
# suggestion.key == [{"author_id", 1}, {"likes", -1}, {"_id", 1}]
```

The suggestion uses stored names. Review `warnings` for predicates or
transformations that prevent a complete recommendation. The adapter checks
declared key prefixes, including reverse scans, without contacting MongoDB.
It does not create indexes or estimate selectivity. Review the
[MongoDB index ordering guidance](https://www.mongodb.com/docs/manual/tutorial/equality-sort-range-guideline/)
and compare `AshMongoDB.diagnostics/1` before and after a migration.

## Enforce composite references

For a region identified by a unique, non-null `[:code, :zone]` identity,
use a normal belongs-to relationship for the first pair. Use the following
on the child resource.

```elixir
mongodb do
  repo MyApp.Mongo
  collection "branches"
  references [:region]
  reference_fields region: [area: :zone]
end

relationships do
  belongs_to :region, MyApp.Region do
    source_attribute :region_code
    destination_attribute :code
    attribute_type :string
    filter expr(zone == parent(area))
  end
end
```

On the parent, declare the reciprocal relationship and actions.

```elixir
mongodb do
  repo MyApp.Mongo
  collection "regions"
  on_delete branches: :nilify
  on_update branches: :cascade
end

relationships do
  has_many :branches, MyApp.Branch do
    source_attribute :code
    destination_attribute :region_code
    filter expr(area == parent(zone))
  end
end
```

Provision the parent's unique index first. Use the matching filters on both
relationships for reads. Integrity checks use the declared attribute pairs
and ignore relationship filters. All-null references are optional. Partially
populated references are invalid. Updates to referenced identities default to
`:restrict`. Choose `:cascade` to propagate the changed tuple or `:nilify`
to clear every component. Primary keys remain immutable. Overlapping cascading
updates require explicit reassignment. These direct transactional writes bypass
child Ash actions. Writes outside the adapter bypass relationship enforcement.

## Provision and migrate tenant databases

```elixir
AshMongoDB.Tenants.provision(Item, "alpha")
AshMongoDB.Tenants.register(Item, "existing")
AshMongoDB.Tenants.list(Item)
AshMongoDB.Tenants.migrate_all(Item, dry_run: true)
```

Use `mix ash_mongodb.status --resource MyApp.Item --all-tenants` to inspect
the registry's active databases. Preview with `mix ash_mongodb.migrate
--resource MyApp.Item --all-tenants --dry-run` and remove the dry-run flag to
apply. Register older tenants explicitly because hashed database names cannot
recover the original identifiers. Keep those identifiers and the registry
private. Provisioning is idempotent and retirement preserves all data.

On the resource representing the organization, attach the following change
to top-level create and destroy actions. Use `require_atomic? false` on destroy.

```elixir
change {AshMongoDB.Tenants.Lifecycle, resources: [MyApp.Item], attribute: :id}
```

Each resource must use context tenancy. A provisioning failure happens after
the organization transaction commits. Retry provisioning for that identifier.

## Enforce named document checks

Import `Ash.Expr` in the resource. Compare attributes using their Ash names.
The compiler resolves stored aliases and combines each rule with any generated
JSON Schema. Each expression must return true using only the current document.

```elixir
mongodb do
  repo MyApp.Mongo
  collection "intervals"
  validate_documents? true

  check_constraints positive: [check: expr(low >= 0)],
                    ordered: [
                      check: expr(low <= high),
                      fields: [:high],
                      message: "must cover low"
                    ]
end
```

Preview with `AshMongoDB.Validator.definition(Interval)`. Generate and apply
an index and validator migration to install the checks. MongoDB then checks
ordinary driver writes too. Existing invalid documents need a separate audit.
See [MongoDB validator expressions](https://www.mongodb.com/docs/manual/core/schema-validation/specify-query-expression-rules/).

## Generate and resume document changes

Create the initial baseline **before** editing the resource. It describes
the current shape and makes no changes to existing documents.

```bash
mix ash_mongodb.generate_documents MyApp.Product
```

After renaming the attribute `cost` to `price`, preview the proposed changes,
then write a new snapshot. Keep both files in version control.

```bash
mix ash_mongodb.generate_documents MyApp.Product --rename cost:price --dry-run
mix ash_mongodb.generate_documents MyApp.Product --rename cost:price
mix ash_mongodb.backfill MyApp.Product --dry-run
mix ash_mongodb.backfill MyApp.Product --batch-size 250 --max-batches 10
```

The default path is `priv/ash_mongodb_documents`. Use `--tenant alpha` for
context tenancy or `--collection photos` for a declared alternate collection.
The collection option is also available for index migration, rollback and
status with an explicit resource. Dry runs show pending plans. They do not
test conversions on the data.

The generator detects changes to stored sources, simple scalar conversions,
and static scalar defaults. It retains removed fields. Resolve `:manual`
entries explicitly before applying the plan. For example, populate a newly
required field through a reviewed application migration, verify the data,
then remove the corresponding manual step from the pending file. Conversion
can lose precision. A rename stops if the destination already exists on the
same document. A default fills absent fields and preserves explicit nulls on
nullable attributes.

Back up first and stop old writers. If the old validator rejects the new
shape, deploy a transitional validator first. Run the backfill, verify the
result, then deploy stricter validation. These operations bypass Ash actions,
require a dedicated non-temporal collection and exclude attribute tenancy.
The collection lock serializes migrations. Each document update is atomic.
Previously changed records stay changed if the job stops. Repeat the same
command until it reports `:complete`. The runner records checksums in
`__ash_document_migrations` and rejects edits to started snapshots.
Rolling back an index migration does not undo document updates.

## Find orphaned references

Run an audit before adding enforcement or after importing raw documents.

```elixir
reports = AshMongoDB.ReferenceAudit.plan(Branch, relationships: [:region], limit: 25)
Enum.filter(reports, &(&1.count > 0))
```

The audit performs a MongoDB lookup for each selected relationship. The limit
bounds the sample of child IDs, while the count covers all orphans. The plan
suggests restoring a parent, reassigning the reference, or clearing a nullable
reference. It never writes. Treat samples as private and recheck each record
through an authorized action before making a repair.
