# Queries and writes

See the [MongoDB manual on relationship lookups](https://www.mongodb.com/docs/manual/reference/operator/aggregation/lookup/).

## Filter, load and page related data

Assume an `Author` has many `:posts`, a count aggregate named `:post_count`
and a calculation `:double_score` defined with `expr(score * 2)`. Enable
keyset pagination on its read action. This query finds authors with at least
one popular post, then loads the total count of **all** their posts.

```elixir
require Ash.Query

page =
  Author
  |> Ash.Query.filter(exists(posts, likes >= 10))
  |> Ash.Query.load([:post_count, :double_score])
  |> Ash.Query.sort(score: :desc, id: :asc)
  |> Ash.read!(actor: actor, page: [limit: 20])

if page.more?, do: Ash.page!(page, :next)
```

The primary key breaks ties between equal scores. For offset pagination,
enable offsets and pass `page: [offset: 20, limit: 20]`.

### Index a keyset cursor

For a leaderboard sorted by a required integer score and an ID, declare
a [compound index](https://www.mongodb.com/docs/manual/core/indexes/index-types/index-compound/)
in the resource. Match the sort directions and use stored MongoDB names.
A single primary key on a non-temporal resource is stored as `_id`.

```elixir
mongodb do
  repo(MyApp.Mongo)
  collection("authors")
  indexes([[name: "score_id", key: [score: -1, _id: 1]]])
end
```

[Provision the index](deployment.md) and enable keyset pagination on the
read action. Use a stable unique tie-breaker to page across equal scores.

```elixir
query = Ash.Query.sort(Author, score: :desc, id: :asc)
first = Ash.read!(query, actor: actor, page: [limit: 20])

if first.more? do
  second = Ash.page!(first, :next)
  Ash.page!(second, :prev)
end
```

After a score of 50 the next page includes scores below 50 and any remaining
authors at 50 with a larger ID. The adapter can compile this to a native
[MongoDB OR predicate](https://www.mongodb.com/docs/manual/reference/operator/query/or/).
Supported comparisons include numeric, string, UUID, date, datetime and
ObjectId attributes. If a branch requires a calculation, case folding or a
relationship lookup, the full disjunction keeps its expression semantics.
Nullable sort fields can require an extra sort stage for null placement.
Other stages such as a lookup before sorting can also change the query plan.

## Count distinct records and calculate summary statistics

For a dashboard, reuse the same filtered query for a count and several
statistics. Here `Post` has an `author_id` and an integer `likes` field.

```elixir
require Ash.Query

posts =
  Post
  |> Ash.Query.filter(likes >= 10)
  |> Ash.Query.sort(likes: :desc)

authors =
  posts
  |> Ash.Query.distinct(:author_id)
  |> Ash.count!(actor: actor)

stats =
  Ash.aggregate!(
    Ash.Query.unset(posts, :sort),
    [
      {:total, :sum, field: :likes},
      {:lowest, :min, field: :likes},
      {:highest, :max, field: :likes},
      {:average, :avg, field: :likes}
    ],
    actor: actor
  )
```

Plain row counts and existence checks can skip an attribute sort and group
only on distinct keys. Filters, offsets and limits still apply. Aggregates
that inspect the selected record retain the ordering that chooses it.

When the statistics have identical input stages, MongoDB can compute them
in one [`$group`](https://www.mongodb.com/docs/manual/reference/operator/aggregation/group/).
Different filters, null handling or final transformations can require
separate [`$facet`](https://www.mongodb.com/docs/manual/reference/operator/aggregation/facet/)
branches. Each metric keeps its own default for an empty input.

## Write a batch

These examples assume `Item` has a writable `:sku`, an integer `:stock`,
an atomic update action accepting `:stock` and a destroy action. Limit the
query to the intended records before calling either bulk operation.

```elixir
require Ash.Query
items = [%{sku: "A", stock: 0}, %{sku: "B", stock: 0}]
created = Ash.bulk_create!(items, Item, :create, return_records?: true, actor: actor)
ids = Enum.map(created.records, & &1.id)
batch = Ash.Query.filter(Item, id in ^ids)
opts = [strategy: :atomic, return_records?: true, actor: actor]
updated = Ash.bulk_update!(batch, :update, %{stock: 5}, opts)
AshMongoDB.bulk_summary(updated)
```

When you intend to delete that batch, use `Ash.bulk_destroy!(batch, :destroy, %{}, opts)`.
For atomic increments, define a resource action with `change atomic_update(:stock, expr(stock + 1))`
and pass that action name with an empty input map.

## Query and write semantics

See [integration examples](https://github.com/codyps/ash_mongodb/blob/main/test/parity_test.exs) for the following features.

* `Ash.Query.select` projects fields while preserving primary keys. Use `distinct_sort` to pick a representative for each `distinct` group before the final sort. Relationship loads can apply offsets and limits per parent, including through and many-to-many paths. Declare a unique identity on the pair of join keys for many-to-many pagination.
* Use `exists(Post, likes == parent(score))` for an unrelated resource, or `Ash.Query.aggregate(:matches, :count, Post, query: [filter: expr(likes == parent(score))])` to count matches. Implement `c:AshMongoDB.CustomAggregate.accumulator/2` to supply a trusted MongoDB `$group` accumulator.

* Relationship `exists()` compiles to `$lookup` pipelines, including nested and many-to-many relationships within a topology. Direct to-many comparisons support either operand, nested paths and independent paths such as `posts.likes < following.score`. Independent paths match when any pair satisfies the comparison. Use `exists(posts, likes > 5 and published)` when several predicates must match the same post. To-one paths also support direct references such as `author.score < likes`. Index foreign join keys. For multi-hop existence checks with no parent references in the terminal predicate, each hop stops at the first qualifying descendant and passes back a small marker. Correlated predicates keep their original parent scope.
* Aggregate `join_filter` predicates apply at the specified hop. For example, use `join_filter [:posts], expr(likes > parent(score))` to compare each post against its author. An Ash manual relationship can implement `AshMongoDB.ManualRelationship` and return an equivalent Ash expression from `mongo_filter/1`. See `HighPosts` in [test/resources.ex](https://github.com/codyps/ash_mongodb/blob/main/test/resources.ex). Ash uses `load/3` to load the records and MongoDB uses the expression for joins.
* Count, sum, min, max, average, first, list and exists use aggregation pipelines. Expression calculations can be loaded, filtered and sorted. Offset and keyset paging use Ash's page API. Use a keyset-only action when you want cursor paging from the first page.
* Single and bulk upserts support primary keys, attribute identities, partial identities and nullable keys. Provision matching unique indexes before accepting writes.
* Bulk create uses transactional `insert_many` per Ash batch. Insert expressions supplied with `atomic_set` are evaluated by Ash against the same candidate before insertion. Use `Ash.transaction/2` for an explicit outer transaction. Keep all transactional work in the same process and topology.
* Query updates and deletes support `strategy: :atomic`. Record inputs support `:atomic_batches` with a streamable read action. Atomicity is per transaction or batch. Updates targeting a single scalar primary key use `findAndModify`. Mongo evaluates updates against stored values with a pipeline `$set`. Multi-record actions use `update_many` or `delete_many`. Returning rows and complex filters can require selecting IDs inside the transaction. The adapter retains those IDs in memory and chunks mutations into groups of 1,000. Bound the overall batch to fit BSON and transaction lifetime limits.
* With `return_records?: true`, a simple filtered bulk update can reuse the original documents from the transaction for literal assignments and single-field integer increments or decrements. If the result fits in the first MongoDB cursor batch, this saves a read after the update. Larger cursors retain IDs and touched fields and reload the updated rows in batches. If an operand is missing or null, or the result would exceed the signed 64-bit range, the adapter reads the stored batch back from MongoDB. Omit returned records when you only need the operation status.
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

## Transactional relationship checks

On the child resource set `references([:folder])` in the MongoDB block. On the parent set `on_delete(items: :restrict)` , `on_delete(items: :nilify)` or `on_delete(items: :cascade)` for the corresponding direct has-many or has-one relationship. See [the integration tests](https://github.com/codyps/ash_mongodb/blob/main/test/integrity_test.exs).

References can target a primary key or an unconditional, non-null identity on the same topology with matching tenancy. Use fixed, non-temporal collections. Composite keys use matching relationship filters on reads and explicit reference fields on writes. Child writes lock the referenced parent inside their transaction, so conflicting deletes can require a retry. Restrictions run before cascades at each level. Cascades follow nested rules in the same transaction. Cycles and blocked descendants roll back the operation. A cascade physically deletes matching documents without executing Ash child actions, policies or notifications. Use only for exclusively owned records and index the foreign key. For application-level side effects use explicit Ash actions. External writes bypass these checks.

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

The adapter keeps one physical document per version. The Ash primary key is a normal field and MongoDB generates a separate `_id`. Use a new collection or explicitly migrate existing data before enabling this on a resource. Validity periods include the start and exclude the end. An instant update preserves later versions. A bounded correction or deletion splits the affected periods. An upsert must match at most one version. See [the historical read and write tests](https://github.com/codyps/ash_mongodb/blob/main/test/temporal_test.exs).

Use generated indexes for version lookup. MongoDB unique indexes cannot enforce non-overlapping periods by themselves. The adapter checks overlaps transactionally and serializes competing claims with a counter per distinct key in `__ash_temporal_guards`. Writes outside the adapter bypass those checks. Temporal batches process each version inside the transaction and cost more than in-place updates.

## Bulk command sizes

Bulk creates and per-record updates split ordered command batches at 1,000 inputs or approximately 8 MiB of encoded attributes. A single item may exceed the batching target but must still fit MongoDB limits. The estimate excludes expressions and envelope overhead. Atomic bulk operations preserve a single transaction across commands within a data-layer call. Query-based writes that need the original match set still retain matching IDs or projections. Joined updates also freeze the computed assignments before any write, then split update commands at 1,000 assignments or approximately 8 MiB. A large joined update without temporal history or relationship integrity checks reads original records by batch for returned results. Non-returning joined updates use driver counts when possible. Returning records still requires memory for the output list. Use bounded Ash action batches when transactions can be independent.

## Inspect aggregates and writes

Use a prepared query and the same atomic action you plan to run.

```elixir
{:ok, stages} = AshMongoDB.aggregate_pipeline(query, [{:rows, :count}, {:total, :sum, field: :score}])
changeset = Ash.Changeset.fully_atomic_changeset(Item, :bump, %{})
{:ok, update} = AshMongoDB.write_plan(query, changeset)
{:ok, destroy} = AshMongoDB.write_plan(query, :destroy)
```

Inspect `update.selection` for the target filter and `update.assignments` for
the expressions that compute new values. A true `snapshot?` means that the
adapter reads the targets inside a transaction. These previews omit action
authorization, hooks and runtime batching. Keep them private because stages
can contain literal inputs.

## Route a polymorphic resource

Declare a default collection and trusted alternatives in the resource.

```elixir
mongodb do
  repo MyApp.Mongo
  collection "notes"
  collections photos: "photo_notes", posts: "post_notes"
end
```

Select the collection in trusted application code. Use separate migrations
for each physical collection. The same migration files are reused.

```elixir
AshMongoDB.Migrations.run(Note, :up, collection: :photos)
ctx = AshMongoDB.Collection.context(Note, :photos)
note = Ash.create!(Note, %{body: "hello"}, context: ctx)
Ash.update!(note, %{body: "edited"})
Ash.read!(Note, context: ctx)
```

On an owning resource, use Ash's relationship context for loads and joins.

```elixir
has_many :notes, MyApp.Note do
  destination_attribute :owner_id
  relationship_context %{data_layer: %{mongo_collection: :photos}}
end
```

The record's metadata remembers the alias for updates and deletes. Supply
the context again for a new query by ID. Do not mix aliases in one write batch
or treat aliases as authorization. Use fixed collections for transactional
reference enforcement. Resource-only administration helpers target the default
unless they explicitly accept a collection option.
