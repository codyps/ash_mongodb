# Streams and storage

See the [MongoDB manual on change streams](https://www.mongodb.com/docs/manual/changeStreams/).

Use `alias AshMongoDB.Native` for these examples.

For authorized streaming reads, use an Ash read action with keyset pagination. For ongoing changes, `watch_records!` looks up each changed record through its primary Ash read action with authorization enabled. Both paths apply row and field policies.

```elixir
Ash.stream!(Item, actor: actor, authorize?: true, batch_size: 100)
Native.watch_records!(Item, actor: actor)
```

The change feed emits current records. Deletes and filtered-out records are omitted. Read errors stop enumeration. Multiple updates can yield the same current version. The feed requires a non-temporal, dedicated collection, inherits the raw cursor tenancy restrictions below and omits raw event metadata. A change to a hidden field can still trigger a fresh read of a visible record. Use the result as a record refresh signal.

**Trusted backend use only.** `Native.raw_stream!(query, batch_size: 250)` lazily decodes one driver batch at a time and accepts a hint and allow_disk_use. `Native.watch!(Place, resume_after: token)` opens a change stream of `Ash.Notifier.Notification` values with operation, document key and resume token in metadata. Consume the cursor in the opening process. Save tokens after processing. Update lookup can return a later version, deletes have no data and locks can generate events. These are physical changes, including writes outside Ash. Dispatch to your chosen notifier explicitly to avoid double delivery. Both cursor APIs bypass Ash actions, loads and field policies. They reject attribute tenancy and resource base filters. Use context tenant selection for dedicated databases.

## Recoverable change feeds

For an internal worker, process the event before saving its resume position.
This example assumes `Indexer.apply_change/1` returns `:ok` after writing its
result. Handle duplicates if processing succeeded but acknowledgement failed.

```elixir
alias AshMongoDB.Feed
Item
|> Feed.resume!("catalog", operations: [:insert, :update, :replace, :delete])
|> Enum.each(fn event ->
  :ok = Indexer.apply_change(event)
  :ok = Feed.acknowledge("catalog", event)
end)
```

For a user-facing subscription, handle both record refreshes and removals.
The visible ID set is local to this subscription.

```elixir
Item
|> Feed.subscribe!(actor: actor)
|> Enum.each(fn
  {:record, item} -> UI.refresh(item)
  {:removed, key} -> UI.remove(key)
end)
```

Use `AshMongoDB.Feed.resume!(Item, "billing")` in a trusted backend. After processing each raw notification successfully, call `AshMongoDB.Feed.acknowledge("billing", notification)`. Use one consumer per name and make processing idempotent. Unacknowledged events can replay once a checkpoint exists. Checkpoints live in `__ash_checkpoints` in the same database and remain usable while the oplog retains the token. The initial subscription starts at the current time.

For user-facing changes, use `AshMongoDB.Feed.subscribe!(Item, actor: actor)`. It re-reads through Ash and emits `{:record, record}` or `{:removed, primary_key}`. A removal only references a key already delivered to this subscriber. It contains no old document and may also signal loss of visibility. The stream retains a key per visible record in memory until removal or disconnect. Rebuild state from an authorized read after reconnecting. Never expose raw resume streams to users.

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

## Storage and maintenance

* Add `ttl(expires_at: 0)` to the MongoDB section for an expiry date, or supply a positive lifetime in seconds. Migrate to create the index. Expiry deletes bypass Ash actions and reference checks.
* Validators include array and vector lengths, enum and atom values, nested map fields, numeric bounds and string lengths. MongoDB counts Unicode code points. Avoid server-side string bounds if the application counts graphemes instead.
* Run `mix ash_mongodb.squash --output priv/fresh_install` to export version-one snapshots for empty databases. Keep existing databases on their original paths. Schema locks use `__ash_schema_locks`. A process crash leaves a lock. Check for an active migrator and reconcile live indexes before manually clearing a stale lock.
* `AshMongoDB.Storage.create(Event, timeseries: %{timeField: "recorded"}, expireAfterSeconds: 86400)` and `Storage.create(Log, capped: true, size: 1048576)` provision native collections. Use stored names. Provisioning does not lift MongoDB restrictions on updates or transactions for special collections.
* `Storage.bucket(Item)` returns a driver GridFS bucket using the resource's database. Use `Mongo.GridFs.Upload` and `Mongo.GridFs.Download` as in [the storage tests](https://github.com/codyps/ash_mongodb/blob/main/test/storage_test.exs).
* `Storage.claim(Job, 30_000, filter: %{"state" => "pending"})` returns `{:ok, lease}` or `:empty`. Renew with `Storage.renew(Job, lease.token, 30_000)` and release with `Storage.release(Job, lease.token)`. The token controls the lease only. Use idempotent workers and guard business writes separately against expired claims. Reserve the field `__ash_lease` for this API.

Storage helpers are for trusted backend code. They bypass Ash actions and policies. Use a dedicated non-temporal collection and pass `tenant: tenant` for context tenancy.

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
