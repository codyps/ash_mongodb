# Transactions and tests

See the [MongoDB manual on transactions](https://www.mongodb.com/docs/manual/core/transactions/).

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

## Driver options on Ash operations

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

## Diagnosing failures

Call `AshMongoDB.error_hint(error)` on a driver error for a value-free
explanation. Unknown failures return `nil`. The operation stop event also
includes `:hint` on returned errors. A conflict may warrant retrying the whole
transaction if its effects are safe to repeat. For an unknown commit result,
check the outcome first. The original transaction error retains driver labels.

[Document validation](https://www.mongodb.com/docs/manual/core/schema-validation/)
failures become Ash change errors. When MongoDB includes property details the
adapter maps public, unprotected, non-sensitive stored fields back to attributes.
Check the live validator and BSON types when the server omits field details.
