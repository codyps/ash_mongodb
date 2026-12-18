# Changelog

## Unreleased

- Use `AshMongoDB.previous_record/1` to read the stored attributes before a tracked write.
- **Behavior change** — previous values now default to all selected, authorized attributes, including private and sensitive fields. Review logging of extracted maps. Existing `previous_values([...])` lists still limit capture. Use `previous_values([])` to opt out.
- Changed fields and snapshots follow Ash field policies on the returned record. Reauthorizing a record with `Ash.load/3` also scrubs retained write metadata.

## 0.4.0

### Upgrading from 0.3.0

Use `{:ash_mongodb, "~> 0.4.0"}` and run `mix deps.update ash_mongodb`.
No data migration is required. If you match on MongoDB validation error
code 121, handle Ash invalid attribute or invalid changes errors instead.
Transaction conflicts retain their driver labels for retry handling.

### Query tools and diagnostics

- Call `AshMongoDB.Indexes.recommend/2` to suggest compound keys from
  filters and sort order. Pass `keyset?: true` to include the stable sort.
- Inspect standalone aggregates with `AshMongoDB.aggregate_pipeline/2`
  and atomic updates or destroys with `AshMongoDB.write_plan/2`.
  These previews can include literal values and skip authorization.
- Use `AshMongoDB.error_hint/1` to diagnose transaction failures.
  Validator errors omit rejected values and unsupported expressions
  include guidance on how to rewrite the query.

### Deployment and documentation

- Preview migrations and rollbacks with `--dry-run`. Review proposed index
  builds, replacements, validator changes, ownership conflicts and current
  collection sizes before deploying.
- Fixed the broken analytics link in the HexDocs API reference. CI now
  checks generated pages and anchors.

## 0.3.0

### Upgrading from 0.2.1

Change the dependency to `{:ash_mongodb, "~> 0.3.0"}` and run
`mix deps.update ash_mongodb`. No data migration is required. Review
compound indexes for frequently paginated queries. The supported Ash
dependency remains `~> 3.42.1`.

### Queries and reporting

- Compound keyset cursors and eligible scalar comparisons now use native
  MongoDB predicates. The query guide shows how to match a compound index
  to the requested order.
- Plain counts and existence checks skip unnecessary attribute sorting.
  Compatible standalone statistics share a single group. Independent
  first and exists aggregates can stop at the first qualifying row.
- Eligible authorized reports run in MongoDB through Ash aggregate
  authorization. Use `execution: :projected` to request the previous
  projected-read path or `execution: :server` to require server execution.
  Automatic mode retains the projected fallback for field policies, read
  callbacks and other queries requiring record checks.
- Multi-hop existence filters can stop at a matching descendant. Simple
  recursive reads project selected fields directly from graph nodes.

### Writes

- Exact integer increments and decrements can return tracked outcomes in
  one command. Literal upserts avoid redundant BSON conversions.
- Returning bulk updates reuse the original documents for eligible small
  batches. Larger cursors retain IDs and changed fields. Joined updates
  freeze assignments before writing and can reload originals in chunks.
  Temporal and integrity checks may still need full original documents.

### Verification

- Expanded the cross-adapter test generator to exercise filters, aggregates,
  pagination and atomic changes against AshPostgres and ETS.
- Added MongoDB 8 integration coverage alongside MongoDB 7 and a CI job
  resolving the latest compatible Ash dependency.
- Added [repeatable benchmarks and raw results](https://github.com/codyps/ash_mongodb/tree/v0.3.0/bench).
