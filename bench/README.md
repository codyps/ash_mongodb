# Ash data layer comparison

Use disposable, local databases and a MongoDB replica set. The runner creates a random collection and table, then drops both after the run. From this directory run

```sh
mix deps.get
export POSTGRES_URL=postgres://postgres:postgres@localhost:5432/bench
export MONGODB_URL='mongodb://127.0.0.1:27019/ash_bench?replicaSet=rs0'
ROWS=10000 SAMPLES=200 ERL_FLAGS="+S 4" mix run run.exs
```

Use a multiple of 10 starting at 1,000. Each backend receives the same integer keys, ten equal buckets, and scores. MongoDB and PostgreSQL have primary keys and a compound bucket/id index. ETS uses Ash's private in-process table. The runner rotates backend order, discards ten warmups per workload, times complete Ash calls with one client and checks results outside the timer. The increment uses a stale input struct to verify atomic changes against stored values. The upsert updates an existing primary key. The bulk insert workload grows each dataset by 25 records per iteration, including warmups. Atomic updates then increment the same 25 rows per iteration. Atomic destroys remove each inserted batch once. All three bulk operations return records. The runner checks the final row count and stored values. Rates count calls per second, including one call per batch.

The relationship workload uses a self-join. It filters two candidate parents by ID and uses `exists(members, score == 993)` to select the one matching parent. It runs at 1,000 rows by default. Our attempted 10,000-row comparison took over a minute for the first few warmups, so we stopped it and have no measured result for that cell. Set `LARGE_JOIN=1` to include this workload above 1,000 rows on all three adapters.

## Local results

Median microseconds per Ash call. Lower is faster. See [1,000 rows](1000.csv) and [10,000 rows](10000.csv) for 95th percentiles and rates.

| Starting rows | Operation | MongoDB | Postgres | ETS |
|---:|---|---:|---:|---:|
| 1,000 | Get by ID | 574 | 239 | 1337 |
| 1,000 | Filter, sort, load 25 doubles | 997 | 391 | 1477 |
| 1,000 | Filtered count | 682 | 333 | 1317 |
| 1,000 | Relationship exists | 1780 | 840 | 15709 |
| 1,000 | Upsert on conflict | 1380 | 777 | 1326 |
| 1,000 | Atomic increment | 1620 | 855 | 1425 |
| 1,000 | Insert 25 | 2564 | 1103 | 373 |
| 1,000 | Atomic update 25 | 4144 | 1212 | 11480 |
| 1,000 | Atomic destroy 25 | 2803 | 1057 | 5913 |
| 10,000 | Get by ID | 1097 | 518 | 12685 |
| 10,000 | Filter, sort, load 25 doubles | 1568 | 587 | 12700 |
| 10,000 | Filtered count | 1186 | 459 | 12128 |
| 10,000 | Upsert on conflict | 1852 | 991 | 12219 |
| 10,000 | Atomic increment | 2284 | 1186 | 12409 |
| 10,000 | Insert 25 | 2432 | 1023 | 310 |
| 10,000 | Atomic update 25 | 4236 | 1354 | 27786 |
| 10,000 | Atomic destroy 25 | 3007 | 1200 | 17766 |

The table uses one run per size on adapter commit `cf86d24`, 200 measured samples per cell on a shared AMD Ryzen 9 9955HX host, four BEAM schedulers, Elixir 1.18.4, OTP 27, Ash 3.42.1, ash_postgres 2.16.0, PostgreSQL 16.4 and MongoDB 7.0.14 (single-node replica set). Both servers ran on loopback with default durability. ETS is volatile. These results describe Ash's execution paths and include framework and driver overhead. They don't predict raw ETS lookup speed, concurrent throughput or replicated production latency.

### Variation

The [earlier runs](baseline/) cover five workloads. The original CSVs used the adapter at `928b248`. The `instrumented-` files used `fba8e99`. At 10,000 rows the median lookup changed from 882 to 1,343 µs for MongoDB, from 342 to 505 µs for PostgreSQL, and from 12,193 to 28,569 µs for ETS. Host load varied between runs. Use comparisons within a run and repeat on your deployment hardware before drawing conclusions about a code change.

## Concurrent workloads

Set `CLIENTS=4 ROWS=1000 SAMPLES=200` to run four workers, 200 calls per worker, on a shared ETS table and the same database configurations as above. Each worker reads or increments its own key, then all workers increment the same key. The runner checks persisted totals after every workload and reports missing increments separately from errors. Effective throughput counts stored increments or successful reads per second of elapsed wall time. Percentiles describe successful calls, including acknowledgements that failed to persist on ETS. The BEAM memory column is approximate peak VM growth sampled every 10 ms, excluding database servers. Workers start together without discarded warmups. Adapter order is fixed, so repeat runs before comparing small differences.

In [the tracked run](concurrent.csv), 800 contended increments produced 800 stored changes on MongoDB and PostgreSQL. Shared Ash ETS acknowledged 800 and stored 793. With [TRACK_UPDATES=0](concurrent-fast.csv), the corresponding totals were 800, 800 and 796. Only MongoDB changes configuration. The two runs measured 294 and 744 effective MongoDB increments per second respectively. The [serial rerun](returning-10000.csv) includes the optimized returning writes and guard backoff on the same local hardware, with 10,000 starting rows. Timings are observations from individual runs.

Set `PROPERTIES=32` for reproducible StreamData comparisons on all three
backends. Each case generates an intersection, union or negated filter,
compares count, min, max, ordered offset results, calculated values and
up to two keyset pages, then applies a signed atomic increment to a range
of IDs. Returned and stored values must match the arithmetic result. The
inverse update restores the fixture before the next case or shrink attempt.
CI runs these checks before timing. Raise the run count for longer tests.
Set `DEEP_JOIN=1` to measure a nested two-hop existence test. Start at 1,000 rows, since Ash ETS can materialize large intermediate results.
Use `DEEP_JOIN=db` for a separate two-hop run on MongoDB and PostgreSQL when the ETS workload is too expensive.

## Relationship and contention results

[The 10,000-row run](9d9ce5c/10000.csv) on `9d9ce5c` used 200 samples, 100 generated comparisons and `DEEP_JOIN=db`. Median latency in milliseconds was

| Operation | MongoDB | AshPostgres | Ash ETS |
| --- | ---: | ---: | ---: |
| Get | 0.961 | 0.449 | 12.654 |
| Page | 1.738 | 0.652 | 12.813 |
| Two-hop exists | 2.557 | 0.801 | skipped |
| Upsert | 2.050 | 1.036 | 12.229 |
| Insert 25 | 3.296 | 1.086 | 0.318 |
| Atomic update 25 | 4.958 | 1.441 | 28.550 |
| Atomic destroy 25 | 3.459 | 1.227 | 18.115 |

The [smaller two-hop run](9d9ce5c/deep-e12d9b7.csv) on `e12d9b7` used 1,000 rows and ten samples per cell. Medians were 3.517 ms for MongoDB, 1.600 ms for PostgreSQL and 3,075.258 ms for ETS. Integer throughput rounds the ETS cell to zero. The high cost prompted skipping that cell at 10,000 rows.

With four clients contending on a single record, MongoDB persisted all 800 increments at [319/s with tracking](9d9ce5c/tracked.csv) and [676/s without tracking](9d9ce5c/untracked.csv). PostgreSQL persisted all 800 in each run at 2,039/s and 1,880/s. ETS acknowledged all increments and missed 14 and 7 respectively. Only MongoDB changed configuration between runs.

## MongoDB document workloads

From the library root, use a disposable replica set and run

```sh
MIX_ENV=test ROWS=1000 WIDTH=32 SAMPLES=100 mix run bench/native.exs
MIX_ENV=test ROWS=1000 WIDTH=512 SAMPLES=30 mix run bench/native.exs
```

The script creates a random collection, inserts a binary tree with arrays and regular timestamps, checks every result, skips five warmups per case and drops the collection after use. The default server is the local replica set on port 27019. Override with `MONGODB_URL`. Use 31 to 10,000 rows.

[Before](native-baseline.csv) uses adapter `441179a`. [After](native.csv) adds the scalar equality optimization. On the same MongoDB 7.0.14 host with four BEAM schedulers, the same-element count across 1,000 documents took 16.022 ms versus 2.005 ms median for width 32 and 165.015 ms versus 19.394 ms for width 512. Every document matched at its last element. These runs had no array index.

At width 32 the later run took 1.069 ms median for four graph levels, 1.721 ms for five-minute buckets and 0.661 ms for direct grouped sums. The authorized grouped report took 68.335 ms. It reads projected Ash records and sends authorized values to MongoDB for aggregation. Direct grouping skips that transfer and Ash action handling. Compare only within similar environments. These MongoDB-specific workloads are separate from the three-adapter benchmark.

## Indexed standalone aggregates

Run the same script against both versions with a disposable replica set.

```sh
ERL_FLAGS="+S 4" MIX_ENV=test AGGREGATES=1 ROWS=10000 WIDTH=2 SAMPLES=500 mix run bench/native.exs
```

The filter matches 1,000 rows using a compound index on `bucket` and `_id`.
The first-value query sorts by ascending ID and returns the score. Each
sample checks the result. These are standalone aggregates, separate from
relationship `exists()` filters in the serial suite.

The table gives the median of each percentile in microseconds across
[three runs per revision](aggregate-runs.csv) on MongoDB 7.0.14. We alternated
the order of each pair and used the same script on both revisions.

| Operation | 933490a p50 | Optimized p50 | 933490a p95 | Optimized p95 |
| --- | ---: | ---: | ---: | ---: |
| Count | 570 | 532 | 659 | 663 |
| Exists | 560 | 341 | 748 | 365 |
| First | 1,439 | 579 | 2,003 | 706 |

The adapter removes a redundant always-true match. Independent first and
exists aggregates stop after the first qualifying row. Groups shared with
other aggregates still see every qualifying row. Count timings overlap
between revisions, so these runs do not establish a consistent count speedup.

## Atlas search

From the library root on a disposable Atlas Local database, run

```sh
MIX_ENV=test MONGODB_URL='mongodb://127.0.0.1:27189/ash_vector?directConnection=true' mix run bench/atlas.exs
```

The script seeds a temporary collection with 1,000 rows, builds a text and a 16-dimensional vector index, then measures 50 samples per operation after five warmups. It verifies ten distinct matches per operation, the term in text results and the closest exact vector. Hybrid ranking includes two separate authorized reads and Elixir fusion. Timings exclude provisioning and indexing. CI prints p50 and p95 microseconds in the Atlas Local job. Set `ROWS` (at least 200) and `SAMPLES` for larger runs.

## Repeatable regression checks

The `0.2.1/` snapshot uses tag `v0.2.1`, 1,000 rows, 100 samples,
four BEAM schedulers, MongoDB 7.0.14 and PostgreSQL 16.4. The serial run includes
32 generated comparisons and a two-hop join on the databases. The concurrent
run uses four clients with update tracking enabled. Native arrays have width 32.

From the repository root, fetch locked dependencies there and in `bench/`,
export both database URLs as above, and run the following on an idle machine.

```sh
ERL_FLAGS="+S 4" bash bench/snapshot.sh /tmp/candidate
python3 bench/compare.py bench/0.2.1 /tmp/candidate
```

Compare on the same host with the same database settings. Each change is
relative to the earlier value. Lower latency and higher throughput are better.
Add `--fail-above 20` to exit nonzero on a MongoDB latency increase or
throughput loss over 20%. Repeat noisy results before drawing conclusions.
Missing MongoDB increments or command errors fail the comparison regardless
of threshold. The ETS workload reports missed increments separately.

For repeated measurements, run the same snapshot command again with
`/tmp/candidate/run-2` and `/tmp/candidate/run-3` as the output directories.
The comparator takes the median of each metric across the base directory
and its `run-*` directories. CI checks results and the comparison tool.
Timing thresholds are opt-in because shared runners vary.

## v0.3.0 release results

The [v0.3.0 snapshot](0.3.0/) uses the same host, database versions,
1,000-row fixtures and timing settings as the [v0.2.1 snapshot](0.2.1/).
Each cell is the median of three p50 values in microseconds. The Postgres
and ETS columns use the release runs. A dash indicates an unmeasured case.

| Workload | MongoDB 0.2.1 | MongoDB 0.3.0 | AshPostgres | Ash ETS |
| --- | ---: | ---: | ---: | ---: |
| Get | 508 | 483 | 201 | 1,288 |
| Page | 1,012 | 902 | 359 | 1,412 |
| Count | 559 | 498 | 208 | 1,271 |
| One-hop exists | 1,473 | 1,644 | 612 | 15,815 |
| Two-hop exists | 1,271 | 1,266 | 439 | — |
| Upsert | 1,524 | 1,474 | 755 | 1,294 |
| Tracked increment | 2,044 | 1,618 | 820 | 1,387 |
| Create 25 | 3,131 | 3,158 | 1,102 | 380 |
| Update 25 | 2,926 | 2,708 | 997 | 6,582 |
| Destroy 25 | 2,501 | 2,283 | 914 | 3,604 |
| Authorized grouping | 66,839 | 856 | — | — |

Four clients incrementing one record reached 510 effective operations per
second on MongoDB, up from 316. Postgres reached 1,881 and ETS reached
2,625. MongoDB and Postgres retained all 1,200 increments across the three
runs. ETS missed 17. One-hop exists p50 increased 11.6% and upsert p95
increased 14.2%. Reproduce the comparison, including slower results, with
`python3 bench/compare.py bench/0.2.1 bench/0.3.0`. The generated correctness
checks before the timing loop were expanded for this release.

## v0.2.1 versus dd6f27b

These are medians of three runs on the same host. Values are serial p50
latencies in microseconds. The Postgres and ETS columns come from the
candidate runs. A dash means the workload was not measured for that adapter.

| Workload | MongoDB v0.2.1 | MongoDB dd6f27b | AshPostgres | Ash ETS |
| --- | ---: | ---: | ---: | ---: |
| Get | 508 | 489 | 225 | 1,289 |
| Page | 1,012 | 1,117 | 373 | 1,416 |
| Count | 559 | 736 | 269 | 1,301 |
| One-hop exists | 1,473 | 1,550 | 618 | 15,711 |
| Two-hop exists | 1,271 | 1,242 | 370 | — |
| Upsert | 1,524 | 1,250 | 785 | 1,305 |
| Tracked increment | 2,044 | 1,527 | 832 | 1,384 |
| Create 25 | 3,131 | 3,071 | 1,088 | 375 |
| Update 25 | 2,926 | 3,281 | 1,076 | 6,750 |
| Destroy 25 | 2,501 | 2,186 | 895 | 3,657 |
| Authorized grouping | 66,839 | 856 | — | — |

With four clients incrementing one record, MongoDB went from 316 to 512
effective operations per second. Postgres reached 2,025 and ETS reached
2,736. Across the three candidate runs, MongoDB and Postgres each retained
all 1,200 increments. ETS missed 20.

The separate `fanout.exs` benchmark uses the same script on both revisions.
With 1,000 grandchildren, two-hop exists took 1,380 µs for a first match,
1,889 µs for a last match and 1,831 µs for no match, down 41%, 19% and 20%.

The optional 20% regression check flags count p50 (+32%) and depth-four
graph traversal p95 (+25%). Postgres count p50 also rose 34%, so these runs
cannot isolate the cause. One-hop exists and update-25 p95 rose 15% and 12%.
Upsert p95 rose 3.5% despite the lower median. Reproduce the full comparison
with `python3 bench/compare.py bench/0.2.1 bench/dd6f27b`.

## Returning bulk updates and graph traversal

Run this script on both revisions from the library root with a disposable
replica set. Use at least 35 rows.

```sh
ERL_FLAGS="+S 4" MIX_ENV=test BULK_GRAPH=1 ROWS=1000 WIDTH=32 SAMPLES=300 mix run bench/native.exs
```

The update increments 25 scores in one atomic action with tracking and
returned records. Each row also contains 32 embedded items. The traversal
selects IDs from four levels of a binary tree. After every sample the script
checks all 25 IDs, scores and outcomes or all 30 node IDs and one-based depths.
Five warmups per operation are excluded.

These are medians of each percentile in microseconds from [four alternating
pairs](bulk-graph-runs.csv) on MongoDB 7.0.14. The optimized revision is
`6c11410`. Use the new script on both revisions.

| Operation | b97dc21 p50 | Optimized p50 | b97dc21 p95 | Optimized p95 |
| --- | ---: | ---: | ---: | ---: |
| Update 25 with returned records | 3,992.5 | 3,222.5 | 4,990 | 4,797.5 |
| Four-level graph traversal | 979 | 868.5 | 1,347.5 | 1,203.5 |

The update can reuse the transaction's original documents instead of
reading the entire batch again. Graph reads that immediately select fields
after traversal project directly from each unwound node. Queries with
further pipeline stages keep the full intermediate documents.

The [original three-adapter update25 workload](update25-runs.csv) uses
smaller records with three scalar attributes. Four pairs of 100 samples
each on 1,000 rows gave the following results in microseconds.

| Adapter | b97dc21 p50 | 6c11410 p50 | b97dc21 p95 | 6c11410 p95 |
| --- | ---: | ---: | ---: | ---: |
| MongoDB | 3,430.5 | 3,485 | 4,571 | 4,575 |
| AshPostgres | 1,086 | 1,126 | 1,430.5 | 1,501.5 |
| Ash ETS | 6,876 | 6,965 | 7,890.5 | 9,454 |

MongoDB p50 rose 1.6% and p95 rose 0.1% on these smaller records.
Run-to-run variation exceeded those differences. These measurements
do not establish an improvement for the smaller workload.

## Compound keyset pagination

Use the same script on each revision with a disposable replica set.

```sh
ERL_FLAGS="+S 4" MIX_ENV=test ROWS=10000 SAMPLES=100 mix run bench/keyset.exs
```

Export `MONGODB_URL` before running. The script creates a compound index on
`rank` and `_id`, with ties every 17 records. It takes an Ash cursor from ID
9,000, reads ten records on either side and checks all returned IDs. The
timings cover the Ash reads after five warmups. The plan counts come from
separate execution stats for the corresponding cursor predicate, sort and
limit of 11. Ash requests one extra row to detect another page.

Medians across [four pairs of runs](keyset-runs.csv) on MongoDB 7.0.14
with alternating run order are shown below. Latencies are microseconds.

| Direction | Revision | Keys examined | Documents examined | p50 | p95 |
| --- | --- | ---: | ---: | ---: | ---: |
| After | b3fec02 | 9,011 | 9,011 | 16,341 | 17,698.5 |
| After | Optimized | 11 | 11 | 774.5 | 1,008.5 |
| Before | b3fec02 | 1,012 | 1,012 | 5,670.5 | 6,979 |
| Before | Optimized | 11 | 11 | 768 | 886.5 |

Results depend on cursor position, index order and data distribution.

## Sorted counts and aggregate summaries

From the library root with a disposable replica set, run the same script on
both revisions. Export `MONGODB_URL` first to override the default server.

```sh
ERL_FLAGS="+S 4" MIX_ENV=test STATS=1 ROWS=10000 WIDTH=2 SAMPLES=50 mix run bench/native.exs
```

These are standalone Ash aggregate requests. The first counts a query sorted
by descending score. The second adds distinct selection on ten buckets.
The third requests sum, minimum, maximum and average of score together.
The benchmark verifies every result and excludes five warmups per workload.

Medians of the individual percentiles across [four pairs of runs](stats-runs.csv)
on MongoDB 7.0.14 are shown in microseconds. Run order alternated within pairs.

| Workload | 8028cd0 p50 | Optimized p50 | 8028cd0 p95 | Optimized p95 |
| --- | ---: | ---: | ---: | ---: |
| Count a sorted query | 7,606.5 | 1,302 | 8,632.5 | 1,862 |
| Count distinct buckets | 7,980.5 | 3,835.5 | 8,916 | 4,656.5 |
| Four statistics together | 13,723.5 | 4,885 | 14,483.5 | 5,632.5 |

Ash already strips the sort for ordinary page totals. The sorted count
measurement applies when the caller passes a sorted query to `Ash.count!`.
