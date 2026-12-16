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
