# Ash data layer comparison

Use disposable, local databases and a MongoDB replica set. The runner creates a random collection and table, then drops both after the run. From this directory run

```sh
mix deps.get
export POSTGRES_URL=postgres://postgres:postgres@localhost:5432/bench
export MONGODB_URL='mongodb://127.0.0.1:27019/ash_bench?replicaSet=rs0'
ROWS=10000 SAMPLES=200 ERL_FLAGS="+S 4" mix run run.exs
```

Use a multiple of 10 starting at 1,000. Each backend receives the same integer keys, ten equal buckets, and scores. MongoDB and PostgreSQL have primary keys and a compound bucket/id index. ETS uses Ash's private in-process table. The runner rotates backend order, discards ten warmups per workload, times complete Ash calls with one client and checks results outside the timer. The increment uses a stale input struct to verify atomic changes against stored values. The final bulk workload grows each dataset by 25 records per iteration, including warmups. Rates count calls per second, including one call per batch.

## Local results

Median microseconds per Ash call. Lower is faster. See [1,000 rows](1000.csv) and [10,000 rows](10000.csv) for p95 and rates.

| Starting rows | Operation | MongoDB | Postgres | ETS |
|---:|---|---:|---:|---:|
| 1,000 | Get by ID | 548 | 220 | 1300 |
| 1,000 | Filter, sort, load 25 doubles | 890 | 365 | 1426 |
| 1,000 | Filtered count | 557 | 227 | 1283 |
| 1,000 | Atomic increment | 1604 | 883 | 1383 |
| 1,000 | Insert 25 and return records | 2687 | 1114 | 371 |
| 10,000 | Get by ID | 882 | 342 | 12193 |
| 10,000 | Filter, sort, load 25 doubles | 1233 | 477 | 12032 |
| 10,000 | Filtered count | 1119 | 467 | 11943 |
| 10,000 | Atomic increment | 1881 | 1015 | 12018 |
| 10,000 | Insert 25 and return records | 2227 | 990 | 309 |

One run per size, 200 measured samples per cell on a shared AMD Ryzen 9 9955HX host, four BEAM schedulers, Elixir 1.18.4, OTP 27, Ash 3.42.1, ash_postgres 2.16.0, PostgreSQL 16.4 and MongoDB 7.0.14 (single-node replica set). Both servers ran on loopback with default durability. ETS is volatile. These results describe Ash's execution paths and include framework and driver overhead. They don't predict raw ETS lookup speed, concurrent throughput or replicated production latency.
