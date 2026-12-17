# Search and reports

See the [MongoDB manual on geospatial queries](https://www.mongodb.com/docs/manual/geospatial-queries/).

## Native MongoDB queries and streams

Use `AshMongoDB.ObjectId` with `default: &Mongo.object_id/0` for a BSON primary key. It accepts 24-character hexadecimal IDs and returns BSON structs. Use `AshMongoDB.Point` for GeoJSON points, including coordinate tuples in longitude, latitude order. See [the Place resource](https://github.com/codyps/ash_mongodb/blob/main/test/resources.exs) for text and 2dsphere indexes.

```elixir
alias AshMongoDB.Native
Native.text(Place, "river") |> Ash.read!()
Native.near(Place, :point, {-73.98, 40.75}, max_distance: 500) |> Ash.read!()
Native.vector(Item, :embedding, "similar", vector, 10, 100) |> Ash.read!()
```

Proximity results include `record.calculations.distance_meters`. Indexed vector search requires a compatible server and an existing vector index. It retrieves candidates before outer Ash filters, which can reduce the result count. It excludes temporal resources. Attribute tenants require an indexed tenant filter. These initial stages cannot be combined with one another or set operations.

## Search indexes and windows

Use `AshMongoDB.SearchIndex.create(Place, "titles", :search, %{mappings: %{dynamic: true}})` in a deployment step outside transactions. Manage definitions with `list/1`, `update/3` and `drop/2`. Builds are asynchronous. Wait for readiness before routing traffic. [Live Atlas tests](https://github.com/codyps/ash_mongodb/blob/main/test/vector_index_test.exs) show both index kinds.

```elixir
alias AshMongoDB.Native
Native.atlas(Place, :title, "titles", "river") |> Ash.read!()
Native.vector(Measurement, :embedding, "emb", [1.0, 0.0], 5, 50, filter: [amount: 2]) |> Ash.read!()
Native.window(Item, :running, :sum, :id, field: :amount, partition_by: :group_id) |> Ash.read!()
```

Atlas results expose `record.calculations.search_score`. Vector prefilters use scalar equalities on fields configured as filters in the index. Outer Ash filters still apply. A window runs over filtered, distinct rows before final ordering and pagination. Use `:rank`, `:dense_rank`, `:row_number`, `:sum` or `:avg`. Specify final ordering separately. Select fields in trusted application code and only expose derived values the caller may see.

For reviewed deployment scripts, use `AshMongoDB.SearchIndex.migrate(Place, "titles", :search, before, target)`. Pass `nil` for absence and use the server's string-keyed `latestDefinition` format. The collection lock serializes cooperating migrators. The operation skips matching definitions and rejects unexpected drift. Wait for Atlas to report the new definition and readiness before the next operation. For rollback, use the observed deployed definition as the expected value and the previous definition as the target.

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
