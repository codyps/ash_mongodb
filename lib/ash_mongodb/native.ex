defmodule AshMongoDB.Native do
  @moduledoc """
  MongoDB query stages and low-level driver streams. Only use the raw streams
  in trusted code. They bypass Ash read actions and field authorization.

  Use one initial search stage per query. Execute query builders with `Ash.read!/2`. See [search and reports](reports.html) and [streams](streams.html).

  See [MongoDB aggregation stages](https://www.mongodb.com/docs/manual/core/aggregation-pipeline/).
  """

  @typedoc "Longitude first, latitude second, in degrees."
  @type point :: {number(), number()}
  @typedoc "Required starting primary key in `:from`, optional depth limit and attribute equalities that restrict each hop."
  @type traversal :: [from: term(), max_depth: pos_integer(), filter: keyword()]
  @typedoc "Ranking, offset, numeric or time-based calculation performed within each partition."
  @type window_kind ::
          :rank
          | :dense_rank
          | :row_number
          | :lag
          | :lead
          | :sum
          | :avg
          | :min
          | :max
          | :stddev
          | :derivative
          | :integral
  @typedoc "Driver controls for Ash reads. Use the index name as the hint and a positive cursor batch size."
  @type read_options :: [
          hint: String.t(),
          batch_size: pos_integer(),
          comment: String.t(),
          allow_disk_use: boolean(),
          read_concern: :local | :available | :majority | :linearizable | :snapshot,
          read_preference:
            :primary | :secondary | :primary_preferred | :secondary_preferred | :nearest
        ]

  alias AshMongoDB.{Connection, DataLayer, Document, Pipeline}
  alias Ash.Resource.Info

  @typedoc "Atlas text options. Synonyms cannot be combined with fuzzy matching or autocomplete."
  @type search_options :: [
          autocomplete?: boolean(),
          fuzzy: 1 | 2,
          synonyms: String.t(),
          boost: number(),
          filter: keyword(),
          should: keyword(String.t()),
          must_not: keyword(String.t()),
          highlight?: boolean(),
          score_details?: boolean(),
          after: String.t(),
          token?: boolean(),
          prefilter_fields: [atom()]
        ]

  @typedoc "Options for indexed vector queries. Filter fields must be present in the search index."
  @type vector_options :: [filter: keyword(), prefilter_fields: [atom()], exact?: boolean()]

  @typedoc "A trailing window includes the current row. Omitting rows starts at the first row."
  @type window_options :: [
          field: atom(),
          partition_by: atom(),
          rows: pos_integer(),
          offset: pos_integer(),
          unit: :millisecond | :second | :minute | :hour | :day | :week
        ]

  @typedoc "Physical events selectable in change streams."
  @type operation :: :insert | :update | :replace | :delete | :drop | :rename | :invalidate

  @typedoc "Options for trusted streams. Use only one resume position."
  @type watch_options :: [
          tenant: term(),
          operations: [operation()],
          images: :required | :when_available,
          on_resume_token: (map() -> term()),
          resume_after: map(),
          start_after: map(),
          start_at_operation_time: BSON.Timestamp.t(),
          batch_size: pos_integer(),
          max_time: pos_integer()
        ]

  @typedoc "Authorized stream options. Pass an explicit actor, including nil for anonymous reads."
  @type record_options :: [
          actor: term(),
          tenant: term(),
          domain: module(),
          batch_size: pos_integer(),
          max_time: pos_integer(),
          resume_after: map()
        ]

  @doc """
  Set index hint, batch size, disk use and read preference on an Ash query. Use an existing index name for `:hint`. Comments must be 1 to 512 bytes.

      AshMongoDB.Native.read_options(Item, batch_size: 100, read_concern: :majority)
  """
  @spec read_options(AshMongoDB.queryable(), read_options()) :: Ash.Query.t()
  def read_options(query, opts) do
    Connection.read_options(opts)
    Ash.Query.set_context(Ash.Query.new(query), %{data_layer: %{mongo_read_options: opts}})
  end

  @doc """
  Use a MongoDB text index. Execute the resulting query through Ash. Create a text index on the collection first.

      Item |> AshMongoDB.Native.text("blue book") |> Ash.read!()
  """
  @spec text(AshMongoDB.queryable(), String.t()) :: Ash.Query.t()
  def text(query, words) when is_binary(words),
    do: stage(query, %{"$match" => %{"$text" => %{"$search" => words}}})

  @doc """
  Sort by proximity to a GeoJSON point, optionally limiting the distance in metres. Requires a geospatial index. See [MongoDB $geoNear](https://www.mongodb.com/docs/manual/reference/operator/aggregation/geoNear/).

      AshMongoDB.Native.near(Place, :location, {-73.98, 40.75}, max_distance: 500)
  """
  @spec near(AshMongoDB.queryable(), atom(), point(),
          min_distance: number(),
          max_distance: number()
        ) :: Ash.Query.t()
  def near(query, field, {lng, lat}, opts \\ [])
      when is_number(lng) and is_number(lat) and lng >= -180 and lng <= 180 and lat >= -90 and
             lat <= 90 do
    q = Ash.Query.new(query)

    geo = %{
      "near" => %{"type" => "Point", "coordinates" => [lng, lat]},
      "key" => Document.field(q.resource, field),
      "distanceField" => "__ash_distance",
      "spherical" => true
    }

    opts = Keyword.validate!(opts, [:min_distance, :max_distance])

    geo =
      Enum.reduce([min_distance: "minDistance", max_distance: "maxDistance"], geo, fn {opt, key},
                                                                                      acc ->
        case opts[opt] do
          nil -> acc
          n when is_number(n) and n >= 0 -> Map.put(acc, key, n)
          _ -> raise ArgumentError, "invalid distance"
        end
      end)

    if opts[:min_distance] && opts[:max_distance] && opts[:min_distance] > opts[:max_distance],
      do: raise(ArgumentError, "invalid distance range")

    stage(q, %{"$geoNear" => geo})
  end

  @doc """
  Follow a self has-many from a primary key. Depth starts at one. Supply `:from`. The default maximum depth is 10. A filter prunes traversal. Requires a dedicated non-temporal collection without authorizers. See [MongoDB $graphLookup](https://www.mongodb.com/docs/manual/reference/operator/aggregation/graphLookup/).

      AshMongoDB.Native.descendants(Category, :children, from: root.id, max_depth: 3)
  """
  @spec descendants(AshMongoDB.queryable(), atom(), traversal()) :: Ash.Query.t()
  def descendants(query, relation, opts), do: stage(query, {:graph, relation, :has_many, opts})

  @doc """
  Follow a self belongs-to from a primary key. The traversal limits of `descendants/3` apply in reverse.

      AshMongoDB.Native.ancestors(Category, :parent, from: leaf.id)
  """
  @spec ancestors(AshMongoDB.queryable(), atom(), traversal()) :: Ash.Query.t()
  def ancestors(query, relation, opts), do: stage(query, {:graph, relation, :belongs_to, opts})

  @doc """
  Filter to a circular area in metres without ordering by distance.

      AshMongoDB.Native.within_radius(Place, :location, {-73.98, 40.75}, 500)
  """
  @spec within_radius(AshMongoDB.queryable(), atom(), point(), number()) :: Ash.Query.t()
  def within_radius(query, field, {lng, lat} = point, metres)
      when is_number(metres) and metres >= 0 do
    AshMongoDB.Geometry.geometry!(point)
    stage(query, {:radius, field, [lng, lat], metres})
  end

  @doc """
  Pass southwest and northeast corners. West must precede east and south must precede north.

      AshMongoDB.Native.within_box(Place, :location, {-74, 40}, {-73, 41})
  """
  @spec within_box(AshMongoDB.queryable(), atom(), point(), point()) :: Ash.Query.t()
  def within_box(query, field, {west, south}, {east, north}) when west < east and south < north do
    shape = %{
      type: "Polygon",
      coordinates: [[[west, south], [east, south], [east, north], [west, north], [west, south]]]
    }

    stage(query, {:box, field, shape})
  end

  @doc """
  Indexed Atlas text search. Requires a compatible Atlas Search index. Use `highlight?: true` to request highlights or `token?: true` to obtain a continuation token. See `AshMongoDB.Atlas`.

      AshMongoDB.Native.atlas(Item, :title, "titles", "book", highlight?: true)
  """
  @spec atlas(AshMongoDB.queryable(), atom(), String.t(), String.t(), search_options()) ::
          Ash.Query.t()
  def atlas(query, field, index, text, opts \\ []) when is_binary(text) and is_binary(index) do
    q = Ash.Query.new(query)
    spec = AshMongoDB.Atlas.text(q.resource, field, index, text, opts)
    stage(q, %{"$search" => spec}, opts)
  end

  @doc """
  Add a named window. Windows run after filtering and before pagination. Read the result from `record.calculations[name]`. Supply `:field` for non-ranking functions and optionally `:partition_by`. See [MongoDB $setWindowFields](https://www.mongodb.com/docs/manual/reference/operator/aggregation/setWindowFields/).

      AshMongoDB.Native.window(Order, :position, :rank, {:amount, :desc}, partition_by: :region)
  """
  @spec window(
          AshMongoDB.queryable(),
          atom(),
          window_kind(),
          atom() | {atom(), :asc | :desc},
          window_options()
        ) :: Ash.Query.t()
  def window(query, name, kind, order, opts \\ []) when is_atom(name) do
    q = Ash.Query.new(query)
    windows = get_in(q.context, [:data_layer, :mongo_window]) || []

    if Enum.any?(windows, fn {_, _, key, _} -> key == name end),
      do: raise(ArgumentError, "duplicate window")

    win = AshMongoDB.Window.build(q.resource, name, kind, order, opts, length(windows))
    Ash.Query.set_context(q, %{data_layer: %{mongo_window: windows ++ [win]}})
  end

  @doc """
  Randomly sample filtered, distinct rows before windowing and pagination. Returns at most the requested count.

      Item |> AshMongoDB.Native.sample(3) |> Ash.read!()
  """
  @spec sample(AshMongoDB.queryable(), pos_integer()) :: Ash.Query.t()
  def sample(query, count) when is_integer(count) and count > 0 do
    Ash.Query.set_context(Ash.Query.new(query), %{data_layer: %{mongo_sample: count}})
  end

  @doc """
  Use an existing MongoDB vector search index. Requires a server supporting $vectorSearch. Pass the result limit followed by a candidate count at least as large. With `exact?: true` the server receives no candidate count. See [vector search](https://www.mongodb.com/docs/atlas/atlas-vector-search/vector-search-stage/).

      AshMongoDB.Native.vector(Item, :embedding, "similar", [0.2, 0.4, 0.1], 5, 100)
  """
  @spec vector(
          AshMongoDB.queryable(),
          atom(),
          String.t(),
          [number()],
          pos_integer(),
          pos_integer(),
          vector_options()
        ) :: Ash.Query.t()
  def vector(query, field, index, vector, limit, candidates, opts \\ [])
      when is_binary(index) and is_list(vector) and is_integer(limit) and limit > 0 and
             is_integer(candidates) and candidates >= limit do
    q = Ash.Query.new(query)

    if !Enum.all?(vector, &is_number/1) or vector == [] or
         Info.temporal?(q.resource),
       do:
         raise(
           ArgumentError,
           "expected numeric vector and a non-temporal collection"
         )

    opts = Keyword.validate!(opts, [:filter, :prefilter_fields, :exact?])
    prefilter = AshMongoDB.Atlas.scalars(q.resource, opts[:filter] || [])

    spec = %{
      "index" => index,
      "path" => Document.field(q.resource, field),
      "queryVector" => vector,
      "numCandidates" => candidates,
      "limit" => limit
    }

    spec =
      if opts[:exact?],
        do: spec |> Map.delete("numCandidates") |> Map.put("exact", true),
        else: spec

    stage(
      q,
      %{
        "$vectorSearch" =>
          if(prefilter == %{}, do: spec, else: Map.put(spec, "filter", prefilter))
      },
      opts
    )
  end

  defp stage(query, stage, opts \\ []) do
    q = Ash.Query.new(query)

    if get_in(q.context, [:data_layer, :mongo_search]),
      do: raise(ArgumentError, "only one initial search stage is allowed")

    Ash.Query.set_context(q, %{
      data_layer: %{
        mongo_search: stage,
        mongo_search_options: Keyword.take(opts, [:prefilter_fields, :token?])
      }
    })
  end

  @doc """
  Build initial stages from a compiled data layer query. To see the complete read pipeline use `AshMongoDB.pipeline/1`.

      {:ok, compiled} = Item |> AshMongoDB.Native.text("book") |> Ash.Query.data_layer_query()
      AshMongoDB.Native.stages(compiled)
  """
  @spec stages(map()) :: [map()]
  def stages(%{search: nil}), do: []

  def stages(%{combinations: [_ | _]}),
    do: raise(ArgumentError, "search cannot be combined with set operations")

  def stages(%{resource: r, search: {:graph, relation, kind, opts}} = q) do
    [first, lookup | rest] = AshMongoDB.Graph.build(r, relation, kind, opts)
    [first, put_in(lookup, ["$graphLookup", "from"], AshMongoDB.Collection.source(r, q)) | rest]
  end

  def stages(%{resource: r, search: {:radius, field, center, metres}}),
    do: [
      %{
        "$match" => %{
          Document.field(r, field) => %{
            "$geoWithin" => %{"$centerSphere" => [center, metres / 6_371_008.8]}
          }
        }
      }
    ]

  def stages(%{resource: r, search: {:box, field, shape}}),
    do: [
      %{
        "$match" => %{
          Document.field(r, field) => AshMongoDB.Geometry.condition(:geo_within, shape)
        }
      }
    ]

  def stages(%{search: %{"$match" => %{"$text" => %{"$search" => s}}} = stage}) when is_binary(s),
    do: [stage]

  def stages(%{search: %{"$geoNear" => _} = stage}) when map_size(stage) == 1, do: [stage]

  def stages(%{search: stage} = q)
      when map_size(stage) == 1 and
             (is_map_key(stage, "$vectorSearch") or is_map_key(stage, "$search")) do
    meta = if stage["$search"], do: "searchScore", else: "vectorSearchScore"

    props =
      Map.new(AshMongoDB.Atlas.metadata(q), fn {key, _, name, _} -> {key, %{"$meta" => name}} end)

    [
      AshMongoDB.Atlas.prepare(q, stage),
      %{"$set" => Map.put(props, "__ash_score", %{"$meta" => meta})}
    ]
  end

  def stages(_), do: raise(ArgumentError, "invalid search stage")

  @doc """
  Stream documents lazily with a bounded driver cursor. Does not run Ash authorization or loads. Yields records. Requires a dedicated collection or context tenant. Omit locks and loads. Batch size defaults to 250.

      Item |> AshMongoDB.Native.raw_stream!(batch_size: 50) |> Enum.take(10)
  """
  @spec raw_stream!(AshMongoDB.queryable(),
          batch_size: pos_integer(),
          hint: String.t(),
          allow_disk_use: boolean()
        ) :: Enumerable.t()
  def raw_stream!(query, opts \\ []) do
    opts = Keyword.validate!(opts, batch_size: 250, hint: nil, allow_disk_use: false)
    q = Ash.Query.new(query)
    r = q.resource
    raw_scope!(r)

    if q.lock || q.load != [] || map_size(q.calculations) > 0 || !q.valid? ||
         !is_integer(opts[:batch_size]) || opts[:batch_size] < 1,
       do:
         raise(
           ArgumentError,
           "raw streams require a valid unlocked query without loads and a positive batch size"
         )

    {:ok, compiled} = Ash.Query.data_layer_query(q)
    {pipeline, extras} = Pipeline.read(compiled)

    Stream.flat_map([nil], fn _ ->
      case Mongo.aggregate(
             Connection.repo(r),
             AshMongoDB.Collection.source(r, compiled),
             pipeline,
             opts ++ Connection.options(r, q)
           ) do
        {:error, e} ->
          raise e

        stream ->
          Stream.map(
            %{stream | opts: Keyword.delete(stream.opts, :max_time)},
            &AshMongoDB.Collection.tag(Document.load(r, &1, extras), compiled)
          )
      end
    end)
  end

  @doc """
  Stream the current Ash-authorized record for each insert, replace or update.
  The primary read action runs with authorization enabled. Deletes and records
  hidden by a read filter are omitted. No raw event metadata is returned. Pass an actor. Use `AshMongoDB.Feed.subscribe!/2` for removal events.

      Item |> AshMongoDB.Native.watch_records!(actor: actor) |> Enum.take(1)
  """
  @spec watch_records!(Ash.Resource.t(), record_options()) :: Enumerable.t()
  def watch_records!(r, opts) do
    opts =
      Keyword.validate!(opts, [:actor, :tenant, :domain, :batch_size, :max_time, :resume_after])

    actor = Keyword.fetch!(opts, :actor)
    if Info.temporal?(r), do: raise(ArgumentError, "change feed requires a non-temporal resource")

    read =
      [actor: actor, authorize?: true, not_found_error?: false] ++
        Keyword.take(opts, [:tenant, :domain])

    r
    |> watch!(Keyword.drop(opts, [:actor, :domain]))
    |> Stream.flat_map(fn
      %{data: nil} ->
        []

      %{data: row, metadata: %{operation: op}} when op in ["insert", "replace", "update"] ->
        id = Map.take(row, Info.primary_key(r))

        case Ash.get!(r, id, read) do
          nil -> []
          record -> [record]
        end

      _ ->
        []
    end)
  end

  @doc """
  Open a raw physical change stream for trusted backend consumers. Yields Ash notifications. Choose at most one of `:resume_after`, `:start_after` and `:start_at_operation_time`. Open outside a session. See [change streams](https://www.mongodb.com/docs/manual/changeStreams/).

      Item |> AshMongoDB.Native.watch!(operations: [:insert]) |> Enum.take(1)
  """
  @spec watch!(Ash.Resource.t(), watch_options()) :: Enumerable.t()
  def watch!(r, opts \\ []) do
    raw_scope!(r)
    AshMongoDB.ChangeStream.open(r, DataLayer.source(r), opts)
  end

  @doc """
  Watch an entire database as raw change documents. Includes other collections and internal writes. Use only in trusted workers with access to the entire database.

      Item |> AshMongoDB.Native.watch_database!(operations: [:delete]) |> Enum.take(1)
  """
  @spec watch_database!(Ash.Resource.t(), watch_options()) :: Enumerable.t()
  def watch_database!(r, opts \\ []) do
    raw_scope!(r)
    AshMongoDB.ChangeStream.open(r, 1, opts)
  end

  defp raw_scope!(r) do
    if Info.multitenancy_strategy(r) == :attribute or Info.base_filter(r),
      do: raise(ArgumentError, "raw cursors require a dedicated collection or context tenant")
  end
end
