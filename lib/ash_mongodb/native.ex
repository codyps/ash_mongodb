defmodule AshMongoDB.Native do
  @moduledoc """
  MongoDB query stages and low-level driver streams. Only use the raw streams
  in trusted code. They bypass Ash read actions and field authorization.
  """
  alias AshMongoDB.{Connection, DataLayer, Document, Pipeline}
  alias Ash.Resource.Info

  @doc "Set index hint, batch size, disk use and read preference on an Ash query."
  def read_options(query, opts) do
    Connection.read_options(opts)
    Ash.Query.set_context(Ash.Query.new(query), %{data_layer: %{mongo_read_options: opts}})
  end

  @doc "Use a MongoDB text index. Execute the resulting query through Ash."
  def text(query, words) when is_binary(words),
    do: stage(query, %{"$match" => %{"$text" => %{"$search" => words}}})

  @doc "Sort by proximity to a GeoJSON point, optionally limiting the distance in metres."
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

  @doc "Follow a self has-many from a primary key. Depth starts at one."
  def descendants(query, relation, opts), do: stage(query, {:graph, relation, :has_many, opts})
  @doc "Follow a self belongs-to from a primary key."
  def ancestors(query, relation, opts), do: stage(query, {:graph, relation, :belongs_to, opts})

  def within_radius(query, field, {lng, lat} = point, metres)
      when is_number(metres) and metres >= 0 do
    AshMongoDB.Geometry.geometry!(point)
    stage(query, {:radius, field, [lng, lat], metres})
  end

  def within_box(query, field, {west, south}, {east, north}) when west < east and south < north do
    shape = %{
      type: "Polygon",
      coordinates: [[[west, south], [east, south], [east, north], [west, north], [west, south]]]
    }

    stage(query, {:box, field, shape})
  end

  @doc "Indexed Atlas text search. Requires a compatible Atlas Search index."
  def atlas(query, field, index, text) when is_binary(text) and is_binary(index) do
    q = Ash.Query.new(query)

    stage(q, %{
      "$search" => %{
        "index" => index,
        "text" => %{"path" => Document.field(q.resource, field), "query" => text}
      }
    })
  end

  @doc "Compute rank, dense rank, row number, running sum or running average over filtered rows."
  def window(query, name, kind, order, opts \\ []) when is_atom(name) do
    opts = Keyword.validate!(opts, [:partition_by, :field])
    q = Ash.Query.new(query)
    r = q.resource

    if get_in(q.context, [:data_layer, :mongo_window]),
      do: raise(ArgumentError, "one window per query")

    {order, dir} =
      case order do
        {field, :desc} -> {field, -1}
        {field, :asc} -> {field, 1}
        field when is_atom(field) -> {field, 1}
      end

    sort = %{Document.field(r, order) => dir}

    {acc, type} =
      case kind do
        :rank ->
          {%{"$rank" => %{}}, Ash.Type.Integer}

        :dense_rank ->
          {%{"$denseRank" => %{}}, Ash.Type.Integer}

        :row_number ->
          {%{"$documentNumber" => %{}}, Ash.Type.Integer}

        op when op in [:sum, :avg] ->
          field = Keyword.fetch!(opts, :field)
          type = Info.attribute(r, field).type

          unless type in [Ash.Type.Integer, Ash.Type.Float],
            do: raise(ArgumentError, "expected numeric window field")

          {%{
             ("$" <> to_string(op)) => "$" <> Document.field(r, field),
             "window" => %{"documents" => ["unbounded", "current"]}
           }, if(op == :avg, do: Ash.Type.Float, else: type)}
      end

    spec = %{"sortBy" => sort, "output" => %{"__ash_window" => acc}}

    spec =
      if partition = opts[:partition_by],
        do: Map.put(spec, "partitionBy", "$" <> Document.field(r, partition)),
        else: spec

    Ash.Query.set_context(q, %{data_layer: %{mongo_window: {spec, name, type}}})
  end

  @doc "Use an existing MongoDB vector search index. Requires a server supporting $vectorSearch."
  def vector(query, field, index, vector, limit, candidates, opts \\ [])
      when is_binary(index) and is_list(vector) and is_integer(limit) and limit > 0 and
             is_integer(candidates) and candidates >= limit do
    q = Ash.Query.new(query)

    if !Enum.all?(vector, &is_number/1) or vector == [] or
         Info.multitenancy_strategy(q.resource) == :attribute or Info.temporal?(q.resource),
       do:
         raise(
           ArgumentError,
           "expected numeric vector and a single-tenant, non-temporal collection"
         )

    opts = Keyword.validate!(opts, [:filter])
    prefilter = Document.dump(q.resource, opts[:filter] || [])

    unless Enum.all?(prefilter, fn {_, v} ->
             is_number(v) or is_boolean(v) or is_binary(v) or is_struct(v, BSON.ObjectId)
           end),
           do: raise(ArgumentError, "vector filters require scalar equalities")

    spec = %{
      "index" => index,
      "path" => Document.field(q.resource, field),
      "queryVector" => vector,
      "numCandidates" => candidates,
      "limit" => limit
    }

    stage(q, %{
      "$vectorSearch" => if(prefilter == %{}, do: spec, else: Map.put(spec, "filter", prefilter))
    })
  end

  defp stage(query, stage) do
    q = Ash.Query.new(query)

    if get_in(q.context, [:data_layer, :mongo_search]),
      do: raise(ArgumentError, "only one initial search stage is allowed")

    Ash.Query.set_context(q, %{data_layer: %{mongo_search: stage}})
  end

  def stages(%{search: nil}), do: []

  def stages(%{combinations: [_ | _]}),
    do: raise(ArgumentError, "search cannot be combined with set operations")

  def stages(%{resource: r, search: {:graph, relation, kind, opts}}),
    do: AshMongoDB.Graph.build(r, relation, kind, opts)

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

  def stages(%{search: %{"$vectorSearch" => _} = stage}) when map_size(stage) == 1,
    do: score(stage, "vectorSearchScore")

  def stages(%{search: %{"$search" => _} = stage}) when map_size(stage) == 1,
    do: score(stage, "searchScore")

  def stages(_), do: raise(ArgumentError, "invalid search stage")

  defp score(stage, meta), do: [stage, %{"$set" => %{"__ash_score" => %{"$meta" => meta}}}]

  @doc "Stream documents lazily with a bounded driver cursor. Does not run Ash authorization or loads."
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
             DataLayer.source(r),
             pipeline,
             opts ++ Connection.options(r, q)
           ) do
        {:error, e} ->
          raise e

        stream ->
          Stream.map(
            %{stream | opts: Keyword.delete(stream.opts, :max_time)},
            &Document.load(r, &1, extras)
          )
      end
    end)
  end

  @doc """
  Stream the current Ash-authorized record for each insert, replace or update.
  The primary read action runs with authorization enabled. Deletes and records
  hidden by a read filter are omitted. No raw event metadata is returned.
  """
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

  @doc "Open a change cursor. Enumerate in the opening process. No Ash action is replayed."
  def watch!(r, opts \\ []) do
    raw_scope!(r)

    opts =
      Keyword.validate!(opts, [
        :tenant,
        :on_resume_token,
        :resume_after,
        :start_after,
        :batch_size,
        :max_time
      ])

    if Mongo.get_session([]),
      do: raise(ArgumentError, "change streams cannot run inside a transaction")

    options =
      [full_document: "updateLookup"] ++
        Keyword.drop(opts, [:tenant, :on_resume_token]) ++ Connection.options(r, Map.new(opts))

    case Mongo.watch_collection(
           Connection.repo(r),
           DataLayer.source(r),
           [],
           opts[:on_resume_token],
           options
         ) do
      {:error, e} ->
        raise e

      cursor ->
        Stream.map(cursor, fn event ->
          doc = event["fullDocument"]

          Ash.Notifier.Notification.new(r,
            data: if(doc, do: Document.load(r, doc)),
            metadata: %{
              operation: event["operationType"],
              key: event["documentKey"],
              resume_token: event["_id"],
              tenant: opts[:tenant]
            }
          )
        end)
    end
  end

  defp raw_scope!(r) do
    if Info.multitenancy_strategy(r) == :attribute or Info.base_filter(r),
      do: raise(ArgumentError, "raw cursors require a dedicated collection or context tenant")
  end
end
