defmodule AshMongoDB.DataLayer do
  @moduledoc """
  Ash data layer for resources stored in a MongoDB replica set.

  Set `data_layer: AshMongoDB.DataLayer` on the resource. Use Ash actions for reads and writes.
  The callback implementations follow `Ash.DataLayer`.

      mongodb do
        repo MyApp.Mongo
        collection "items"
        indexes [[name: "by_title", key: [title: 1]]]
      end

  ## Resource options

  | Option | Value and effect |
  | --- | --- |
  | `repo` | Required named Mongo topology, for example `MyApp.Mongo`. |
  | `collection` | Required collection name as a string. |
  | `collections` | Named alternatives to the default collection. See `AshMongoDB.Collection`. |
  | `collection_options` | Native creation options passed to `AshMongoDB.Storage.provision/2`. |
  | `indexes` | List of driver definitions with unique names and ordered keys using stored field names. |
  | `ttl` | Date attribute and expiry in seconds, for example `[expires_at: 0]`. |
  | `wildcard_indexes` | Map index names to attributes or `:all_fields`, for example `[metadata_keys: :metadata]`. |
  | `identity_collations` | Keyword list of identity names and collations. Use strength 1 or 2. |
  | `check_constraints` | Named document-local Ash expressions. See `AshMongoDB.Validator`. |
  | `validate_documents?` | Include JSON Schema in generated migrations. Defaults to false. |
  | `track_updates?` | Attach update metadata. Defaults to true. |
  | `previous_values` | Optional capture limit. Defaults to all visible selected attributes. An empty list disables previous records. |
  | `prefer_transaction?` | Prefer Ash transactions for actions. Defaults to true. |
  | `write_retry_seconds` | Nonnegative retry budget for adapter writes. Defaults to application configuration or zero. |
  | `references` | List of belongs-to relationships to check during writes. |
  | `reference_messages` | Keyword list of custom messages keyed by relationship name. |
  | `reference_fields` | Additional child-to-parent attribute pairs for composite references. |
  | `on_update` | Parent relationship actions for mutable identity changes. Defaults to `:restrict`. |
  | `on_delete` | Map direct relationships to `:restrict`, `:nilify` or `:cascade`. Cascades bypass child actions. |
  | `read_model` | Set `:source`, `:mode` and `:pipeline` for `AshMongoDB.ReadModel`. |
  | `document_upgrades` | Append one list of update stages per format version. See `AshMongoDB.Versioning`. |
  | `shard_key` | Ordered keyword list of attribute names and `1` or `:hashed`. See `AshMongoDB.Sharding`. |

  See [deployment](deployment.html) before applying changes. Declaring options does not provision the database.

  See [MongoDB indexes](https://www.mongodb.com/docs/manual/core/indexes/).
  """

  @behaviour Ash.DataLayer
  alias AshMongoDB.{Pipeline, Document, Connection, Operation, WriteResult, Temporal, Integrity}
  alias Ash.Resource.Info
  alias AshMongoDB.Collection
  alias Ash.Actions.Helpers.Bulk

  @mongo %Spark.Dsl.Section{
    name: :mongodb,
    schema: [
      repo: [type: :atom, required: true],
      collection: [type: :string, required: true],
      collections: [type: :keyword_list, default: []],
      collection_options: [type: :keyword_list, default: []],
      document_upgrades: [type: {:list, {:list, {:map, :string, :any}}}, default: []],
      shard_key: [type: :keyword_list, default: []],
      track_updates?: [type: :boolean, default: true],
      check_constraints: [type: :keyword_list, default: []],
      validate_documents?: [type: :boolean, default: false],
      identity_collations: [type: :keyword_list, default: []],
      prefer_transaction?: [type: :boolean, default: true],
      write_retry_seconds: [type: :non_neg_integer],
      reference_messages: [type: :keyword_list, default: []],
      read_model: [type: :keyword_list],
      reference_fields: [type: :keyword_list, default: []],
      on_update: [type: :keyword_list, default: []],
      references: [type: {:list, :atom}, default: []],
      on_delete: [type: :keyword_list, default: []],
      previous_values: [type: {:list, :atom}],
      ttl: [type: :keyword_list, default: []],
      wildcard_indexes: [type: :keyword_list, default: []],
      indexes: [type: {:list, :keyword_list}, default: []]
    ]
  }
  use Spark.Dsl.Extension,
    sections: [@mongo],
    transformers: [AshMongoDB.InstallAggregatePreparation]

  @impl Ash.DataLayer
  def prefer_transaction?(r),
    do: Spark.Dsl.Extension.get_opt(r, [:mongodb], :prefer_transaction?, true)

  @doc """
  Run `mix ash_mongodb.generate_migrations` with command-line arguments. See [deployment](deployment.html).

      AshMongoDB.DataLayer.codegen(["--resource", "MyApp.Item"])
  """
  @spec codegen([String.t()]) :: [:ok]
  def codegen(args), do: Mix.Tasks.AshMongodb.GenerateMigrations.run(args)

  @doc """
  Run `mix ash_mongodb.migrate` with command-line arguments. See [deployment](deployment.html).

      AshMongoDB.DataLayer.migrate(["--resource", "MyApp.Item"])
  """
  @spec migrate([String.t()]) :: [:ok]
  def migrate(args), do: Mix.Tasks.AshMongodb.Migrate.run(args)

  @doc """
  Run `mix ash_mongodb.migrate` with command-line arguments. See [deployment](deployment.html).

      AshMongoDB.DataLayer.setup(["--resource", "MyApp.Item"])
  """
  @spec setup([String.t()]) :: [:ok]
  def setup(args), do: migrate(args)

  @doc """
  Run `mix ash_mongodb.rollback` with command-line arguments. See [deployment](deployment.html).

      AshMongoDB.DataLayer.rollback(["--resource", "MyApp.Item"])
  """
  @spec rollback([String.t()]) :: [:ok]
  def rollback(args), do: Mix.Tasks.AshMongodb.Rollback.run(args)

  @doc """
  Return the runtime Mongo topology for a resource.

      AshMongoDB.DataLayer.repo(Item)
  """
  @spec repo(Ash.Resource.t()) :: GenServer.server()
  defdelegate repo(r), to: Connection

  @doc """
  Return the collection name from the resource DSL.

      AshMongoDB.DataLayer.source(Item)
  """
  @impl Ash.DataLayer
  @spec source(Ash.Resource.t()) :: String.t()
  def source(r), do: Spark.Dsl.Extension.get_opt(r, [:mongodb], :collection)

  defp opts(r, %Ash.Changeset{} = c) do
    concern = if in_transaction?(r), do: [], else: Connection.write_concern()
    concern ++ Connection.options(r, c)
  end

  defp opts(r, scope), do: Connection.options(r, scope)

  @impl Ash.DataLayer
  def functions(_),
    do: [
      Ash.Query.Function.RequiredError
      | [AshMongoDB.Geometry.Within, AshMongoDB.Geometry.Intersects, AshMongoDB.Geometry.Distance] ++
          AshMongoDB.Search.functions() ++ AshMongoDB.Embedded.functions()
    ]

  @impl Ash.DataLayer
  def can?(_, {:lock, :for_update}), do: true

  def can?(_, {:lock, mode}) when is_binary(mode),
    do: String.upcase(String.trim(mode)) == "FOR UPDATE"

  def can?(_, :combine), do: true

  def can?(r, {:combine, op}),
    do: can?(r, :combine) and op in [:base, :union, :union_all, :intersect, :except]

  def can?(_, {kind, :unrelated}) when kind in [:exists, :aggregate], do: true
  def can?(_, {:filter_expr, expr}), do: Pipeline.supported?(expr)

  def can?(_, {kind, %{manual: {mod, _}}})
      when kind in [:filter_relationship, :aggregate_relationship],
      do: Code.ensure_loaded?(mod) and function_exported?(mod, :mongo_filter, 1)

  def can?(_, {a, k}) when a in [:aggregate, :query_aggregate],
    do: k in [:count, :sum, :min, :max, :avg, :list, :first, :exists, :custom]

  def can?(_, {a, _})
      when a in [:sort, :filter_relationship, :aggregate_relationship],
      do: true

  def can?(r, {:lateral_join, resources}), do: Enum.all?(resources, &can?(r, {:join, &1}))

  def can?(r, {:join, dest}),
    do:
      Info.data_layer(dest) == __MODULE__ and repo(r) == repo(dest) and
        Info.multitenancy_strategy(r) == Info.multitenancy_strategy(dest)

  def can?(_, {:atomic, kind}) when kind in [:create, :update, :upsert], do: true

  def can?(_, feature),
    do:
      feature in ~w(temporal composite_types calculate through_relationship update_many action_select multitenancy select distinct distinct_sort async_engine timeout bulk_upsert_return_skipped composite_primary_key read create update destroy upsert bulk_create update_query destroy_query changeset_filter required_error expr_error transact filter boolean_filter sort limit offset nested_expressions aggregate_filter aggregate_sort expression_calculation expression_calculation_sort)a

  # Ash.load merges requested fields into an existing record after action
  # hooks. The final read result can have stricter access than the original
  # writer, so scrub retained metadata after that merge.
  @impl Ash.DataLayer
  def transform_query(query) do
    if Info.authorizers(query.resource) == [],
      do: query,
      else: Ash.Query.around_transaction(query, &WriteResult.after_load/2)
  end

  @impl Ash.DataLayer
  def resource_to_query(r, domain),
    do: %{
      resource: r,
      domain: domain,
      mongo_collection: nil,
      lock: nil,
      search: nil,
      search_options: [],
      window: nil,
      sample: nil,
      read_options: [],
      lock_context: nil,
      combinations: [],
      aggregate_branches: nil,
      filter: nil,
      select: nil,
      distinct: [],
      distinct_sort: [],
      tenant: nil,
      as_of: nil,
      timeout: nil,
      sort: [],
      limit: nil,
      offset: 0,
      calculations: [],
      aggregates: []
    }

  @impl Ash.DataLayer
  def combination_of([{:base, _} | _] = branches, r, domain) do
    keys = Info.primary_key(r)

    if Enum.all?(branches, fn {_, q} ->
         not Enum.any?(q.calculations, fn {calc, _} -> calc.name in keys end) and
           (is_nil(q.select) or keys -- q.select == [])
       end) do
      {:ok, %{resource_to_query(r, domain) | combinations: branches}}
    else
      {:error, "MongoDB combinations require unmodified primary keys"}
    end
  end

  def combination_of(_, _, _), do: {:error, "a base query must come first"}

  @impl Ash.DataLayer
  def lock(q, mode, r) do
    if can?(r, {:lock, mode}),
      do: {:ok, %{q | lock: :for_update}},
      else: {:error, ArgumentError.exception("unsupported MongoDB lock")}
  end

  @impl Ash.DataLayer
  def set_as_of(_, q, at), do: {:ok, %{q | as_of: at}}
  @impl Ash.DataLayer
  def set_tenant(_, q, tenant), do: {:ok, %{q | tenant: tenant}}
  @impl Ash.DataLayer
  def select(q, s, _), do: {:ok, %{q | select: s}}
  @impl Ash.DataLayer
  def distinct(q, d, _), do: {:ok, %{q | distinct: d}}
  @impl Ash.DataLayer
  def distinct_sort(q, s, _), do: {:ok, %{q | distinct_sort: s}}

  @impl Ash.DataLayer
  def set_context(_, q, ctx),
    do:
      {:ok,
       %{
         q
         | mongo_collection: get_in(ctx, [:data_layer, :mongo_collection]),
           tenant: Ash.ToTenant.to_tenant(get_in(ctx, [:private, :tenant]), q.resource),
           as_of: get_in(ctx, [:private, :as_of]),
           read_options:
             Connection.read_options(get_in(ctx, [:data_layer, :mongo_read_options]) || []),
           sample: get_in(ctx, [:data_layer, :mongo_sample]),
           window: get_in(ctx, [:data_layer, :mongo_window]),
           search_options: get_in(ctx, [:data_layer, :mongo_search_options]) || [],
           search: get_in(ctx, [:data_layer, :mongo_search]),
           lock_context: get_in(ctx, [:data_layer, :mongo_lock]),
           aggregate_branches: get_in(ctx, [:data_layer, :mongo_aggregate_branches]),
           timeout: get_in(ctx, [:data_layer, :timeout]) || (ctx[:action] && ctx.action.timeout)
       }}

  @impl Ash.DataLayer
  def filter(q, f, _), do: {:ok, merge_filter(q, f)}
  defp merge_filter(q, nil), do: q
  defp merge_filter(%{filter: nil} = q, f), do: %{q | filter: f}
  defp merge_filter(q, f), do: %{q | filter: Ash.Filter.add_to_filter!(q.filter, f)}
  @impl Ash.DataLayer
  def limit(q, l, _), do: {:ok, %{q | limit: l}}
  @impl Ash.DataLayer
  def offset(q, n, _), do: {:ok, %{q | offset: n}}
  @impl Ash.DataLayer
  def sort(q, s, _), do: {:ok, %{q | sort: s}}
  @impl Ash.DataLayer
  def add_aggregate(q, a, _), do: {:ok, %{q | aggregates: [a | q.aggregates]}}
  @impl Ash.DataLayer
  def add_calculations(q, c, _), do: {:ok, %{q | calculations: q.calculations ++ c}}

  @doc false
  def fetch(r, p, scope), do: fetch(r, p, scope, nil)

  defp fetch(r, p, scope, decode) do
    with {:ok, stream} <- open_cursor(r, p, scope) do
      {:ok, if(decode, do: Enum.map(stream, decode), else: Enum.to_list(stream))}
    end
  end

  defp open_cursor(r, p, scope) do
    options = Map.get(scope, :read_options, [])

    options =
      if AshMongoDB.Consistency.options()[:causal],
        do: Keyword.put(options, :read_concern, %{level: "majority"}),
        else: options

    if in_transaction?(r) and options[:read_preference] not in [nil, %{mode: :primary}],
      do: raise(ArgumentError, "MongoDB transactions require primary reads")

    case cursor(r, Collection.source(r, scope), p, options ++ opts(r, scope)) do
      {:error, e} ->
        {:error, e}

      %Mongo.Stream{} = stream ->
        # Mongo accepts maxTimeMS on aggregate, but not on ordinary getMore.
        {:ok, %{stream | opts: Keyword.delete(stream.opts, :max_time)}}
    end
  end

  # A plain selection needs no aggregation. Never reorder pipeline stages.
  defp cursor(r, coll, p, opts) do
    case {opts[:allow_disk_use], p} do
      {nil, [%{"$match" => match}, %{"$project" => fields}]}
      when not is_map_key(match, "$text") ->
        Mongo.find(repo(r), coll, match, [projection: fields] ++ opts)

      {nil, [%{"$match" => match}, %{"$limit" => n}, %{"$project" => fields}]}
      when not is_map_key(match, "$text") ->
        Mongo.find(repo(r), coll, match, [projection: fields, limit: n] ++ opts)

      _ ->
        Mongo.aggregate(repo(r), coll, p, opts)
    end
  end

  @impl Ash.DataLayer
  def calculate(_r, [], _), do: {:ok, []}

  def calculate(r, expressions, context) do
    entries =
      Enum.with_index(expressions, fn e, i ->
        {:ok, e} = Ash.Filter.hydrate_refs(e, %{resource: r, public?: false})
        {"v#{i}", Pipeline.scalar(r, e)}
      end)

    opts = opts(r, %{tenant: context[:tenant] || get_in(context, [:private, :tenant])})
    p = [%{"$documents" => [%{"seed" => 1}]}, %{"$project" => Map.new(entries)}]

    with {:ok, %{"cursor" => %{"firstBatch" => [doc]}}} <-
           Mongo.command(repo(r), [aggregate: 1, pipeline: p, cursor: %{}], opts) do
      {:ok, Enum.map(entries, fn {key, _} -> doc[key] end)}
    end
  end

  @impl Ash.DataLayer
  def run_query(q, r) do
    Operation.run(r, :read, fn ->
      {p, extra} = Pipeline.read(q)

      with :ok <- check_lock(q),
           decode = &Collection.tag(Document.load(r, &1, extra), q) do
        if q.lock do
          with {:ok, docs} <- fetch(r, p, q),
               :ok <- lock_rows(q, docs),
               do: {:ok, Enum.map(docs, decode)}
        else
          fetch(r, p, q, decode)
        end
      end
    end)
  end

  defp check_lock(%{lock: nil}), do: :ok

  defp check_lock(q) do
    if in_transaction?(q.resource),
      do: :ok,
      else: {:error, ArgumentError.exception(":for_update requires an active Ash transaction")}
  end

  @doc false
  def lock_parent(r, c, row) do
    unless in_transaction?(r), do: raise(ArgumentError, "reference checks require a transaction")
    lock_rows(%{resource: r, tenant: c.tenant, to_tenant: c.to_tenant, timeout: c.timeout}, [row])
  end

  defp lock_rows(%{lock: nil}, _), do: :ok

  # Ash asks for an extra row per parent to populate more?. Only acquire
  # write conflicts on the rows actually included in the current page.
  defp lock_rows(%{lock_context: {:read, n}, limit: limit} = q, docs)
       when is_integer(n) and limit == n + 1 do
    visible =
      docs
      |> Enum.group_by(& &1["__ash_source"])
      |> Enum.flat_map(fn {_, rows} -> Enum.take(rows, n) end)

    lock_rows(%{q | lock_context: nil}, visible)
  end

  # Both writes run in the same transaction. MongoDB holds the document write
  # conflicts until commit even after the temporary field has been removed.
  defp lock_rows(%{resource: r} = q, docs) do
    marker = "__ash_lock_" <> Base.encode16(:crypto.strong_rand_bytes(12))

    docs
    |> Enum.map(fn doc ->
      if Info.temporal?(r),
        do: doc["_id"],
        else: Document.identity(r, Document.primary_key(r, doc))
    end)
    |> Enum.uniq()
    |> Enum.chunk_every(1000)
    |> Enum.each(fn ids ->
      count = length(ids)
      sel = %{"_id" => %{"$in" => ids}}

      for {guard, op} <- [{%{"$exists" => false}, "$set"}, {true, "$unset"}] do
        case Mongo.update_many(
               repo(r),
               Collection.source(r, q),
               Map.put(sel, marker, guard),
               %{op => %{marker => true}},
               opts(r, q)
             ) do
          {:ok, %{modified_count: ^count}} ->
            :ok

          {:ok, _} ->
            rollback(r, RuntimeError.exception("MongoDB could not lock every selected document"))

          {:error, error} ->
            rollback(r, error)
        end
      end
    end)
  end

  @impl Ash.DataLayer
  def run_aggregate_query(%{lock_context: :requested}, _, _) do
    {:error, ArgumentError.exception("standalone aggregate queries cannot lock documents")}
  end

  def run_aggregate_query(q, aggs, r) do
    Operation.run(r, :aggregate, fn ->
      with {:ok, query} <- aggregate_query(q) do
        {p, _} = Pipeline.aggregate_input(query, aggs)
        Temporal.with_instant(query.as_of, fn -> aggregate_results(r, query, p, aggs) end)
      end
    end)
  end

  # Ash 3.42 reconstructs the outer query for aggregates, omitting combination_of.
  # Compile only the missing branches. Retain the authorized outer filter,
  # ordering, tenant, distinct and pagination already supplied by Ash.
  defp aggregate_query(%{combinations: [], aggregate_branches: [_ | _] = branches} = q) do
    inner =
      q.resource
      |> Ash.Query.new(domain: q.domain)
      |> Ash.Query.set_tenant(q.tenant)
      |> Ash.Query.combination_of(branches)

    with {:ok, compiled} <- Ash.Query.data_layer_query(inner) do
      {:ok, %{q | combinations: compiled.combinations}}
    end
  end

  defp aggregate_query(q), do: {:ok, q}

  defp lateral_source(q, src, parents) do
    case parents |> Enum.map(&Ash.Resource.get_metadata(&1, :mongo_collection)) |> Enum.uniq() do
      [] -> q
      [key] -> Map.put(q, :lateral_source, {src, key})
      _ -> raise ArgumentError, "mixed parent collections in lateral join"
    end
  end

  @impl Ash.DataLayer
  def run_query_with_lateral_join(q, parents, r, path) do
    Operation.run(r, :lateral, fn ->
      {src, p, extra} = Pipeline.lateral(q, parents, path)

      with :ok <- check_lock(q),
           {:ok, docs} <- fetch(src, p, lateral_source(q, src, parents)),
           :ok <- lock_rows(q, docs) do
        {:ok,
         Enum.map(docs, fn doc ->
           Document.load(r, doc, extra)
           |> Collection.tag(q)
           |> Map.put(:__lateral_join_source__, Document.primary_key(src, doc["__ash_source"]))
         end)}
      end
    end)
  end

  @impl Ash.DataLayer
  def run_aggregate_query_with_lateral_join(q, aggs, parents, _r, path) do
    Operation.run(q.resource, :lateral_aggregate, fn ->
      {src, p, _} = Pipeline.lateral(q, parents, path)
      aggregate_results(src, lateral_source(q, src, parents), p, aggs)
    end)
  end

  # Grouped reports can return multiple documents, unlike a scalar accumulator.
  defp aggregate_results(_src, q, p, [
         %{kind: :custom, name: :report, implementation: {AshMongoDB.Analytics, run}}
       ])
       when is_function(run, 2) do
    with {:ok, rows} <- run.(q, p), do: {:ok, %{report: rows}}
  end

  # A single group can stream its input and use indexes without a facet wrapper.
  defp aggregate_results(src, q, p, [a]) do
    with {:ok, docs} <- fetch(src, p ++ Pipeline.group(q.resource, a), q) do
      value =
        case docs do
          [%{"value" => v}] when not is_nil(v) -> v
          _ -> Pipeline.default(a)
        end

      {:ok, %{a.name => Document.cast(a, value)}}
    end
  end

  defp aggregate_results(src, q, p, aggs) do
    r = q.resource
    indexed = Enum.with_index(aggs, fn a, i -> {a, "a#{i}"} end)
    {mode, stages} = Pipeline.groups(r, indexed)

    with {:ok, docs} <- fetch(src, p ++ stages, q) do
      doc = List.first(docs) || %{}

      {:ok,
       Map.new(indexed, fn {a, k} ->
         value =
           case {mode, doc[k]} do
             {:group, value} when not is_nil(value) -> value
             {:facet, [%{"value" => value}]} when not is_nil(value) -> value
             _ -> Pipeline.default(a)
           end

         {a.name, Document.cast(a, value)}
       end)}
    end
  end

  @impl Ash.DataLayer
  def prefer_transaction_for_atomic_updates?(_), do: false
  @impl Ash.DataLayer
  def in_transaction?(r), do: Process.get(__MODULE__) == repo(r)
  @impl Ash.DataLayer
  def rollback(_, reason), do: throw({__MODULE__, reason})

  @impl Ash.DataLayer
  def transaction(r, fun, timeout, _) do
    atomic(r, fn -> Connection.with_deadline(timeout, fn -> {:ok, fun.()} end) end, 0)
  end

  @doc false
  def transaction_with_retries(r, fun, retries), do: atomic(r, fun, retries)

  defp atomic(r, fun, retries \\ nil) do
    retries =
      retries || Spark.Dsl.Extension.get_opt(r, [:mongodb], :write_retry_seconds) ||
        Application.get_env(:ash_mongodb, :write_retry_seconds, 0)

    cond do
      in_transaction?(r) ->
        fun.()

      Mongo.get_session([]) != nil and !AshMongoDB.Consistency.options()[:causal] ->
        {:error, RuntimeError.exception("cannot switch Mongo sessions")}

      true ->
        AshMongoDB.Consistency.run(
          repo(r),
          Operation.transaction_callback(r, fn ->
            Process.put(__MODULE__, repo(r))

            try do
              fun.()
            catch
              {__MODULE__, reason} -> {:error, reason}
            after
              Process.delete(__MODULE__)
            end
          end),
          retries
        )
    end
  end

  defp document(r, c) do
    {:ok, record} = Ash.Changeset.apply_attributes(c)
    # Each insert expression sees the same candidate, before any assignment.
    values =
      Enum.map(c.create_atomics, fn {key, e} ->
        {key,
         Ash.Expr.eval!(e,
           resource: r,
           domain: c.domain,
           record: record,
           unknown_on_unknown_refs?: true
         )}
      end)

    record = if values == [], do: record, else: struct!(record, values)

    Document.dump_record(r, record)
    |> AshMongoDB.Versioning.stamp(r)
  end

  @impl Ash.DataLayer
  def create(r, c) do
    Operation.run(r, :create, fn ->
      insert(r, document(r, c), c, :create)
    end)
  end

  defp insert(r, d, c, op) do
    cond do
      Integrity.enabled?(r, op) ->
        atomic(r, fn ->
          :ok = Integrity.check(r, c, d)

          with {:ok, _} <- Mongo.insert_one(repo(r), Collection.source(r, c), d, opts(r, c)),
               do: {:ok, WriteResult.load(r, op, nil, d, c)}
        end)

      Info.temporal?(r) ->
        atomic(r, fn -> Temporal.insert(r, c, d, op) end)

      true ->
        with {:ok, _} <- Mongo.insert_one(repo(r), Collection.source(r, c), d, opts(r, c)),
             do: {:ok, WriteResult.load(r, op, nil, d, c)}
    end
  end

  @impl Ash.DataLayer
  def upsert(r, c, keys, identity \\ nil) do
    Operation.run(r, :upsert, fn ->
      keys = keys || Info.primary_key(r)
      d = document(r, c)

      match =
        Map.new(keys, fn name ->
          key = Document.field(r, name)
          {key, %{"$eq" => Map.fetch!(d, key)}}
        end)

      collation = AshMongoDB.Schema.collation(r, identity)
      if map_size(match) == 0, do: raise(ArgumentError, "upsert needs at least one key")

      cond do
        identity && identity.nils_distinct? && Enum.any?(match, fn {_, v} -> is_nil(v["$eq"]) end) ->
          insert(r, d, c, :upsert)

        identity && identity.where &&
            !Ash.Expr.eval!(identity.where,
              resource: r,
              record: Document.load(r, d),
              domain: c.domain
            ) ->
          insert(r, d, c, :upsert)

        Integrity.enabled?(r, :upsert) or Info.temporal?(r) or not is_nil(c.filter) or
          c.atomics != [] or
            not is_nil(identity && identity.where) ->
          atomic(r, fn ->
            if collation do
              # Apply ICU only to identity lookup. Guards and expressions retain binary semantics.
              case Mongo.find_one(
                     repo(r),
                     Collection.source(r, c),
                     match,
                     [projection: %{"_id" => 1}, collation: collation] ++ opts(r, c)
                   ) do
                nil -> insert(r, d, c, :upsert)
                {:error, _} = error -> error
                %{"_id" => id} -> conflict_upsert(r, c, keys, d, %{"_id" => %{"$eq" => id}}, nil)
              end
            else
              conflict_upsert(r, c, keys, d, match, identity && identity.where)
            end
          end)

        true ->
          do_upsert(r, c, keys, d, match, collation)
      end
    end)
  end

  defp upsert_fields(r, c, keys) do
    Ash.Changeset.set_on_upsert(c, keys) |> Keyword.drop(Info.primary_key(r))
  end

  # Separate conflict detection from the update guard. A false guard must
  # skip the existing row, never insert a second copy of its identity.
  defp conflict_upsert(r, c, keys, d, match, where) do
    scope = if where, do: Pipeline.filter(r, Ash.Filter.parse!(r, where)), else: []
    condition = if is_nil(c.filter), do: true, else: incoming(r, c.filter, d)
    {steps, value} = Pipeline.expression(r, condition)

    p =
      [%{"$match" => match}] ++
        Temporal.scope(r, c.as_of) ++
        scope ++ [%{"$limit" => 2}] ++ steps ++ [%{"$set" => %{"__ash_apply" => value}}]

    with {:ok, docs} <- fetch(r, p, c) do
      case docs do
        [] ->
          insert(r, d, c, :upsert)

        [%{"__ash_apply" => true} = doc] ->
          changeset = %{
            c
            | data: Document.load(r, doc),
              attributes: Map.new(upsert_fields(r, c, keys)),
              filter: nil,
              atomics: Enum.map(c.atomics, fn {name, e} -> {name, incoming(r, e, d)} end)
          }

          # Compare the stored result of atomic expressions, including expressions
          # that evaluate back to their original value. Ignore lookup scratch fields.
          if Integrity.enabled?(r, :upsert) or Info.temporal?(r) or joined?(r, changeset) do
            with {:ok, [row]} <-
                   snapshot_write(
                     r,
                     changeset,
                     [%{"$match" => %{"_id" => doc["_id"]}}],
                     :upsert
                   ),
                 do: {:ok, row}
          else
            with {:ok, res} <- modify(r, changeset, selector(r, changeset)) do
              if res.value do
                {:ok, WriteResult.load(r, :upsert, doc, res.value, c)}
              else
                stale(r, changeset)
              end
            end
          end

        [doc] ->
          guard = Document.dump(r, Ash.Actions.Helpers.upsert_tenant_filter(c) || [])

          if Map.take(doc, Map.keys(guard)) == guard,
            do: {:ok, WriteResult.load(r, :skip, doc, doc, c)},
            else: stale(r, c)

        _ ->
          {:error, ArgumentError.exception("multiple documents match the upsert identity")}
      end
    end
  end

  defp incoming(r, e, d) do
    Ash.Filter.map(e, fn
      %Ash.Query.UpsertConflict{attribute: key} -> {:halt, Map.fetch!(d, Document.field(r, key))}
      %Ash.Query.Exists{} = x -> %{x | expr: incoming(r, x.expr, d)}
      other -> other
    end)
  end

  defp do_upsert(r, c, keys, d, match, collation) do
    update = upsert_update(r, c, keys, d)

    with {:ok, res} <-
           Mongo.find_one_and_update(
             repo(r),
             Collection.source(r, c),
             match,
             update,
             [upsert: true, return_document: :before, collation: collation] ++ opts(r, c)
           ) do
      # This path only emits literal $set and $setOnInsert assignments. The
      # atomic pre-image gives us both the outcome and the resulting document
      # without racing a second read. Normalize dates, map keys and BSON types.
      if res.updated_existing do
        doc = Map.merge(res.value, bson_document(update["$set"]))
        {:ok, WriteResult.load(r, :upsert, res.value, doc, c)}
      else
        doc = bson_document(Map.merge(update["$setOnInsert"], update["$set"]))
        {:ok, WriteResult.load(r, :upsert, nil, doc, c)}
      end
    end
  end

  # Primitive values with string keys already have their decoded BSON form.
  # Dates, nested values, custom encoders and atom keys still need normalization.
  defp bson_document(doc) do
    if Enum.all?(doc, fn {key, value} ->
         is_binary(key) and
           (is_integer(value) or is_binary(value) or is_boolean(value) or is_nil(value))
       end),
       do: doc,
       else: doc |> BSON.encode() |> BSON.decode()
  end

  defp upsert_update(r, c, keys, d) do
    set = Document.dump(r, upsert_fields(r, c, keys))
    %{"$setOnInsert" => Map.drop(d, Map.keys(set)), "$set" => set}
  end

  @impl Ash.DataLayer
  def bulk_create(r, stream, o) do
    Operation.run(r, :bulk_create, fn ->
      cs = Enum.to_list(stream)

      atomic(r, fn ->
        with :ok <- same_tenant(cs),
             {:ok, groups} <- ordered(command_batches(r, cs), &create_batch(r, &1, o)) do
          records = List.flatten(groups)

          if o[:return_records?] do
            records = Enum.zip_with(records, cs, &Bulk.put_metadata/2)

            if o[:return_skipped_upsert?],
              do: {:ok, records},
              else: {:ok, Enum.reject(records, &Ash.Resource.get_metadata(&1, :upsert_skipped))}
          else
            :ok
          end
        end
      end)
    end)
  end

  # Leave space for the update envelope, filters and command metadata.
  # Keep order and the transaction boundary across all wire commands.
  defp command_batches(r, cs), do: sized_batches(cs, &Document.dump(r, &1.attributes))

  defp sized_batches(cs, document) do
    Stream.chunk_while(
      cs,
      {[], 0, 0},
      fn c, {rows, n, bytes} ->
        size = IO.iodata_length(BSON.encode(document.(c)))

        if size > 16 * 1024 * 1024,
          do: raise(ArgumentError, "document exceeds MongoDB BSON limit")

        if n > 0 and (n >= 1000 or bytes + size > 8 * 1024 * 1024) do
          {:cont, Enum.reverse(rows), {[c], 1, size}}
        else
          {:cont, {[c | rows], n + 1, bytes + size}}
        end
      end,
      fn
        {[], _, _} = acc -> {:cont, acc}
        {rows, _, _} -> {:cont, Enum.reverse(rows), nil}
      end
    )
  end

  defp observed(r, kind, opts, {:ok, rows} = result) do
    if !opts[:return_records?] and rows != [] do
      counts = rows |> Enum.frequencies_by(&AshMongoDB.outcome/1) |> Map.delete(nil)
      if map_size(counts) > 0, do: Operation.counts(r, kind, counts)
      {:ok, []}
    else
      result
    end
  end

  defp observed(_, _, _, error), do: error

  defp same_tenant(cs) do
    if length(Enum.uniq_by(cs, &{&1.to_tenant, Collection.key(&1)})) <= 1,
      do: :ok,
      else: {:error, ArgumentError.exception("mixed tenant batch or collection")}
  end

  defp create_batch(_, [], _), do: {:ok, []}

  defp create_batch(r, cs, %{upsert?: true} = o) do
    cs =
      Enum.map(
        cs,
        &Ash.Changeset.set_context(&1, %{private: %{upsert_fields: o[:upsert_fields]}})
      )

    identity = o[:identity]
    keys = o[:upsert_keys] || Info.primary_key(r)
    fields = Enum.map(keys, &Document.field(r, &1))

    simple =
      !Integrity.enabled?(r, :upsert) && !Info.temporal?(r) && keys != [] &&
        is_nil(AshMongoDB.Schema.collation(r, identity)) && !(identity && identity.where) &&
        Enum.all?(cs, fn c ->
          is_nil(c.filter) and c.atomics == [] and c.create_atomics == [] and
            Enum.all?(keys, fn key ->
              v = Ash.Changeset.get_attribute(c, key)
              is_binary(v) or is_number(v) or is_boolean(v)
            end)
        end)

    if simple &&
         length(Enum.uniq_by(cs, fn c -> Enum.map(keys, &Ash.Changeset.get_attribute(c, &1)) end)) ==
           length(cs) do
      updates =
        Enum.map(cs, fn c ->
          doc = document(r, c)
          [q: Map.take(doc, fields), u: upsert_update(r, c, keys, doc), upsert: true]
        end)

      if o[:return_records?] do
        # These assignments are all literal. Rebuild the post-image from
        # the transactional pre-image just as for a single simple upsert.
        matches = Enum.map(updates, & &1[:q])
        pipeline = [%{"$match" => %{"$or" => matches}}]

        with {:ok, before} <- fetch(r, pipeline, hd(cs)),
             {:ok, _} <-
               Mongo.update(repo(r), Collection.source(r, hd(cs)), updates, opts(r, hd(cs))) do
          previous = Map.new(before, &{Map.take(&1, fields), &1})

          {:ok,
           Enum.zip_with(updates, cs, fn update, c ->
             old = previous[update[:q]]
             u = update[:u]
             doc = Map.merge(old || bson_document(u["$setOnInsert"]), bson_document(u["$set"]))
             WriteResult.load(r, :upsert, old, doc, c)
           end)}
        end
      else
        with {:ok, res} <-
               Mongo.update(repo(r), Collection.source(r, hd(cs)), updates, opts(r, hd(cs))) do
          inserts = length(res.upserted_ids || [])

          Operation.counts(r, :upsert, %{
            inserted: inserts,
            updated: res.modified_count,
            unchanged: length(cs) - inserts - res.modified_count
          })

          {:ok, []}
        end
      end
    else
      # Repeated keys and guarded expressions must observe earlier writes.
      observed(r, :upsert, o, ordered(cs, &upsert(r, &1, keys, identity)))
    end
  end

  defp create_batch(r, cs, o) do
    if Integrity.enabled?(r, :create) or Info.temporal?(r),
      do: observed(r, :create, o, ordered(cs, &create(r, &1))),
      else: insert_batch(r, cs, o)
  end

  defp ordered(cs, fun) do
    Enum.reduce_while(cs, {:ok, []}, fn c, {:ok, acc} ->
      case fun.(c) do
        {:ok, row} -> {:cont, {:ok, [row | acc]}}
        err -> {:halt, err}
      end
    end)
    |> case do
      {:ok, rows} -> {:ok, Enum.reverse(rows)}
      err -> err
    end
  end

  defp insert_batch(r, cs, o) do
    docs = Enum.map(cs, &document(r, &1))

    with {:ok, _} <-
           Mongo.insert_many(repo(r), Collection.source(r, hd(cs)), docs, opts(r, hd(cs))) do
      unless o[:return_records?], do: Operation.counts(r, :create, %{inserted: length(docs)})

      {:ok,
       if(o[:return_records?],
         do: Enum.zip_with(docs, cs, &WriteResult.load(r, :create, nil, &1, &2)),
         else: []
       )}
    end
  end

  @impl Ash.DataLayer
  def update_many(r, stream, o) do
    Operation.run(r, :update_many, fn ->
      # Ash passes the caller's selection separately from each atomic input.
      cs =
        case o[:select] do
          nil ->
            Enum.to_list(stream)

          fields ->
            Enum.map(stream, fn c ->
              selected = if c.select, do: Enum.filter(fields, &(&1 in c.select)), else: fields
              Ash.Changeset.select(c, selected, replace?: true)
            end)
        end

      atomic(r, fn ->
        with :ok <- same_tenant(cs) do
          command_batches(r, cs)
          |> Enum.reduce_while({:ok, []}, fn batch, {:ok, acc} ->
            case update_batch(r, batch, o) do
              {:ok, rows} -> {:cont, {:ok, [rows | acc]}}
              error -> {:halt, error}
            end
          end)
          |> case do
            {:ok, groups} ->
              if o[:return_records?],
                do: {:ok, groups |> Enum.reverse() |> List.flatten()},
                else: :ok

            error ->
              error
          end
        end
      end)
    end)
  end

  # Ash groups inputs by their shared guard and atomic expressions. Resolve
  # guarded targets in the transaction before changing any guard fields.
  defp update_batch(r, cs, o) do
    if Integrity.enabled?(r, :update) || Info.temporal?(r) || Enum.any?(cs, &joined?(r, &1)),
      do: observed(r, :update, o, ordered(cs, &update(r, &1))),
      else: update_documents(r, cs, o)
  end

  defp update_documents(r, [c | _] = cs, o) do
    ids = Enum.map(cs, &Document.identity(r, &1.data))
    selection = Map.put(tenant_filter(c), "_id", %{"$in" => ids})

    with {:ok, matched} <- matching_documents(r, c, selection, o[:return_records?]) do
      updates =
        for row <- cs,
            id = Document.identity(r, row.data),
            is_nil(matched) or Map.has_key?(matched, Map.take(row.data, Info.primary_key(r))) do
          [q: %{"_id" => id}, u: changes(r, row)]
        end

      case updates do
        [] ->
          {:ok, []}

        _ ->
          with {:ok, res} <-
                 Mongo.update(repo(r), Collection.source(r, c), updates, opts(r, c))
                 |> Pipeline.translate_error(c.atomics) do
            if o[:return_records?] do
              sel = %{"_id" => %{"$in" => Enum.map(updates, & &1[:q]["_id"])}}

              with {:ok, docs} <- fetch(r, [%{"$match" => sel}], c) do
                inputs = Map.new(cs, &{Map.take(&1.data, Info.primary_key(r)), &1})

                rows =
                  for doc <- docs do
                    key = Document.primary_key(r, doc)
                    input = Map.fetch!(inputs, key)

                    WriteResult.load(r, :update, Map.fetch!(matched, key), doc, input)
                    |> Bulk.put_metadata(input)
                  end

                {:ok, rows}
              end
            else
              Operation.counts(r, :update, res)
              {:ok, []}
            end
          end
      end
    end
  end

  defp matching_documents(_, %{filter: nil}, sel, returning)
       when map_size(sel) == 1 and returning != true,
       do: {:ok, nil}

  defp matching_documents(r, c, sel, returning) do
    select =
      if returning,
        do: [],
        else: [%{"$project" => Map.new(Info.primary_key(r), &{Document.field(r, &1), 1})}]

    p = [%{"$match" => sel}] ++ Pipeline.filter(r, c.filter) ++ select

    with {:ok, docs} <- fetch(r, p, c),
         do: {:ok, Map.new(docs, &{Document.primary_key(r, &1), &1})}
  end

  defp tenant_filter(c) do
    Document.dump(c.resource, Ash.Actions.Helpers.upsert_tenant_filter(c) || [])
  end

  defp selector(r, c) do
    m = Map.put(tenant_filter(c), "_id", Document.identity(r, c.data))
    if c.filter, do: Map.put(m, "$expr", Pipeline.scalar(r, c.filter)), else: m
  end

  defp joined?(r, c) do
    Enum.any?(c.atomics, fn {_, e} -> elem(Pipeline.expression(r, e), 0) != [] end)
  end

  defp changes(r, c) do
    {[], fields} = assignments(r, c)
    [%{"$set" => fields}]
  end

  defp assignments(r, c) do
    if Enum.any?(
         Info.primary_key(r),
         &(Map.has_key?(c.attributes, &1) or Keyword.has_key?(c.atomics, &1))
       ),
       do: raise(ArgumentError, "Mongo primary keys are immutable")

    attrs = Map.new(Document.dump(r, c.attributes), fn {k, v} -> {k, %{"$literal" => v}} end)

    Enum.reduce(c.atomics, {[], attrs}, fn {k, e}, {steps, fields} ->
      {st, v} = Pipeline.expression(r, e)
      {steps ++ st, Map.put(fields, Document.field(r, k), v)}
    end)
  end

  # $lookup cannot be used directly in an update pipeline. Freeze all
  # targets and evaluate every expression against the same snapshot
  # before issuing any writes, including for self-referential joins.
  defp snapshot_write(r, c, p, kind, return? \\ true) do
    {steps, fields} =
      if kind == :destroy,
        do: {[], %{}},
        else: Temporal.with_instant(c.as_of, fn -> assignments(r, c) end)

    pipeline = p ++ [%{"$project" => %{"_id" => 1}}]

    with {:ok, ids} <- fetch(r, pipeline, c, &Map.fetch!(&1, "_id")) do
      ids = Enum.uniq(ids)

      compact? =
        kind == :update and not Info.temporal?(r) and not Integrity.enabled?(r, kind) and
          (!return? or length(ids) > 1000)

      projection = %{"fields" => %{"$mergeObjects" => [%{}, fields]}}

      select =
        if compact? do
          steps ++ [%{"$project" => projection}]
        else
          key = "__ash_old_" <> Integer.to_string(System.unique_integer([:positive]))

          [%{"$set" => %{key => "$$ROOT"}}] ++
            steps ++
            [%{"$project" => Map.put(projection, "before", "$" <> key)}]
        end

      # Finish every lookup before changing any document. Index only one
      # chunk at a time, preserving the original order of the selected IDs.
      with {:ok, groups} <-
             ordered(Stream.chunk_every(ids, 1000), fn chunk ->
               p = [%{"$match" => %{"_id" => %{"$in" => chunk}}} | select]

               with {:ok, docs} <- fetch(r, p, c) |> Pipeline.translate_error(c.atomics) do
                 by_id = Map.new(docs, &{&1["_id"], &1})
                 {:ok, Enum.map(chunk, &Map.fetch!(by_id, &1))}
               end
             end) do
        rows = Stream.concat(groups)

        cond do
          kind == :destroy and Integrity.enabled?(r, kind) ->
            ordered(rows, &Integrity.delete(r, c, &1["before"]))

          Info.temporal?(r) ->
            ordered(rows, fn %{"before" => old, "fields" => values} ->
              Temporal.revise(r, c, old, Map.merge(old, values), kind)
            end)

          true ->
            if Integrity.enabled?(r, kind),
              do:
                Enum.each(
                  rows,
                  &Integrity.update(r, c, &1["before"], Map.merge(&1["before"], &1["fields"]))
                )

            write_values(r, c, kind, rows, return?)
        end
      end
    end
  end

  defp write_values(r, c, kind, rows, return?) do
    batches = sized_batches(rows, &%{"_id" => &1["_id"], "fields" => &1["fields"]})

    with {:ok, groups} <-
           ordered(batches, fn chunk ->
             updates =
               Enum.map(chunk, fn row ->
                 [q: %{"_id" => row["_id"]}, u: %{"$set" => row["fields"]}]
               end)

             with {:ok, originals} <- originals(r, c, chunk, return?),
                  {:ok, result} <-
                    Mongo.update(repo(r), Collection.source(r, c), updates, opts(r, c)) do
               if return? do
                 {:ok,
                  Enum.zip_with(chunk, originals, fn row, old ->
                    WriteResult.load(r, kind, old, Map.merge(old, row["fields"]), c)
                  end)}
               else
                 Operation.counts(r, kind, result)
                 {:ok, []}
               end
             end
           end),
         do: {:ok, List.flatten(groups)}
  end

  # Distinct IDs and already frozen assignments let us read the original
  # values for just this chunk, even when an earlier chunk has been written.
  defp originals(_, _, _, return?) when return? in [false, nil], do: {:ok, []}

  defp originals(_, _, [%{"before" => _} | _] = chunk, _),
    do: {:ok, Enum.map(chunk, & &1["before"])}

  defp originals(r, c, chunk, _) do
    sel = %{"_id" => %{"$in" => Enum.map(chunk, & &1["_id"])}}
    reload_batch(r, c, sel, chunk)
  end

  @impl Ash.DataLayer
  def update(r, c), do: Operation.run(r, :update, fn -> single(:update, r, c) end)
  @impl Ash.DataLayer
  def destroy(r, c), do: Operation.run(r, :destroy, fn -> single(:destroy, r, c) end)

  defp single(kind, r, c) do
    cond do
      Integrity.enabled?(r, kind) or Info.temporal?(r) or (kind == :update and joined?(r, c)) ->
        match =
          Map.merge(tenant_filter(c), Document.dump(r, Map.take(c.data, Info.primary_key(r))))

        p = [%{"$match" => match}] ++ Temporal.scope(r, c.as_of) ++ Pipeline.filter(r, c.filter)

        atomic(r, fn ->
          with {:ok, rows} <- snapshot_write(r, c, p, kind) do
            cond do
              rows == [] -> stale(r, c)
              kind == :destroy -> :ok
              true -> {:ok, hd(rows)}
            end
          end
        end)

      kind == :update ->
        with {:ok, row} <- update_returning(r, c, selector(r, c)),
             do: if(row, do: {:ok, row}, else: stale(r, c))

      true ->
        with {:ok, d} <-
               Mongo.find_one_and_delete(
                 repo(r),
                 Collection.source(r, c),
                 selector(r, c),
                 opts(r, c)
               ),
             do: if(d, do: :ok, else: stale(r, c))
    end
  end

  defp stale(r, c),
    do: {:error, Ash.Error.Changes.StaleRecord.exception(resource: r, filter: c.filter)}

  @impl Ash.DataLayer
  def update_query(q, c, r, o),
    do: Operation.run(r, :update_query, fn -> write_query(:update, q, c, r, o) end)

  @impl Ash.DataLayer
  def destroy_query(q, c, r, o),
    do: Operation.run(r, :destroy_query, fn -> write_query(:destroy, q, c, r, o) end)

  defp snapshot_required?(kind, r, c) do
    Integrity.enabled?(r, kind) or Info.temporal?(r) or (kind == :update and joined?(r, c))
  end

  defp write_input(q, c, snapshot?) do
    key = Collection.combine(Collection.key(q), Collection.key(c))
    c = if key, do: Ash.Changeset.set_context(c, Collection.context(q.resource, key)), else: c
    c = if q.tenant, do: %{c | to_tenant: q.tenant}, else: c
    at = if snapshot?, do: c.as_of || q.as_of || DateTime.utc_now(), else: q.as_of
    {pipeline, extras} = Pipeline.build(merge_filter(%{q | as_of: at}, c.filter))
    guard = tenant_filter(c)
    pipeline = if guard == %{}, do: pipeline, else: [%{"$match" => guard} | pipeline]
    {if(snapshot?, do: %{c | as_of: at}, else: c), pipeline, extras}
  end

  @doc false
  def preview_write(%{resource: r} = q, c, kind) do
    snapshot? = snapshot_required?(kind, r, c)
    {c, pipeline, _} = write_input(q, c, snapshot?)

    stages =
      if kind == :update do
        {steps, fields} = Temporal.with_instant(c.as_of, fn -> assignments(r, c) end)
        steps ++ [%{"$set" => fields}]
      else
        []
      end

    %{
      operation: kind,
      collection: Collection.source(r, c),
      selection: pipeline,
      assignments: stages,
      snapshot?: snapshot?,
      integrity?: Integrity.enabled?(r, kind),
      temporal?: Info.temporal?(r)
    }
  end

  defp write_query(kind, q, c, r, o) do
    cond do
      snapshot_required?(kind, r, c) ->
        atomic(r, fn ->
          {c, pipeline, _} = write_input(q, c, true)

          with {:ok, rows} <- snapshot_write(r, c, pipeline, kind, o[:return_records?]) do
            if o[:return_records?] do
              {:ok, Enum.map(rows, &Bulk.put_metadata(&1, c))}
            else
              observed(r, kind, o, {:ok, rows})
              :ok
            end
          end
        end)

      q.combinations != [] ->
        atomic(r, fn -> do_write_query(kind, q, c, r, o) end)

      true ->
        do_write_query(kind, q, c, r, o)
    end
  end

  defp do_write_query(kind, q, c, r, o) do
    {c, pipeline, extras} = write_input(q, c, false)

    case pipeline do
      [%{"$match" => %{"_id" => %{"$eq" => _}} = match}] ->
        write_one(kind, r, c, match, o)

      _ ->
        atomic(r, fn -> write_many(kind, r, c, pipeline, extras, o) end)
    end
  end

  defp write_one(kind, r, c, match, o) do
    cond do
      !o[:return_records?] ->
        no_return(kind, r, c, match)

      kind == :update ->
        with {:ok, row} <- update_returning(r, c, match),
             do: {:ok, Enum.map(List.wrap(row), &Bulk.put_metadata(&1, c))}

      true ->
        with {:ok, doc} <-
               Mongo.find_one_and_delete(repo(r), Collection.source(r, c), match, opts(r, c)) do
          {:ok,
           for(
             d <- List.wrap(doc),
             do: WriteResult.load(r, :destroy, d, nil, c) |> Bulk.put_metadata(c)
           )}
        end
    end
  end

  # Literal assignments can reconstruct the post-image from a single findAndModify.
  @guard_retries 128
  defp update_returning(r, c, match) do
    if WriteResult.track_updates?(r) do
      tracked_update(r, c, match)
    else
      with {:ok, res} <- modify(r, c, match),
           do: {:ok, if(res.value, do: Collection.tag(Document.load(r, res.value), c))}
    end
  end

  defp tracked_update(r, %{atomics: []} = c, match) do
    with {:ok, res} <-
           Mongo.find_one_and_update(
             repo(r),
             Collection.source(r, c),
             match,
             changes(r, c),
             [return_document: :before] ++ opts(r, c)
           ) do
      if res.value do
        current = Map.merge(res.value, bson_document(Document.dump(r, c.attributes)))
        {:ok, WriteResult.load(r, :update, res.value, current, c)}
      else
        {:ok, nil}
      end
    end
  end

  defp tracked_update(r, c, match) do
    [%{"$set" => fields}] = update = changes(r, c)

    case integer_delta(r, c, fields) do
      {key, delta} -> increment_returning(r, c, match, update, key, delta)
      nil -> guarded_update(r, c, match, fields)
    end
  end

  defp integer_delta(r, c, fields) do
    with [{key, expression}] <- Map.to_list(fields),
         true <- is_map(expression),
         [{op, [ref, %{"$literal" => n}]}] <- Map.to_list(expression),
         true <- op in ["$add", "$subtract"] and is_integer(n) and ref == "$" <> key,
         [{attr, _}] <- c.atomics,
         Ash.Type.Integer <- Info.attribute(r, attr).type do
      {key, if(op == "$add", do: n, else: -n)}
    else
      _ -> nil
    end
  end

  # MongoDB can promote overflowing arithmetic to floating point. Only
  # reconstruct a result when the stored operand and sum are exact integers.
  # A miss writes nothing, so nullable, missing and overflow cases can safely
  # use the general expression path. Never replay errors or ambiguous writes.
  defp increment_returning(r, c, match, update, key, delta) do
    field = "$" <> key

    bound =
      if delta >= 0,
        do: %{"$lte" => [field, 9_223_372_036_854_775_807 - delta]},
        else: %{"$gte" => [field, -9_223_372_036_854_775_808 - delta]}

    exact = %{"$in" => [%{"$type" => field}, ["int", "long"]]}
    guard = %{"$and" => [match, %{"$expr" => %{"$and" => [exact, bound]}}]}

    with {:ok, res} <-
           Mongo.find_one_and_update(
             repo(r),
             Collection.source(r, c),
             guard,
             update,
             [return_document: :before] ++ opts(r, c)
           )
           |> Pipeline.translate_error(c.atomics) do
      if res.value do
        current = Map.update!(res.value, key, &(&1 + delta))
        {:ok, WriteResult.load(r, :update, res.value, current, c)}
      else
        update_expression(r, c, match, [key], @guard_retries)
      end
    end
  end

  defp guarded_update(r, c, match, fields) do
    run = fn -> update_expression(r, c, match, Map.keys(fields), @guard_retries) end
    # BSON document equality depends on key order, which decoding into an
    # Elixir map can lose. Use a snapshot instead of re-encoding the guard.
    if Enum.any?(Map.keys(c.attributes) ++ Keyword.keys(c.atomics), fn key ->
         type = Info.attribute(r, key).type
         match?({:array, _}, type) or Ash.Type.storage_type(type) in [:map, :object]
       end),
       do: atomic(r, run),
       else: run.()
  end

  # MongoDB returns only one image. Guard the pre-read of expression targets
  # so a concurrent write cannot invalidate the reported delta. Only retry
  # a confirmed miss, never a write with an uncertain result.
  defp update_expression(r, c, match, keys, left) do
    projection = Map.new(keys, &{&1, 1})

    case Mongo.find_one(
           repo(r),
           Collection.source(r, c),
           match,
           [projection: projection] ++ opts(r, c)
         ) do
      nil ->
        {:ok, nil}

      {:error, _} = error ->
        error

      old ->
        guarded =
          if in_transaction?(r) or keys == [] do
            match
          else
            tests =
              Enum.flat_map(keys, fn key ->
                type = %{"$type" => "$" <> key}

                case Map.fetch(old, key) do
                  :error ->
                    [%{"$eq" => [type, "missing"]}]

                  {:ok, value} ->
                    literal = %{"$literal" => value}
                    [%{"$eq" => [type, %{"$type" => literal}]}, %{"$eq" => ["$" <> key, literal]}]
                end
              end)

            %{"$and" => [match, %{"$expr" => %{"$and" => tests}}]}
          end

        with {:ok, res} <- modify(r, c, guarded) do
          cond do
            res.value ->
              before = res.value |> Map.drop(keys) |> Map.merge(Map.take(old, keys))
              {:ok, WriteResult.load(r, :update, before, res.value, c)}

            guarded == match ->
              {:ok, nil}

            left > 0 ->
              Operation.retry(r, :guard, @guard_retries - left + 2, 0)

              if left < @guard_retries,
                do: Process.sleep(:rand.uniform(min(10, @guard_retries - left)))

              update_expression(r, c, match, keys, left - 1)

            true ->
              stale(r, c)
          end
        end
    end
  end

  # Keep simple mutations on MongoDB. For joins, pagination and returning
  # writes, freeze the target set before the first change can affect a later
  # match. Bound each $in command while keeping one transaction for all chunks.
  defp write_many(kind, r, c, pipeline, extras, o) do
    case {pipeline, o[:return_records?]} do
      {[], return} when return != true ->
        no_return(kind, r, c, %{})

      {[%{"$match" => match}], return} when return != true ->
        no_return(kind, r, c, match)

      _ ->
        keys = Map.keys(c.attributes) ++ Keyword.keys(c.atomics)
        touched = Enum.map(keys, &Document.field(r, &1))

        mutation = mutation(kind, r, c)

        plan =
          cond do
            !o[:return_records?] ->
              :none

            kind == :destroy ->
              :deleted

            Enum.all?(pipeline, &match?(%{"$match" => _}, &1)) ->
              return_plan(r, c, mutation)

            true ->
              :fetch
          end

        select =
          cond do
            is_tuple(plan) ->
              fields = Map.new(Info.attributes(r), &{Document.field(r, &1), 1})
              [%{"$project" => Map.put(fields, "_id", 1)}]

            plan == :none or (kind == :update and !WriteResult.track_updates?(r)) ->
              [%{"$project" => %{"_id" => 1}}]

            kind == :destroy ->
              []

            true ->
              [%{"$project" => Map.new(["_id" | touched], &{&1, 1})}]
          end

        with {:ok, plan, docs} <- targets(r, pipeline ++ select, c, plan, touched) do
          docs
          |> Stream.uniq_by(& &1["_id"])
          |> Stream.chunk_every(1000)
          |> Enum.reduce_while({:ok, []}, fn batch, {:ok, acc} ->
            sel = %{"_id" => %{"$in" => Enum.map(batch, & &1["_id"])}}

            with {:ok, res} <- mutate(mutation, r, c, sel),
                 {:ok, rows} <- returning(plan, r, c, sel, batch, res) do
              unless o[:return_records?], do: Operation.counts(r, kind, res)

              records =
                Enum.zip_with(batch, rows, fn old, doc ->
                  old =
                    if plan == :fetch,
                      do: Map.merge(Map.drop(doc, touched), old),
                      else: old

                  WriteResult.load(r, kind, old, if(kind == :update, do: doc), c, extras)
                  |> Bulk.put_metadata(c)
                end)

              {:cont, {:ok, [records | acc]}}
            else
              error -> {:halt, error}
            end
          end)
          |> case do
            {:ok, groups} ->
              if o[:return_records?],
                do: {:ok, groups |> Enum.reverse() |> List.flatten()},
                else: :ok

            error ->
              error
          end
        end
    end
  end

  # A cursor that fits in the initial MongoDB response can reuse all
  # pre-images. For larger results freeze just the IDs and changed fields,
  # then reload the stored rows in bounded batches after each update.
  defp targets(r, pipeline, c, plan, touched) do
    with {:ok, cursor} <- open_cursor(r, pipeline, c) do
      if is_tuple(plan) and cursor.cursor != 0 do
        keys = if WriteResult.track_updates?(r), do: ["_id" | touched], else: ["_id"]
        {:ok, :fetch, Enum.map(cursor, &Map.take(&1, keys))}
      else
        {:ok, plan, Enum.to_list(cursor)}
      end
    end
  end

  # Only simple selections expose unmodified pre-images. The transaction
  # ensures that the selected versions are the ones update_many changed.
  defp return_plan(r, c, [%{"$set" => fields}]) do
    cond do
      Enum.any?(Map.keys(fields), &String.contains?(&1, ".")) ->
        :fetch

      c.atomics == [] ->
        values = Map.new(fields, fn {key, %{"$literal" => value}} -> {key, value} end)
        {:set, bson_document(values)}

      true ->
        integer_delta(r, c, fields) || :fetch
    end
  end

  defp returning(plan, r, c, sel, batch, res) do
    cond do
      plan == :none ->
        {:ok, []}

      plan == :deleted ->
        {:ok, batch}

      is_tuple(plan) and res.matched_count == length(batch) and exact_batch?(plan, batch) ->
        {:ok, Enum.map(batch, &post_image(&1, plan))}

      true ->
        reload_batch(r, c, sel, batch)
    end
  end

  defp reload_batch(r, c, sel, batch) do
    with {:ok, docs} <- fetch(r, [%{"$match" => sel}], c) do
      by_id = Map.new(docs, &{&1["_id"], &1})
      {:ok, Enum.map(batch, &Map.fetch!(by_id, &1["_id"]))}
    end
  end

  defp exact_batch?({:set, _}, _), do: true

  defp exact_batch?({key, delta}, batch) do
    Enum.all?(batch, fn doc ->
      n = doc[key]
      is_integer(n) and (n + delta) in -9_223_372_036_854_775_808..9_223_372_036_854_775_807
    end)
  end

  defp post_image(doc, {:set, fields}), do: Map.merge(doc, fields)
  defp post_image(doc, {key, delta}), do: Map.update!(doc, key, &(&1 + delta))

  defp modify(r, c, sel) do
    Mongo.find_one_and_update(
      repo(r),
      Collection.source(r, c),
      sel,
      changes(r, c),
      [return_document: :after] ++ opts(r, c)
    )
    |> Pipeline.translate_error(c.atomics)
  end

  defp no_return(kind, r, c, match) do
    with {:ok, res} <- mutate(mutation(kind, r, c), r, c, match),
         do: Operation.counts(r, kind, res)
  end

  defp mutation(:destroy, _, _), do: :destroy
  defp mutation(:update, r, c), do: changes(r, c)

  defp mutate(update, r, c, sel) when is_list(update) do
    Mongo.update_many(repo(r), Collection.source(r, c), sel, update, opts(r, c))
    |> Pipeline.translate_error(c.atomics)
  end

  defp mutate(:destroy, r, c, sel),
    do: Mongo.delete_many(repo(r), Collection.source(r, c), sel, opts(r, c))
end
