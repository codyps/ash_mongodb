defmodule AshMongoDB.DataLayer do
  @moduledoc "Ash data layer for resources stored in a MongoDB replica set."
  @behaviour Ash.DataLayer
  alias AshMongoDB.{Pipeline, Document, Sandbox}
  alias Ash.Resource.Info
  alias Ash.Actions.Helpers.Bulk

  @mongo %Spark.Dsl.Section{
    name: :mongodb,
    schema: [
      repo: [type: :atom, required: true],
      collection: [type: :string, required: true]
    ]
  }
  use Spark.Dsl.Extension, sections: [@mongo]

  def repo(r), do: Spark.Dsl.Extension.get_opt(r, [:mongodb], :repo)
  def source(r), do: Spark.Dsl.Extension.get_opt(r, [:mongodb], :collection)
  defp opts(r), do: Sandbox.options(repo(r))

  def can?(_, {a, k}) when a in [:aggregate, :query_aggregate],
    do: k in [:count, :sum, :min, :max, :avg, :list, :first, :exists]

  def can?(_, {a, _})
      when a in [:filter_expr, :sort, :filter_relationship, :aggregate_relationship],
      do: true

  def can?(r, {:join, dest}), do: Info.data_layer(dest) == __MODULE__ and repo(r) == repo(dest)
  def can?(_, {:atomic, kind}) when kind in [:create, :update, :upsert], do: true

  def can?(_, feature),
    do:
      feature in ~w(composite_primary_key read create update destroy upsert bulk_create update_query destroy_query changeset_filter expr_error transact filter boolean_filter sort limit offset nested_expressions aggregate_filter aggregate_sort expression_calculation expression_calculation_sort)a

  def resource_to_query(r, domain),
    do: %{
      resource: r,
      domain: domain,
      filter: nil,
      sort: [],
      limit: nil,
      offset: 0,
      calculations: [],
      aggregates: []
    }

  def filter(q, f, _), do: {:ok, merge_filter(q, f)}
  defp merge_filter(q, nil), do: q
  defp merge_filter(%{filter: nil} = q, f), do: %{q | filter: f}
  defp merge_filter(q, f), do: %{q | filter: Ash.Filter.add_to_filter!(q.filter, f)}
  def limit(q, l, _), do: {:ok, %{q | limit: l}}
  def offset(q, n, _), do: {:ok, %{q | offset: n}}
  def sort(q, s, _), do: {:ok, %{q | sort: s}}
  def add_aggregate(q, a, _), do: {:ok, %{q | aggregates: [a | q.aggregates]}}
  def add_calculations(q, c, _), do: {:ok, %{q | calculations: q.calculations ++ c}}

  defp fetch(r, p) do
    case Mongo.aggregate(repo(r), source(r), p, opts(r)) do
      {:error, e} -> {:error, e}
      stream -> {:ok, Enum.to_list(stream)}
    end
  end

  def run_query(q, r) do
    {p, extra} = Pipeline.build(q)
    with {:ok, docs} <- fetch(r, p), do: {:ok, Enum.map(docs, &Document.load(r, &1, extra))}
  end

  def run_aggregate_query(q, aggs, r) do
    {p, _} = Pipeline.build(q)
    indexed = Enum.with_index(aggs, fn a, i -> {a, "a#{i}"} end)
    facets = Map.new(indexed, fn {a, k} -> {k, Pipeline.group(r, a)} end)

    with {:ok, [doc]} <- fetch(r, p ++ [%{"$facet" => facets}]) do
      {:ok,
       Map.new(indexed, fn {a, k} ->
         v =
           case doc[k] do
             [%{"value" => v}] when not is_nil(v) -> v
             _ -> Pipeline.default(a)
           end

         {a.name, Document.cast(a, v)}
       end)}
    end
  end

  def prefer_transaction_for_atomic_updates?(_), do: false
  def in_transaction?(r), do: Process.get(__MODULE__) == repo(r)
  def rollback(_, reason), do: throw({__MODULE__, reason})

  def transaction(r, fun, _, _) do
    atomic(r, fn -> {:ok, fun.()} end)
  end

  defp atomic(r, fun) do
    cond do
      in_transaction?(r) ->
        fun.()

      Mongo.get_session([]) != nil ->
        {:error, RuntimeError.exception("cannot switch Mongo sessions")}

      true ->
        Mongo.transaction(
          repo(r),
          fn ->
            Process.put(__MODULE__, repo(r))

            try do
              fun.()
            catch
              {__MODULE__, reason} -> {:error, reason}
            after
              Process.delete(__MODULE__)
            end
          end,
          transaction_retry_timeout_s: 0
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

    record = struct!(record, values)

    Document.dump(r, Map.take(record, Enum.map(Info.attributes(r), & &1.name)))
    |> Map.put("_id", Document.identity(r, record))
  end

  def create(r, c) do
    insert(r, document(r, c))
  end

  defp insert(r, d) do
    with {:ok, _} <- Mongo.insert_one(repo(r), source(r), d, opts(r)),
         do: {:ok, Document.load(r, d)}
  end

  def upsert(r, c, keys, identity \\ nil) do
    keys = keys || Info.primary_key(r)
    d = document(r, c)

    match =
      Map.new(keys, fn name ->
        key = Document.field(r, name)
        {key, %{"$eq" => Map.fetch!(d, key)}}
      end)

    if map_size(match) == 0, do: raise(ArgumentError, "upsert needs at least one key")

    cond do
      identity && identity.nils_distinct? && Enum.any?(match, fn {_, v} -> is_nil(v["$eq"]) end) ->
        insert(r, d)

      identity && identity.where &&
          !Ash.Expr.eval!(identity.where,
            resource: r,
            record: Document.load(r, d),
            domain: c.domain
          ) ->
        insert(r, d)

      not is_nil(c.filter) or c.atomics != [] or not is_nil(identity && identity.where) ->
        atomic(r, fn -> conflict_upsert(r, c, keys, d, match, identity && identity.where) end)

      true ->
        do_upsert(r, c, keys, d, match)
    end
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
        scope ++ [%{"$limit" => 2}] ++ steps ++ [%{"$set" => %{"__ash_apply" => value}}]

    with {:ok, docs} <- fetch(r, p) do
      case docs do
        [] ->
          with {:ok, record} <- insert(r, d),
               do: {:ok, Ash.Resource.put_metadata(record, :upsert_action, :create)}

        [%{"__ash_apply" => true} = doc] ->
          changeset = %{
            c
            | data: Document.load(r, doc),
              attributes: Map.new(upsert_fields(r, c, keys)),
              filter: nil,
              atomics: Enum.map(c.atomics, fn {name, e} -> {name, incoming(r, e, d)} end)
          }

          with {:ok, record} <- update(r, changeset),
               do: {:ok, Ash.Resource.put_metadata(record, :upsert_action, :update)}

        [doc] ->
          {:ok, Ash.Resource.put_metadata(Document.load(r, doc), :upsert_skipped, true)}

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

  defp do_upsert(r, c, keys, d, match) do
    set = Document.dump(r, upsert_fields(r, c, keys))
    update = %{"$setOnInsert" => Map.drop(d, Map.keys(set)), "$set" => set}

    with {:ok, res} <-
           Mongo.find_one_and_update(
             repo(r),
             source(r),
             match,
             update,
             [upsert: true, return_document: :after] ++ opts(r)
           ) do
      action = if res.updated_existing, do: :update, else: :create
      {:ok, Ash.Resource.put_metadata(Document.load(r, res.value), :upsert_action, action)}
    end
  end

  def bulk_create(r, stream, o) do
    cs = Enum.to_list(stream)

    atomic(r, fn ->
      result =
        if o[:upsert?] do
          Enum.reduce_while(cs, {:ok, []}, fn c, {:ok, acc} ->
            c = Ash.Changeset.set_context(c, %{private: %{upsert_fields: o[:upsert_fields]}})

            case upsert(r, c, o[:upsert_keys], o[:identity]) do
              {:ok, v} -> {:cont, {:ok, [v | acc]}}
              err -> {:halt, err}
            end
          end)
          |> case do
            {:ok, vs} -> {:ok, Enum.reverse(vs)}
            err -> err
          end
        else
          docs = Enum.map(cs, &document(r, &1))

          with {:ok, _} <- Mongo.insert_many(repo(r), source(r), docs, opts(r)),
               do: {:ok, Enum.map(docs, &Document.load(r, &1))}
        end

      with {:ok, vs} <- result do
        if o[:return_records?] do
          records = Enum.zip_with(vs, cs, &Bulk.put_metadata/2)
          {:ok, Enum.reject(records, &Ash.Resource.get_metadata(&1, :upsert_skipped))}
        else
          :ok
        end
      end
    end)
  end

  defp selector(r, c) do
    m = %{"_id" => Document.identity(r, c.data)}
    if c.filter, do: Map.put(m, "$expr", Pipeline.scalar(r, c.filter)), else: m
  end

  defp changes(r, c) do
    if Enum.any?(
         Info.primary_key(r),
         &(Map.has_key?(c.attributes, &1) or Keyword.has_key?(c.atomics, &1))
       ),
       do: raise(ArgumentError, "Mongo primary keys are immutable")

    attrs = Map.new(Document.dump(r, c.attributes), fn {k, v} -> {k, %{"$literal" => v}} end)

    fields =
      Enum.reduce(c.atomics, attrs, fn {k, e}, acc ->
        Map.put(acc, Document.field(r, k), Pipeline.scalar(r, e))
      end)

    [%{"$set" => fields}]
  end

  def update(r, c) do
    with {:ok, res} <- modify(r, c, selector(r, c)) do
      if res.value, do: {:ok, Document.load(r, res.value)}, else: stale(r, c)
    end
  end

  def destroy(r, c) do
    with {:ok, d} <- Mongo.find_one_and_delete(repo(r), source(r), selector(r, c), opts(r)),
         do: if(d, do: :ok, else: stale(r, c))
  end

  defp stale(r, c),
    do: {:error, Ash.Error.Changes.StaleRecord.exception(resource: r, filter: c.filter)}

  def update_query(q, c, r, o), do: write_query(:update, q, c, r, o)
  def destroy_query(q, c, r, o), do: write_query(:destroy, q, c, r, o)

  defp write_query(kind, q, c, r, o) do
    {pipeline, extras} = Pipeline.build(merge_filter(q, c.filter))

    case pipeline do
      [%{"$match" => %{"_id" => _} = match}] ->
        write_one(kind, r, c, match, o)

      _ ->
        atomic(r, fn -> write_many(kind, r, c, pipeline, extras, o) end)
    end
  end

  # Ash also dispatches single-record atomic actions through update_query.
  # One findAndModify avoids a transaction conflict between concurrent increments.
  defp write_one(kind, r, c, match, o) do
    result =
      case kind do
        :update ->
          with {:ok, res} <- modify(r, c, match), do: {:ok, res.value}

        :destroy ->
          Mongo.find_one_and_delete(repo(r), source(r), match, opts(r))
      end

    with {:ok, doc} <- result do
      if o[:return_records?] do
        {:ok, Enum.map(List.wrap(doc), &Bulk.put_metadata(Document.load(r, &1), c))}
      else
        :ok
      end
    end
  end

  defp write_many(kind, r, c, pipeline, extras, o) do
    # Simple predicates can be sent directly when no rows must be returned.
    targets =
      case {pipeline, o[:return_records?]} do
        {[], return} when return != true ->
          {:ok, %{}, []}

        {[%{"$match" => match}], return} when return != true ->
          {:ok, match, []}

        _ ->
          projection =
            if kind == :destroy && o[:return_records?],
              do: [],
              else: [%{"$project" => %{"_id" => 1}}]

          with {:ok, docs} <- fetch(r, pipeline ++ projection) do
            {:ok, %{"_id" => %{"$in" => Enum.map(docs, & &1["_id"])}}, docs}
          end
      end

    with {:ok, sel, docs} <- targets,
         {:ok, _} <- mutate(kind, r, c, sel) do
      if o[:return_records?] do
        records = if kind == :update, do: fetch(r, [%{"$match" => sel}]), else: {:ok, docs}

        with {:ok, rows} <- records,
             do: {:ok, Enum.map(rows, &Bulk.put_metadata(Document.load(r, &1, extras), c))}
      else
        :ok
      end
    end
  end

  defp modify(r, c, sel) do
    Mongo.find_one_and_update(
      repo(r),
      source(r),
      sel,
      changes(r, c),
      [return_document: :after] ++ opts(r)
    )
    |> Pipeline.translate_error(c.atomics)
  end

  defp mutate(:update, r, c, sel) do
    Mongo.update_many(repo(r), source(r), sel, changes(r, c), opts(r))
    |> Pipeline.translate_error(c.atomics)
  end

  defp mutate(:destroy, r, _c, sel), do: Mongo.delete_many(repo(r), source(r), sel, opts(r))
end
