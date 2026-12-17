defmodule AshMongoDB.Backfill do
  @moduledoc """
  Apply reviewed `AshMongoDB.DocumentMigration` snapshots to dedicated collections.
  Use small batches during a maintenance window. Stop writers using the old
  shape first. Run before tightening validators. This bypasses Ash actions.

      AshMongoDB.Backfill.run(Item, dry_run: true)
      AshMongoDB.Backfill.run(Item, batch_size: 100, max_batches: 5)

  Repeat after a pause or interruption. Each write rechecks its predicate.
  Completed snapshots are recorded per database. Counts are document changes
  across steps, so one document can count more than once. Conversions follow
  [MongoDB conversion rules](https://www.mongodb.com/docs/manual/reference/operator/aggregation/convert/)
  and can lose precision. Back up first. Invalid conversions stop the run.
  """
  alias AshMongoDB.{Connection, DocumentMigration, Migrations}
  alias Ash.Resource.Info
  @history "__ash_document_migrations"
  @typedoc "Progress for this call. Re-run with the same files to resume."
  @type progress :: %{
          status: :paused | :complete,
          batches: non_neg_integer(),
          modified: non_neg_integer()
        }
  @doc """
  Process pending versions. Use `tenant: "acme"` for context tenancy.
  Dry runs return pending steps without locking or writing. Replace manual
  steps in unapplied snapshots only after resolving the underlying change.

      AshMongoDB.Backfill.run(Item, batch_size: 250)
  """
  @spec run(Ash.Resource.t(), keyword()) :: progress() | {:preview, [DocumentMigration.plan()]}
  def run(r, opts \\ []) do
    opts =
      Keyword.validate!(opts, [
        :path,
        :tenant,
        :collection,
        dry_run: false,
        batch_size: 500,
        max_batches: :infinity
      ])

    unless opts[:batch_size] in 1..1000 and
             (opts[:max_batches] == :infinity or
                (is_integer(opts[:max_batches]) and opts[:max_batches] > 0)) and
             is_boolean(opts[:dry_run]),
           do: raise(ArgumentError, "invalid batch options")

    if Info.multitenancy_strategy(r) == :attribute or Info.temporal?(r) or
         !is_nil(Info.base_filter(r)) or Mongo.get_session([]) != nil,
       do: raise(ArgumentError, "requires a dedicated non-temporal collection outside sessions")

    db = Connection.options(r, Map.new(opts))

    ctx = %{
      repo: Connection.repo(r),
      coll: AshMongoDB.Collection.resolve(r, opts[:collection]),
      db: db,
      size: opts[:batch_size],
      max: opts[:max_batches]
    }

    if opts[:dry_run],
      do: {:preview, pending(r, opts, ctx)},
      else:
        Migrations.with_lock(r, opts, fn ->
          plans = pending(r, opts, ctx)
          for plan <- plans, step <- plan.steps, do: compile_step(step)

          Enum.reduce_while(plans, %{batches: 0, modified: 0, status: :complete}, fn plan,
                                                                                     progress ->
            id = Enum.join([inspect(r), ctx.coll, plan.version], ":")
            # Pin the checksum before the first batch. A crashed runner can
            # replay the guarded steps, but must not silently switch plans.
            entry = %{
              "resource" => inspect(r),
              "collection" => ctx.coll,
              "version" => plan.version,
              "hash" => hash(plan),
              "complete" => false
            }

            Mongo.update_one!(
              ctx.repo,
              @history,
              %{"_id" => id},
              %{"$setOnInsert" => entry},
              [upsert: true] ++ db
            )

            result =
              Enum.reduce_while(plan.steps, progress, fn step, acc ->
                execute(ctx, compile_step(step), acc)
              end)

            if result.status == :paused do
              {:halt, result}
            else
              %{matched_count: 1} =
                Mongo.update_one!(
                  ctx.repo,
                  @history,
                  %{"_id" => id, "hash" => hash(plan)},
                  %{"$set" => %{"complete" => true}},
                  db
                )

              {:cont, result}
            end
          end)
        end)
  end

  defp hash(plan),
    do: :crypto.hash(:sha256, :erlang.term_to_binary(plan, [:deterministic])) |> Base.encode16()

  defp pending(r, opts, ctx) do
    plans = DocumentMigration.plans(r, opts)

    rows =
      Mongo.find(
        ctx.repo,
        @history,
        %{"resource" => inspect(r), "collection" => ctx.coll},
        [sort: [version: 1]] ++ ctx.db
      )
      |> Enum.to_list()

    unless Enum.map(rows, & &1["hash"]) == Enum.map(Enum.take(plans, length(rows)), &hash/1),
      do: raise(ArgumentError, "missing or modified document history")

    completed = Enum.take_while(rows, & &1["complete"])

    if length(completed) < length(rows) - 1,
      do: raise(ArgumentError, "inconsistent document migration history")

    Enum.drop(plans, length(completed))
  end

  defp compile_step({k, _}) when k in [:optional, :retain], do: :skip

  defp compile_step({:manual, field, _}),
    do: raise(ArgumentError, "manual migration required for #{field}")

  defp compile_step({:rename, from, to}) do
    present = %{"$exists" => true}

    {%{from => present, to => %{"$exists" => false}}, %{"$rename" => %{from => to}},
     %{from => present, to => present}}
  end

  defp compile_step({:required_default, key, value}),
    do: {%{key => nil}, %{"$set" => %{key => value}}, nil}

  defp compile_step({:default, key, value}) do
    {%{key => %{"$exists" => false}}, %{"$set" => %{key => value}}, nil}
  end

  defp compile_step({:convert, key, type}) when type in ["long", "double", "string", "bool"] do
    allowed = if type == "long", do: ["int", "long"], else: [type]
    type_check = %{"$in" => [%{"$type" => "$" <> key}, ["null", "missing" | allowed]]}

    {%{"$expr" => %{"$not" => [type_check]}},
     [%{"$set" => %{key => %{"$convert" => %{"input" => "$" <> key, "to" => type}}}}], nil}
  end

  defp execute(_, :skip, acc), do: {:cont, acc}

  defp execute(ctx, {filter, update, collision} = step, acc) do
    projection = [projection: %{"_id" => 1}]

    if collision &&
         Mongo.count_documents!(ctx.repo, ctx.coll, collision, [limit: 1] ++ ctx.db) > 0,
       do: raise(ArgumentError, "rename target already exists")

    ids =
      Mongo.find(ctx.repo, ctx.coll, filter, [limit: ctx.size] ++ projection ++ ctx.db)
      |> Enum.map(& &1["_id"])

    cond do
      ids == [] ->
        {:cont, acc}

      acc.batches == ctx.max ->
        {:halt, %{acc | status: :paused}}

      true ->
        guarded = Map.put(filter, "_id", %{"$in" => ids})
        result = Mongo.update_many!(ctx.repo, ctx.coll, guarded, update, ctx.db)

        if result.matched_count > 0 and result.modified_count == 0,
          do: raise(ArgumentError, "backfill made no progress")

        execute(ctx, step, %{
          acc
          | batches: acc.batches + 1,
            modified: acc.modified + result.modified_count
        })
    end
  end
end
