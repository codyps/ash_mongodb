defmodule AshMongoDB.Temporal do
  @moduledoc false
  alias Ash.Resource.Info
  alias AshMongoDB.{DataLayer, Document, Connection, Pipeline, Ranges, WriteResult}

  # Compilation recurses through nested joins. Pin their validity tests
  # to the root instant, including when the root itself is non-temporal.
  def with_instant(at, fun) do
    at = if is_struct(at, Ash.Range), do: at.lower, else: at
    previous = Process.get(__MODULE__)
    Process.put(__MODULE__, Ash.Temporal.resolve_read_as_of(at) || previous || DateTime.utc_now())

    try do
      fun.()
    after
      if previous, do: Process.put(__MODULE__, previous), else: Process.delete(__MODULE__)
    end
  end

  def instant, do: Process.get(__MODULE__)

  def scope(r, at) do
    if period = Info.temporal_attribute(r) do
      field = "$" <> Document.field(r, period)

      {predicate, arg} =
        case at || instant() do
          %Ash.Range{} = range -> {:range_overlaps, Ranges.dump(range)}
          %DateTime{} = instant -> {:range_contains, Ranges.bound(instant)}
          _ -> {:range_contains, Ranges.bound(DateTime.utc_now())}
        end

      [%{"$match" => %{"$expr" => Ranges.compile(predicate, [field, %{"$literal" => arg}])}}]
    else
      []
    end
  end

  defp key(r), do: Document.field(r, Info.temporal_attribute(r))

  def insert(r, c, doc, operation) do
    {:ok, period} = Ash.Temporal.write_period(r, c.as_of || :now)
    doc = doc |> Map.delete("_id") |> Map.put(key(r), Ranges.dump(period))
    with :ok <- save(r, c, doc), do: {:ok, WriteResult.load(r, operation, nil, doc, c)}
  end

  # Serialize concurrent attempts to claim the same logical key. A normal
  # unique index cannot enforce non-overlap for a period with two ends.
  defp reserve(r, c, fields, doc, where) do
    keys = Enum.map(fields, &Document.field(r, &1))
    match = Map.new(keys, &{&1, %{"$eq" => Map.fetch!(doc, &1)}})

    guard =
      :crypto.hash(
        :sha256,
        :erlang.term_to_binary({DataLayer.source(r), match}, [:deterministic])
      )
      |> Base.encode16()

    period = Document.cast(Info.temporal_period(r), doc[key(r)])
    p = [%{"$match" => match}] ++ scope(r, period) ++ where ++ [%{"$limit" => 1}]

    with {:ok, _} <-
           Mongo.update_one(
             Connection.repo(r),
             "__ash_temporal_guards",
             %{"_id" => guard},
             %{"$inc" => %{"n" => 1}},
             [upsert: true] ++ Connection.options(r, c)
           ),
         {:ok, rows} <- DataLayer.fetch(r, p, c) do
      case rows do
        [] ->
          :ok

        _ ->
          {:error,
           Ash.Error.Changes.InvalidChanges.exception(
             fields: fields,
             message: "overlapping validity period"
           )}
      end
    end
  end

  defp identities(r, c, doc) do
    Enum.reduce_while(Info.identities(r), :ok, fn id, _ ->
      keys =
        if Info.multitenancy_strategy(r) == :attribute and !id.all_tenants?,
          do: Enum.uniq([Info.multitenancy_attribute(r) | id.keys]),
          else: id.keys

      skip =
        (id.nils_distinct? && Enum.any?(keys, &is_nil(doc[Document.field(r, &1)]))) ||
          (id.where &&
             !Ash.Expr.eval!(id.where,
               resource: r,
               record: Document.load(r, doc),
               domain: c.domain
             ))

      if skip do
        {:cont, :ok}
      else
        where = if id.where, do: Pipeline.filter(r, Ash.Filter.parse!(r, id.where)), else: []

        case reserve(r, c, keys, doc, where) do
          :ok -> {:cont, :ok}
          err -> {:halt, err}
        end
      end
    end)
  end

  defp save(r, c, doc) do
    case doc[key(r)] do
      %{"bounds" => "[)", "empty?" => false} ->
        with :ok <- reserve(r, c, Info.primary_key(r), doc, []),
             :ok <- identities(r, c, doc),
             {:ok, _} <-
               Mongo.insert_one(
                 Connection.repo(r),
                 DataLayer.source(r),
                 Map.delete(doc, "_id"),
                 Connection.options(r, c)
               ),
             do: :ok

      _ ->
        {:error, ArgumentError.exception("temporal writes require nonempty [) periods")}
    end
  end

  def mutate(r, c, pipeline, operation, changes) do
    # Select versions first so newly split portions cannot be selected again.
    with {:ok, rows} <- DataLayer.fetch(r, pipeline, c) do
      rows
      |> Enum.uniq_by(& &1["_id"])
      |> Enum.reduce_while({:ok, []}, fn row, {:ok, acc} ->
        case revise(r, c, row["_id"], operation, changes) do
          {:ok, v} -> {:cont, {:ok, [v | acc]}}
          err -> {:halt, err}
        end
      end)
      |> case do
        {:ok, records} -> {:ok, Enum.reverse(records)}
        error -> error
      end
    end
  end

  defp revise(r, c, id, operation, changes) do
    selector = %{"_id" => id}

    fields =
      case changes do
        [] -> %{}
        [%{"$set" => assignments}] -> assignments
      end

    pipeline = [
      %{"$match" => selector},
      %{
        "$project" => %{"before" => "$$ROOT", "after" => %{"$mergeObjects" => ["$$ROOT", fields]}}
      }
    ]

    with {:ok, [%{"before" => old, "after" => updated}]} <-
           DataLayer.fetch(r, pipeline, c) |> Pipeline.translate_error(c.atomics),
         {:ok, window} <- Ash.Temporal.write_period(r, c.as_of || :now),
         :ok <- valid_window(window),
         {:ok, %{deleted_count: 1}} <-
           Mongo.delete_one(
             Connection.repo(r),
             DataLayer.source(r),
             selector,
             Connection.options(r, c)
           ) do
      period = old[key(r)]
      target = Ranges.dump(window)
      lo = max(period["lower"] || target["lower"], target["lower"] || period["lower"])

      hi =
        if is_struct(c.as_of, Ash.Range),
          do: earlier(period["upper"], target["upper"]),
          else: period["upper"]

      current =
        if operation != :destroy do
          updated
          |> Map.delete("_id")
          |> Map.put(key(r), %{period | "lower" => lo, "upper" => hi})
        end

      with :ok <- portion(r, c, old, period["lower"], lo),
           :ok <- portion(r, c, old, hi, period["upper"]),
           :ok <- if(current, do: save(r, c, current), else: :ok) do
        {:ok, WriteResult.load(r, operation, old, current, c)}
      end
    else
      {:ok, _} -> {:error, Ash.Error.Changes.StaleRecord.exception(resource: r, filter: c.filter)}
      {:error, _} = error -> error
    end
  end

  defp earlier(nil, b), do: b
  defp earlier(a, nil), do: a
  defp earlier(a, b), do: min(a, b)

  defp valid_window(%Ash.Range{bounds: :"[)"} = w) do
    if Ash.Range.empty?(w), do: {:error, ArgumentError.exception("empty write period")}, else: :ok
  end

  defp valid_window(_),
    do: {:error, ArgumentError.exception("temporal writes require [) periods")}

  defp portion(_, _, _, v, v), do: :ok

  defp portion(r, c, old, lo, hi) do
    save(r, c, Map.update!(old, key(r), &%{&1 | "lower" => lo, "upper" => hi}))
  end
end
