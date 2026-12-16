defmodule AshMongoDB.ChangeStream do
  @moduledoc false
  alias AshMongoDB.{Connection, Document}

  def open(r, coll, opts) do
    if Mongo.get_session([]),
      do: raise(ArgumentError, "change streams cannot run inside a session")

    opts =
      Keyword.validate!(opts, [
        :tenant,
        :operations,
        :images,
        :on_resume_token,
        :resume_after,
        :start_after,
        :start_at_operation_time,
        :batch_size,
        :max_time
      ])

    if Enum.count([:resume_after, :start_after, :start_at_operation_time], &opts[&1]) > 1,
      do: raise(ArgumentError, "choose one resume position")

    at =
      %{
        resumeAfter: opts[:resume_after],
        startAfter: opts[:start_after],
        startAtOperationTime: opts[:start_at_operation_time]
      }
      |> Map.reject(fn {_, v} -> is_nil(v) end)

    images =
      case opts[:images] do
        nil ->
          %{fullDocument: "updateLookup"}

        :when_available ->
          %{fullDocument: "whenAvailable", fullDocumentBeforeChange: "whenAvailable"}

        :required ->
          %{fullDocument: "required", fullDocumentBeforeChange: "required"}
      end

    filter =
      case opts[:operations] do
        nil ->
          []

        ops when is_list(ops) and ops != [] ->
          unless Enum.all?(
                   ops,
                   &(&1 in [:insert, :update, :replace, :delete, :drop, :rename, :invalidate])
                 ),
                 do: raise(ArgumentError, "invalid change operation")

          [%{"$match" => %{"operationType" => %{"$in" => Enum.map(ops, &to_string/1)}}}]
      end

    pipeline = [%{"$changeStream" => Map.merge(at, images)} | filter]

    cmd = [
      aggregate: coll,
      pipeline: pipeline,
      cursor: if(opts[:batch_size], do: %{batchSize: opts[:batch_size]}, else: %{})
    ]

    driver = Keyword.take(opts, [:batch_size, :max_time]) ++ Connection.options(r, Map.new(opts))
    callback = opts[:on_resume_token] || fn _ -> :ok end

    case Mongo.ChangeStream.new(Connection.repo(r), cmd, callback, driver) do
      {:error, e} -> raise e
      cursor when coll == 1 -> cursor
      cursor -> Stream.map(cursor, &notification(r, &1, opts[:tenant]))
    end
  end

  defp notification(r, event, tenant) do
    doc = event["fullDocument"]
    before = event["fullDocumentBeforeChange"]
    changes = event["updateDescription"] || %{}
    updated = changes["updatedFields"] || %{}

    Ash.Notifier.Notification.new(r,
      data: if(doc, do: Document.load(r, doc)),
      metadata: %{
        operation: event["operationType"],
        key: event["documentKey"],
        resume_token: event["_id"],
        tenant: tenant,
        before: if(before, do: Document.load(r, before)),
        updated_fields: updated,
        changed_paths: Map.keys(updated),
        removed_paths: changes["removedFields"] || [],
        truncated_arrays: changes["truncatedArrays"] || [],
        cluster_time: event["clusterTime"],
        wall_time: event["wallTime"],
        session_id: event["lsid"],
        transaction_number: event["txnNumber"]
      }
    )
  end
end
