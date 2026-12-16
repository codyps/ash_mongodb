defmodule AshMongoDB.Consumer do
  @moduledoc """
  Trusted change-feed consumer. One active handler per named group and collection.
  Acknowledgement is fenced by a server-time lease. Handlers must be idempotent.

  See [change data capture](streams.html) for checkpoint and lease behavior.

  See [MongoDB change streams](https://www.mongodb.com/docs/manual/changeStreams/).
  """

  alias AshMongoDB.{Connection, DataLayer, Native}
  @groups "__ash_consumers"

  @typedoc "Consumer lease, retry and change stream settings. The initializer runs before the first checkpoint."
  @type options :: [
          tenant: term(),
          initialize: (-> :ok),
          operations: [AshMongoDB.Native.operation()],
          images: :when_available | :required,
          max_time: pos_integer(),
          batch_size: pos_integer(),
          lease_ms: pos_integer(),
          retries: non_neg_integer(),
          backoff_ms: non_neg_integer(),
          limit: :infinity | pos_integer()
        ]

  @doc """
  Process changes until `:limit` events or indefinitely by default. Returns `:busy` if another owner holds the lease. Return `:ok` after handling an event or `{:dead_letter, reason}` to record a failure and advance. Other failures raise without acknowledgement.

  Defaults are a 60,000 ms lease, three retries on cursor closure and 100 ms initial backoff. Run outside transactions.

      AshMongoDB.Consumer.run!(Item, "inventory", fn event ->
        Inventory.apply_change(event)
      end, limit: 100)
  """
  @spec run!(
          Ash.Resource.t(),
          String.t(),
          (Ash.Notifier.Notification.t() -> :ok | {:dead_letter, String.t()}),
          options()
        ) :: :ok | :busy
  def run!(r, group, fun, opts \\ []) when is_binary(group) and is_function(fun, 1) do
    opts =
      Keyword.validate!(opts, [
        :tenant,
        :initialize,
        :operations,
        :images,
        :max_time,
        :batch_size,
        lease_ms: 60000,
        retries: 3,
        backoff_ms: 100,
        limit: :infinity
      ])

    unless is_integer(opts[:lease_ms]) and opts[:lease_ms] > 0 and is_integer(opts[:retries]) and
             opts[:retries] >= 0 and is_integer(opts[:backoff_ms]) and opts[:backoff_ms] >= 0 and
             (opts[:limit] == :infinity or (is_integer(opts[:limit]) and opts[:limit] > 0)),
           do: raise(ArgumentError, "invalid consumer options")

    if Mongo.get_session([]), do: raise(ArgumentError, "run consumer outside transactions")
    driver = Connection.write_concern() ++ Connection.options(r, Map.new(opts))
    id = %{"collection" => DataLayer.source(r), "group" => group}
    repo = Connection.repo(r)
    token = Ash.UUID.generate()
    scope = %{repo: repo, driver: driver, id: id, owner: token, opts: opts}
    claim = %{"_id" => id, "$expr" => %{"$lte" => [%{"$ifNull" => ["$until", "$$NOW"]}, "$$NOW"]}}

    {:ok, _} =
      Mongo.update_one(
        repo,
        @groups,
        %{"_id" => id},
        %{"$setOnInsert" => %{"collection" => DataLayer.source(r)}},
        [upsert: true] ++ driver
      )

    # startAtOperationTime is inclusive. The checkpoint insertion establishes
    # a barrier after any existing events on the source collection.
    {:ok, %{"operationTime" => time}} = Mongo.command(repo, [hello: 1], driver)
    [acquire] = renew(scope)
    acquire = put_in(acquire, ["$set", "start"], %{"$ifNull" => ["$start", time]})

    {:ok, res} =
      Mongo.find_one_and_update(
        repo,
        @groups,
        claim,
        [acquire],
        [return_document: :after] ++ driver
      )

    if res.value do
      owner = self()
      heartbeat = Task.async(fn -> heartbeat(scope, Process.monitor(owner)) end)

      try do
        if !res.value["token"] && opts[:initialize], do: :ok = opts[:initialize].()
        consume(r, scope, fun, opts[:limit], opts[:retries])
      after
        send(heartbeat.pid, :stop)
        Task.await(heartbeat)

        Mongo.update_one(
          repo,
          @groups,
          %{"_id" => id, "owner" => token},
          %{"$unset" => %{"owner" => 1, "until" => 1}},
          driver
        )
      end
    else
      :busy
    end
  end

  defp heartbeat(s, monitor) do
    receive do
      :stop -> :ok
      {:DOWN, ^monitor, _, _, _} -> :ok
    after
      max(div(s.opts[:lease_ms], 3), 1) ->
        fenced!(s, renew(s))
        heartbeat(s, monitor)
    end
  end

  defp consume(r, s, fun, limit, retries) do
    position = Mongo.find_one(s.repo, @groups, %{"_id" => s.id, "owner" => s.owner}, s.driver)
    if !position, do: raise(RuntimeError, "consumer lease lost")

    resume =
      if position["token"],
        do: [resume_after: position["token"]],
        else: [start_at_operation_time: position["start"]]

    opts =
      Keyword.take(s.opts, [:tenant, :operations, :images, :batch_size])
      |> Keyword.put(
        :max_time,
        min(s.opts[:max_time] || 1000, max(div(s.opts[:lease_ms], 10), 1))
      )

    result =
      Native.watch!(r, resume ++ opts)
      |> Enum.reduce_while(limit, fn event, left ->
        fenced!(s, renew(s))

        case fun.(event) do
          :ok ->
            :ok

          {:dead_letter, reason} when is_binary(reason) ->
            {:ok, _} =
              Mongo.update_one(
                s.repo,
                "__ash_dead_letters",
                %{"_id" => %{"consumer" => s.id, "token" => event.metadata.resume_token}},
                %{
                  "$set" => %{
                    "reason" => reason,
                    "operation" => event.metadata.operation,
                    "key" => event.metadata.key,
                    "time" => event.metadata.cluster_time
                  }
                },
                [upsert: true] ++ s.driver
              )

          _ ->
            raise RuntimeError, "unacknowledged change"
        end

        fenced!(s, %{"$set" => %{"token" => event.metadata.resume_token}})

        case left do
          1 -> {:halt, :done}
          :infinity -> {:cont, left}
          n -> {:cont, n - 1}
        end
      end)

    cond do
      result == :done ->
        :ok

      retries > 0 ->
        Process.sleep(
          min(30000, s.opts[:backoff_ms] * Integer.pow(2, min(16, s.opts[:retries] - retries)))
        )

        consume(r, s, fun, result, retries - 1)

      true ->
        raise RuntimeError, "change cursor closed"
    end
  end

  defp renew(s),
    do: [%{"$set" => %{"until" => %{"$add" => ["$$NOW", s.opts[:lease_ms]]}, "owner" => s.owner}}]

  defp fenced!(s, update) do
    guard = %{"_id" => s.id, "owner" => s.owner, "$expr" => %{"$gt" => ["$until", "$$NOW"]}}

    case Mongo.update_one(s.repo, @groups, guard, update, s.driver) do
      {:ok, %{matched_count: 1}} -> :ok
      {:error, e} -> raise e
      _ -> raise RuntimeError, "consumer lease lost"
    end
  end

  @doc """
  Forward a raw notification to an Ash notifier or Phoenix PubSub. Use only trusted recipients. Returns the dispatcher's result.

      AshMongoDB.Consumer.dispatch(event, {:notifier, MyApp.Notifier})
  """
  @spec dispatch(
          Ash.Notifier.Notification.t(),
          {:notifier, module()} | {:pubsub, atom(), String.t()}
        ) :: term()
  def dispatch(notification, {:notifier, module}), do: Ash.Notifier.notify(module, notification)

  def dispatch(notification, {:pubsub, server, topic}),
    do: apply(Phoenix.PubSub, :broadcast, [server, topic, notification])
end
