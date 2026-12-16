defmodule AshMongoDB.Feed do
  @moduledoc """
  Durable checkpoints for trusted consumers and policy-filtered record notifications.

  Use one consumer per checkpoint. Acknowledge only after processing succeeds.
  The authorized stream keeps an in-memory set of visible IDs for the current
  subscription. A delete can only remove an ID previously delivered to that actor.

  See [streams and storage](streams.html) for worker setup and recovery.

  See [MongoDB change streams](https://www.mongodb.com/docs/manual/changeStreams/).
  """

  alias AshMongoDB.{Connection, DataLayer, Native}
  alias Ash.Resource.Info
  @collection "__ash_checkpoints"

  @typedoc "Selection and image options for a checkpointed physical stream."
  @type resume_options :: [
          tenant: term(),
          operations: [AshMongoDB.Native.operation()],
          images: :when_available | :required,
          max_time: pos_integer(),
          batch_size: pos_integer()
        ]

  @doc """
  Resume a trusted physical change stream at its last acknowledged event. The first subscription starts with new events. Pass the same tenant and operation filters when restarting.

      AshMongoDB.Feed.resume!(Item, "inventory", operations: [:update])
  """
  @spec resume!(Ash.Resource.t(), String.t(), resume_options()) :: Enumerable.t()
  def resume!(r, name, opts \\ []) when is_binary(name) do
    driver = Connection.options(r, Map.new(opts))
    opts = Keyword.validate!(opts, [:tenant, :batch_size, :max_time, :operations, :images])

    case Mongo.find_one(Connection.repo(r), @collection, key(r, name), driver) do
      {:error, error} -> raise error
      nil -> Native.watch!(r, opts)
      %{"token" => token} -> Native.watch!(r, [resume_after: token] ++ opts)
    end
  end

  defp key(r, name),
    do: %{
      "_id" => %{"resource" => inspect(r), "collection" => DataLayer.source(r), "name" => name}
    }

  @doc """
  Persist a raw watch notification's resume token in its own database. Use the name passed to `resume!/3`. Duplicate delivery is possible before this succeeds.

      :ok = AshMongoDB.Feed.acknowledge("inventory", event)
  """
  @spec acknowledge(String.t(), Ash.Notifier.Notification.t()) :: :ok | {:error, term()}
  def acknowledge(name, %Ash.Notifier.Notification{
        resource: r,
        metadata: %{resume_token: token, tenant: tenant}
      })
      when is_binary(name) and is_map(token) do
    driver = Connection.options(r, %{tenant: tenant})

    with {:ok, _} <-
           Mongo.update_one(
             Connection.repo(r),
             @collection,
             key(r, name),
             %{"$set" => %{"token" => token}},
             [upsert: true] ++ Connection.write_concern() ++ driver
           ),
         do: :ok
  end

  @doc """
  Emit {:record, record} on visible writes and {:removed, primary_key} when
  a previously delivered row disappears. A removal discloses no old fields
  and does not distinguish deletion from losing read access. Pass `:actor` even for anonymous access. Requires a non-temporal resource.

      Item |> AshMongoDB.Feed.subscribe!(actor: actor) |> Enum.take(1)
  """
  @spec subscribe!(Ash.Resource.t(), AshMongoDB.Native.record_options()) :: Enumerable.t()
  def subscribe!(r, opts) do
    opts =
      Keyword.validate!(opts, [:actor, :tenant, :domain, :max_time, :batch_size, :resume_after])

    actor = Keyword.fetch!(opts, :actor)
    if Info.temporal?(r), do: raise(ArgumentError, "requires non-temporal records")
    keys = Info.primary_key(r)

    read =
      [authorize?: true, actor: actor, not_found_error?: false] ++
        Keyword.take(opts, [:tenant, :domain])

    Native.watch!(r, Keyword.drop(opts, [:actor, :domain]))
    |> Stream.transform(%{}, fn event, seen ->
      key = event.metadata.key

      record =
        if event.data && event.metadata.operation in ["insert", "update", "replace"] do
          Ash.get!(r, Map.take(event.data, keys), read)
        end

      cond do
        record && Enum.all?(keys, &Ash.Resource.selected?(record, &1)) &&
            Enum.all?(keys, &(!is_struct(Map.get(record, &1), Ash.ForbiddenField))) ->
          {[{:record, record}], Map.put(seen, key, Map.take(record, keys))}

        Map.has_key?(seen, key) ->
          {id, remaining} = Map.pop(seen, key)
          {[{:removed, id}], remaining}

        true ->
          {[], seen}
      end
    end)
  end
end
