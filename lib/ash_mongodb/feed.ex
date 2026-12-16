defmodule AshMongoDB.Feed do
  @moduledoc """
  Durable checkpoints for trusted consumers and policy-filtered record notifications.

  Use one consumer per checkpoint. Acknowledge only after processing succeeds.
  The authorized stream keeps an in-memory set of visible IDs for the current
  subscription. A delete can only remove an ID previously delivered to that actor.
  """
  alias AshMongoDB.{Connection, DataLayer, Native}
  alias Ash.Resource.Info
  @collection "__ash_checkpoints"

  @doc "Resume a trusted physical change stream at its last acknowledged event."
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

  @doc "Persist a raw watch notification's resume token in its own database."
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
  and does not distinguish deletion from losing read access.
  """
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
