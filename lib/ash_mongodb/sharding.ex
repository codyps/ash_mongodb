defmodule AshMongoDB.Sharding do
  @moduledoc """
  Explicit mongos deployment helpers. Index migrations never shard or reshard collections.

  Use an administrative connection through mongos. See [deployment](deployment.html).

  See [MongoDB shard keys](https://www.mongodb.com/docs/manual/core/sharding-shard-key/).
  """
  @typedoc "Ordered pairs of stored field names and MongoDB key patterns, either ascending or hashed."
  @type key :: [{String.t(), 1 | String.t()}]
  @typedoc "The live collection state. Drift includes the ordered key observed on the cluster."
  @type status :: :unsharded | :current | {:drift, key()} | {:error, term()}

  alias AshMongoDB.{DataLayer, Connection, Document, Schema, Migrations}
  alias Ash.Resource.Info

  # The session layer drops top-level nil options before BSON encoding.
  # Zone removal requires an explicit BSON null on the wire.
  defmodule Unassigned do
    @moduledoc false
    defstruct []
  end

  defimpl Mongo.Encoder, for: Unassigned do
    def encode(_), do: nil
  end

  @doc """
  Translate `shard_key` to ordered storage fields. Returns an empty list when undeclared.

      AshMongoDB.Sharding.key(Order)
  """
  @spec key(Ash.Resource.t()) :: key()
  def key(r) do
    spec = Spark.Dsl.Extension.get_opt(r, [:mongodb], :shard_key, [])

    if length(Keyword.keys(spec) |> Enum.uniq()) != length(spec) or
         Enum.count(spec, fn {_, v} -> v == :hashed end) > 1,
       do: raise(ArgumentError, "duplicate or multiple hashed shard fields")

    for {attr, order} <- spec do
      field = Info.attribute(r, attr)

      unless field && !match?({:array, _}, field.type) && order in [1, :hashed],
        do: raise(ArgumentError, "invalid shard field #{attr}")

      {Document.field(r, attr), if(order == :hashed, do: "hashed", else: 1)}
    end
  end

  @doc """
  Raise if a unique index lacks the declared shard-key prefix. Called by `AshMongoDB.Schema.indexes/1`.

      AshMongoDB.Sharding.validate!(Order, indexes)
  """
  @spec validate!(Ash.Resource.t(), [keyword()]) :: :ok
  def validate!(r, indexes) do
    fields = Enum.map(key(r), &elem(&1, 0))

    for index <- indexes, index[:unique] && fields != [] do
      names = Enum.map(index[:key], fn {field, _} -> to_string(field) end)

      unless List.starts_with?(names, fields),
        do: raise(ArgumentError, "unique index #{index[:name]} must begin with the shard key")
    end

    :ok
  end

  defp namespace(r, opts) do
    if Mongo.get_session([]),
      do: raise(ArgumentError, "shard administration requires a separate session")

    if key(r) == [], do: raise(ArgumentError, "declare a shard key first")
    db = Connection.options(r, Map.new(opts))

    name =
      db[:database] ||
        case Mongo.command(Connection.repo(r), [dbStats: 1], db) do
          {:ok, %{"db" => name}} -> name
          {:error, e} -> raise e
        end

    name <> "." <> DataLayer.source(r)
  end

  @doc """
  Compare declared ordered fields with cluster metadata. Requires config.collections read access. A different live key returns `{:drift, fields}`.

      AshMongoDB.Sharding.status(Order)
  """
  @spec status(Ash.Resource.t(), keyword()) :: status()
  def status(r, opts \\ []) do
    ns = namespace(r, opts)
    repo = Connection.repo(r)

    with {:ok, %{"msg" => "isdbgrid"}} <- Mongo.command(repo, [hello: 1], database: "admin") do
      pipeline = [
        %{"$match" => %{"_id" => ns}},
        %{"$project" => %{"key" => %{"$objectToArray" => "$key"}, "unsplittable" => 1}}
      ]

      case Mongo.aggregate(repo, "collections", pipeline, database: "config") do
        {:error, e} ->
          {:error, e}

        cursor ->
          case Enum.to_list(cursor) do
            [] ->
              :unsharded

            [%{"unsplittable" => true}] ->
              :unsharded

            [%{"key" => fields}] ->
              live = Enum.map(fields, &{&1["k"], &1["v"]})
              if live == key(r), do: :current, else: {:drift, live}
          end
      end
    else
      {:ok, _} -> {:error, :requires_mongos}
      error -> error
    end
  end

  @doc """
  Shard an unsharded collection. Refuses to reshard. Verify supporting indexes and `status/2` first.

      AshMongoDB.Sharding.apply_key(Order)
  """
  @spec apply_key(Ash.Resource.t(), keyword()) :: AshMongoDB.result(map() | :unchanged)
  def apply_key(r, opts \\ []) do
    Schema.indexes(r)

    Migrations.with_lock(r, opts, fn ->
      case status(r, opts) do
        :unsharded ->
          Mongo.command(Connection.repo(r), [shardCollection: namespace(r, opts), key: key(r)],
            database: "admin"
          )

        :current ->
          {:ok, :unchanged}

        {:drift, live} ->
          {:error, {:shard_key_drift, live}}

        error ->
          error
      end
    end)
  end

  @doc """
  Assign a named shard to a zone. This is cluster-wide. Pass a shard name and then a zone name.

      AshMongoDB.Sharding.assign_zone(Order, "second", "east")
  """
  @spec assign_zone(Ash.Resource.t(), String.t(), String.t()) :: AshMongoDB.result(map())
  def assign_zone(r, shard, zone) when is_binary(shard) and is_binary(zone) do
    if Mongo.get_session([]), do: raise(ArgumentError, "zone changes require a separate session")
    Mongo.command(Connection.repo(r), [addShardToZone: shard, zone: zone], database: "admin")
  end

  @doc """
  Set a zone for [min, max), using values in declared shard-key order. Pass nil to remove. For a single numeric key the bounds each contain one value.

      AshMongoDB.Sharding.zone_range(Order, [0], [100], "east")
  """
  @spec zone_range(Ash.Resource.t(), list(), list(), String.t() | nil, keyword()) ::
          AshMongoDB.result(map()) | :unsharded | {:drift, key()}
  def zone_range(r, min, max, zone, opts \\ [])
      when is_list(min) and is_list(max) and (is_nil(zone) or is_binary(zone)) do
    fields = Enum.map(key(r), &elem(&1, 0))

    unless length(min) == length(fields) and length(max) == length(fields),
      do: raise(ArgumentError, "zone range must cover the shard key")

    ns = namespace(r, opts)

    with :current <- status(r, opts) do
      Mongo.command(
        Connection.repo(r),
        [
          updateZoneKeyRange: ns,
          min: Enum.zip(fields, min),
          max: Enum.zip(fields, max),
          zone: zone || %Unassigned{}
        ],
        database: "admin"
      )
    end
  end
end
