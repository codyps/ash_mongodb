defmodule AshMongoDB.Storage do
  @moduledoc """
  Explicit storage provisioning and trusted worker leases for dedicated MongoDB collections.

  These operations bypass Ash actions. Run outside sessions. Leases and GridFS require a dedicated non-temporal collection without base filters or attribute tenancy.

  See [MongoDB time series collections](https://www.mongodb.com/docs/manual/core/timeseries-collections/).
  """
  @typedoc "A claimed record, its ownership token and the expiry according to server time."
  @type lease :: %{record: Ash.Resource.Record.t(), token: String.t(), expires_at: DateTime.t()}
  @typedoc "A lost lease means the token expired or another worker took ownership. Stop processing that job."
  @type lease_result :: :ok | :lost | {:error, term()}

  alias AshMongoDB.{DataLayer, Connection, Document}
  alias Ash.Resource.Info

  defp opts(r, opts) do
    if Mongo.get_session([]), do: raise(ArgumentError, "run outside an active transaction")
    Connection.options(r, Map.new(opts))
  end

  @doc """
  Provision the resource's declared collection options. Call before the first insert. An existing collection can cause a server error.

      AshMongoDB.Storage.provision(Reading)
  """
  @spec provision(Ash.Resource.t(), keyword()) :: AshMongoDB.result(map())
  def provision(r, opts \\ []) do
    create(r, Spark.Dsl.Extension.get_opt(r, [:mongodb], :collection_options, []), opts)
  end

  @doc """
  Create a collection with native options, including capped or time-series collections. Pass native option names and stored field names.

      AshMongoDB.Storage.create(Log, capped: true, size: 1_048_576)
  """
  @spec create(Ash.Resource.t(), keyword(), keyword()) :: AshMongoDB.result(map())
  def create(r, options, opts \\ []) do
    options =
      Keyword.validate!(options, [
        :capped,
        :size,
        :max,
        :timeseries,
        :expireAfterSeconds,
        :collation,
        :changeStreamPreAndPostImages,
        :validator,
        :validationLevel,
        :validationAction
      ])

    Mongo.command(Connection.repo(r), [create: DataLayer.source(r)] ++ options, opts(r, opts))
  end

  @doc """
  Get a GridFS bucket scoped to the resource database and sandbox. For file references see `AshMongoDB.GridFile`.

      AshMongoDB.Storage.bucket(Item)
  """
  @spec bucket(Ash.Resource.t(), keyword()) :: Mongo.GridFs.Bucket.t()
  def bucket(r, opts \\ []) do
    dedicated!(r)

    Mongo.GridFs.Bucket.new(
      Connection.repo(r),
      [name: DataLayer.source(r) <> "_files"] ++ opts(r, opts)
    )
  end

  defp dedicated!(r) do
    if Info.multitenancy_strategy(r) == :attribute or !is_nil(Info.base_filter(r)) or
         Info.temporal?(r),
       do: raise(ArgumentError, "requires a dedicated non-temporal collection")
  end

  @doc """
  Claim one matching record using server time. Use trusted native filters only. Pass lease duration in milliseconds. Returns `:empty` when no record qualifies. Supply stored field names for `:filter` and `:sort`.

      AshMongoDB.Storage.claim(Job, 30_000, filter: %{"status" => "ready"})
  """
  @spec claim(Ash.Resource.t(), pos_integer(), keyword()) ::
          {:ok, lease()} | :empty | {:error, term()}
  def claim(r, ms, opts \\ []) when is_integer(ms) and ms > 0 do
    dedicated!(r)
    opts = Keyword.validate!(opts, [:tenant, :filter, :sort])
    token = Ash.UUID.generate()
    free = %{"$expr" => %{"$lte" => [%{"$ifNull" => ["$__ash_lease.until", "$$NOW"]}, "$$NOW"]}}
    match = %{"$and" => [opts[:filter] || %{}, free]}

    change = [
      %{"$set" => %{"__ash_lease" => %{"token" => token, "until" => %{"$add" => ["$$NOW", ms]}}}}
    ]

    driver =
      [sort: opts[:sort] || [_id: 1], return_document: :after] ++
        Connection.write_concern() ++ opts(r, opts)

    with {:ok, res} <-
           Mongo.find_one_and_update(
             Connection.repo(r),
             DataLayer.source(r),
             match,
             change,
             driver
           ) do
      if res.value do
        {:ok,
         %{
           record: Document.load(r, res.value),
           token: token,
           expires_at: res.value["__ash_lease"]["until"]
         }}
      else
        :empty
      end
    end
  end

  @doc """
  Renew a live lease. An expired or replaced token returns :lost. Pass the token from `claim/3` and a new duration in milliseconds.

      AshMongoDB.Storage.renew(Job, lease.token, 30_000)
  """
  @spec renew(Ash.Resource.t(), String.t(), pos_integer(), keyword()) :: lease_result()
  def renew(r, token, ms, opts \\ []) when is_integer(ms) and ms > 0 do
    lease(r, token, [%{"$set" => %{"__ash_lease.until" => %{"$add" => ["$$NOW", ms]}}}], opts)
  end

  @doc """
  Make the record available again without deleting it. Returns `:lost` for expired or replaced tokens.

      AshMongoDB.Storage.release(Job, lease.token)
  """
  @spec release(Ash.Resource.t(), String.t(), keyword()) :: lease_result()
  def release(r, token, opts \\ []),
    do: lease(r, token, %{"$unset" => %{"__ash_lease" => 1}}, opts)

  defp lease(r, token, update, opts) when is_binary(token) do
    dedicated!(r)

    match = %{
      "__ash_lease.token" => token,
      "$expr" => %{"$gt" => ["$__ash_lease.until", "$$NOW"]}
    }

    with {:ok, res} <-
           Mongo.update_one(
             Connection.repo(r),
             DataLayer.source(r),
             match,
             update,
             Connection.write_concern() ++ opts(r, opts)
           ) do
      if res.matched_count == 1, do: :ok, else: :lost
    end
  end
end
