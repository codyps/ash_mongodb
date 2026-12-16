defmodule AshMongoDB.Storage do
  @moduledoc "Explicit storage provisioning and trusted worker leases for dedicated MongoDB collections."
  alias AshMongoDB.{DataLayer, Connection, Document}
  alias Ash.Resource.Info

  defp opts(r, opts) do
    if Mongo.get_session([]), do: raise(ArgumentError, "run outside an active transaction")
    Connection.options(r, Map.new(opts))
  end

  @doc "Provision the resource's declared collection options."
  def provision(r, opts \\ []) do
    create(r, Spark.Dsl.Extension.get_opt(r, [:mongodb], :collection_options, []), opts)
  end

  @doc "Create a collection with native options, including capped or time-series collections."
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

  @doc "Get a GridFS bucket scoped to the resource database and sandbox."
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

  @doc "Claim one matching record using server time. Use trusted native filters only."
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

  @doc "Renew a live lease. An expired or replaced token returns :lost."
  def renew(r, token, ms, opts \\ []) when is_integer(ms) and ms > 0 do
    lease(r, token, [%{"$set" => %{"__ash_lease.until" => %{"$add" => ["$$NOW", ms]}}}], opts)
  end

  @doc "Make the record available again without deleting it."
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
