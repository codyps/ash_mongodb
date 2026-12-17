defmodule AshMongoDB.Schema do
  @moduledoc """
  Explicit index provisioning and versioned data migrations. Run index
  creation outside transactions. No schema operations run at application boot.

  See [deployment](deployment.html) for [TTL indexes](https://www.mongodb.com/docs/manual/core/index-ttl/) and example migrations.

  See [MongoDB unique indexes](https://www.mongodb.com/docs/manual/core/index-unique/).
  """
  @typedoc "A transaction callback that receives the resolved topology and scoped driver options. Return `:ok` to commit."
  @type migration :: (GenServer.server(), keyword() -> :ok | {:error, term()})
  @typedoc "Distinguishes a newly committed migration from a version recorded on an earlier run."
  @type migration_result :: AshMongoDB.result(:applied | :already_applied)

  alias AshMongoDB.{DataLayer, Document, Pipeline, Sandbox}
  alias Ash.Resource.Info
  @history "__ash_migrations"

  @doc """
  Return the ordered definitions used for provisioning and code generation. Inspect this list before applying index changes.

      AshMongoDB.Schema.indexes(Item)
  """
  @spec indexes(Ash.Resource.t()) :: [keyword()]
  def indexes(resource) do
    for {name, _} <- Spark.Dsl.Extension.get_opt(resource, [:mongodb], :identity_collations, []) do
      unless Info.identity(resource, name), do: raise(ArgumentError, "unknown identity #{name}")
    end

    custom = Spark.Dsl.Extension.get_opt(resource, [:mongodb], :indexes, [])

    wildcards =
      for {name, attr} <- Spark.Dsl.Extension.get_opt(resource, [:mongodb], :wildcard_indexes, []) do
        key = if attr == :all_fields, do: "$**", else: Document.field(resource, attr) <> ".$**"
        [name: to_string(name), key: [{key, 1}]]
      end

    ttl =
      for {field, seconds} <- Spark.Dsl.Extension.get_opt(resource, [:mongodb], :ttl, []) do
        unless is_integer(seconds) and seconds in 0..2_147_483_647 and
                 Info.attribute(resource, field).type in [
                   Ash.Type.UtcDatetime,
                   Ash.Type.UtcDatetimeUsec,
                   Ash.Type.Date,
                   Ash.Type.NaiveDatetime
                 ],
               do:
                 raise(
                   ArgumentError,
                   "TTL requires a date field and a non-negative expiry in seconds"
                 )

        [
          name: "ttl_#{field}",
          key: [{Document.field(resource, field), 1}],
          expireAfterSeconds: seconds
        ]
      end

    indexes =
      Enum.map(Info.identities(resource), &index(resource, &1)) ++ custom ++ ttl ++ wildcards

    indexes =
      if Info.temporal?(resource) do
        period = Document.field(resource, Info.temporal_attribute(resource))
        keys = Enum.map(Info.primary_key(resource), &{Document.field(resource, &1), 1})
        [[name: "__ash_versions", key: keys ++ [{period <> ".lower", 1}], unique: true] | indexes]
      else
        indexes
      end

    names = Enum.map(indexes, &Keyword.fetch!(&1, :name))

    unless Enum.uniq(names) == names and
             Enum.all?(names, &(is_binary(&1) and &1 not in ["", "_id_", "*"])) and
             Enum.all?(indexes, &match?([_ | _], &1[:key])) do
      raise ArgumentError, "indexes require distinct names and ordered non-empty keys"
    end

    :ok = AshMongoDB.Sharding.validate!(resource, indexes)
    Enum.sort_by(indexes, & &1[:name])
  end

  @doc """
  Create unique indexes for attribute identities, plus optional driver index definitions. Useful in test setup. This does not remove obsolete indexes or install validators.

      :ok = AshMongoDB.Schema.ensure_indexes(Item)
  """
  @spec ensure_indexes(Ash.Resource.t(), [keyword()], keyword()) :: :ok | {:error, term()}
  def ensure_indexes(resource, extra \\ [], options \\ []) do
    repo = DataLayer.repo(resource)
    indexes = indexes(resource) ++ extra
    :ok = AshMongoDB.Sharding.validate!(resource, indexes)

    if indexes == [],
      do: :ok,
      else:
        Mongo.create_indexes(
          repo,
          AshMongoDB.Collection.resolve(resource, options[:collection]),
          indexes,
          AshMongoDB.Connection.options(resource, Map.new(options))
        )
  end

  @doc false
  def collation(_, nil), do: nil

  def collation(r, id) do
    case Spark.Dsl.Extension.get_opt(r, [:mongodb], :identity_collations, [])[id.name] do
      nil ->
        nil

      %{"locale" => locale, "strength" => strength} = value
      when is_binary(locale) and strength in [1, 2] ->
        unless !Info.temporal?(r) and Info.multitenancy_strategy(r) != :attribute and
                 is_nil(id.where) and id.keys != [] and
                 Enum.all?(id.keys, fn key ->
                   Info.attribute(r, key).type in [
                     Ash.Type.String,
                     Ash.Type.CiString,
                     Ash.Type.Integer,
                     Ash.Type.Boolean,
                     AshMongoDB.ObjectId
                   ]
                 end) and
                 Enum.any?(
                   id.keys,
                   &(Info.attribute(r, &1).type in [Ash.Type.String, Ash.Type.CiString])
                 ) do
          raise ArgumentError,
                "collated identities require unconditional scalar keys including a string without temporal or attribute tenancy"
        end

        value

      _ ->
        raise ArgumentError, "expected a collation with string locale and strength 1 or 2"
    end
  end

  defp index(r, id) do
    attrs =
      if Info.multitenancy_strategy(r) == :attribute && !id.all_tenants?,
        do: Enum.uniq([Info.multitenancy_attribute(r) | id.keys]),
        else: id.keys

    keys = Enum.map(attrs, fn k -> {Document.field(r, k), 1} end)
    index = [name: to_string(id.name), key: keys, unique: !Info.temporal?(r)]

    index = if col = collation(r, id), do: Keyword.put(index, :collation, col), else: index

    guards =
      for k <- id.keys, id.nils_distinct?, Info.attribute(r, k).allow_nil? do
        # Mongo partial indexes cannot use $ne. Match the non-null BSON types.
        %{
          Document.field(r, k) => %{
            "$type" =>
              ~w(double string object array binData objectId bool date regex int timestamp long decimal)
          }
        }
      end

    case scope(r, id.where) ++ guards do
      [] -> index
      [condition] -> Keyword.put(index, :partialFilterExpression, condition)
      many -> Keyword.put(index, :partialFilterExpression, %{"$and" => many})
    end
  end

  defp scope(_, nil), do: []

  defp scope(r, %Ash.Query.BooleanExpression{op: :or, left: l, right: h}) do
    [
      %{
        "$or" =>
          Enum.map([l, h], fn part ->
            case scope(r, part) do
              [v] -> v
              all -> %{"$and" => all}
            end
          end)
      }
    ]
  end

  defp scope(r, %Ash.Filter{expression: e}), do: scope(r, e)

  defp scope(r, %Ash.Query.BooleanExpression{op: :and, left: l, right: h}),
    do: scope(r, l) ++ scope(r, h)

  defp scope(r, %Ash.Query.Call{} = call), do: scope(r, Ash.Filter.parse!(r, call))

  defp scope(r, where) do
    r
    |> Pipeline.filter(Ash.Filter.parse!(r, where))
    |> Enum.map(fn
      %{"$match" => %{"$expr" => _}} ->
        raise ArgumentError, "partial identity requires indexable predicates"

      %{"$match" => match} ->
        match

      _ ->
        raise ArgumentError, "unsupported partial identity"
    end)
  end

  @doc """
  Apply a database-wide version once. The callback receives the repo and
  sandbox-aware driver options. Return :ok or {:error, reason}. The version
  and writes commit together. Use a distinct version for each migration.

      AshMongoDB.Schema.migrate(MyApp.Mongo, 1, &MyApp.Backfill.run/2)
  """
  @spec migrate(GenServer.server(), pos_integer(), migration()) :: migration_result()
  def migrate(repo, version, fun)
      when is_integer(version) and version > 0 and is_function(fun, 2) do
    apply_version(repo, version, fun, Sandbox.options(repo))
  end

  @doc """
  Apply a version to the resolved resource database, including a context tenant. The callback follows `migrate/3`. Forward its driver options to every operation.

      AshMongoDB.Schema.migrate_resource(Item, 2, &MyApp.Backfill.run/2, tenant: "acme")
  """
  @spec migrate_resource(Ash.Resource.t(), pos_integer(), migration(), keyword()) ::
          migration_result()
  def migrate_resource(resource, version, fun, options \\ [])
      when is_integer(version) and version > 0 and is_function(fun, 2) do
    apply_version(
      DataLayer.repo(resource),
      version,
      fun,
      AshMongoDB.Connection.options(resource, Map.new(options))
    )
  end

  defp apply_version(repo, version, fun, opts) do
    if Mongo.get_session([]),
      do: raise(ArgumentError, "run migrations outside other transactions")

    Mongo.transaction(
      repo,
      fn ->
        case Mongo.find_one(repo, @history, %{"_id" => version}, opts) do
          nil ->
            with {:ok, _} <-
                   Mongo.insert_one(
                     repo,
                     @history,
                     %{"_id" => version, "applied_at" => DateTime.utc_now()},
                     opts
                   ) do
              case fun.(repo, opts) do
                :ok -> {:ok, :applied}
                {:error, _} = err -> err
                _ -> {:error, :invalid_migration_result}
              end
            end

          {:error, _} = err ->
            err

          _ ->
            {:ok, :already_applied}
        end
      end,
      transaction_retry_timeout_s: 0
    )
  end
end
