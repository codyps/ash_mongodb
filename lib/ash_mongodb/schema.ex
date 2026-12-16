defmodule AshMongoDB.Schema do
  @moduledoc """
  Explicit index provisioning and versioned data migrations. Run index
  creation outside transactions. No schema operations run at application boot.
  """
  alias AshMongoDB.{DataLayer, Document, Pipeline, Sandbox}
  alias Ash.Resource.Info
  @history "__ash_migrations"

  @doc "Create unique indexes for attribute identities, plus optional driver index definitions."
  def ensure_indexes(resource, extra \\ [], options \\ []) do
    repo = DataLayer.repo(resource)
    indexes = Enum.map(Info.identities(resource), &index(resource, &1)) ++ extra

    if indexes == [],
      do: :ok,
      else:
        Mongo.create_indexes(
          repo,
          DataLayer.source(resource),
          indexes,
          AshMongoDB.Connection.options(resource, Map.new(options))
        )
  end

  defp index(r, id) do
    attrs =
      if Info.multitenancy_strategy(r) == :attribute && !id.all_tenants?,
        do: Enum.uniq([Info.multitenancy_attribute(r) | id.keys]),
        else: id.keys

    keys = Enum.map(attrs, fn k -> {Document.field(r, k), 1} end)
    index = [name: to_string(id.name), key: keys, unique: true]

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

  defp scope(r, where) do
    case Pipeline.filter(r, Ash.Filter.parse!(r, where)) do
      [%{"$match" => %{"$expr" => _}}] ->
        raise ArgumentError, "partial identity requires a scalar equality"

      [%{"$match" => match}] ->
        [match]

      _ ->
        raise ArgumentError, "unsupported partial identity"
    end
  end

  @doc """
  Apply a database-wide version once. The callback receives the repo and
  sandbox-aware driver options. Return :ok or {:error, reason}. The version
  and writes commit together. Use a distinct version for each migration.
  """
  def migrate(repo, version, fun)
      when is_integer(version) and version > 0 and is_function(fun, 2) do
    opts = Sandbox.options(repo)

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
