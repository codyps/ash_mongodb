defmodule AshMongoDB.Tenants do
  @moduledoc """
  Provision, discover and migrate context tenants. The registry lives in the
  topology's default database, isolated by tenant prefix and resource.
  Restrict access to it because it stores normalized tenant identifiers.
  Use a stable string or integer identifier. Retirement removes the registry
  entry only. Authorization and data retention remain application concerns.

  To automate provisioning on a top-level organization create action, install a
  change with `change {AshMongoDB.Tenants.Lifecycle, resources: [Item], attribute: :id}`.
  Use the same change with `require_atomic? false` on destroy to retire the tenant. Hooks run after commit.
  Retry provisioning separately if a deployment fails after the organization
  has been written. Avoid nested transactions for these actions.
  """
  alias AshMongoDB.{Connection, DataLayer, Migrations, Sandbox, Schema, Storage, Validator}
  @registry "__ash_tenants"
  @typedoc "Stable, normalized tenant identifier."
  @type tenant :: String.t() | integer()

  defp registry(r) do
    if Ash.Resource.Info.multitenancy_strategy(r) != :context or Mongo.get_session([]) != nil,
      do:
        raise(ArgumentError, "tenant management requires a context resource outside transactions")

    repo = Connection.repo(r)

    scope = %{
      "resource" => inspect(r),
      "prefix" => Application.get_env(:ash_mongodb, :tenant_prefix, "ash")
    }

    {repo, Sandbox.options(repo), scope}
  end

  defp normalize(r, tenant) do
    id = Ash.ToTenant.to_tenant(tenant, r)

    unless (is_binary(id) and id != "" and String.valid?(id)) or is_integer(id),
      do: raise(ArgumentError, "use a string or integer tenant identifier")

    id
  end

  @doc """
  Record an existing tenant without changing its collections.

      AshMongoDB.Tenants.register(Item, "alpha")
  """
  @spec register(Ash.Resource.t(), term()) :: :ok
  def register(r, tenant) do
    {repo, db, scope} = registry(r)
    id = normalize(r, tenant)
    key = inspect(r) <> ":" <> Connection.database(r, id)

    Mongo.update_one!(
      repo,
      @registry,
      %{"_id" => key},
      %{"$set" => Map.put(scope, "tenant", id)},
      [upsert: true] ++ db
    )

    :ok
  end

  @doc """
  Return registered identifiers for one resource, including manually registered tenants.

      AshMongoDB.Tenants.list(Item)
  """
  @spec list(Ash.Resource.t()) :: [tenant()]
  def list(r) do
    {repo, db, scope} = registry(r)
    Mongo.find(repo, @registry, scope, [sort: [tenant: 1]] ++ db) |> Enum.map(& &1["tenant"])
  end

  @doc """
  Remove a tenant from deployment discovery. Does not drop databases or revoke access.

      AshMongoDB.Tenants.retire(Item,"alpha")
  """
  @spec retire(Ash.Resource.t(), term()) :: :ok
  def retire(r, tenant) do
    {repo, db, _} = registry(r)
    key = inspect(r) <> ":" <> Connection.database(r, normalize(r, tenant))
    Mongo.delete_one!(repo, @registry, %{"_id" => key}, db)
    :ok
  end

  @doc """
  Create a collection with the configured options if absent, apply snapshots,
  then register the tenant. Without snapshots, provision declared indexes
  directly. Validators require a generated migration. Repeating this is safe.

      AshMongoDB.Tenants.provision(Item,"alpha",path: "priv/ash_mongodb")
  """
  @spec provision(Ash.Resource.t(), term(), keyword()) :: :ok
  def provision(r, tenant, opts \\ []) do
    {repo, _, _} = registry(r)
    id = normalize(r, tenant)
    opts = Keyword.validate!(opts, [:path, :allow_drop]) |> Keyword.put(:tenant, id)
    db = Connection.options(r, Map.new(opts))
    status = Migrations.run(r, :status, opts)
    direct = status.applied + status.pending == 0

    if direct && Validator.definition(r),
      do: raise(ArgumentError, "generate a validator migration before provisioning")

    if !Validator.collection_options(repo, DataLayer.source(r), db) do
      case Storage.provision(r, opts) do
        {:ok, _} -> :ok
        {:error, %Mongo.Error{code: 48}} -> :ok
        {:error, e} -> raise e
      end
    end

    if direct do
      :ok = Schema.ensure_indexes(r, [], opts)
    else
      {:applied, _} = Migrations.run(r, :up, opts)

      unless Migrations.run(r, :status, opts).drift == [],
        do: raise(ArgumentError, "tenant schema drift after provisioning")
    end

    register(r, id)
  end

  @doc """
  Apply or preview migrations one tenant at a time. Stops on the first failure.
  Re-running skips versions already applied.

      AshMongoDB.Tenants.migrate_all(Item,dry_run: true)
  """
  @spec migrate_all(Ash.Resource.t(), keyword()) :: [
          {tenant(), Migrations.preview() | {:applied, non_neg_integer()}}
        ]
  def migrate_all(r, opts \\ []) do
    Keyword.validate!(opts, [:path, :dry_run, :allow_drop, :collection])
    for id <- list(r), do: {id, Migrations.run(r, :up, Keyword.put(opts, :tenant, id))}
  end
end

defmodule AshMongoDB.Tenants.Lifecycle do
  @moduledoc false
  use Ash.Resource.Change
  @impl true
  def change(changeset, opts, _) do
    action =
      case changeset.action_type do
        :create -> :provision
        :destroy -> :retire
        _ -> raise ArgumentError, "use tenant lifecycle on create or destroy"
      end

    Ash.Changeset.after_transaction(changeset, fn
      _, {:ok, record} = result ->
        tenant = Map.fetch!(record, Keyword.fetch!(opts, :attribute))

        for resource <- Keyword.fetch!(opts, :resources) do
          case action do
            :provision ->
              AshMongoDB.Tenants.provision(resource, tenant, Keyword.take(opts, [:path]))

            :retire ->
              AshMongoDB.Tenants.retire(resource, tenant)
          end
        end

        result

      _, error ->
        error
    end)
  end
end
