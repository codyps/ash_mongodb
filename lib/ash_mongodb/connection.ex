defmodule AshMongoDB.Connection do
  @moduledoc """
  Resolves a resource's configured topology and driver options. Context
  multitenancy uses one database per normalized tenant on that topology.
  """
  alias Ash.Resource.Info
  alias AshMongoDB.Sandbox

  def repo(r) do
    name = Spark.Dsl.Extension.get_opt(r, [:mongodb], :repo)
    Map.get(Application.get_env(:ash_mongodb, :repos, %{}), name, name)
  end

  def database(r, tenant) do
    if Info.multitenancy_strategy(r) == :context do
      if tenant in [nil, ""], do: raise(ArgumentError, "a MongoDB tenant is required")
      prefix = Application.get_env(:ash_mongodb, :tenant_prefix, "ash")

      unless Regex.match?(~r/\A[a-zA-Z0-9_]{1,18}\z/, prefix),
        do: raise(ArgumentError, "invalid tenant prefix")

      prefix <>
        "_" <>
        Base.url_encode64(:crypto.hash(:sha256, :erlang.term_to_binary(tenant)), padding: false)
    end
  end

  def options(r, scope) do
    repo = repo(r)

    if Process.get(AshMongoDB.DataLayer) not in [nil, repo],
      do: raise(ArgumentError, "cannot switch MongoDB topology inside a transaction")

    tenant = Map.get(scope, :to_tenant) || Ash.ToTenant.to_tenant(Map.get(scope, :tenant), r)
    db = database(r, tenant)
    options = Sandbox.options(repo, db)
    timeout = Map.get(scope, :timeout) || Application.get_env(:ash_mongodb, :timeout, :infinity)

    case remaining(timeout) do
      :infinity -> options
      ms when is_integer(ms) and ms > 0 -> [timeout: ms, max_time: ms] ++ options
      _ -> raise RuntimeError, "MongoDB operation timed out"
    end
  end

  def remaining(timeout) do
    case Process.get(__MODULE__) do
      nil -> timeout
      deadline -> min(timeout, deadline - System.monotonic_time(:millisecond))
    end
  end

  def with_deadline(timeout, fun) when is_integer(timeout) do
    old = Process.put(__MODULE__, System.monotonic_time(:millisecond) + remaining(timeout))

    try do
      result = fun.()

      if remaining(:infinity) <= 0,
        do: {:error, RuntimeError.exception("MongoDB transaction timed out")},
        else: result
    after
      if old, do: Process.put(__MODULE__, old), else: Process.delete(__MODULE__)
    end
  end

  def with_deadline(_, fun), do: fun.()
end
