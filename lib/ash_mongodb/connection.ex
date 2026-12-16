defmodule AshMongoDB.Connection do
  @moduledoc """
  Resolves a resource's configured topology and driver options. Context
  multitenancy uses one database per normalized tenant on that topology.

  Use `AshMongoDB.Native.read_options/2` for application queries. These helpers are for driver integrations.

  See [MongoDB read concern](https://www.mongodb.com/docs/manual/reference/read-concern/).
  """

  alias Ash.Resource.Info
  alias AshMongoDB.Sandbox

  @doc """
  Resolve the configured topology, including runtime repo overrides.

      AshMongoDB.Connection.repo(Item)
  """
  @spec repo(Ash.Resource.t()) :: GenServer.server()
  def repo(r) do
    name = Spark.Dsl.Extension.get_opt(r, [:mongodb], :repo)
    Map.get(Application.get_env(:ash_mongodb, :repos, %{}), name, name)
  end

  @doc """
  Pass a normalized tenant for context tenancy. Other strategies return nil to use the default database. Use `options/2` to include sandbox routing.

      AshMongoDB.Connection.database(Item, "acme")
  """
  @spec database(Ash.Resource.t(), term()) :: String.t() | nil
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

  @doc false
  def write_concern do
    validate_concern!(
      AshMongoDB.Consistency.options()[:write_concern] ||
        Application.get_env(:ash_mongodb, :write_concern, [])
    )
  end

  @doc false
  def validate_concern!(opts) do
    Keyword.validate!(opts, [:w, :j, :wtimeout])

    for pair <- opts do
      case pair do
        {:w, n} when n == :majority or (is_integer(n) and n > 0) -> :ok
        {:j, j} when is_boolean(j) -> :ok
        {:wtimeout, n} when is_integer(n) and n >= 0 -> :ok
        _ -> raise ArgumentError, "expected acknowledged MongoDB write concern"
      end
    end

    opts
  end

  @doc false
  def read_options(opts) do
    Keyword.validate!(opts, [
      :read_concern,
      :comment,
      :hint,
      :allow_disk_use,
      :batch_size,
      :read_preference
    ])

    Enum.map(opts, fn
      {:read_concern, level}
      when level in [:majority, :local, :available, :linearizable, :snapshot] ->
        {:read_concern, %{level: to_string(level)}}

      {:read_preference, mode}
      when mode in [:primary, :secondary, :primary_preferred, :secondary_preferred, :nearest] ->
        {:read_preference, %{mode: mode}}

      {:batch_size, n} = pair when is_integer(n) and n > 0 ->
        pair

      {:comment, s} = pair when is_binary(s) and byte_size(s) in 1..512 ->
        pair

      {:hint, s} = pair when is_binary(s) and s != "" ->
        pair

      {:allow_disk_use, b} = pair when is_boolean(b) ->
        pair

      {key, _} ->
        raise ArgumentError, "invalid MongoDB read option #{key}"
    end)
  end

  @doc """
  Resolve driver options from a query, changeset or map. Includes database routing and any remaining timeout in milliseconds.

      AshMongoDB.Connection.options(Item, %{tenant: "acme", timeout: 500})
  """
  @spec options(Ash.Resource.t(), map()) :: keyword()
  def options(r, scope) do
    repo = repo(r)

    if AshMongoDB.Consistency.options()[:repo] not in [nil, repo],
      do: raise(ArgumentError, "cannot switch scoped MongoDB topology")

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

  @doc """
  Cap a timeout at the active deadline. A non-positive value means it has expired.

      AshMongoDB.Connection.remaining(500)
  """
  @spec remaining(timeout()) :: integer() | :infinity
  def remaining(timeout) do
    case Process.get(__MODULE__) do
      nil -> timeout
      deadline -> min(timeout, deadline - System.monotonic_time(:millisecond))
    end
  end

  @doc """
  Scope a millisecond deadline to the current process. Restores the previous deadline on exit.

      AshMongoDB.Connection.with_deadline(500, fn -> Ash.read(Item) end)
  """
  @spec with_deadline(timeout(), (-> value)) :: value | {:error, term()} when value: var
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
