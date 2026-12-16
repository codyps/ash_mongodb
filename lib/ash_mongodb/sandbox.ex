defmodule AshMongoDB.Sandbox do
  @moduledoc """
  Database-per-owner test isolation. Start this process under a test supervisor
  with the same named Mongo topology as your resources. Unowned access fails.

  See the [ExUnit setup](transactions.html) for supervision and cleanup. Enable `config :ash_mongodb, sandbox: true` only in tests.

  See [MongoDB transactions](https://www.mongodb.com/docs/manual/core/transactions/).
  """

  use GenServer
  require Logger

  @doc """
  Start once per test suite after Mongo. Supply `:repo` or a list in `:repos`.

      AshMongoDB.Sandbox.start_link(repo: MyApp.Mongo)
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts), do: GenServer.start_link(__MODULE__, opts, name: __MODULE__)

  @doc false
  def init(opts) do
    unless Application.get_env(:ash_mongodb, :sandbox, false) do
      raise ArgumentError, "Enable config :ash_mongodb, sandbox: true before starting the sandbox"
    end

    {:ok,
     %{
       repos: List.wrap(opts[:repos] || Keyword.fetch!(opts, :repo)),
       owners: %{},
       clients: %{},
       shared: nil
     }}
  end

  @doc """
  Allocate an isolated database namespace for the caller. The owner is monitored for cleanup.

      :ok = AshMongoDB.Sandbox.checkout()
  """
  @spec checkout() :: :ok | {:error, :already_owned}
  def checkout, do: GenServer.call(__MODULE__, {:checkout, self()})

  @doc """
  Allow all processes to use the sole checkout. Only for synchronous tests. Call after checkout.

      :ok = AshMongoDB.Sandbox.share()
  """
  @spec share() :: :ok | {:error, :exclusive_checkout_required}
  def share, do: GenServer.call(__MODULE__, {:share, self()})

  @doc """
  Run a process-local Ash transaction and always roll it back. Returns the callback result. Requires a checkout and no enclosing transaction. Keep database work in the calling process.

      AshMongoDB.Sandbox.rollback(Item, fn -> Ash.create!(Item, attrs) end)
  """
  @spec rollback(Ash.Resource.t(), (-> value)) :: value when value: var
  def rollback(resource, fun) do
    unless Application.get_env(:ash_mongodb, :sandbox, false) do
      raise ArgumentError, "rollback requires the MongoDB test sandbox"
    end

    options(AshMongoDB.Connection.repo(resource))
    ref = make_ref()

    if Ash.DataLayer.in_transaction?(resource),
      do: raise(ArgumentError, "sandbox rollback requires its own transaction")

    case AshMongoDB.DataLayer.transaction(
           resource,
           fn ->
             AshMongoDB.DataLayer.rollback(resource, {ref, fun.()})
           end,
           :infinity,
           %{}
         ) do
      {:error, {^ref, result}} -> result
      {:error, error} -> raise Ash.Error.to_error_class(error)
    end
  end

  @doc """
  Wait for pending cleanup and release checkouts whose owners have exited.
  Register this with ExUnit.after_suite/1 to keep the VM alive during cleanup.
  Active checkouts are left alone.

      ExUnit.after_suite(fn _ -> AshMongoDB.Sandbox.drain() end)
  """
  @spec drain() :: :ok | {:error, term()}
  def drain, do: GenServer.call(__MODULE__, :drain, :infinity)

  @doc """
  Release the calling owner and drop the temporary databases it used. Call after workers finish.

      :ok = AshMongoDB.Sandbox.checkin()
  """
  @spec checkin() :: :ok | {:error, term()}
  def checkin, do: GenServer.call(__MODULE__, {:checkin, self()}, :infinity)

  @doc """
  Grant an existing worker access before it performs any reads or writes.

      :ok = AshMongoDB.Sandbox.allow(self(), worker_pid)
  """
  @spec allow(pid(), pid()) :: :ok | {:error, :invalid_ownership}
  def allow(owner, client), do: GenServer.call(__MODULE__, {:allow, owner, client})

  @doc """
  Return database options for direct driver calls. Access without a checkout raises when sandboxing is enabled.

      AshMongoDB.Sandbox.options(MyApp.Mongo)
  """
  @spec options(GenServer.server(), String.t() | nil) :: keyword()
  def options(repo, database \\ nil) do
    if Application.get_env(:ash_mongodb, :sandbox, false) do
      case GenServer.call(
             __MODULE__,
             {:lookup, repo, database, [self() | Process.get(:"$callers", [])]}
           ) do
        nil -> raise "No Mongo sandbox checkout for this process and repo"
        db -> [database: db]
      end
    else
      if database, do: [database: database], else: []
    end
  end

  def handle_call({:checkout, pid}, _, s) do
    if s.shared || s.owners[pid] || s.clients[pid] do
      {:reply, {:error, :already_owned}, s}
    else
      db = "ash_test_" <> Base.encode16(:crypto.strong_rand_bytes(12), case: :lower)
      {:reply, :ok, put_in(s.owners[pid], {db, Process.monitor(pid), MapSet.new()})}
    end
  end

  def handle_call({:share, pid}, _, s) do
    if s.owners[pid] && map_size(s.owners) == 1,
      do: {:reply, :ok, %{s | shared: pid}},
      else: {:reply, {:error, :exclusive_checkout_required}, s}
  end

  def handle_call({:allow, owner, pid}, _, s) do
    if s.owners[owner] && !s.owners[pid] && !s.clients[pid] do
      {:reply, :ok, put_in(s.clients[pid], owner)}
    else
      {:reply, {:error, :invalid_ownership}, s}
    end
  end

  def handle_call({:lookup, repo, database, pids}, _, s) do
    owner =
      Enum.find_value(pids, fn pid ->
        candidate = s.clients[pid] || pid
        if s.owners[candidate], do: candidate
      end)

    owner = owner || s.shared

    if owner && repo in s.repos do
      {base, ref, used} = s.owners[owner]

      suffix =
        :crypto.hash(:sha256, :erlang.term_to_binary({repo, database}))
        |> binary_part(0, 12)
        |> Base.encode16(case: :lower)

      db = base <> "_" <> suffix
      {:reply, db, put_in(s.owners[owner], {base, ref, MapSet.put(used, {repo, db})})}
    else
      {:reply, nil, s}
    end
  end

  def handle_call(:drain, _, state) do
    {result, state} =
      Enum.reduce(Map.keys(state.owners), {:ok, state}, fn pid, {status, state} ->
        if Process.alive?(pid) do
          {status, state}
        else
          {result, state} = release(pid, state)
          {if(result == :ok, do: status, else: result), state}
        end
      end)

    {:reply, result, state}
  end

  def handle_call({:checkin, pid}, _, s) do
    {result, s} = release(pid, s)
    {:reply, result, s}
  end

  def handle_info({:DOWN, _, :process, pid, _}, s) do
    {_, s} = release(pid, s)
    {:noreply, s}
  end

  defp release(pid, s) do
    case Map.pop(s.owners, pid) do
      {nil, _} ->
        {{:error, :not_owner}, s}

      {{_, ref, used}, owners} ->
        Process.demonitor(ref, [:flush])

        result =
          Enum.reduce(used, :ok, fn {repo, db}, acc ->
            case Mongo.drop_database(repo, db) do
              :ok ->
                acc

              error ->
                Logger.error("Could not drop sandbox database #{db}")
                error
            end
          end)

        {result,
         %{
           s
           | shared: if(s.shared == pid, do: nil, else: s.shared),
             owners: owners,
             clients: Map.reject(s.clients, fn {_, o} -> o == pid end)
         }}
    end
  end
end
