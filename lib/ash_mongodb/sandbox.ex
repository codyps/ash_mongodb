defmodule AshMongoDB.Sandbox do
  @moduledoc """
  Database-per-owner test isolation. Start this process under a test supervisor
  with the same named Mongo topology as your resources. Unowned access fails.
  """
  use GenServer
  require Logger

  def start_link(opts), do: GenServer.start_link(__MODULE__, opts, name: __MODULE__)

  def init(opts) do
    unless Application.get_env(:ash_mongodb, :sandbox, false) do
      raise ArgumentError, "Enable config :ash_mongodb, sandbox: true before starting the sandbox"
    end

    {:ok, %{repo: Keyword.fetch!(opts, :repo), owners: %{}, clients: %{}}}
  end

  def checkout, do: GenServer.call(__MODULE__, {:checkout, self()})
  def checkin, do: GenServer.call(__MODULE__, {:checkin, self()}, :infinity)
  def allow(owner, client), do: GenServer.call(__MODULE__, {:allow, owner, client})

  def options(repo) do
    if Application.get_env(:ash_mongodb, :sandbox, false) do
      case GenServer.call(__MODULE__, {:lookup, repo, [self() | Process.get(:"$callers", [])]}) do
        nil -> raise "No Mongo sandbox checkout for this process and repo"
        db -> [database: db]
      end
    else
      []
    end
  end

  def handle_call({:checkout, pid}, _, s) do
    if s.owners[pid] || s.clients[pid] do
      {:reply, {:error, :already_owned}, s}
    else
      db = "ash_test_" <> Base.encode16(:crypto.strong_rand_bytes(12), case: :lower)
      {:reply, :ok, put_in(s.owners[pid], {db, Process.monitor(pid)})}
    end
  end

  def handle_call({:allow, owner, pid}, _, s) do
    if s.owners[owner] && !s.owners[pid] && !s.clients[pid] do
      {:reply, :ok, put_in(s.clients[pid], owner)}
    else
      {:reply, {:error, :invalid_ownership}, s}
    end
  end

  def handle_call({:lookup, repo, pids}, _, %{repo: repo} = s) do
    db =
      Enum.find_value(pids, fn pid ->
        case s.owners[s.clients[pid] || pid] do
          {db, _} -> db
          nil -> nil
        end
      end)

    {:reply, db, s}
  end

  def handle_call({:lookup, _, _}, _, s), do: {:reply, nil, s}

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

      {{db, ref}, owners} ->
        Process.demonitor(ref, [:flush])
        result = Mongo.drop_database(s.repo, db)
        if result != :ok, do: Logger.error("Could not drop sandbox database #{db}")
        {result, %{s | owners: owners, clients: Map.reject(s.clients, fn {_, o} -> o == pid end)}}
    end
  end
end
