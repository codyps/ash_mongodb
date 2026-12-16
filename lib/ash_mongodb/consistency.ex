defmodule AshMongoDB.Consistency do
  @moduledoc """
  Scope driver concerns to one synchronous operation or group of Ash actions.
  Only opt into transaction retries for idempotent callbacks.

  See [transactions and tests](transactions.html) for [write concern](https://www.mongodb.com/docs/manual/reference/write-concern/) and [causal consistency](https://www.mongodb.com/docs/manual/core/causal-consistency-read-write-concerns/) examples.

  See [MongoDB transactions](https://www.mongodb.com/docs/manual/core/transactions/).
  """

  alias AshMongoDB.{Connection, DataLayer}

  @typedoc "Acknowledged write settings. The server timeout is in milliseconds."
  @type write_concern :: [w: :majority | pos_integer(), j: boolean(), wtimeout: non_neg_integer()]
  @typedoc "The overall timeout and commit timeout are in milliseconds. Retries use a separate budget in seconds."
  @type snapshot_options :: [
          tenant: term(),
          timeout: timeout(),
          max_commit_time_ms: pos_integer(),
          retry_seconds: non_neg_integer()
        ]

  @doc """
  Scope a write concern and optional commit timeout to actions on a single topology. Call before opening a session. Use `:write_concern` with `:w`, `:j` or `:wtimeout` and `:max_commit_time_ms` for commit time.

      AshMongoDB.Consistency.with_options(Item, [write_concern: [w: :majority]], fn -> Ash.create!(Item, attrs) end)
  """
  @spec with_options(
          Ash.Resource.t(),
          [write_concern: write_concern(), max_commit_time_ms: pos_integer()],
          (-> value)
        ) :: value
        when value: var
  def with_options(r, opts, fun) when is_function(fun, 0) do
    opts = Keyword.validate!(opts, [:write_concern, :max_commit_time_ms])
    if Mongo.get_session([]), do: raise(ArgumentError, "set options before opening a session")
    if opts[:write_concern], do: Connection.validate_concern!(opts[:write_concern])

    if opts[:max_commit_time_ms] &&
         !(is_integer(opts[:max_commit_time_ms]) and opts[:max_commit_time_ms] > 0),
       do: raise(ArgumentError, "expected positive max commit time")

    scope([repo: Connection.repo(r)] ++ opts, fun)
  end

  @doc """
  Use a causal driver session with majority reads and writes. Returns the callback result. Start outside any session.

      AshMongoDB.Consistency.causal(Item, fn -> Ash.get!(Item, id) end)
  """
  @spec causal(Ash.Resource.t(), (-> value)) :: value | {:error, term()} when value: var
  def causal(r, fun) do
    if Mongo.get_session([]), do: raise(ArgumentError, "already in a session")
    repo = Connection.repo(r)
    opts = [w: :majority, transaction_retry_timeout_s: 0]

    Mongo.causal_consistency(
      repo,
      fn ->
        scope([repo: repo, causal: true, write_concern: [w: :majority]], fun)
      end,
      opts
    )
  end

  @doc """
  Run one awaited task in the current causal session. Concurrent use is unsupported. Use inside `causal/2` and outside a transaction. Default timeout is 5,000 ms.

      AshMongoDB.Consistency.causal(Item, fn -> AshMongoDB.Consistency.await(fn -> Ash.read!(Item) end) end)
  """
  @spec await((-> value), timeout()) :: value when value: var
  def await(fun, timeout \\ 5000) do
    opts = Process.get(__MODULE__, [])
    session = Mongo.get_session([])

    unless opts[:causal] && session && !Process.get(DataLayer),
      do: raise(ArgumentError, "requires a nontransactional causal session")

    Task.async(fn ->
      Process.put(:session, session)

      try do
        scope(opts, fun)
      after
        Process.delete(:session)
      end
    end)
    |> Task.await(timeout)
  end

  @doc """
  Start a snapshot transaction. Return {:ok, result}, :ok or {:error, reason}. Pass `:tenant` for context tenancy. The `:timeout` is in milliseconds. The retry budget `:retry_seconds` defaults to zero.

      AshMongoDB.Consistency.snapshot(Item, fn -> {:ok, Ash.count!(Item)} end, timeout: 2_000)
  """
  @spec snapshot(Ash.Resource.t(), (-> :ok | AshMongoDB.result(value)), snapshot_options()) ::
          :ok | AshMongoDB.result(value)
        when value: var
  def snapshot(r, fun, opts \\ []) do
    opts =
      Keyword.validate!(opts, [:tenant, :max_commit_time_ms, timeout: :infinity, retry_seconds: 0])

    unless is_integer(opts[:retry_seconds]) and opts[:retry_seconds] >= 0 and
             (opts[:timeout] == :infinity or (is_integer(opts[:timeout]) and opts[:timeout] > 0)),
           do: raise(ArgumentError, "invalid transaction timeout")

    opts2 = [write_concern: [w: :majority]] ++ Keyword.take(opts, [:max_commit_time_ms])

    with_options(r, opts2, fn ->
      started = System.monotonic_time(:millisecond)

      DataLayer.transaction_with_retries(
        r,
        fn ->
          remaining =
            if opts[:timeout] == :infinity,
              do: :infinity,
              else: opts[:timeout] - (System.monotonic_time(:millisecond) - started)

          Connection.with_deadline(remaining, fn ->
            driver = Connection.options(r, Map.new(opts))
            # The driver only transmits a read concern on the first command.
            with {:ok, _} <-
                   Mongo.command(
                     Connection.repo(r),
                     [
                       find: DataLayer.source(r),
                       filter: %{"_id" => %{"$in" => []}},
                       limit: 1,
                       singleBatch: true,
                       readConcern: %{level: "snapshot"}
                     ],
                     driver
                   ),
                 do: fun.()
          end)
        end,
        opts[:retry_seconds]
      )
    end)
  end

  defp scope(opts, fun) do
    old = Process.put(__MODULE__, opts)

    try do
      fun.()
    after
      if old, do: Process.put(__MODULE__, old), else: Process.delete(__MODULE__)
    end
  end

  @doc false
  def options, do: Process.get(__MODULE__, [])
  @doc false
  def run(repo, callback, retries) do
    opts =
      [transaction_retry_timeout_s: retries] ++
        Keyword.take(options(), [:max_commit_time_ms]) ++ Connection.write_concern()

    cond do
      options()[:repo] not in [nil, repo] ->
        raise ArgumentError, "cannot switch scoped MongoDB topology"

      options()[:causal] ->
        Mongo.Session.run_in_transaction(
          repo,
          Mongo.get_session([]),
          fn _ -> callback.() end,
          DateTime.utc_now(),
          opts
        )

      true ->
        Mongo.transaction(repo, callback, opts)
    end
  end
end
