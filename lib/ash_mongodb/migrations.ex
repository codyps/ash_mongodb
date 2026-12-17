defmodule AshMongoDB.Migrations do
  @moduledoc """
  Versioned, reversible index migrations. Files are trusted Elixir snapshots.
  Run one migrator per database, outside transactions.

  Review snapshots before applying them. See [deployment](deployment.html) for the corresponding Mix tasks.

  See [MongoDB indexes](https://www.mongodb.com/docs/manual/core/indexes/).
  """
  @typedoc "Counts of applied and pending versions plus missing or altered indexes and any validator drift."
  @type status :: %{
          applied: non_neg_integer(),
          pending: non_neg_integer(),
          drift: [String.t() | :validator]
        }

  @typedoc "Proposed changes. Existing definitions still require server verification during execution."
  @type step :: %{
          version: pos_integer(),
          create: [String.t()],
          drop: [String.t()],
          replace: [String.t()],
          verify_existing: [String.t()],
          unique_builds: [String.t()],
          ttl_builds: [String.t()],
          validator: :unchanged | :remove | :replace | :add,
          destructive?: boolean(),
          requires_allow_drop?: boolean(),
          conflicts: [String.t()]
        }
  @typedoc "Read-only preview with current document count and data and index sizes in bytes when available."
  @type preview :: %{
          direction: :up | :down,
          collection: String.t(),
          stats: :unknown | :absent | %{optional(String.t()) => number()},
          steps: [step()]
        }

  alias AshMongoDB.{Connection, DataLayer, Schema, Validator}
  @history "__ash_index_migrations"

  defp dir(r, opts), do: Path.join(Keyword.get(opts, :path, "priv/ash_mongodb"), inspect(r))

  defp snapshots(r, opts) do
    Path.join(dir(r, opts), "*.exs")
    |> Path.wildcard()
    |> Enum.sort()
    |> Enum.with_index(1)
    |> Enum.map(fn {path, version} ->
      {snapshot, _} = Code.eval_file(path)

      unless snapshot.version == version and snapshot.collection == DataLayer.source(r),
        do: raise(ArgumentError, "unexpected version or collection in #{path}")

      snapshot
    end)
  end

  @doc """
  Write a new index and validator snapshot. Use `check: true` for the pending path or `dry_run: true` for the contents. Removals require `allow_drop: true`.

      AshMongoDB.Migrations.generate(Item, name: "by_title", dry_run: true)
  """
  @spec generate(Ash.Resource.t(), keyword()) ::
          :unchanged | {:pending | :created | :preview, String.t()}
  def generate(r, opts \\ []) do
    previous = List.last(snapshots(r, opts)) || %{version: 0, indexes: []}
    indexes = Schema.indexes(r)
    validator = Validator.definition(r)

    if (previous.indexes -- indexes != [] or
          (not is_nil(previous[:validator]) and is_nil(validator))) and !opts[:allow_drop],
       do:
         raise(
           ArgumentError,
           "index replacement or removal requires --allow-drop for #{inspect(r)}"
         )

    if indexes == previous.indexes and validator == previous[:validator] do
      :unchanged
    else
      next = previous.version + 1
      name = opts[:name] || "indexes"

      unless Regex.match?(~r/^[a-zA-Z0-9_]+$/, name),
        do: raise(ArgumentError, "invalid migration name")

      path =
        Path.join(dir(r, opts), String.pad_leading(to_string(next), 6, "0") <> "_#{name}.exs")

      snapshot = %{
        version: next,
        collection: DataLayer.source(r),
        indexes: indexes,
        validator: validator
      }

      code = inspect(snapshot, limit: :infinity, printable_limit: :infinity, charlists: :as_lists)
      contents = [Code.format_string!(code), "\n"]

      cond do
        opts[:check] ->
          {:pending, path}

        opts[:dry_run] ->
          {:preview, IO.iodata_to_binary(contents)}

        true ->
          File.mkdir_p!(dir(r, opts))
          File.write!(path, contents, [:exclusive])
          {:created, path}
      end
    end
  end

  @doc """
  Inspect drift, apply pending snapshots or undo the latest version. Pass `:path` for a custom snapshot directory and `:tenant` for context tenancy. Run outside transactions.

  Select a declared alternate collection with `collection: :photos` for independent migration history.
  Use `dry_run: true` to preview builds and destructive changes without taking a lock or applying snapshots.

      AshMongoDB.Migrations.run(Item, :status)
      AshMongoDB.Migrations.run(Item, :up, dry_run: true)
  """
  @spec run(Ash.Resource.t(), :up | :down | :status, keyword()) ::
          preview() | status() | {:applied | :rolled_back, non_neg_integer()} | :unchanged
  def run(r, action, opts \\ []) when action in [:up, :down, :status] do
    if Mongo.get_session([]),
      do: raise(ArgumentError, "index migrations cannot run in transactions")

    repo = Connection.repo(r)
    driver = Connection.options(r, Map.new(opts))

    unless opts[:dry_run] in [nil, true, false],
      do: raise(ArgumentError, "dry_run must be a boolean")

    if action == :status or opts[:dry_run] == true,
      do: execute(r, action, opts, repo, driver),
      else: with_lock(r, opts, fn -> execute(r, action, opts, repo, driver) end)
  end

  @doc """
  Serialize collection changes. Optionally release a crashed local owner's lock after a grace period. A competing deployment raises. Avoid nesting helpers that already take this lock.

      AshMongoDB.Migrations.with_lock(Item, [], fn -> MyApp.Deploy.inspect_collection() end)
  """
  @spec with_lock(Ash.Resource.t(), keyword(), (-> value)) :: value when value: var
  def with_lock(r, opts, fun) do
    repo = Connection.repo(r)
    driver = Connection.options(r, Map.new(opts))

    doc = %{
      "_id" => AshMongoDB.Collection.resolve(r, opts[:collection]),
      "owner" => Ash.UUID.generate(),
      "started" => DateTime.utc_now()
    }

    grace =
      Keyword.get(opts, :recover_after_ms, Application.get_env(:ash_mongodb, :recover_after_ms))

    unless is_nil(grace) or (is_integer(grace) and grace > 0),
      do: raise(ArgumentError, "invalid recovery delay")

    case Mongo.insert_one(repo, "__ash_schema_locks", doc, driver) do
      {:ok, _} ->
        key = Map.take(doc, ["_id", "owner"])
        owner = self()

        watcher =
          if grace do
            spawn(fn ->
              ref = Process.monitor(owner)

              receive do
                :released ->
                  :ok

                {:DOWN, ^ref, _, _, _} ->
                  Process.sleep(grace)
                  Mongo.delete_one(repo, "__ash_schema_locks", key, driver)
              end
            end)
          end

        try do
          fun.()
        after
          {:ok, %{deleted_count: 1}} =
            Mongo.delete_one(repo, "__ash_schema_locks", key, driver)

          if watcher, do: send(watcher, :released)
        end

      {:error, %Mongo.WriteError{write_errors: [%{"code" => 11000} | _]}} ->
        raise ArgumentError, "collection migration already running"

      {:error, e} ->
        raise e
    end
  end

  @doc """
  Export a standalone baseline for a new database without rewriting applied history. Supply a fresh output directory.

      AshMongoDB.Migrations.squash(Item, output: "priv/baseline")
  """
  @spec squash(Ash.Resource.t(), keyword()) :: {:created, String.t()}
  def squash(r, opts) do
    file = List.last(snapshots(r, opts)) || raise ArgumentError, "no snapshots to squash"
    out = Path.join([Keyword.fetch!(opts, :output), inspect(r), "000001_baseline.exs"])
    File.mkdir_p!(Path.dirname(out))

    source =
      inspect(%{file | version: 1},
        limit: :infinity,
        printable_limit: :infinity,
        charlists: :as_lists
      )

    File.write!(out, [Code.format_string!(source), "\n"], [:exclusive])
    {:created, out}
  end

  defp execute(r, action, opts, repo, driver) do
    coll = AshMongoDB.Collection.resolve(r, opts[:collection])
    owner = if coll == DataLayer.source(r), do: inspect(r), else: inspect(r) <> ":" <> coll
    files = Enum.map(snapshots(r, opts), &%{&1 | collection: coll})

    applied =
      Mongo.find(repo, @history, %{"resource" => owner}, driver)
      |> Enum.sort_by(& &1["version"])

    unless Enum.map(applied, & &1["checksum"]) ==
             Enum.map(Enum.take(files, length(applied)), &hash/1),
           do: raise(ArgumentError, "missing or changed migration for #{inspect(r)}")

    pending = Enum.drop(files, length(applied))
    plans = Enum.zip([%{indexes: []} | files], files)

    case {action, opts[:dry_run]} do
      {direction, true} when direction in [:up, :down] ->
        preview(direction, coll, repo, driver, plans, applied)

      {:status, _} ->
        current = live(repo, coll, driver)
        expected = Enum.at(files, length(applied) - 1) || %{}
        expected = if applied == [], do: %{}, else: expected
        owned = signatures(applied)

        drift =
          for spec <- expected[:indexes] || [],
              name = spec[:name],
              !Map.has_key?(current, name) or
                (Map.has_key?(owned, name) and owned[name] != current[name]),
              do: name

        options = Validator.collection_options(repo, coll, driver) || %{}
        validator = options["validator"] || %{}

        drift =
          if validator != (expected[:validator] || %{}), do: [:validator | drift], else: drift

        %{applied: length(applied), pending: length(pending), drift: drift}

      {:up, _} ->
        steps = Enum.drop(plans, length(applied))

        if !opts[:allow_drop] and
             Enum.any?(steps, fn {old, file} ->
               requires_drop?(old, file)
             end),
           do: raise(ArgumentError, "pending index removals require --allow-drop")

        Enum.reduce(steps, signatures(applied), fn {old, file}, owned ->
          Validator.transition(
            repo,
            file.collection,
            driver,
            old[:validator],
            file[:validator],
            fn -> up(owner, repo, driver, file, old.indexes, owned) end
          )
        end)

        {:applied, length(pending)}

      {:down, _} ->
        case List.last(applied) do
          nil ->
            :unchanged

          entry ->
            {old, file} = Enum.at(plans, length(applied) - 1)

            Validator.transition(
              repo,
              file.collection,
              driver,
              file[:validator],
              old[:validator],
              fn -> down(repo, driver, entry, old.indexes, file) end
            )
        end
    end
  end

  defp requires_drop?(old, file) do
    old.indexes -- file.indexes != [] or
      (not is_nil(old[:validator]) and is_nil(file[:validator]))
  end

  defp preview(direction, collection, repo, driver, plans, applied) do
    {steps, owned} =
      case direction do
        :up ->
          {Enum.drop(plans, length(applied)), signatures(applied)}

        :down ->
          {Enum.take(plans, length(applied)) |> Enum.take(-1), signatures(Enum.take(applied, -1))}
      end

    current = live(repo, collection, driver)
    options = Validator.collection_options(repo, collection, driver) || %{}

    {reports, _} =
      Enum.map_reduce(steps, {current, owned, options}, fn {old, file},
                                                           {current, owned, options} ->
        {from, to, remove, add} =
          case direction do
            :up -> {old, file, old.indexes -- file.indexes, file.indexes}
            :down -> {file, old, rollback_indexes(file, owned), old.indexes -- file.indexes}
          end

        drop = Enum.map(remove, & &1[:name])
        remaining = Map.drop(current, drop)
        {existing, builds} = Enum.split_with(add, &Map.has_key?(remaining, &1[:name]))
        created = Map.new(builds, &{&1[:name], :planned})

        conflicts =
          for name <- drop, reason = drop_error(current, owned, name), reason, do: reason

        validator =
          cond do
            from[:validator] == to[:validator] -> :unchanged
            is_nil(to[:validator]) -> :remove
            is_nil(from[:validator]) -> :add
            true -> :replace
          end

        conflicts =
          if validator != :unchanged and !Validator.matches?(options, from[:validator]),
            do: ["unmanaged or changed collection validator" | conflicts],
            else: conflicts

        options =
          if validator == :unchanged, do: options, else: %{"validator" => to[:validator] || %{}}

        ttl = for spec <- builds, spec[:expireAfterSeconds] != nil, do: spec[:name]

        report = %{
          version: file.version,
          create: Enum.map(builds, & &1[:name]),
          drop: drop,
          replace: Enum.filter(drop, &Map.has_key?(created, &1)),
          verify_existing: Enum.map(existing, & &1[:name]),
          unique_builds: for(spec <- builds, spec[:unique], do: spec[:name]),
          ttl_builds: ttl,
          validator: validator,
          conflicts: conflicts,
          destructive?: drop != [] or validator in [:remove, :replace] or ttl != [],
          requires_allow_drop?: direction == :up and requires_drop?(old, file)
        }

        {report, {Map.merge(remaining, created), Map.merge(owned, created), options}}
      end)

    %{
      direction: direction,
      collection: collection,
      steps: reports,
      stats: stats(repo, collection, driver)
    }
  end

  defp stats(repo, collection, driver) do
    case Mongo.command(repo, [collStats: collection], driver) do
      {:ok, stats} -> Map.take(stats, ["count", "size", "totalIndexSize"])
      {:error, %Mongo.Error{code: 26}} -> :absent
      {:error, _} -> :unknown
    end
  end

  defp rollback_indexes(file, owned),
    do: Enum.filter(file.indexes, &Map.has_key?(owned, &1[:name]))

  defp drop_error(current, owned, name) do
    cond do
      name in [nil, "*", "_id_"] or !Map.has_key?(owned, name) ->
        "refusing to drop unmanaged index #{name}"

      current[name] != owned[name] ->
        "index #{name} changed since migration"

      true ->
        nil
    end
  end

  defp signatures(entries) do
    for entry <- entries,
        item <- entry["created"],
        into: %{},
        do: {item["name"], item["signature"]}
  end

  defp hash(value),
    do: :crypto.hash(:sha256, :erlang.term_to_binary(value, [:deterministic])) |> Base.encode16()

  defp live(repo, collection, opts) do
    case Mongo.list_indexes(repo, collection, opts) do
      {:error, %Mongo.Error{code: 26}} -> %{}
      {:error, error} -> raise error
      stream -> Map.new(stream, &{&1["name"], hash(&1)})
    end
  end

  defp up(owner, repo, opts, file, previous, owned) do
    removed = previous -- file.indexes
    created = change(repo, file.collection, opts, removed, file.indexes, owned)

    entry = %{
      "_id" => "#{owner}:#{file.version}",
      "resource" => owner,
      "version" => file.version,
      "checksum" => hash(file),
      "created" => Enum.map(created, fn {name, sig} -> %{"name" => name, "signature" => sig} end)
    }

    {:ok, _} = Mongo.insert_one(repo, @history, entry, opts)
    Map.merge(owned, created)
  end

  defp down(repo, opts, entry, previous, file) do
    owned = signatures([entry])
    removed = rollback_indexes(file, owned)
    change(repo, file.collection, opts, removed, previous -- file.indexes, owned)
    {:ok, _} = Mongo.delete_one(repo, @history, %{"_id" => entry["_id"]}, opts)
    {:rolled_back, entry["version"]}
  end

  # Verify every destructive operation before the first drop. Asking the
  # server to confirm the existing definition also checks compound key order,
  # which is lost when the driver decodes listIndexes into maps.
  defp change(repo, coll, opts, remove, add, owned) do
    current = live(repo, coll, opts)

    for spec <- remove do
      name = spec[:name]

      if reason = drop_error(current, owned, name), do: raise(ArgumentError, reason)

      :ok = Mongo.create_indexes(repo, coll, [spec], opts)
    end

    remaining = Map.drop(current, Enum.map(remove, & &1[:name]))
    {existing, new} = Enum.split_with(add, &Map.has_key?(remaining, &1[:name]))
    create(repo, coll, existing, opts)

    try do
      for spec <- remove, do: :ok = Mongo.drop_index(repo, coll, spec[:name], opts)
      create(repo, coll, new, opts)
    rescue
      error ->
        # Restore prior definitions if the server rejects a replacement.
        if remove != [], do: create(repo, coll, remove, opts)
        reraise error, __STACKTRACE__
    end

    Map.take(live(repo, coll, opts), Enum.map(new, & &1[:name]))
  end

  defp create(_, _, [], _), do: :ok

  defp create(repo, coll, indexes, opts) do
    case Mongo.create_indexes(repo, coll, indexes, opts) do
      :ok -> :ok
      {:error, error} -> raise error
    end
  end
end
