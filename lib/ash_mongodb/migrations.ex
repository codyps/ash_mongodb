defmodule AshMongoDB.Migrations do
  @moduledoc """
  Versioned, additive index migrations. Files are trusted Elixir snapshots.
  Run one migrator per database, outside transactions.
  """
  alias AshMongoDB.{Connection, DataLayer, Schema}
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

  def generate(r, opts \\ []) do
    previous = List.last(snapshots(r, opts)) || %{version: 0, indexes: []}
    indexes = Schema.indexes(r)

    if previous.indexes -- indexes != [],
      do:
        raise(
          ArgumentError,
          "index replacement or removal requires a manual migration for #{inspect(r)}"
        )

    if indexes == previous.indexes do
      :unchanged
    else
      next = previous.version + 1
      name = opts[:name] || "indexes"

      unless Regex.match?(~r/^[a-zA-Z0-9_]+$/, name),
        do: raise(ArgumentError, "invalid migration name")

      path =
        Path.join(dir(r, opts), String.pad_leading(to_string(next), 6, "0") <> "_#{name}.exs")

      snapshot = %{version: next, collection: DataLayer.source(r), indexes: indexes}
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

  def run(r, action, opts \\ []) when action in [:up, :down, :status] do
    if Mongo.get_session([]),
      do: raise(ArgumentError, "index migrations cannot run in transactions")

    repo = Connection.repo(r)
    driver = Connection.options(r, Map.new(opts))
    files = snapshots(r, opts)

    applied =
      Mongo.find(repo, @history, %{"resource" => inspect(r)}, driver)
      |> Enum.sort_by(& &1["version"])

    unless Enum.map(applied, & &1["checksum"]) ==
             Enum.map(Enum.take(files, length(applied)), &hash/1),
           do: raise(ArgumentError, "missing or changed migration for #{inspect(r)}")

    pending = Enum.drop(files, length(applied))

    case action do
      :status ->
        %{applied: length(applied), pending: length(pending)}

      :up ->
        Enum.each(pending, &up(r, repo, driver, &1))
        {:applied, length(pending)}

      :down ->
        case List.last(applied) do
          nil -> :unchanged
          entry -> down(r, repo, driver, entry)
        end
    end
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

  defp up(r, repo, opts, file) do
    before = live(repo, file.collection, opts)
    :ok = Mongo.create_indexes(repo, file.collection, file.indexes, opts)
    names = Enum.map(file.indexes, & &1[:name]) -- Map.keys(before)
    created = Map.take(live(repo, file.collection, opts), names)

    entry = %{
      "_id" => "#{inspect(r)}:#{file.version}",
      "resource" => inspect(r),
      "version" => file.version,
      "checksum" => hash(file),
      "created" => Enum.map(created, fn {name, sig} -> %{"name" => name, "signature" => sig} end)
    }

    {:ok, _} = Mongo.insert_one(repo, @history, entry, opts)
  end

  defp down(r, repo, opts, entry) do
    collection = DataLayer.source(r)
    current = live(repo, collection, opts)

    for %{"name" => name, "signature" => expected} <- entry["created"],
        Map.has_key?(current, name) do
      if current[name] != expected,
        do: raise(ArgumentError, "index #{name} changed since migration")
    end

    for %{"name" => name} <- entry["created"], Map.has_key?(current, name) do
      :ok = Mongo.drop_index(repo, collection, name, opts)
    end

    {:ok, _} = Mongo.delete_one(repo, @history, %{"_id" => entry["_id"]}, opts)
    {:rolled_back, entry["version"]}
  end
end
