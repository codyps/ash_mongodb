defmodule AshMongoDB.Versioning do
  @moduledoc """
  Append-only document format changes. Runs outside Ash actions in trusted backend code.
  Each stage sequence and its version increment are atomic for one document.

  See [document upgrades](streams.html).

  See [MongoDB schema validation](https://www.mongodb.com/docs/manual/core/schema-validation/).
  """

  alias AshMongoDB.{Connection, DataLayer, Document}
  alias Ash.Resource.Info
  @version "__ash_version"
  defp steps(r), do: Spark.Dsl.Extension.get_opt(r, [:mongodb], :document_upgrades, [])
  @doc false
  def stamp(doc, r) do
    case steps(r) do
      [] -> doc
      changes -> Map.put(doc, @version, length(changes))
    end
  end

  @doc """
  Apply pending `document_upgrades` to a dedicated collection or a single `:id`. Returns a sum of modified counts across steps, so a row can count more than once. Run outside sessions.

      AshMongoDB.Versioning.upgrade(Item, id: id)
  """
  @spec upgrade(Ash.Resource.t(), keyword()) :: AshMongoDB.result(non_neg_integer())
  def upgrade(r, opts \\ []) do
    opts = Keyword.validate!(opts, [:tenant, :id])

    if Info.multitenancy_strategy(r) == :attribute or Info.temporal?(r) or
         Info.base_filter(r) != nil or Info.authorizers(r) != [] or Mongo.get_session([]) != nil,
       do: raise(ArgumentError, "requires a dedicated collection outside sessions")

    db = Connection.write_concern() ++ Connection.options(r, Map.new(opts))

    match =
      if Keyword.has_key?(opts, :id) do
        [pk] = Info.primary_key(r)
        %{"_id" => %{"$eq" => Document.identity(r, %{pk => opts[:id]})}}
      else
        %{}
      end

    steps(r)
    |> Enum.with_index()
    |> Enum.reduce_while({:ok, 0}, fn {stages, i}, {:ok, n} ->
      condition =
        if i == 0,
          do: %{"$or" => [%{@version => %{"$exists" => false}}, %{@version => 0}]},
          else: %{@version => i}

      update = stages ++ [%{"$set" => %{@version => i + 1}}]

      case Mongo.update_many(
             Connection.repo(r),
             DataLayer.source(r),
             Map.merge(match, condition),
             update,
             db
           ) do
        {:ok, res} -> {:cont, {:ok, n + res.modified_count}}
        {:error, e} -> {:halt, {:error, e}}
      end
    end)
  end

  @doc """
  Upgrade one supplied key before reading through Ash. The upgrade itself is a trusted write. Requires a single primary key. Pass `:tenant` to scope both operations.

      AshMongoDB.Versioning.get!(Item, id)
  """
  @spec get!(Ash.Resource.t(), term(), keyword()) :: Ash.Resource.Record.t() | nil
  def get!(r, id, opts \\ []) do
    {:ok, _} = upgrade(r, [id: id] ++ Keyword.take(opts, [:tenant]))
    Ash.get!(r, id, opts)
  end
end
