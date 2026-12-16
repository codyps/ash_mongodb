defmodule Mix.Tasks.AshMongodb.Gen.Resource do
  @moduledoc """
  Generate a read-only resource from a trusted collection. Review field types and policies before use.

      mix ash_mongodb.gen.resource MyApp.Item --repo MyApp.Mongo --domain MyApp.Shop --collection items --sample 100
  """
  use Mix.Task
  @shortdoc "Generate a read-only Ash resource from a sample of existing documents"
  @impl true
  def run(args) do
    {opts, [name]} =
      OptionParser.parse!(args,
        strict: [
          repo: :string,
          domain: :string,
          collection: :string,
          output: :string,
          sample: :integer
        ]
      )

    Mix.Task.run("app.start")
    repo = Module.concat([Keyword.fetch!(opts, :repo)])
    coll = Keyword.fetch!(opts, :collection)
    n = opts[:sample] || 100
    unless n in 1..1000, do: Mix.raise("sample must be between 1 and 1000")

    docs =
      Mongo.find(repo, coll, %{}, [limit: n] ++ AshMongoDB.Sandbox.options(repo))
      |> Enum.to_list()

    code = generate(name, opts[:repo], Keyword.fetch!(opts, :domain), coll, docs)
    path = opts[:output] || "lib/#{Macro.underscore(name)}.ex"
    File.mkdir_p!(Path.dirname(path))
    File.write!(path, code, [:exclusive])
    Mix.shell().info("Created #{path}. Review inferred fields before exposing the resource.")
  end

  @doc false
  def generate(name, repo, domain, coll, docs) do
    for mod <- [name, repo, domain] do
      unless Regex.match?(~r/\A[A-Z]\w*(\.[A-Z]\w*)*\z/, mod), do: Mix.raise("invalid module")
    end

    keys = Enum.flat_map(docs, &Map.keys/1) |> Enum.uniq() |> Enum.sort()

    unless "_id" in keys and "id" not in keys,
      do: Mix.raise("expected sample with _id and no id collision")

    attrs =
      for key <- keys do
        unless Regex.match?(~r/\A[a-z_]\w*\z/, key),
          do: Mix.raise("map nonstandard fields explicitly")

        types =
          docs
          |> Enum.map(& &1[key])
          |> Enum.reject(&is_nil/1)
          |> Enum.map(&type/1)
          |> Enum.uniq()

        type =
          case types do
            [t] -> t
            _ -> Mix.raise("ambiguous field #{key}")
          end

        if key == "_id",
          do: "attribute :id, #{type}, primary_key?: true, allow_nil?: false",
          else: "attribute :#{key}, #{type}"
      end

    source = """
    defmodule #{name} do
      use Ash.Resource, domain: #{domain}, data_layer: AshMongoDB.DataLayer
      mongodb do
        repo #{repo}
        collection #{inspect(coll)}
      end
      attributes do
        #{Enum.join(attrs, "\n")}
      end
      actions do
        defaults [:read]
      end
    end
    """

    [Code.format_string!(source), "\n"]
  end

  defp type(%BSON.ObjectId{}), do: "AshMongoDB.ObjectId"
  defp type(%DateTime{}), do: ":utc_datetime_usec"
  defp type(%Decimal{}), do: ":decimal"
  defp type(v) when is_boolean(v), do: ":boolean"
  defp type(v) when is_integer(v), do: ":integer"
  defp type(v) when is_float(v), do: ":float"
  defp type(v) when is_binary(v), do: ":string"
  defp type(v) when is_map(v) and not is_struct(v), do: ":map"

  defp type([_ | _] = vs) do
    case Enum.uniq(Enum.map(vs, &type/1)) do
      [t] -> "{:array, #{t}}"
      _ -> Mix.raise("heterogeneous array")
    end
  end

  defp type(_), do: Mix.raise("unsupported or empty sample value")
end
