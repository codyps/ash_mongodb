defmodule AshMongoDB.DocumentMigration do
  @moduledoc """
  Generate reviewable document changes separately from index and validator snapshots.
  Commit the baseline before editing attributes. Generate again after editing.
  A change to an attribute's stored source is a rename. For a renamed attribute
  supply an explicit mapping of old to new attribute names.

      AshMongoDB.DocumentMigration.generate(Item)
      AshMongoDB.DocumentMigration.generate(Item, rename: [cost: :price], dry_run: true)

  Files are trusted Elixir data. Removed fields are retained. Unsupported conversions,
  new required fields without static defaults and primary key changes require review.
  """
  alias Ash.Resource.Info
  alias AshMongoDB.{DataLayer, Document}

  @types %{
    Ash.Type.Integer => "long",
    Ash.Type.String => "string",
    Ash.Type.Float => "double",
    Ash.Type.Boolean => "bool"
  }
  @typedoc "Snapshot of stored attributes and ordered document changes."
  @type plan :: %{version: pos_integer(), collection: String.t(), fields: map(), steps: [tuple()]}
  @doc """
  Compare stored attributes with the latest snapshot. The initial snapshot is a baseline.
  Use `path: "priv/my_shapes"` to override the default `priv/ash_mongodb_documents`.

      AshMongoDB.DocumentMigration.generate(Item, dry_run: true)
  """
  @spec generate(Ash.Resource.t(), keyword()) ::
          :unchanged | {:created, String.t()} | {:preview, plan()}
  def generate(r, opts \\ []) do
    Keyword.validate!(opts, [:path, :rename, :dry_run])
    prior = List.last(plans(r, opts))

    fields =
      Map.new(Info.attributes(r), fn a ->
        default =
          if !a.sensitive? and a.name not in Info.protected_fields(r) and
               (is_number(a.default) or is_boolean(a.default) or is_binary(a.default)) do
            Document.dump(r, %{a.name => a.default}) |> Map.fetch!(Document.field(r, a))
          end

        {a.name,
         %{
           source: Document.field(r, a),
           type: a.type,
           required: !a.allow_nil?,
           key: a.primary_key?,
           default:
             if(is_number(default) or is_boolean(default) or is_binary(default), do: default)
         }}
      end)

    if prior && prior.fields == fields do
      :unchanged
    else
      version = if prior, do: prior.version + 1, else: 1
      steps = if prior, do: diff(prior.fields, fields, opts[:rename] || []), else: []
      plan = %{version: version, collection: DataLayer.source(r), fields: fields, steps: steps}

      if opts[:dry_run] do
        {:preview, plan}
      else
        path = Path.join(dir(r, opts), String.pad_leading(to_string(version), 6, "0") <> ".exs")
        File.mkdir_p!(Path.dirname(path))

        File.write!(
          path,
          [
            Code.format_string!(inspect(plan, limit: :infinity, printable_limit: :infinity)),
            "\n"
          ],
          [:exclusive]
        )

        {:created, path}
      end
    end
  end

  defp dir(r, opts),
    do: Path.join(Keyword.get(opts, :path, "priv/ash_mongodb_documents"), inspect(r))

  @doc false
  def plans(r, opts) do
    Path.wildcard(Path.join(dir(r, opts), "*.exs"))
    |> Enum.sort()
    |> Enum.with_index(1)
    |> Enum.map(fn {path, i} ->
      {plan, _} = Code.eval_file(path)

      unless plan.version == i and plan.collection == DataLayer.source(r),
        do: raise(ArgumentError, "invalid document migration #{path}")

      plan
    end)
  end

  defp diff(old, new, rename) do
    for {a, b} <- rename do
      unless Map.has_key?(old, a) and Map.has_key?(new, b) and !Map.has_key?(new, a) and
               !Map.has_key?(old, b),
             do: raise(ArgumentError, "rename must map a removed attribute to a new one")
    end

    if length(rename) != map_size(Map.new(rename)) or
         length(rename) != length(Enum.uniq(Keyword.values(rename))),
       do: raise(ArgumentError, "ambiguous renames")

    previous = Map.new(old, fn {name, f} -> {Keyword.get(rename, name, name), f} end)

    removed =
      for {name, f} <- Enum.sort(previous),
          !Map.has_key?(new, name),
          do: if(f.key, do: {:manual, f.source, :primary_key}, else: {:retain, f.source})

    changes =
      Enum.flat_map(Enum.sort(new), fn {name, f} ->
        prior =
          previous[name] || Enum.find_value(old, fn {_, p} -> if p.source == f.source, do: p end)

        case prior do
          nil when f.key ->
            [{:manual, f.source, :primary_key}]

          nil ->
            addition(f)

          p ->
            cond do
              (p.key or f.key) and {p.type, p.source, p.key} != {f.type, f.source, f.key} ->
                [{:manual, f.source, :primary_key}]

              p.source != f.source and Enum.any?(old, fn {_, a} -> a.source == f.source end) ->
                [{:manual, f.source, :collision}]

              true ->
                move = if p.source != f.source, do: [{:rename, p.source, f.source}], else: []

                cast =
                  cond do
                    p.type == f.type ->
                      []

                    f.type == Ash.Type.Boolean and p.type == Ash.Type.String ->
                      [{:manual, f.source, :conversion}]

                    @types[f.type] && @types[p.type] ->
                      [{:convert, f.source, @types[f.type]}]

                    true ->
                      [{:manual, f.source, :conversion}]
                  end

                move ++ cast ++ if(f.required and !p.required, do: addition(f), else: [])
            end
        end
      end)

    changes ++ removed
  end

  defp addition(%{source: field, required: true, default: value}) when not is_nil(value),
    do: [{:required_default, field, value}]

  defp addition(%{source: field, default: value}) when not is_nil(value),
    do: [{:default, field, value}]

  defp addition(%{source: field, required: true}), do: [{:manual, field, :required}]
  defp addition(f), do: [{:optional, f.source}]
end
