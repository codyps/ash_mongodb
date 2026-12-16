defmodule AshMongoDB.Validator do
  @moduledoc "Generates MongoDB collection validators from Ash attributes."
  alias Ash.Resource.Info
  alias AshMongoDB.Document

  def definition(r) do
    if Spark.Dsl.Extension.get_opt(r, [:mongodb], :validate_documents?, false) do
      attrs = Info.attributes(r)
      required = for a <- attrs, !a.allow_nil?, do: Document.field(r, a.name)

      properties =
        Map.new(attrs, fn a ->
          {Document.field(r, a.name), rule(a.type, a.allow_nil?, a.constraints)}
        end)

      schema = %{"bsonType" => "object", "properties" => properties}

      %{
        "$jsonSchema" =>
          if(required == [], do: schema, else: Map.put(schema, "required", required))
      }
    end
  end

  defp rule(t, nullable, c) do
    types =
      case t do
        Ash.Type.Integer ->
          ["int", "long"]

        Ash.Type.Float ->
          ["double", "int", "long"]

        Ash.Type.Decimal ->
          ["decimal"]

        Ash.Type.Boolean ->
          ["bool"]

        AshMongoDB.ObjectId ->
          ["objectId"]

        {:array, _} ->
          ["array"]

        Ash.Type.Vector ->
          ["array"]

        x when x in [Ash.Type.UUID, Ash.Type.UUIDv7, Ash.Type.String, Ash.Type.CiString] ->
          ["string"]

        x
        when x in [
               Ash.Type.UtcDatetime,
               Ash.Type.UtcDatetimeUsec,
               Ash.Type.NaiveDatetime,
               Ash.Type.Date
             ] ->
          ["date"]

        x when x in [Ash.Type.Map, Ash.Type.Range, AshMongoDB.Point] ->
          ["object"]

        _ ->
          []
      end

    base =
      cond do
        types == [] and nullable -> %{}
        types == [] -> %{"not" => %{"bsonType" => "null"}}
        true -> %{"bsonType" => if(nullable, do: ["null" | types], else: types)}
      end

    case t do
      {:array, inner} ->
        Map.put(base, "items", rule(inner, c[:nil_items?] || false, c[:items] || []))

      Ash.Type.Integer ->
        Enum.reduce([min: "minimum", max: "maximum"], base, fn {k, key}, acc ->
          if is_integer(c[k]), do: Map.put(acc, key, c[k]), else: acc
        end)

      _ ->
        base
    end
  end

  # Never silently take ownership of a validator managed outside these snapshots.
  def transition(repo, collection, opts, old, new, fun) do
    if old == new do
      fun.()
    else
      response = Mongo.command!(repo, [listCollections: 1, filter: %{name: collection}], opts)
      existing = List.first(response["cursor"]["firstBatch"])
      options = (existing && existing["options"]) || %{}

      unless Map.get(options, "validator", %{}) == (old || %{}) and
               Map.get(options, "validationAction", "error") == "error" and
               Map.get(options, "validationLevel", "strict") == "strict",
             do:
               raise(ArgumentError, "unmanaged or changed collection validator on #{collection}")

      command = if existing, do: [collMod: collection], else: [create: collection]
      Mongo.command!(repo, command ++ [validator: new || %{}], opts)

      try do
        fun.()
      rescue
        error ->
          Mongo.command!(repo, [collMod: collection, validator: old || %{}], opts)
          reraise error, __STACKTRACE__
      end
    end
  end
end
