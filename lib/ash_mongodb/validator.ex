defmodule AshMongoDB.Validator do
  @moduledoc """
  Generates MongoDB collection validators from Ash attributes.

  Enable `validate_documents? true` for type checks. Named checks work independently.
  Import `Ash.Expr` in the resource to use `expr/1`.
  Generate and apply a migration after changing either option.

      mongodb do
        check_constraints ordered: [check: expr(start_at <= end_at),
          fields: [:end_at], message: "must follow the start"]
      end

  Only document-local expressions are allowed. The result must be true.
  See [query operator validators](https://www.mongodb.com/docs/manual/core/schema-validation/specify-query-expression-rules/).

  See [MongoDB schema validation](https://www.mongodb.com/docs/manual/core/schema-validation/).
  """

  alias Ash.Resource.Info
  alias AshMongoDB.Document

  @doc """
  Preview the generated validator. Returns nil when validation is disabled. Ash action validations still run separately.

      AshMongoDB.Validator.definition(Item)
  """
  @spec definition(Ash.Resource.t()) :: map() | nil
  def definition(r) do
    schema = schema(r)
    checks = checks(r)

    if checks == [] do
      schema
    else
      clauses =
        for {name, opts} <- checks do
          Keyword.validate!(opts, [:check, :message, :fields])
          for field <- opts[:fields] || [], do: Document.field(r, field)
          filter = Ash.Filter.parse!(r, Keyword.fetch!(opts, :check))

          case AshMongoDB.Pipeline.expression(r, filter.expression) do
            {[], value} -> %{"$expr" => %{"$eq" => [value, true]}}
            _ -> raise ArgumentError, "check #{name} must be document-local"
          end
        end

      %{"$and" => [schema || %{"$jsonSchema" => %{"bsonType" => "object"}} | clauses]}
    end
  end

  @doc false
  def checks(r) do
    checks = Spark.Dsl.Extension.get_opt(r, [:mongodb], :check_constraints, [])

    if Keyword.keys(checks) != Enum.uniq(Keyword.keys(checks)),
      do: raise(ArgumentError, "duplicate check constraint")

    checks
  end

  defp schema(r) do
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

        x
        when x in [
               Ash.Type.Map,
               Ash.Type.Range,
               AshMongoDB.Point,
               AshMongoDB.Geometry,
               AshMongoDB.GridFile
             ] ->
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
        |> bounds(c, min_length: "minItems", max_length: "maxItems")

      t when t in [Ash.Type.Integer, Ash.Type.Float] ->
        bounds(base, c, min: "minimum", max: "maximum")

      t when t in [Ash.Type.String, Ash.Type.CiString] ->
        bounds(base, c, min_length: "minLength", max_length: "maxLength")

      Ash.Type.Vector ->
        if n = c[:dimensions],
          do:
            Map.merge(base, %{
              "minItems" => n,
              "maxItems" => n,
              "items" => %{"bsonType" => ["double", "int", "long"]}
            }),
          else: base

      Ash.Type.Map ->
        fields = c[:fields] || []

        props =
          Map.new(fields, fn {k, f} ->
            {to_string(k),
             rule(
               Ash.Type.get_type(f[:type]),
               Keyword.get(f, :allow_nil?, true),
               f[:constraints] || []
             )}
          end)

        required = for {k, f} <- fields, f[:allow_nil?] == false, do: to_string(k)
        base = if fields == [], do: base, else: Map.put(base, "properties", props)
        if required == [], do: base, else: Map.put(base, "required", required)

      Ash.Type.Atom ->
        enum(base, c[:one_of], nullable)

      _ ->
        if function_exported?(t, :values, 0) and Ash.Type.storage_type(t, c) == :string,
          do: enum(base, t.values(), nullable),
          else: base
    end
  end

  defp enum(base, [_ | _] = values, nullable),
    do: Map.put(base, "enum", Enum.map(values, &to_string/1) ++ if(nullable, do: [nil], else: []))

  defp enum(base, _, _), do: base

  defp bounds(base, c, mapping),
    do:
      Enum.reduce(mapping, base, fn {k, key}, acc ->
        if is_number(c[k]), do: Map.put(acc, key, c[k]), else: acc
      end)

  # Never silently take ownership of a validator managed outside these snapshots.
  @doc false
  def collection_options(repo, collection, opts) do
    response = Mongo.command!(repo, [listCollections: 1, filter: %{name: collection}], opts)

    case List.first(response["cursor"]["firstBatch"]) do
      nil -> nil
      info -> info["options"] || %{}
    end
  end

  @doc false
  def matches?(options, old) do
    Map.get(options, "validator", %{}) == (old || %{}) and
      Map.get(options, "validationAction", "error") == "error" and
      Map.get(options, "validationLevel", "strict") == "strict"
  end

  @doc false
  def transition(repo, collection, opts, old, new, fun) do
    if old == new do
      fun.()
    else
      options = collection_options(repo, collection, opts)
      existing = options != nil

      unless matches?(options || %{}, old),
        do: raise(ArgumentError, "unmanaged or changed collection validator on #{collection}")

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
