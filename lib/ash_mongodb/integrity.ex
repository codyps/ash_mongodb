defmodule AshMongoDB.Integrity do
  @moduledoc false
  alias Ash.Resource.Info
  alias AshMongoDB.{DataLayer, Document, Connection}

  defp message(r, key, default),
    do:
      Keyword.get(
        Spark.Dsl.Extension.get_opt(r, [:mongodb], :reference_messages, []),
        key,
        default
      )

  defp refs(r), do: Spark.Dsl.Extension.get_opt(r, [:mongodb], :references, [])
  defp rules(r), do: Spark.Dsl.Extension.get_opt(r, [:mongodb], :on_delete, [])
  def enabled?(r, :destroy), do: rules(r) != []
  def enabled?(r, op), do: refs(r) != [] or (op != :create and rules(r) != [])

  def mapping(child, name) do
    rel = Info.relationship(child, name)
    parent = rel.destination

    if Enum.any?(
         [child, parent],
         &(Spark.Dsl.Extension.get_opt(&1, [:mongodb], :collections, []) != [])
       ),
       do: raise(ArgumentError, "integrity checks require fixed collections")

    extra = Spark.Dsl.Extension.get_opt(child, [:mongodb], :reference_fields, [])[name] || []
    pairs = [{rel.source_attribute, rel.destination_attribute} | extra]
    keys = Keyword.values(pairs)

    unique =
      Info.primary_key(parent) |> Enum.sort() == Enum.sort(keys) or
        Enum.any?(Info.identities(parent), fn id ->
          is_nil(id.where) and Enum.sort(id.keys) == Enum.sort(keys)
        end)

    unless rel.type == :belongs_to and DataLayer.can?(parent, {:join, child}) and
             !Info.temporal?(parent) and !Info.temporal?(child) and
             (is_nil(rel.filter) or extra != []) and
             unique and length(pairs) == map_size(Map.new(pairs)) and
             Enum.all?(pairs, fn {src, dest} ->
               a = Info.attribute(child, src)
               b = Info.attribute(parent, dest)
               a && b && a.type == b.type && !b.allow_nil?
             end),
           do:
             raise(
               ArgumentError,
               "reference needs matching attributes and a non-null primary key or unconditional identity on the same topology"
             )

    {parent, pairs}
  end

  defp reverse(parent, key) do
    rel = Info.relationship(parent, key)
    child = rel.destination

    name =
      Enum.find(refs(child), fn name ->
        back = Info.relationship(child, name)

        back.destination == parent and back.source_attribute == rel.destination_attribute and
          back.destination_attribute == rel.source_attribute
      end)

    unless name && rel.type in [:has_many, :has_one] && is_nil(rel.manual),
      do: raise(ArgumentError, "missing reciprocal references declaration")

    {^parent, pairs} = mapping(child, name)

    if length(pairs) == 1 and !is_nil(rel.filter),
      do: raise(ArgumentError, "filtered relationship requires composite mappings")

    {child, pairs}
  end

  defp values(parent, child, pairs, doc) do
    Map.new(pairs, fn {a, b} ->
      {Document.field(child, a), Map.fetch!(doc, Document.field(parent, b))}
    end)
  end

  defp selector(parent, child, doc, values),
    do: scope(parent, child, doc, Map.new(values, fn {k, v} -> {k, %{"$eq" => v}} end))

  def update(r, c, old, new) do
    check(r, c, new)
    modes = Spark.Dsl.Extension.get_opt(r, [:mongodb], :on_update, [])

    for {key, _} <- rules(r) do
      {child, pairs} = reverse(r, key)
      before = values(r, child, pairs, old)
      after_values = values(r, child, pairs, new)

      if before != after_values do
        apply_rule(
          r,
          c,
          key,
          child,
          pairs,
          selector(r, child, old, before),
          Keyword.get(modes, key, :restrict),
          after_values
        )
      end
    end
  end

  defp apply_rule(r, c, key, child, pairs, selector, mode, values) do
    repo = Connection.repo(child)
    coll = DataLayer.source(child)
    opts = Connection.options(child, c)

    case mode do
      :restrict ->
        case Mongo.find_one(repo, coll, selector, [projection: %{"_id" => 1}] ++ opts) do
          nil ->
            :ok

          {:error, e} ->
            DataLayer.rollback(r, e)

          _ ->
            DataLayer.rollback(
              r,
              Ash.Error.Changes.InvalidChanges.exception(
                fields: [key],
                message: message(r, key, "record is still referenced")
              )
            )
        end

      mode when mode in [:nilify, :cascade] ->
        fields = Keyword.keys(pairs)

        for field <- fields do
          attr = Info.attribute(child, field)

          if attr.primary_key? or (mode == :nilify and !attr.allow_nil?) or
               field == Info.multitenancy_attribute(child),
             do:
               raise(
                 ArgumentError,
                 "cannot cascade into a key, tenant or required nilified attribute"
               )
        end

        for {other, _} <- rules(child) do
          {_, children} = reverse(child, other)

          if Enum.any?(Keyword.values(children), &(&1 in fields)),
            do:
              raise(
                ArgumentError,
                "overlapping downstream reference requires explicit reassignment"
              )
        end

        for other <- refs(child) do
          {dest, mapping} = mapping(child, other)

          if {dest, mapping} != {r, pairs} and Enum.any?(Keyword.keys(mapping), &(&1 in fields)),
            do: raise(ArgumentError, "overlapping references require explicit reassignment")
        end

        changes =
          if mode == :nilify, do: Map.new(fields, &{Document.field(child, &1), nil}), else: values

        with {:error, e} <- Mongo.update_many(repo, coll, selector, %{"$set" => changes}, opts),
             do: DataLayer.rollback(r, e)

      _ ->
        raise ArgumentError, "expected :restrict, :nilify or :cascade"
    end
  end

  defp scope(r, other, doc, match) do
    if Info.multitenancy_strategy(r) == :attribute do
      value = Map.fetch!(doc, Document.field(r, Info.multitenancy_attribute(r)))
      Map.put(match, Document.field(other, Info.multitenancy_attribute(other)), %{"$eq" => value})
    else
      match
    end
  end

  def check(r, c, doc) do
    for name <- refs(r) do
      rel = Info.relationship(r, name)
      parent = rel.destination

      reverse =
        Enum.find_value(rules(parent), fn {key, action} ->
          back = Info.relationship(parent, key)

          if back.destination == r and back.destination_attribute == rel.source_attribute and
               back.source_attribute == rel.destination_attribute and
               action in [:restrict, :cascade, :nilify],
             do: back
        end)

      unless rel.type == :belongs_to and reverse,
        do: raise(ArgumentError, "missing reciprocal on_delete rule for #{inspect(r)}.#{name}")

      {^parent, pairs} = mapping(r, name)
      {^r, ^pairs} = reverse(parent, reverse.name)
      values = for {a, b} <- pairs, do: {Document.field(parent, b), doc[Document.field(r, a)]}

      unless Enum.all?(values, fn {_, v} -> is_nil(v) end) do
        match =
          scope(r, parent, doc, Map.new(values, fn {field, v} -> {field, %{"$eq" => v}} end))

        projection = Map.new(Info.primary_key(parent), &{Document.field(parent, &1), 1})

        case Mongo.find_one(
               Connection.repo(parent),
               DataLayer.source(parent),
               match,
               [projection: projection] ++ Connection.options(parent, c)
             ) do
          nil ->
            DataLayer.rollback(
              r,
              Ash.Error.Changes.InvalidAttribute.exception(
                field: rel.source_attribute,
                message: message(r, name, "referenced record does not exist")
              )
            )

          {:error, e} ->
            DataLayer.rollback(r, e)

          row ->
            with {:error, e} <- DataLayer.lock_parent(parent, c, row),
                 do: DataLayer.rollback(r, e)
        end
      end
    end

    :ok
  end

  def delete(r, c, doc) do
    delete_tree(r, c, doc, MapSet.new())
    {:ok, AshMongoDB.WriteResult.load(r, :destroy, doc, nil, c)}
  end

  defp delete_tree(r, c, doc, ancestors) do
    key = {r, doc["_id"]}

    if MapSet.member?(ancestors, key) do
      DataLayer.rollback(
        r,
        Ash.Error.Changes.InvalidChanges.exception(fields: [], message: "cyclic cascade")
      )
    end

    ancestors = MapSet.put(ancestors, key)

    for {key, mode} <- Enum.sort_by(rules(r), fn {_, mode} -> mode == :cascade end) do
      {child, pairs} = reverse(r, key)
      selector = selector(r, child, doc, values(r, child, pairs, doc))
      repo = Connection.repo(child)
      coll = DataLayer.source(child)
      opts = Connection.options(child, c)

      case mode do
        mode when mode in [:restrict, :nilify] ->
          apply_rule(r, c, key, child, pairs, selector, mode, nil)

        :cascade ->
          if rules(child) == [] do
            with {:error, e} <- Mongo.delete_many(repo, coll, selector, opts),
                 do: DataLayer.rollback(r, e)
          else
            # Resolve descendants inside the same transaction. Nested resources
            # may have their own restrictions, including on other branches.
            case DataLayer.fetch(child, [%{"$match" => selector}], c) do
              {:error, e} -> DataLayer.rollback(r, e)
              {:ok, rows} -> Enum.each(rows, &delete_tree(child, c, &1, ancestors))
            end
          end

        _ ->
          raise ArgumentError, "expected :restrict, :nilify or :cascade"
      end
    end

    with {:ok, %{deleted_count: 1}} <-
           Mongo.delete_one(
             Connection.repo(r),
             DataLayer.source(r),
             %{"_id" => doc["_id"]},
             Connection.options(r, c)
           ) do
      :ok
    else
      {:error, e} ->
        DataLayer.rollback(r, e)

      _ ->
        DataLayer.rollback(
          r,
          Ash.Error.Changes.StaleRecord.exception(resource: r, filter: c.filter)
        )
    end
  end
end
