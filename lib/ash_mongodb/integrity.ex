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
  def enabled?(r, _), do: refs(r) != []

  defp validate!(parent, child, rel) do
    unless DataLayer.can?(parent, {:join, child}) and !Info.temporal?(parent) and
             !Info.temporal?(child) and
             Info.primary_key(parent) == [rel.source_attribute] and
             rel.type in [:has_many, :has_one] and
             is_nil(rel.filter) and is_nil(rel.manual) do
      raise ArgumentError,
            "reference needs a direct, unfiltered relation to a non-temporal single primary key on the same topology"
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

      validate!(parent, r, reverse)
      id = doc[Document.field(r, rel.source_attribute)]

      unless is_nil(id) do
        match = scope(r, parent, doc, %{"_id" => %{"$eq" => id}})

        case Mongo.find_one(
               Connection.repo(parent),
               DataLayer.source(parent),
               match,
               [projection: %{"_id" => 1}] ++ Connection.options(parent, c)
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
            DataLayer.lock_parent(parent, c, row)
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
      rel = Info.relationship(r, key)
      child = rel.destination
      validate!(r, child, rel)

      unless Enum.any?(refs(child), fn name ->
               back = Info.relationship(child, name)

               back.type == :belongs_to and back.destination == r and
                 back.source_attribute == rel.destination_attribute and
                 back.destination_attribute == rel.source_attribute
             end),
             do: raise(ArgumentError, "missing reciprocal references declaration")

      selector =
        scope(r, child, doc, %{
          Document.field(child, rel.destination_attribute) => %{"$eq" => doc["_id"]}
        })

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

        :nilify ->
          attr = Info.attribute(child, rel.destination_attribute)

          unless attr.allow_nil? and !attr.primary_key?,
            do: raise(ArgumentError, "nilify requires a nullable non-key attribute")

          with {:error, e} <-
                 Mongo.update_many(
                   repo,
                   coll,
                   selector,
                   %{"$set" => %{Document.field(child, attr.name) => nil}},
                   opts
                 ),
               do: DataLayer.rollback(r, e)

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
