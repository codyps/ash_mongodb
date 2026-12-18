defmodule AshMongoDB.WriteResult do
  @moduledoc """
  The outcome of a single document write. Counts are per document. An insert
  has no matched or modified rows. A skipped upsert matched a document but
  did not modify it. Nil denotes information the adapter could not observe.

  Use `AshMongoDB.write_result/1` on a returned record. Field lists follow Ash selection and field policies. Sensitive attributes remain accessible to authorized code. Use `AshMongoDB.previous_record/1` for the prior attributes.
  The `previous_values` map contains the old values of visible changed attributes.
  Both are excluded from inspection. Treat the map as sensitive when logging it separately.

  See [MongoDB update results](https://www.mongodb.com/docs/manual/reference/method/db.collection.updateOne/).
  """

  alias Ash.Resource.Info
  alias AshMongoDB.Document

  @derive {Inspect, except: [:previous_record, :previous_values]}
  defstruct [
    :operation,
    :outcome,
    :changed?,
    :changed_fields,
    :previous_record,
    :previous_values,
    :matched_count,
    :modified_count,
    :deleted_count,
    :inserted_id,
    :acknowledged?,
    :skip_reason,
    :input_index
  ]

  @typedoc "The observed effect of the operation."
  @type outcome :: :inserted | :updated | :unchanged | :skipped | :deleted
  @typedoc "Counts of returned outcomes. Missing records or metadata make outcome counts unknown."
  @type summary :: %{
          required(outcome()) => non_neg_integer() | nil,
          failed: non_neg_integer() | nil
        }
  @typedoc "Per-document metadata. The input index is available for indexed bulk operations."
  @type t :: %__MODULE__{
          operation: :create | :upsert | :update | :destroy,
          outcome: outcome(),
          changed?: boolean(),
          changed_fields: [atom()] | nil,
          previous_record: Ash.Resource.Record.t() | nil,
          previous_values: map() | nil,
          matched_count: 0 | 1,
          modified_count: 0 | 1,
          deleted_count: 0 | 1,
          inserted_id: term(),
          acknowledged?: boolean(),
          skip_reason: :condition_not_met | nil,
          input_index: non_neg_integer() | nil
        }
  @outcomes [:inserted, :updated, :unchanged, :skipped, :deleted]

  @doc false
  def track_updates?(r), do: Spark.Dsl.Extension.get_opt(r, [:mongodb], :track_updates?, true)

  @doc false
  def load(r, operation, before, current, c, extras \\ []) do
    record = Document.load(r, current || before, extras) |> AshMongoDB.Collection.tag(c)

    {hidden, direct_mask} = AshMongoDB.WriteVisibility.mask(record, c)
    record = Map.merge(record, direct_mask)

    if operation == :update and !track_updates?(r),
      do: record,
      else: attach(record, r, operation, before, current, c, hidden)
  end

  defp attach(record, r, operation, before, current, c, hidden) do
    fields =
      for a <- Info.attributes(r),
          key = Document.field(r, a),
          Map.fetch(before || %{}, key) !== Map.fetch(current || %{}, key),
          do: a

    outcome =
      cond do
        operation == :skip -> :skipped
        is_nil(before) -> :inserted
        is_nil(current) -> :deleted
        fields == [] -> :unchanged
        true -> :updated
      end

    operation = if operation == :skip, do: :upsert, else: operation
    visible = Enum.reject(fields, &Map.has_key?(hidden, &1.name))

    previous = before && snapshot(r, before, c, hidden)

    names = Enum.map(visible, & &1.name)

    result = %__MODULE__{
      operation: operation,
      outcome: outcome,
      changed?: outcome not in [:unchanged, :skipped],
      changed_fields: names,
      previous_record: previous,
      matched_count: if(outcome == :inserted, do: 0, else: 1),
      modified_count: if(outcome == :updated, do: 1, else: 0),
      deleted_count: if(outcome == :deleted, do: 1, else: 0),
      inserted_id: if(outcome == :inserted, do: inserted_id(r, record, names)),
      acknowledged?: true,
      skip_reason: if(outcome == :skipped, do: :condition_not_met)
    }

    metadata =
      case {operation, outcome} do
        {:upsert, :skipped} ->
          %{upsert_changed?: false, upsert_skipped: true}

        {:upsert, _} ->
          %{
            upsert_changed?: result.changed?,
            upsert_action: if(outcome == :inserted, do: :create, else: :update)
          }

        _ ->
          %{}
      end

    # Ash 3.42 restores the input __metadata__ on ordinary updates. Keep
    # the result in the adapter context, which survives that replacement.
    record = Ash.Resource.set_metadata(record, metadata)
    %{record | __meta__: %{record.__meta__ | context: %{ash_mongodb: result}}}
  end

  # Keep one attribute-only, already masked image. Never carry a changeset,
  # relationship, prior write result or unfiltered BSON document into metadata.
  defp snapshot(r, before, c, hidden) do
    allowed = Spark.Dsl.Extension.get_opt(r, [:mongodb], :previous_values)

    if allowed != [] do
      attrs =
        for a <- Info.attributes(r), into: %{} do
          value =
            cond do
              Map.has_key?(hidden, a.name) ->
                Map.fetch!(hidden, a.name)

              is_list(allowed) and a.name not in allowed and !a.primary_key? ->
                %Ash.NotLoaded{field: a.name, type: :attribute, resource: r}

              true ->
                Document.cast(a, before[Document.field(r, a)])
            end

          {a.name, value}
        end

      previous = struct(r, attrs) |> AshMongoDB.Collection.tag(c)

      previous =
        if c.to_tenant,
          do: Ash.Resource.put_metadata(previous, :tenant, c.to_tenant),
          else: previous

      %{previous | __meta__: %{previous.__meta__ | state: :loaded, context: nil}}
    end
  end

  # Respect any further restrictions Ash applied after the callback. In
  # particular never copy a ForbiddenField.original_value into the snapshot.
  defp restrict(nil, _), do: nil

  defp restrict(previous, %r{} = record) do
    Enum.reduce(Info.attributes(r), previous, fn %{name: field}, acc ->
      case Map.fetch!(record, field) do
        %Ash.ForbiddenField{} ->
          Map.put(acc, field, %Ash.ForbiddenField{field: field, type: :attribute})

        %Ash.NotLoaded{} = marker ->
          Map.put(acc, field, marker)

        _ ->
          acc
      end
    end)
  end

  defp values(nil, _), do: nil

  defp values(%r{} = previous, fields) do
    allowed = Spark.Dsl.Extension.get_opt(r, [:mongodb], :previous_values)

    for field <- fields,
        Ash.Resource.selected?(previous, field),
        is_nil(allowed) or field in allowed,
        into: %{},
        do: {field, Map.fetch!(previous, field)}
  end

  defp inserted_id(r, record, names) do
    keys = Info.primary_key(r)

    if keys -- names == [] do
      case keys do
        [key] -> Map.fetch!(record, key)
        _ -> Map.take(record, keys)
      end
    end
  end

  @doc false
  def after_load(query, run) do
    case run.(query) do
      {:ok, rows} when is_list(rows) -> {:ok, Enum.map(rows, &scrub/1)}
      {:ok, rows, other} when is_list(rows) -> {:ok, Enum.map(rows, &scrub/1), other}
      result -> result
    end
  end

  defp scrub(%{__meta__: %{context: %{ash_mongodb: %__MODULE__{}} = context} = meta} = row) do
    result = get(row)

    context =
      if result do
        %{context | ash_mongodb: %{result | previous_values: nil}}
      else
        Map.delete(context, :ash_mongodb)
      end

    %{row | __meta__: %{meta | context: context}}
  end

  defp scrub(row), do: row

  @doc false
  def get(record) do
    metadata = record.__metadata__ || %{}

    result =
      case {record.__meta__.state, record.__meta__.context} do
        {:deleted, %{ash_mongodb: %__MODULE__{outcome: :deleted} = deleted}} ->
          deleted

        {:deleted, _} ->
          # Ash's non-query destroy callback returns :ok and Ash reuses its input.
          if Info.data_layer(record.__struct__) == AshMongoDB.DataLayer do
            %__MODULE__{
              operation: :destroy,
              outcome: :deleted,
              changed?: true,
              deleted_count: 1,
              matched_count: 1,
              modified_count: 0,
              acknowledged?: true
            }
          end

        {_, %{ash_mongodb: %__MODULE__{} = result}} ->
          result

        _ ->
          nil
      end

    if result do
      index =
        case result.operation do
          :update -> metadata[:bulk_update_index]
          :destroy -> metadata[:bulk_destroy_index]
          _ -> metadata[:bulk_create_index]
        end

      fields =
        result.changed_fields &&
          Enum.filter(result.changed_fields, &Ash.Resource.selected?(record, &1))

      previous = restrict(result.previous_record, record)

      %{
        result
        | input_index: index,
          changed_fields: fields,
          previous_record: previous,
          previous_values: values(previous, fields)
      }
    end
  end

  @doc false
  def summary(%Ash.BulkResult{records: rows, error_count: errors}) do
    if is_list(rows) and Enum.all?(rows, &get/1) do
      counts = Enum.frequencies_by(rows, &get(&1).outcome)
      Map.merge(Map.new(@outcomes, &{&1, 0}), counts)
    else
      Map.new(@outcomes, &{&1, nil})
    end
    |> Map.put(:failed, errors)
  end
end
