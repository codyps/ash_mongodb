defmodule AshMongoDB.Operation do
  @moduledoc false
  alias Ash.Resource.Info
  alias Ash.Error.Changes.{InvalidAttribute, InvalidChanges}

  def counts(r, :destroy, %Mongo.DeleteResult{deleted_count: n}),
    do: counts(r, :destroy, %{deleted: n})

  def counts(r, :update, %Mongo.UpdateResult{matched_count: m, modified_count: n}),
    do: counts(r, :update, %{updated: n, unchanged: m - n})

  def counts(r, op, measurements),
    do:
      :telemetry.execute([:ash_mongodb, :write, :counts], measurements, %{
        resource: r,
        operation: op
      })

  def run(r, op, fun) do
    metadata = %{resource: r, operation: op}

    if Application.get_env(:ash_mongodb, :opentelemetry, false) do
      traced(metadata, fun)
    else
      execute(metadata, fun)
    end
  end

  if Code.ensure_loaded?(OpenTelemetry.Tracer) do
    defp traced(metadata, fun) do
      :otel_tracer.with_span(
        :opentelemetry.get_application_tracer(__MODULE__),
        "ash_mongodb.#{metadata.operation}",
        %{
          kind: :client,
          attributes: %{
            "db.system.name" => "mongodb",
            "db.collection.name" => AshMongoDB.DataLayer.source(metadata.resource)
          }
        },
        fn _ ->
          result = execute(metadata, fun)

          if match?({:error, _}, result),
            do: OpenTelemetry.Tracer.set_status(:error, "MongoDB operation failed")

          result
        end
      )
    end
  else
    defp traced(_, _), do: raise(ArgumentError, "install opentelemetry_api to enable tracing")
  end

  defp execute(%{resource: r, operation: op} = metadata, fun) do
    :telemetry.span([:ash_mongodb, :operation], metadata, fn ->
      started = System.monotonic_time()
      raw = fun.()

      metadata =
        case raw do
          {:error, reason} -> Map.put(metadata, :hint, hint(reason))
          _ -> metadata
        end

      result = translate(raw, r)
      duration = System.monotonic_time() - started
      threshold = Application.get_env(:ash_mongodb, :slow_query_ms)

      if is_integer(threshold) and threshold >= 0 and
           duration >= System.convert_time_unit(threshold, :millisecond, :native) do
        :telemetry.execute([:ash_mongodb, :operation, :slow], %{duration: duration}, metadata)
      end

      status = if match?({:error, _}, result), do: :error, else: :ok
      measures = measurements(op, result)
      {result, measures, Map.put(metadata, :status, status)}
    end)
  end

  defp measurements(_, {:error, %Mongo.Error{code: 112}}), do: %{write_conflicts: 1}

  defp measurements(_, {:error, %Mongo.WriteError{write_errors: errors}}),
    do: %{write_conflicts: Enum.count(errors, &match?(%{"code" => 112}, &1))}

  defp measurements(:destroy, :ok), do: %{deleted: 1}

  defp measurements(op, {:ok, rows})
       when op in [:bulk_create, :update_many, :update_query, :destroy_query] and is_list(rows) do
    Enum.frequencies_by(rows, &AshMongoDB.outcome/1) |> Map.delete(nil)
  end

  defp measurements(op, {:ok, row}) when op in [:create, :update, :upsert] and is_struct(row) do
    if outcome = AshMongoDB.outcome(row), do: %{outcome => 1}, else: %{}
  end

  defp measurements(_, _), do: %{}

  # Mongo may invoke this callback again on a transient error. Only emit
  # a retry if another attempt actually starts.
  def transaction_callback(r, fun) do
    counter = :atomics.new(2, [])

    fn ->
      attempt = :atomics.add_get(counter, 1, 1)
      if attempt > 1, do: retry(r, :transaction, attempt, :atomics.get(counter, 2))
      result = fun.()
      :atomics.put(counter, 2, Map.get(measurements(:transaction, result), :write_conflicts, 0))
      result
    end
  end

  def retry(r, kind, attempt, conflicts) do
    :telemetry.execute(
      [:ash_mongodb, :write, :retry],
      %{attempt: attempt, write_conflicts: conflicts},
      %{resource: r, kind: kind}
    )
  end

  def hint(%Mongo.Error{error_labels: labels, code: code}) do
    cond do
      "UnknownTransactionCommitResult" in (labels || []) ->
        "Commit outcome unknown. Confirm the outcome before replaying any writes."

      "TransientTransactionError" in (labels || []) ->
        "Transient transaction error. Retry the entire transaction only if safe to replay."

      true ->
        code_hint(code)
    end
  end

  def hint(%Mongo.WriteError{write_errors: errors}) when is_list(errors),
    do: Enum.find_value(errors, &code_hint(&1["code"]))

  def hint({:error, reason}), do: hint(reason)
  def hint(%{errors: errors}) when is_list(errors), do: Enum.find_value(errors, &hint/1)
  def hint(_), do: nil

  defp code_hint(112),
    do:
      "Write conflict. Shorten competing transactions and retry the entire transaction only if safe to replay."

  defp code_hint(251),
    do: "Transaction no longer active. Check session lifetime and transaction timeouts."

  defp code_hint(121),
    do:
      "MongoDB document validation failed. Compare stored field names and BSON types with the collection validator."

  defp code_hint(_), do: nil

  defp validation(r, info) do
    clauses = get_in(info, ["details", "clausesNotSatisfied"]) || []
    checks = AshMongoDB.Validator.checks(r)

    failed =
      Enum.find_value(clauses, fn
        %{"index" => i} when i > 0 -> Enum.at(checks, i - 1)
        _ -> nil
      end)

    details =
      Enum.find_value(clauses, info && info["details"], fn
        %{"index" => 0, "details" => details} -> details
        _ -> nil
      end)

    rules = (details && details["schemaRulesNotSatisfied"]) || []

    names =
      for rule <- rules, prop <- rule["propertiesNotSatisfied"] || [], do: prop["propertyName"]

    fields =
      for a <- Info.attributes(r),
          a.public?,
          !a.sensitive?,
          a.name not in Info.protected_fields(r),
          AshMongoDB.Document.field(r, a) in names,
          do: a.name

    case failed do
      {name, opts} -> invalid(opts[:fields] || [], opts[:message] || "violates check #{name}")
      nil -> invalid(fields, code_hint(121))
    end
  end

  defp translate({:error, %Mongo.Error{code: 121, error_info: info}}, r), do: validation(r, info)

  defp translate({:error, %Mongo.WriteError{write_errors: [%{"code" => 121} = first | _]}}, r),
    do: validation(r, first["errInfo"])

  defp translate(
         {:error, %Mongo.WriteError{write_errors: [%{"code" => 11000, "errmsg" => msg} | _]}},
         r
       ),
       do: duplicate(r, msg)

  defp translate({:error, %Mongo.Error{code: 11000, message: msg}}, r), do: duplicate(r, msg)
  defp translate(result, _), do: result

  # The driver exposes the index name inside errmsg for both command shapes.
  # Never include the conflicting document value in the returned Ash error.
  defp duplicate(r, msg) do
    name =
      case Regex.run(~r/ index: (.+?) dup key:/, msg || "") do
        [_, index] -> index
        _ -> nil
      end

    identity = Enum.find(Info.identities(r), &(to_string(&1.name) == name))

    fields =
      cond do
        name == "_id_" -> Info.primary_key(r)
        identity -> identity.field_names || identity.keys
        true -> []
      end

    message = (identity && identity.message) || "has already been taken"

    invalid(fields, message)
  end

  defp invalid(fields, message) do
    case fields do
      [field] -> {:error, InvalidAttribute.exception(field: field, message: message)}
      _ -> {:error, InvalidChanges.exception(fields: fields, message: message)}
    end
  end
end
