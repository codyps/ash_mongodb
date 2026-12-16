defmodule AshMongoDB.Operation do
  @moduledoc false
  alias Ash.Resource.Info
  alias Ash.Error.Changes.{InvalidAttribute, InvalidChanges}

  def run(r, op, fun) do
    metadata = %{resource: r, operation: op}

    :telemetry.span([:ash_mongodb, :operation], metadata, fn ->
      result = translate(fun.(), r)
      status = if match?({:error, _}, result), do: :error, else: :ok
      {result, Map.put(metadata, :status, status)}
    end)
  end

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

    case fields do
      [field] -> {:error, InvalidAttribute.exception(field: field, message: message)}
      _ -> {:error, InvalidChanges.exception(fields: fields, message: message)}
    end
  end
end
