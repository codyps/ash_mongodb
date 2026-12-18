defmodule AshMongoDB.WriteVisibility do
  @moduledoc false
  alias Ash.Resource.Info

  # Ash restricts the returned attributes after the data layer has finished.
  # Metadata does not go through that pass. Reuse the action's own visibility
  # calculations on the post-image before retaining any previous field.
  def mask(%r{} = record, c) do
    decisions =
      Enum.reduce(c.load || [], %{}, fn
        %Ash.Query.Calculation{name: {:__ash_fields_are_visible__, fields}} = calc, acc ->
          visible? = visible?(calc, record)

          Enum.reduce(fields, acc, fn field, m ->
            Map.update(m, field, visible?, &(&1 and visible?))
          end)

        _, acc ->
          acc
      end)

    protected =
      if get_in(c.context, [:private, :authorize?]) == false,
        do: [],
        else: Info.protected_fields(r)

    for a <- Info.attributes(r), reduce: %{} do
      mask ->
        cond do
          a.primary_key? ->
            mask

          not selected?(a, c.select) ->
            Map.put(mask, a.name, %Ash.NotLoaded{field: a.name, resource: r, type: :attribute})

          Map.get(decisions, a.name, a.name not in protected) ->
            mask

          true ->
            Map.put(mask, a.name, %Ash.ForbiddenField{field: a.name, type: :attribute})
        end
    end
  end

  defp selected?(a, nil), do: a.always_select? || a.select_by_default?
  defp selected?(a, selection), do: a.always_select? || a.name in selection

  defp visible?(%{module: Ash.Resource.Calculation.Expression, opts: opts}, %r{} = record) do
    case opts[:expr] do
      true ->
        true

      false ->
        false

      expr ->
        Ash.Expr.eval(expr, resource: r, record: record, unknown_on_unknown_refs?: true) ==
          {:ok, true}
    end
  rescue
    _ -> false
  end

  defp visible?(_, _), do: false
end
