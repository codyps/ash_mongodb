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
        else: protected_fields(r)

    missing = protected -- Map.keys(decisions)
    fallback = resolve_missing(record, c, missing)
    decisions = Map.merge(decisions, fallback)

    mask =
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

    {mask, Map.take(mask, missing)}
  end

  # protected_fields/1 only lists fields named in policies. Ash can also
  # restrict private attributes through the resource-wide private_fields option.
  defp protected_fields(r) do
    fields = Info.protected_fields(r)

    if Ash.Policy.Authorizer in Info.authorizers(r) and
         Ash.Policy.Info.private_fields_policy(r) != :show and
         Ash.Policy.Info.field_policies(r) != [] do
      private = for a <- Info.attributes(r), not a.public? and not a.primary_key?, do: a.name
      Enum.uniq(fields ++ private)
    else
      fields
    end
  end

  # Ash 3.42's heterogeneous update_many path does not attach field
  # calculations. Ask the authorizer using the actual action and actor.
  # Only a positive decision may restore a protected field.
  defp resolve_missing(_, _, []), do: %{}

  defp resolve_missing(%r{} = record, c, fields) do
    actor = get_in(c.context, [:private, :actor])

    with true <- get_in(c.context, [:private, :authorize?]),
         true <-
           Enum.all?(Info.authorizers(r), &function_exported?(&1, :evaluate_field_policies, 3)),
         {:ok, decisions} <-
           Ash.Authorizer.evaluate_field_policies(c, fields,
             actor: actor,
             tenant: c.tenant,
             domain: c.domain
           ) do
      Map.new(decisions, fn
        {field, {:filter, expr}} ->
          {field, evaluate(Ash.Expr.fill_template(expr, actor: actor, tenant: c.tenant), record)}

        {field, value} ->
          {field, value == true}
      end)
    else
      _ -> %{}
    end
  rescue
    _ -> %{}
  end

  defp selected?(a, nil), do: a.always_select? || a.select_by_default?
  defp selected?(a, selection), do: a.always_select? || a.name in selection

  defp visible?(%{module: Ash.Resource.Calculation.Expression, opts: opts}, record),
    do: evaluate(opts[:expr], record)

  defp visible?(_, _), do: false

  defp evaluate(value, _) when is_boolean(value), do: value

  defp evaluate(expr, %r{} = record) do
    Ash.Expr.eval(expr, resource: r, record: record, unknown_on_unknown_refs?: true) ==
      {:ok, true}
  rescue
    _ -> false
  end
end
