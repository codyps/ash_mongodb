defmodule AshMongoDB.Analytics do
  @moduledoc """
  MongoDB reports over authorized Ash queries.

  `run_trusted!/1`
  aggregates directly on a collection and bypasses action processing.

  See [reports](reports.html) for examples with multiple measures.

  See [MongoDB aggregation](https://www.mongodb.com/docs/manual/aggregation/).
  """

  @typedoc "A composable report. Build it with new/1 or a grouping or measure function."
  @type t :: %__MODULE__{
          query: Ash.Query.t(),
          groups: [atom()],
          measures: [{atom(), kind(), atom() | nil, keyword()}],
          time: map() | nil,
          histogram: {atom(), pos_integer() | [number()]} | nil
        }
  @typedoc "A query, a resource module or an existing report."
  @type source :: AshMongoDB.queryable() | t()
  @typedoc "Supported measure names. See `measure/5` for arguments."
  @type kind ::
          :count | :min | :max | :avg | :sum | :stddev | :top | :bottom | :median | :percentile
  @typedoc "Execution strategy and read options for the authorized Ash query."
  @type options :: [
          execution: :auto | :server | :projected,
          actor: term(),
          domain: module(),
          tenant: term(),
          context: map(),
          timeout: timeout()
        ]
  @typedoc "One map per group with keys for grouping fields, named measures and any bucket."
  @type row :: %{optional(atom()) => term()}

  alias AshMongoDB.{Connection, DataLayer, Document, Pipeline}
  alias Ash.Resource.Info
  defstruct [:query, :time, :histogram, groups: [], measures: []]

  @doc """
  Wrap a resource or filtered query. Passing a report preserves its settings.

      AshMongoDB.Analytics.new(Order)
  """
  @spec new(source()) :: t()
  def new(%__MODULE__{} = report), do: report
  def new(source), do: %__MODULE__{query: Ash.Query.new(source)}

  @doc """
  Replace grouping fields. Each distinct combination produces one row.

      AshMongoDB.Analytics.group_by(Order, [:region, :product])
  """
  @spec group_by(source(), atom() | [atom()]) :: t()
  def group_by(source, fields) do
    report = new(source)
    %{report | groups: Enum.uniq(List.wrap(fields))}
  end

  @doc """
  Add a named result. Omit the field for `:count`. Supply a positive `:n` for `:top` or `:bottom` and a fraction from 0 to 1 for `:percentile`. Median and percentile are approximate and require MongoDB 7 or later.

      Order |> AshMongoDB.Analytics.measure(:p95, :percentile, :amount, p: 0.95)
  """
  @spec measure(source(), atom(), kind(), atom() | nil, n: pos_integer(), p: number()) :: t()
  def measure(source, name, kind, field \\ nil, opts \\ []) when is_atom(name) do
    report = new(source)
    opts = Keyword.validate!(opts, [:n, :p])
    %{report | measures: report.measures ++ [{name, kind, field, opts}]}
  end

  @doc """
  Group by numeric boundaries or an automatic bucket count. Explicit bins include the lower bound and exclude the upper. Outliers go into the other group.

      AshMongoDB.Analytics.histogram(Order, :amount, [0, 25, 100])
  """
  @spec histogram(source(), atom(), pos_integer() | [number()]) :: t()
  def histogram(source, field, bins) do
    report = new(source)

    unless (is_integer(bins) and bins > 0) or
             (is_list(bins) and length(bins) > 1 and Enum.all?(bins, &is_number/1) and
                Enum.chunk_every(bins, 2, 1, :discard) |> Enum.all?(fn [a, b] -> a < b end)),
           do: raise(ArgumentError, "expected a bucket count or increasing numeric boundaries")

    %{report | histogram: {field, bins}}
  end

  @doc """
  Pivot one grouped measure into nested maps keyed by row and column values. Group by exactly two attributes first. Missing combinations have no entry.

      Order |> AshMongoDB.Analytics.group_by([:region, :product])
      |> AshMongoDB.Analytics.measure(:sales, :sum, :amount)
      |> AshMongoDB.Analytics.pivot!(:sales, actor: actor)
  """
  @spec pivot!(t(), atom(), options()) :: map()
  def pivot!(
        %__MODULE__{groups: [row, column], time: nil, histogram: nil} = report,
        measure,
        opts \\ []
      ) do
    report
    |> run!(opts)
    |> Enum.reduce(%{}, fn result, acc ->
      cells = Map.get(acc, result[row], %{})
      Map.put(acc, result[row], Map.put(cells, result[column], Map.fetch!(result, measure)))
    end)
  end

  @doc """
  Run an authorized report, returning maps. Eligible queries run as Ash aggregates.
  Reads requiring record-level processing use an authorized projection limited to
  10,000 rows and a 12 MiB encoded pipeline. Use `execution: :projected` to
  force that path, or `execution: :server` to require server-side grouping.

      AshMongoDB.Analytics.run!(report, actor: actor)
  """
  @spec run!(source(), options()) :: [row()]
  def run!(source, opts \\ []) do
    report = new(source)
    {stages, fields, decode} = compile(report)
    authorized(report.query, fields, stages, opts) |> Enum.map(decode)
  end

  @doc """
  Compute independent named reports on the same authorized query in one facet stage. Use distinct names. See [MongoDB $facet](https://www.mongodb.com/docs/manual/reference/operator/aggregation/facet/).

      AshMongoDB.Analytics.facets!([regions: by_region, amounts: histogram], actor: actor)
  """
  @spec facets!(nonempty_list({atom(), t()}), options()) :: %{atom() => [row()]}
  def facets!(reports, opts \\ []) when is_list(reports) and reports != [] do
    entries =
      Enum.with_index(reports, fn {name, report}, i ->
        {stages, fields, decode} = compile(report)
        {name, report.query, "f#{i}", stages, fields, decode}
      end)

    queries = Enum.uniq(Enum.map(entries, &elem(&1, 1)))

    unless length(queries) == 1 and
             length(Keyword.keys(reports) |> Enum.uniq()) == length(reports),
           do: raise(ArgumentError, "expected unique facets on the same query")

    fields = Enum.flat_map(entries, &elem(&1, 4)) |> Enum.uniq()
    facets = Map.new(entries, &{elem(&1, 2), elem(&1, 3)})
    [result] = authorized(hd(queries), fields, [%{"$facet" => facets}], opts)
    Map.new(entries, fn {name, _, key, _, _, decode} -> {name, Enum.map(result[key], decode)} end)
  end

  @doc """
  Trusted batch jobs only. Executes on the collection without Ash read actions. Rejects resources with authorizers or attribute tenancy and queries with locks.

      AshMongoDB.Analytics.run_trusted!(report)
  """
  @spec run_trusted!(source()) :: [row()]
  def run_trusted!(source) do
    report = new(source)
    q = report.query
    r = q.resource

    if Info.authorizers(r) != [] or Info.multitenancy_strategy(r) == :attribute or !is_nil(q.lock) or
         !q.valid?,
       do:
         raise(
           ArgumentError,
           "direct reports require an unlocked valid query without authorizers or attribute tenancy"
         )

    {stages, _, decode} = compile(report)
    {:ok, compiled} = Ash.Query.data_layer_query(q)
    {pipeline, _} = Pipeline.build(compiled)

    case DataLayer.fetch(r, pipeline ++ stages, compiled) do
      {:ok, rows} -> Enum.map(rows, decode)
      {:error, e} -> raise e
    end
  end

  defp authorized(q, fields, stages, opts) do
    r = q.resource
    {mode, opts} = Keyword.pop(opts, :execution, :auto)
    opts = Keyword.validate!(opts, [:actor, :tenant, :domain, :timeout, :context])

    unless mode in [:auto, :server, :projected],
      do: raise(ArgumentError, "invalid report execution mode")

    cond do
      mode != :projected and server_safe?(q, fields, opts) ->
        # Route the original query through Ash's standalone aggregate authorization.
        # Only the result stages are supplied here. Ash owns the input query.
        # Projected reads turn absent fields into nil. Keep one null group
        # when legacy documents mix missing keys and explicit BSON null.
        projection =
          Map.new(fields, fn field ->
            key = Document.field(r, field)
            {key, %{"$ifNull" => ["$" <> key, nil]}}
          end)

        project = if fields == [], do: [], else: [%{"$project" => projection}]

        run = fn compiled, input ->
          DataLayer.fetch(r, input ++ project ++ stages, compiled)
        end

        aggregate = {:report, :custom, type: :map, implementation: {__MODULE__, run}}
        Ash.aggregate!(q, aggregate, [authorize?: true] ++ opts).report

      mode == :server ->
        raise ArgumentError, "this report requires an authorized record projection"

      true ->
        projected(q, fields, stages, opts)
    end
  end

  # Standalone aggregates do not run read callbacks or redact returned fields.
  # Fall back before dispatch, never retry a failed authorization as another read.
  defp server_safe?(q, fields, opts) do
    r = q.resource
    action = q.action || Info.primary_action!(r, :read)
    domain = opts[:domain] || q.domain || Info.domain(r)

    Info.data_layer(r) == DataLayer and q.valid? and is_nil(q.lock) and is_nil(q.page) and
      is_nil(q.timeout) and
      is_nil(opts[:timeout]) and is_nil(opts[:context]) and
      q.load == [] and q.combination_of == [] and q.calculations == %{} and q.aggregates == %{} and
      q.before_action == [] and q.after_action == [] and q.authorize_results == [] and
      q.before_transaction == [] and q.after_transaction == [] and
      q.around_transaction in [[], [&AshMongoDB.WriteResult.after_load/2]] and
      is_nil(action.manual) and is_nil(action.modify_query) and !action.transaction? and
      !action.get? and action.preparations == [] and
      not match?(%{required?: true}, action.pagination) and
      Enum.all?(
        Info.preparations(r),
        &match?(%{preparation: {AshMongoDB.PrepareAggregate, _}}, &1)
      ) and
      safe_policies?(r, domain) and
      Enum.all?(fields, fn field ->
        attr = Info.attribute(r, field)

        attr.type in [
          Ash.Type.Integer,
          Ash.Type.Float,
          Ash.Type.String,
          Ash.Type.Boolean,
          Ash.Type.UUID,
          Ash.Type.UUIDv7,
          Ash.Type.Decimal,
          Ash.Type.UtcDatetimeUsec,
          Ash.Type.UtcDatetime,
          Ash.Type.Date,
          Ash.Type.NaiveDatetime,
          AshMongoDB.ObjectId
        ]
      end)
  end

  defp safe_policies?(r, domain) do
    case Info.authorizers(r) do
      [] ->
        true

      [Ash.Policy.Authorizer] ->
        Ash.Policy.Info.field_policies(r) == [] and
          Enum.all?(Ash.Policy.Info.policies(domain, r), &(&1.access_type in [:strict, :filter]))

      _ ->
        false
    end
  end

  defp projected(q, fields, stages, opts) do
    r = q.resource
    q = if opts[:tenant], do: Ash.Query.set_tenant(q, opts[:tenant]), else: q

    rows =
      q
      |> Ash.Query.select(fields, replace?: true)
      |> Ash.Query.limit(min(q.limit || 10001, 10001))
      |> Ash.read!([authorize?: true, page: false] ++ opts)

    if length(rows) > 10000, do: raise(ArgumentError, "report exceeds 10,000 authorized rows")

    docs =
      Enum.map(rows, fn row ->
        for field <- fields do
          unless Ash.Resource.selected?(row, field) and
                   not is_struct(Map.get(row, field), Ash.ForbiddenField),
                 do: raise(ArgumentError, "report field unavailable")
        end

        Document.dump(r, Map.take(row, fields))
      end)

    pipeline = [%{"$documents" => %{"$literal" => docs}} | stages]

    if IO.iodata_length(BSON.encode(%{"pipeline" => pipeline})) > 12 * 1024 * 1024,
      do: raise(ArgumentError, "report exceeds 12 MiB")

    case Mongo.aggregate(Connection.repo(r), 1, pipeline, Connection.options(r, q)) do
      {:error, e} -> raise e
      stream -> Enum.to_list(stream)
    end
  end

  defp compile(%{measures: []} = report), do: compile(measure(report, :count, :count))

  defp compile(report) do
    r = report.query.resource

    if report.time && report.time.weighted? && length(report.measures) != 1,
      do: raise(ArgumentError, "time weighting requires only an average")

    if report.time && report.time.fill &&
         Enum.any?(report.measures, fn {_, k, _, _} ->
           k not in [:avg, :sum, :count, :stddev, :median]
         end),
       do: raise(ArgumentError, "gap filling requires scalar numeric measures")

    names =
      report.groups ++
        Enum.map(report.measures, &elem(&1, 0)) ++
        if(report.time || report.histogram, do: [:bucket], else: [])

    if Enum.uniq(names) != names, do: raise(ArgumentError, "duplicate report key")

    dims =
      Enum.with_index(report.groups, fn field, i -> {field, "g#{i}", attribute!(r, field)} end)

    keys = Map.new(dims, fn {field, key, _} -> {key, ref(r, field)} end)

    metrics =
      Enum.with_index(report.measures, fn {name, kind, field, opts}, i ->
        {acc, cast} = accumulator(r, kind, field, opts)
        {name, "m#{i}", acc, cast}
      end)

    output = Map.new(metrics, fn {_, key, acc, _} -> {key, acc} end)
    {stages, extra} = grouping(report, keys, output)

    fields =
      Enum.uniq(
        report.groups ++
          extra ++ Enum.flat_map(report.measures, fn {_, _, field, _} -> List.wrap(field) end)
      )

    decode = fn doc ->
      grouped =
        Map.new(dims, fn {field, key, a} -> {field, Document.cast(a, doc["partition"][key])} end)

      values = Map.new(metrics, fn {name, key, _, cast} -> {name, cast.(doc[key])} end)
      result = Map.merge(grouped, values)
      if Map.has_key?(doc, "bucket"), do: Map.put(result, :bucket, doc["bucket"]), else: result
    end

    {stages, fields, decode}
  end

  defp grouping(%{histogram: {field, bins}, groups: [], time: nil, query: q}, _, output) do
    numeric!(q.resource, field)
    input = ref(q.resource, field)

    stage =
      if is_integer(bins),
        do: %{"$bucketAuto" => %{"groupBy" => input, "buckets" => bins, "output" => output}},
        else: %{
          "$bucket" => %{
            "groupBy" => input,
            "boundaries" => bins,
            "default" => "other",
            "output" => output
          }
        }

    {[stage, %{"$set" => %{"bucket" => "$_id"}}], [field]}
  end

  defp grouping(%{histogram: h}, _, _) when not is_nil(h),
    do: raise(ArgumentError, "histograms require a separate facet")

  defp grouping(%{time: nil}, keys, output) do
    {[%{"$group" => Map.put(output, "_id", keys)}, %{"$set" => %{"partition" => "$_id"}}], []}
  end

  defp grouping(%{time: time, query: q}, keys, output) do
    a = attribute!(q.resource, time.field)

    unless a.type in [
             Ash.Type.UtcDatetime,
             Ash.Type.UtcDatetimeUsec,
             Ash.Type.NaiveDatetime,
             Ash.Type.Date
           ],
           do: raise(ArgumentError, "expected date field")

    {AshMongoDB.TimeSeries.stages(time, ref(q.resource, time.field), keys, output), [time.field]}
  end

  defp attribute!(r, f) do
    a = Info.attribute(r, f)

    unless a && a.public? && !a.sensitive?,
      do: raise(ArgumentError, "expected public non-sensitive attribute")

    a
  end

  defp numeric!(r, f) do
    a = attribute!(r, f)

    unless a.type in [Ash.Type.Integer, Ash.Type.Float, Ash.Type.Decimal],
      do: raise(ArgumentError, "expected numeric attribute")

    a
  end

  defp ref(r, field), do: "$" <> Document.field(r, field)
  defp accumulator(_, :count, nil, []), do: {%{"$sum" => 1}, &Function.identity/1}

  defp accumulator(r, k, f, []) when k in [:min, :max, :sum, :avg, :stddev] do
    a = if k in [:min, :max], do: attribute!(r, f), else: numeric!(r, f)
    op = if k == :stddev, do: "$stdDevPop", else: "$" <> to_string(k)
    cast = if k in [:min, :max], do: &Document.cast(a, &1), else: &Function.identity/1
    {%{op => ref(r, f)}, cast}
  end

  defp accumulator(r, k, f, opts) when k in [:top, :bottom] do
    a = attribute!(r, f)
    n = Keyword.fetch!(opts, :n)
    unless is_integer(n) and n > 0, do: raise(ArgumentError, "expected positive n")
    op = if k == :top, do: "$maxN", else: "$minN"
    {%{op => %{"input" => ref(r, f), "n" => n}}, fn xs -> Enum.map(xs, &Document.cast(a, &1)) end}
  end

  defp accumulator(r, k, f, opts) when k in [:median, :percentile] do
    numeric!(r, f)
    spec = %{"input" => ref(r, f), "method" => "approximate"}

    if k == :median do
      {%{"$median" => spec}, &Function.identity/1}
    else
      p = Keyword.fetch!(opts, :p)

      unless is_number(p) and p >= 0 and p <= 1,
        do: raise(ArgumentError, "expected p between zero and one")

      {%{"$percentile" => Map.put(spec, "p", [p])}, &List.first/1}
    end
  end
end
