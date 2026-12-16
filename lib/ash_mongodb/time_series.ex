defmodule AshMongoDB.TimeSeries do
  @moduledoc "Group by UTC time buckets and optionally densify and fill each group."
  alias AshMongoDB.Analytics

  def bucket(source, field, unit, opts \\ [])
      when unit in [:millisecond, :second, :minute, :hour, :day, :week, :month, :quarter, :year] do
    opts = Keyword.validate!(opts, step: 1)

    unless is_integer(opts[:step]) and opts[:step] > 0,
      do: raise(ArgumentError, "expected positive bucket step")

    report = Analytics.new(source)

    %{
      report
      | time: %{
          field: field,
          unit: to_string(unit),
          step: opts[:step],
          weighted?: false,
          fill: nil
        }
    }
  end

  def average(report, field), do: Analytics.measure(report, :average, :avg, field)

  def fill(%Analytics{time: %{} = time} = report, method)
      when method in [:linear, :locf, :zero] do
    %{report | time: %{time | fill: method}}
  end

  @doc "Integrate bucket averages by elapsed time, returning one average per partition."
  def time_weighted(%Analytics{time: %{} = time, measures: [{:average, :avg, _, []}]} = report),
    do: %{report | time: %{time | weighted?: true}}

  defdelegate run!(report), to: Analytics
  defdelegate run!(report, opts), to: Analytics
  defdelegate run_trusted!(report), to: Analytics

  @doc false
  def stages(time, field, keys, output) do
    date = %{"$dateTrunc" => %{"date" => field, "unit" => time.unit, "binSize" => time.step}}
    id = %{"partition" => keys, "bucket" => date}

    base = [
      %{"$match" => %{"$expr" => %{"$eq" => [%{"$type" => field}, "date"]}}},
      %{"$group" => Map.put(output, "_id", id)},
      %{"$set" => %{"bucket" => "$_id.bucket", "partition" => "$_id.partition"}}
    ]

    gaps =
      if time.fill do
        step = %{"unit" => time.unit, "step" => time.step, "bounds" => "partition"}

        rule =
          if time.fill == :zero, do: %{"value" => 0}, else: %{"method" => to_string(time.fill)}

        [
          %{
            "$densify" => %{
              "field" => "bucket",
              "partitionByFields" => ["partition"],
              "range" => step
            }
          },
          %{
            "$fill" => %{
              "sortBy" => %{"bucket" => 1},
              "partitionByFields" => ["partition"],
              "output" => Map.new(output, fn {k, _} -> {k, rule} end)
            }
          }
        ]
      else
        []
      end

    rows = base ++ gaps ++ [%{"$sort" => [{"partition", 1}, {"bucket", 1}]}]
    if time.weighted?, do: rows ++ weighted(), else: rows
  end

  defp weighted do
    integral = %{
      "$integral" => %{"input" => "$m0", "unit" => "millisecond"},
      "window" => %{"documents" => ["unbounded", "current"]}
    }

    [
      %{"$match" => %{"m0" => %{"$type" => "number"}}},
      %{
        "$setWindowFields" => %{
          "partitionBy" => "$partition",
          "sortBy" => %{"bucket" => 1},
          "output" => %{"area" => integral}
        }
      },
      %{"$sort" => [{"partition", 1}, {"bucket", 1}]},
      %{
        "$group" => %{
          "_id" => "$partition",
          "start" => %{"$first" => "$bucket"},
          "stop" => %{"$last" => "$bucket"},
          "area" => %{"$last" => "$area"}
        }
      },
      %{
        "$set" => %{
          "partition" => "$_id",
          "m0" => %{
            "$cond" => [
              %{"$eq" => ["$start", "$stop"]},
              nil,
              %{"$divide" => ["$area", %{"$subtract" => ["$stop", "$start"]}]}
            ]
          }
        }
      }
    ]
  end
end
