defmodule Mix.Tasks.AshMongodb.Rebuild do
  @moduledoc """
  Rebuild read models in dependency order. Pause followers first.

      mix ash_mongodb.rebuild MyApp.AuthorSummary
  """
  use Mix.Task
  @shortdoc "Rebuild declared MongoDB read models and dependencies"
  def run(args) do
    Mix.Task.run("app.start")
    {opts, names} = OptionParser.parse!(args, strict: [tenant: :string])
    if names == [], do: Mix.raise("provide read model module names")

    AshMongoDB.ReadModel.rebuild!(Enum.map(names, &Module.concat([&1])), opts)
    |> Enum.each(&Mix.shell().info("rebuilt #{inspect(&1)}"))
  end
end
