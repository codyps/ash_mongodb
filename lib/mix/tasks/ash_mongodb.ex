defmodule AshMongoDB.MigrationTask do
  @moduledoc false
  alias AshMongoDB.{Migrations, DataLayer}

  def run(action, args) do
    Mix.Task.run(if(action == :generate, do: "app.config", else: "app.start"))

    args = if List.ends_with?(args, ["--name", nil]), do: Enum.drop(args, -2), else: args

    {opts, positional} =
      OptionParser.parse!(Enum.reject(args, &is_nil/1),
        strict: [
          output: :string,
          domains: :string,
          resource: :string,
          path: :string,
          tenant: :string,
          name: :string,
          allow_drop: :boolean,
          dry_run: :boolean,
          check: :boolean
        ]
      )

    opts = Keyword.put_new(opts, :name, List.first(positional))

    resources =
      if opts[:resource] do
        [Module.concat([opts[:resource]])]
      else
        argv = if opts[:domains], do: ["--domains", opts[:domains]], else: []

        argv
        |> Ash.Mix.Tasks.Helpers.domains!()
        |> Enum.flat_map(&Ash.Domain.Info.resources/1)
        |> Enum.uniq()
      end

    if action != :generate && (opts[:check] || opts[:dry_run]),
      do: Mix.raise("Use ash_mongodb.status to preview pending migrations")

    if action == :down && !opts[:resource], do: Mix.raise("Specify --resource for rollback")
    selected = Enum.filter(resources, &(Ash.Resource.Info.data_layer(&1) == DataLayer))
    if selected == [], do: Mix.raise("No MongoDB resources found")

    targets =
      Enum.filter(selected, fn resource ->
        context? = Ash.Resource.Info.multitenancy_strategy(resource) == :context
        action in [:generate, :squash] or context? == !!opts[:tenant]
      end)

    if targets == [],
      do:
        Mix.raise(
          "Use --tenant only for context resources and supply a tenant for those resources"
        )

    for r <- targets do
      result =
        case action do
          :generate -> Migrations.generate(r, opts)
          :squash -> Migrations.squash(r, opts)
          _ -> Migrations.run(r, action, opts)
        end

      case result do
        {:preview, source} -> Mix.shell().info(source)
        {:pending, path} -> Mix.raise("Missing migration #{path}")
        other -> Mix.shell().info("#{inspect(r)} #{inspect(other)}")
      end
    end
  end
end

defmodule Mix.Tasks.AshMongodb.GenerateMigrations do
  use Mix.Task
  @shortdoc "Generate versioned MongoDB index snapshots"
  def run(args), do: AshMongoDB.MigrationTask.run(:generate, args)
end

defmodule Mix.Tasks.AshMongodb.Migrate do
  use Mix.Task
  @shortdoc "Apply pending MongoDB index migrations"
  def run(args), do: AshMongoDB.MigrationTask.run(:up, args)
end

defmodule Mix.Tasks.AshMongodb.Status do
  use Mix.Task
  @shortdoc "List applied and pending MongoDB index migrations"
  def run(args), do: AshMongoDB.MigrationTask.run(:status, args)
end

defmodule Mix.Tasks.AshMongodb.Rollback do
  use Mix.Task
  @shortdoc "Roll back the latest MongoDB index migration for --resource"
  def run(args), do: AshMongoDB.MigrationTask.run(:down, args)
end

defmodule Mix.Tasks.AshMongodb.Squash do
  use Mix.Task
  @shortdoc "Export latest snapshots to a fresh baseline under --output"
  def run(args), do: AshMongoDB.MigrationTask.run(:squash, args)
end
