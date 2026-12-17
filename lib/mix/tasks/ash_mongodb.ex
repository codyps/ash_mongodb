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
          collection: :string,
          tenant: :string,
          all_tenants: :boolean,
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

    if (action != :generate && opts[:check]) ||
         (action not in [:generate, :up, :down] && opts[:dry_run]),
       do: Mix.raise("Use ash_mongodb.status to preview pending migrations")

    if opts[:collection] && (!opts[:resource] or action in [:generate, :squash]),
      do: Mix.raise("select a resource and use --collection with migrate, status or rollback")

    if opts[:all_tenants] && (opts[:tenant] || action not in [:up, :status]),
      do: Mix.raise("use --all-tenants alone for migrate or status")

    if action == :down && !opts[:resource], do: Mix.raise("Specify --resource for rollback")
    selected = Enum.filter(resources, &(Ash.Resource.Info.data_layer(&1) == DataLayer))
    if selected == [], do: Mix.raise("No MongoDB resources found")

    targets =
      Enum.filter(selected, fn resource ->
        context? = Ash.Resource.Info.multitenancy_strategy(resource) == :context
        action in [:generate, :squash] or context? == !!(opts[:tenant] || opts[:all_tenants])
      end)

    if targets == [],
      do:
        Mix.raise(
          "Use --tenant only for context resources and supply a tenant for those resources"
        )

    for r <- targets,
        tenant <- if(opts[:all_tenants], do: AshMongoDB.Tenants.list(r), else: [opts[:tenant]]) do
      opts = Keyword.put(opts, :tenant, tenant)
      if opts[:all_tenants], do: Mix.shell().info("Tenant #{inspect(tenant)}")

      result =
        case action do
          :generate -> Migrations.generate(r, opts)
          :squash -> Migrations.squash(r, opts)
          _ -> Migrations.run(r, action, opts)
        end

      case result do
        %{steps: _} = plan ->
          Mix.shell().info("#{inspect(r)} #{inspect(plan, pretty: true, limit: :infinity)}")

        {:preview, source} ->
          Mix.shell().info(source)

        {:pending, path} ->
          Mix.raise("Missing migration #{path}")

        other ->
          Mix.shell().info("#{inspect(r)} #{inspect(other)}")
      end
    end
  end
end

defmodule Mix.Tasks.AshMongodb.GenerateMigrations do
  @moduledoc """
  Preview with `--dry-run`, write without it or use `--check` in CI.

      mix ash_mongodb.generate_migrations add_title --resource MyApp.Item --dry-run
  """
  use Mix.Task
  @shortdoc "Generate versioned MongoDB index snapshots"
  def run(args), do: AshMongoDB.MigrationTask.run(:generate, args)
end

defmodule Mix.Tasks.AshMongodb.Migrate do
  @moduledoc """
  Apply pending snapshots. Review index removals before passing `--allow-drop`.

      mix ash_mongodb.migrate --resource MyApp.Item --all-tenants --dry-run
      mix ash_mongodb.migrate --resource MyApp.Item --dry-run
      mix ash_mongodb.migrate --resource MyApp.Item
  """
  use Mix.Task
  @shortdoc "Apply pending MongoDB index migrations"
  def run(args), do: AshMongoDB.MigrationTask.run(:up, args)
end

defmodule Mix.Tasks.AshMongodb.Status do
  @moduledoc """
  Check pending versions and drift before deploying.

      mix ash_mongodb.status --resource MyApp.Item
  """
  use Mix.Task
  @shortdoc "List applied and pending MongoDB index migrations"
  def run(args), do: AshMongoDB.MigrationTask.run(:status, args)
end

defmodule Mix.Tasks.AshMongodb.Rollback do
  @moduledoc """
  Undo the latest applied snapshot for one resource.

      mix ash_mongodb.rollback --resource MyApp.Item --dry-run
      mix ash_mongodb.rollback --resource MyApp.Item
  """
  use Mix.Task
  @shortdoc "Roll back the latest MongoDB index migration for --resource"
  def run(args), do: AshMongoDB.MigrationTask.run(:down, args)
end

defmodule Mix.Tasks.AshMongodb.Squash do
  @moduledoc """
  Export a fresh baseline for a new database. Keep existing migration history.

      mix ash_mongodb.squash --resource MyApp.Item --output priv/baseline
  """
  use Mix.Task
  @shortdoc "Export latest snapshots to a fresh baseline under --output"
  def run(args), do: AshMongoDB.MigrationTask.run(:squash, args)
end
