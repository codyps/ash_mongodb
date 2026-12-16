if Code.ensure_loaded?(Igniter) do
  defmodule Mix.Tasks.AshMongodb.Install do
    @moduledoc """
    Requires Igniter. Review the supervisor changes and set `MONGODB_URL` at runtime.

        mix ash_mongodb.install --repo MyApp.Mongo
    """
    use Igniter.Mix.Task
    @shortdoc "Add a supervised MongoDB connection to an Elixir project"
    @impl true
    def info(_, _), do: %Igniter.Mix.Task.Info{schema: [repo: :string]}
    @impl true
    def igniter(igniter) do
      repo =
        case igniter.args.options[:repo] do
          nil -> Igniter.Project.Module.module_name(igniter, "Mongo")
          name -> Igniter.Project.Module.parse(name)
        end

      install(igniter, repo)
    end

    @doc false
    def install(igniter, repo) do
      opts =
        quote do
          [name: unquote(repo), url: System.fetch_env!("MONGODB_URL")]
        end

      Igniter.Project.Application.add_new_child(igniter, {Mongo, {:code, opts}})
    end
  end
end
