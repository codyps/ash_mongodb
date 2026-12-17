defmodule Mix.Tasks.AshMongodb.GenerateDocuments do
  @moduledoc """
  Save a baseline or generate document changes. Repeat `--rename` for each explicit rename.

      mix ash_mongodb.generate_documents MyApp.Item --rename cost:price --dry-run
  """
  use Mix.Task
  @shortdoc "Generate a document migration snapshot"
  def run(args) do
    Mix.Task.run("app.config")

    {opts, [resource]} =
      OptionParser.parse!(args, strict: [path: :string, dry_run: :boolean, rename: :keep])

    rename =
      for mapping <- Keyword.get_values(opts, :rename) do
        [a, b] = String.split(mapping, ":", parts: 2)
        {String.to_atom(a), String.to_atom(b)}
      end

    result =
      AshMongoDB.DocumentMigration.generate(
        Module.concat([resource]),
        Keyword.put(opts, :rename, rename)
      )

    Mix.shell().info(inspect(result, pretty: true, limit: :infinity))
  end
end
