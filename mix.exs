defmodule AshMongoDB.MixProject do
  use Mix.Project

  @version "0.4.0"
  @source_url "https://github.com/codyps/ash_mongodb"

  def project do
    [
      app: :ash_mongodb,
      consolidate_protocols: Mix.env() != :test,
      version: @version,
      source_url: @source_url,
      docs: [
        main: "getting-started",
        extras:
          ~w(guides/getting-started.md guides/queries.md guides/expressions.md
                   guides/reports.md guides/transactions.md guides/streams.md guides/deployment.md CHANGELOG.md),
        groups_for_modules: [
          "Resources and writes": [
            AshMongoDB,
            AshMongoDB.DataLayer,
            AshMongoDB.WriteResult,
            AshMongoDB.ManualRelationship,
            AshMongoDB.CustomAggregate
          ],
          "Queries and reports": [
            AshMongoDB.Native,
            AshMongoDB.Embedded,
            AshMongoDB.Graph,
            AshMongoDB.Atlas,
            AshMongoDB.Analytics,
            AshMongoDB.TimeSeries
          ],
          "Attribute types": [
            AshMongoDB.ObjectId,
            AshMongoDB.Point,
            AshMongoDB.Geometry,
            AshMongoDB.GridFile
          ],
          "Connections and testing": [
            AshMongoDB.Connection,
            AshMongoDB.Collection,
            AshMongoDB.Consistency,
            AshMongoDB.Sandbox
          ],
          "Streams and storage": [
            AshMongoDB.Feed,
            AshMongoDB.Consumer,
            AshMongoDB.Storage,
            AshMongoDB.ReadModel,
            AshMongoDB.Versioning
          ],
          Deployment: [
            AshMongoDB.Schema,
            AshMongoDB.Validator,
            AshMongoDB.Indexes,
            AshMongoDB.Migrations,
            AshMongoDB.DocumentMigration,
            AshMongoDB.Backfill,
            AshMongoDB.Tenants,
            AshMongoDB.ReferenceAudit,
            AshMongoDB.SearchIndex,
            AshMongoDB.Sharding
          ]
        ],
        source_ref: "v#{@version}"
      ],
      description: "A MongoDB data layer for Ash Framework",
      package: [
        licenses: ["OSL-3.0"],
        links: %{"GitHub" => @source_url}
      ],
      elixir: "~> 1.18",
      deps: [
        {:ex_doc, "~> 0.38", only: :dev, runtime: false},
        {:igniter, "~> 0.6", optional: true, runtime: false},
        {:opentelemetry_api, "~> 1.3", optional: true},
        {:simple_sat, "~> 0.1.1", only: :test},
        {:telemetry, "~> 1.3"},
        {:ash, "~> 3.42.1"},
        {:mongodb_driver, "~> 1.6.4"}
      ]
    ]
  end

  def application, do: [extra_applications: [:logger, :crypto]]
end
