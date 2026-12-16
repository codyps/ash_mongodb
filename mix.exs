defmodule AshMongoDB.MixProject do
  use Mix.Project

  def project do
    [
      app: :ash_mongodb,
      consolidate_protocols: Mix.env() != :test,
      version: "0.1.0",
      description: "A MongoDB data layer for Ash Framework",
      package: [
        licenses: ["OSL-3.0"],
        links: %{"GitHub" => "https://github.com/codyps/ash_mongodb"}
      ],
      elixir: "~> 1.18",
      deps: [
        {:simple_sat, "~> 0.1.1", only: :test},
        {:telemetry, "~> 1.2"},
        {:ash, "~> 3.42.1"},
        {:mongodb_driver, "~> 1.6.4"}
      ]
    ]
  end

  def application, do: [extra_applications: [:logger, :crypto]]
end
