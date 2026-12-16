defmodule AshMongoDB.MixProject do
  use Mix.Project

  def project do
    [
      app: :ash_mongodb,
      consolidate_protocols: Mix.env() != :test,
      version: "0.1.0",
      elixir: "~> 1.18",
      deps: [{:ash, "~> 3.42.1"}, {:mongodb_driver, "~> 1.6.4"}]
    ]
  end

  def application, do: [extra_applications: [:logger]]
end
