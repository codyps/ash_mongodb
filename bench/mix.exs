defmodule AshMongoDB.Bench.MixProject do
  use Mix.Project

  def project do
    [
      app: :ash_mongodb_bench,
      version: "0.1.0",
      consolidate_protocols: false,
      deps: [
        {:ash_mongodb, path: ".."},
        {:ash_postgres, "~> 2.16.0"}
      ]
    ]
  end
end
