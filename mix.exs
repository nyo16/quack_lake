defmodule QuackLake.MixProject do
  use Mix.Project

  @version "0.3.0"
  @source_url "https://github.com/nyo16/quack_lake"

  def project do
    [
      app: :quack_lake,
      version: @version,
      elixir: "~> 1.18",
      elixirc_paths: elixirc_paths(Mix.env()),
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      aliases: aliases(),
      name: "QuackLake",
      description: "Elixir library for easy DuckLake setup, pooling, access, and management",
      package: package(),
      docs: docs(),
      source_url: @source_url
    ]
  end

  def cli do
    [
      preferred_envs: [
        "test.unit": :test,
        "test.integration": :test,
        "test.all": :test
      ]
    ]
  end

  def application do
    [
      extra_applications: [:logger]
    ]
  end

  defp deps do
    [
      {:duckdbex, "~> 0.7.2"},
      {:db_connection, "~> 2.10"},
      {:decimal, "~> 2.0 or ~> 3.0"},
      {:telemetry, "~> 1.0"},
      {:ex_doc, "~> 0.34", only: :dev, runtime: false}
    ]
  end

  defp package do
    [
      licenses: ["Apache-2.0"],
      links: %{
        "GitHub" => @source_url
      },
      files: ~w(lib .formatter.exs mix.exs README.md LICENSE CHANGELOG.md)
    ]
  end

  defp elixirc_paths(:test), do: ["lib", "test/support"]
  defp elixirc_paths(_), do: ["lib"]

  defp aliases do
    [
      "test.unit": ["test test/unit"],
      "test.integration": ["cmd INTEGRATION=true MIX_ENV=test mix test test/integration"],
      "test.all": ["cmd INTEGRATION=true MIX_ENV=test mix test"]
    ]
  end

  defp docs do
    [
      main: "readme",
      extras: ["README.md", "CHANGELOG.md", "LICENSE"],
      skip_undefined_reference_warnings_on: ["CHANGELOG.md"],
      source_ref: "v#{@version}",
      groups_for_modules: [
        Core: [
          QuackLake,
          QuackLake.Connection,
          QuackLake.Query,
          QuackLake.Transaction
        ],
        "Supervised Pool": [
          QuackLake.Database,
          QuackLake.Pool.Protocol,
          QuackLake.DBConnection.Query,
          QuackLake.DBConnection.Result
        ],
        "Lake Setup & Management": [
          QuackLake.Lake,
          QuackLake.Maintenance,
          QuackLake.Options,
          QuackLake.Inspect,
          QuackLake.Health,
          QuackLake.Table
        ],
        "Time Travel & CDC": [
          QuackLake.Snapshot
        ],
        "Ingestion & I/O": [
          QuackLake.Appender,
          QuackLake.IO
        ],
        "Cloud Storage & Extensions": [
          QuackLake.Secret,
          QuackLake.Extension
        ],
        "Configuration & Internals": [
          QuackLake.Config,
          QuackLake.Config.Attach,
          QuackLake.Config.Extension,
          QuackLake.Config.Secret,
          QuackLake.Codec,
          QuackLake.SQL,
          QuackLake.Error
        ]
      ]
    ]
  end
end
