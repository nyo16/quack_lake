defmodule TestApp do
  @moduledoc """
  QuackLake Demo Application.

  Demonstrates QuackLake v0.3 features:

  - Supervised `use QuackLake.Lake` (shared DuckDB instance + DBConnection pool)
  - Standalone connection management
  - Query patterns & streaming
  - DuckDB extensions & cloud storage secrets
  - Lake management, time travel, CDC, maintenance & health diagnostics
  - Bulk inserts via `QuackLake.Appender`
  - PostgreSQL scanner integration
  """

  alias TestApp.Demos.{
    AppenderDemo,
    ConnectionDemo,
    ExtensionsDemo,
    LakeManagementDemo,
    PostgresScannerDemo,
    QueryDemo,
    SecretsDemo,
    SupervisedLakeDemo,
    TimeTravelDemo
  }

  def run_all_demos do
    demos = [
      {"Supervised DuckLake", &SupervisedLakeDemo.run/0},
      {"Connection Management", &ConnectionDemo.run/0},
      {"Query Patterns", &QueryDemo.run/0},
      {"DuckDB Extensions", &ExtensionsDemo.run/0},
      {"Cloud Storage Secrets", &SecretsDemo.run/0},
      {"Lake Management", &LakeManagementDemo.run/0},
      {"Appender API (Bulk Inserts)", &AppenderDemo.run/0},
      {"Time Travel", &TimeTravelDemo.run/0},
      {"PostgreSQL Scanner", &PostgresScannerDemo.run/0}
    ]

    results =
      Enum.map(demos, fn {name, demo_fn} ->
        IO.puts("\n>>> Running: #{name}")

        try do
          demo_fn.()
          {:ok, name}
        rescue
          e ->
            IO.puts("⚠ Error in #{name}: #{Exception.message(e)}")
            {:error, name}
        end
      end)

    successful = Enum.count(results, &match?({:ok, _}, &1))
    failed = Enum.count(results, &match?({:error, _}, &1))

    IO.puts("\nDemo summary: #{successful} succeeded, #{failed} failed.")
  end
end
