import Config

# Supervised local DuckLake (shared DuckDB instance + DBConnection pool)
config :test_app, TestApp.Lake,
  catalog: "priv/test_app.ducklake",
  lake_name: "demo_lake",
  pool_size: 4,
  options: [parquet_compression: "zstd", data_inlining_row_limit: 50]

# PostgreSQL connection for postgres_scanner demos
config :test_app, :postgres,
  host: "localhost",
  port: 5432,
  database: "ducklake_catalog",
  username: "quacklake",
  password: "quacklake_secret"

# S3/MinIO configuration
config :test_app, :s3,
  endpoint: "http://localhost:9000",
  bucket: "quacklake-test",
  access_key_id: "minioadmin",
  secret_access_key: "minioadmin123",
  region: "us-east-1"

config :logger, level: :info
