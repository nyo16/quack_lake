import Config

# Runtime configuration - override with environment variables

if config_env() in [:dev, :prod] do
  pg_host = System.get_env("POSTGRES_HOST", "localhost")
  pg_port = System.get_env("POSTGRES_PORT", "5432")
  pg_db = System.get_env("POSTGRES_DB", "ducklake_catalog")
  pg_user = System.get_env("POSTGRES_USER", "quacklake")
  pg_pass = System.get_env("POSTGRES_PASSWORD", "quacklake_secret")

  s3_endpoint = System.get_env("S3_ENDPOINT", "http://localhost:9000")
  s3_bucket = System.get_env("DUCKLAKE_S3_BUCKET", "quacklake-test")
  s3_key = System.get_env("MINIO_ROOT_USER", "minioadmin")
  s3_secret = System.get_env("MINIO_ROOT_PASSWORD", "minioadmin123")

  config :test_app, :postgres,
    host: pg_host,
    port: String.to_integer(pg_port),
    database: pg_db,
    username: pg_user,
    password: pg_pass

  config :test_app, :s3,
    endpoint: s3_endpoint,
    bucket: s3_bucket,
    access_key_id: s3_key,
    secret_access_key: s3_secret,
    region: "us-east-1"
end
