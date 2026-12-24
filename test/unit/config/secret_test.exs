defmodule QuackLake.Config.SecretTest do
  use ExUnit.Case, async: true

  alias QuackLake.Config.Secret

  describe "parse/1 & redaction" do
    test "parses secret spec and redacts credentials in Inspect" do
      secret =
        Secret.parse({:my_s3, [type: :s3, key_id: "AKIA123", secret: "SUPER_SECRET_KEY"]})

      assert secret.name == :my_s3
      assert secret.type == :s3
      refute inspect(secret) =~ "SUPER_SECRET_KEY"
      refute inspect(secret) =~ "AKIA123"
    end

    test "raises on missing :type" do
      assert_raise KeyError, fn -> Secret.parse({:bad, [key_id: "AK"]}) end
    end
  end

  describe "create_sql/1" do
    test "generates S3 secret with OR REPLACE and quoting" do
      sql =
        {:my_s3, [type: :s3, key_id: "AKIA", secret: "sec'ret", region: "us-east-1"]}
        |> Secret.parse()
        |> Secret.create_sql()

      assert sql ==
               ~s|CREATE OR REPLACE SECRET "my_s3" (TYPE S3, KEY_ID 'AKIA', SECRET 'sec''ret', REGION 'us-east-1')|
    end

    test "strips http:// scheme on S3 endpoints and defaults use_ssl=false & url_style=path" do
      sql =
        {:minio,
         [
           type: :s3,
           key_id: "minioadmin",
           secret: "minioadmin123",
           endpoint: "http://localhost:9000"
         ]}
        |> Secret.parse()
        |> Secret.create_sql()

      assert sql =~ "ENDPOINT 'localhost:9000'"
      assert sql =~ "USE_SSL false"
      assert sql =~ "URL_STYLE 'path'"
    end

    test "supports S3 credential_chain, session_token, persistent, and scope" do
      sql =
        {:aws_iam,
         [
           type: :s3,
           provider: :credential_chain,
           region: "eu-west-1",
           persistent: true,
           scope: "s3://my-bucket/"
         ]}
        |> Secret.parse()
        |> Secret.create_sql()

      assert sql ==
               ~s|CREATE OR REPLACE PERSISTENT SECRET "aws_iam" (TYPE S3, PROVIDER CREDENTIAL_CHAIN, REGION 'eu-west-1', SCOPE 's3://my-bucket/')|
    end

    test "supports R2, GCS, Azure, Postgres, and HuggingFace secrets" do
      r2_sql =
        {:r2, [type: :r2, key_id: "k", secret: "s", account_id: "acc"]}
        |> Secret.parse()
        |> Secret.create_sql()

      assert r2_sql ==
               ~s|CREATE OR REPLACE SECRET "r2" (TYPE R2, KEY_ID 'k', SECRET 's', ACCOUNT_ID 'acc')|

      pg_sql =
        {:pg,
         [
           type: :postgres,
           host: "db.local",
           port: 5432,
           database: "meta",
           user: "app",
           password: "pw"
         ]}
        |> Secret.parse()
        |> Secret.create_sql()

      assert pg_sql ==
               ~s|CREATE OR REPLACE SECRET "pg" (TYPE POSTGRES, HOST 'db.local', DATABASE 'meta', USER 'app', PORT 5432, PASSWORD 'pw')|

      gcs_sql =
        {:gcs_adc, [type: :gcs, provider: :credential_chain]}
        |> Secret.parse()
        |> Secret.create_sql()

      assert gcs_sql ==
               ~s|CREATE OR REPLACE SECRET "gcs_adc" (TYPE GCS, PROVIDER CREDENTIAL_CHAIN)|

      az_sql =
        {:az, [type: :azure, connection_string: "DefaultEndpointsProtocol=https;..."]}
        |> Secret.parse()
        |> Secret.create_sql()

      assert az_sql ==
               ~s|CREATE OR REPLACE SECRET "az" (TYPE AZURE, CONNECTION_STRING 'DefaultEndpointsProtocol=https;...')|

      hf_sql =
        {:hf, [type: :huggingface, token: "hf_123"]}
        |> Secret.parse()
        |> Secret.create_sql()

      assert hf_sql == ~s|CREATE OR REPLACE SECRET "hf" (TYPE HUGGINGFACE, TOKEN 'hf_123')|
    end

    test "rejects nil required credentials instead of emitting empty strings" do
      secret = Secret.parse({:bad, [type: :s3, key_id: nil, secret: "s"]})

      assert_raise ArgumentError, ~r/missing required option :key_id/, fn ->
        Secret.create_sql(secret)
      end
    end
  end

  describe "drop_sql/1" do
    test "generates DROP SECRET IF EXISTS SQL" do
      sql =
        {:my_s3, [type: :s3, provider: :credential_chain]}
        |> Secret.parse()
        |> Secret.drop_sql()

      assert sql == ~s(DROP SECRET IF EXISTS "my_s3")
    end
  end
end
