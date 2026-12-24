defmodule TestApp.Lake do
  @moduledoc """
  Supervised DuckLake powered by `use QuackLake.Lake`.
  """

  use QuackLake.Lake, otp_app: :test_app
end
