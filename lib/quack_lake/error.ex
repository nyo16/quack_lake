defmodule QuackLake.Error do
  @moduledoc """
  Exception and structured error type for QuackLake operations.

  Classifies DuckDB and DuckLake errors into actionable `:type` atoms so callers
  can handle specific failure modes (such as `:conflict` for DuckLake optimistic
  concurrency write conflicts) without fragile string matching.
  """

  defexception [:message, :reason, :sql, type: :unknown]

  @type error_type ::
          :conflict
          | :not_found
          | :syntax
          | :extension
          | :connection
          | :io
          | :constraint
          | :invalid_argument
          | :transaction
          | :unknown

  @type t :: %__MODULE__{
          message: String.t(),
          reason: term(),
          sql: String.t() | nil,
          type: error_type()
        }

  @impl true
  def exception(opts) when is_list(opts) do
    reason = Keyword.get(opts, :reason)
    sql = Keyword.get(opts, :sql)
    type = Keyword.get_lazy(opts, :type, fn -> classify(reason) end)

    message =
      case {Keyword.get(opts, :message), reason} do
        {nil, nil} -> "QuackLake error"
        {nil, r} -> format_reason(r)
        {msg, nil} -> msg
        {msg, r} -> if msg == format_reason(r), do: msg, else: "#{msg}: #{format_reason(r)}"
      end

    %__MODULE__{message: message, reason: reason, sql: sql, type: type}
  end

  def exception(message) when is_binary(message) do
    %__MODULE__{message: message, reason: message, type: classify(message)}
  end

  @impl true
  def message(%__MODULE__{message: message}) when is_binary(message), do: message
  def message(%__MODULE__{reason: reason}), do: format_reason(reason)

  @doc """
  Wraps an error tuple, DuckDB error string, or existing `QuackLake.Error` into a `QuackLake.Error`.
  """
  @spec wrap(term(), keyword()) :: t()
  def wrap(error, opts \\ [])

  def wrap(%__MODULE__{} = error, opts) do
    sql = Keyword.get(opts, :sql, error.sql)
    type = Keyword.get(opts, :type, error.type)
    %{error | sql: sql, type: type}
  end

  def wrap({:error, %__MODULE__{} = error}, opts), do: wrap(error, opts)
  def wrap({:error, reason}, opts), do: wrap(reason, opts)

  def wrap(reason, opts) do
    exception(Keyword.merge([reason: reason], opts))
  end

  @doc """
  Returns `true` if the error represents a DuckLake/DuckDB transaction write conflict.
  """
  @spec conflict?(term()) :: boolean()
  def conflict?(%__MODULE__{type: :conflict}), do: true
  def conflict?({:error, %__MODULE__{type: :conflict}}), do: true
  def conflict?(_), do: false

  @doc """
  Classifies a DuckDB/DuckLake error reason into a structured `t:error_type/0`.
  """
  @spec classify(term()) :: error_type()
  def classify(reason) when is_binary(reason) do
    downcased = String.downcase(reason)

    cond do
      String.contains?(downcased, "conflict") or
        String.contains?(downcased, "failed to commit") or
          String.contains?(downcased, "transactioncontext error") ->
        :conflict

      String.contains?(downcased, "extension") ->
        :extension

      String.contains?(downcased, "catalog error") or
        String.contains?(downcased, "does not exist") or
          String.contains?(downcased, "could not find") ->
        :not_found

      String.contains?(downcased, "parser error") or
          String.contains?(downcased, "syntax error") ->
        :syntax

      String.contains?(downcased, "constraint error") or
          String.contains?(downcased, "not null constraint") ->
        :constraint

      String.contains?(downcased, "io error") or
        String.contains?(downcased, "could not set lock") or
          String.contains?(downcased, "http error") ->
        :io

      String.contains?(downcased, "transaction") ->
        :transaction

      String.contains?(downcased, "invalid input") or
        String.contains?(downcased, "binder error") or
        String.contains?(downcased, "conversion error") or
          String.contains?(downcased, "invalid type") ->
        :invalid_argument

      String.contains?(downcased, "not found") ->
        :not_found

      true ->
        :unknown
    end
  end

  def classify({:extension_install, _, _}), do: :extension
  def classify({:extension_load, _, _}), do: :extension
  def classify({:connection, _}), do: :connection
  def classify(_), do: :unknown

  defp format_reason(reason) when is_binary(reason), do: reason
  defp format_reason(%{message: msg}) when is_binary(msg), do: msg
  defp format_reason(other), do: inspect(other)
end
