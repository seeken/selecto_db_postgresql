defmodule SelectoDBPostgreSQL.Mutation do
  @moduledoc false
  alias Selecto.Write.Error
  alias SelectoDBPostgreSQL.{Adapter, WriteCompiler}

  @types [:integer, :decimal, :string, :boolean]
  @operators %{add: "+", subtract: "-", multiply: "*", divide: "/"}

  def compile(ast, opts, offset) do
    if bounded?(ast, 0) and nodes(ast) <= 256,
      do: node(ast, opts, offset),
      else: invalid()
  end

  # Evaluate and assign in one SQL statement: decoding an intermediate char(n)
  # result would lose its native cast semantics before the destination sees it.
  def select(request, schema) do
    types = Map.new(request.field_types, fn {field, type} -> {to_string(field), type} end)
    source = Map.get(request.context, :selecto_mutation_source, %{})
    uuid_columns = for {field, ["uuid" | _]} <- schema, do: field

    opts = [
      write_field_types: types,
      mutation_field_types: types,
      uuid_columns: uuid_columns,
      predicate_relation_alias: "mutation_source"
    ]

    with true <- is_map(source),
         {:ok, projections, params} <- values(request.values, opts),
         {:ok, columns, source_params} <-
           source_columns(read(source, request.values), schema, opts, length(params)) do
      {:ok,
       %{
         text:
           "SELECT " <>
             Enum.join(projections, ", ") <>
             " FROM (SELECT " <> Enum.join(columns, ", ") <> ") AS mutation_source",
         params: params ++ source_params
       }}
    else
      _ -> invalid()
    end
  end

  @doc false
  # The fields that the expressions of `values` read.
  def read_fields(values), do: values |> Enum.flat_map(fn {_, v} -> reads(v) end) |> MapSet.new()

  defp reads({:mutation, ast}), do: reads(ast)
  defp reads({:field, field, _type}), do: [to_string(field)]

  defp reads({kind, args, _type}) when kind != :literal and is_list(args),
    do: Enum.flat_map(args, &reads/1)

  defp reads(_value), do: []

  defp read(source, values) do
    fields = read_fields(values)
    Map.filter(source, fn {field, _} -> MapSet.member?(fields, to_string(field)) end)
  end

  defp values(values, opts) do
    values
    |> Enum.sort_by(fn {field, _} -> to_string(field) end)
    |> Enum.reduce_while({:ok, [], []}, fn {field, value}, {:ok, texts, params} ->
      value = if match?({:mutation, _}, value), do: value, else: {:literal, value}

      case WriteCompiler.compile_field_value(field, value, opts, length(params)) do
        {:ok, compiled} -> {:cont, {:ok, texts ++ [compiled.text], params ++ compiled.params}}
        error -> {:halt, error}
      end
    end)
  end

  defp source_columns(source, schema, opts, offset) do
    source
    |> Enum.sort_by(fn {field, _} -> to_string(field) end)
    |> Enum.reduce_while({:ok, [], []}, fn {field, value}, {:ok, texts, params} ->
      field = to_string(field)

      with [type, _default, _identity, false, "b", collation] <- Map.get(schema, field),
           {:ok, compiled} <-
             WriteCompiler.compile_field_value(
               field,
               {:literal, value},
               opts,
               offset + length(params)
             ) do
        text = "CAST(" <> compiled.text <> " AS " <> type <> ")"
        text = if collation, do: text <> " COLLATE " <> collation, else: text
        text = text <> " AS " <> Adapter.sql_name(field)
        {:cont, {:ok, texts ++ [text], params ++ compiled.params}}
      else
        _ -> {:halt, invalid()}
      end
    end)
    |> case do
      {:ok, [], []} -> {:ok, ["1 AS mutation_dummy"], []}
      result -> result
    end
  end

  defp node({:literal, value, type}, _opts, offset) when type in @types do
    if scalar?(value), do: typed_parameter(value, type, offset), else: invalid()
  end

  defp node({:field, field, type}, opts, _offset) when is_binary(field) and type in @types do
    types = Keyword.get(opts, :mutation_field_types, %{})

    if Regex.match?(~r/\A[A-Za-z_][A-Za-z0-9_]*\z/, field) and
         storage_type(Map.get(types, field)) == storage_type(type) do
      with {:ok, compiled} <- WriteCompiler.compile_value({:field, field}, opts) do
        # The portable mutation contract classifies UUID as string. Convert
        # native UUID sources to canonical text before combining string operands;
        # the assignment compiler converts the result back for UUID targets.
        if Map.get(types, field) in [:uuid, "uuid"],
          do: {:ok, %{compiled | text: "CAST(" <> compiled.text <> " AS text)"}},
          else: {:ok, compiled}
      end
    else
      invalid()
    end
  end

  defp node({kind, args, type}, opts, offset)
       when kind in [:add, :subtract, :multiply, :divide, :coalesce] and type in @types do
    with true <- is_list(args),
         true <- if(kind == :coalesce, do: length(args) in 2..16, else: length(args) == 2),
         true <- kind == :coalesce or type in [:integer, :decimal],
         {:ok, texts, params} <- operands(args, opts, offset) do
      text =
        if kind == :coalesce,
          do: "COALESCE(" <> Enum.join(texts, ", ") <> ")",
          else: "(" <> Enum.join(texts, " " <> Map.fetch!(@operators, kind) <> " ") <> ")"

      {:ok, %{text: text, params: params}}
    else
      _ -> invalid()
    end
  end

  defp node(_ast, _opts, _offset), do: invalid()

  defp typed_parameter(value, type, offset) do
    case storage_type(type) do
      nil ->
        invalid()

      storage ->
        value =
          if storage == "numeric" and is_float(value), do: Decimal.from_float(value), else: value

        with {:ok, compiled} <- WriteCompiler.compile_value({:literal, value}, [], offset) do
          {:ok, %{compiled | text: "CAST(" <> compiled.text <> " AS " <> storage <> ")"}}
        end
    end
  end

  defp operands(args, opts, offset) do
    Enum.reduce_while(args, {:ok, [], []}, fn ast, {:ok, texts, params} ->
      case node(ast, opts, offset + length(params)) do
        {:ok, compiled} -> {:cont, {:ok, texts ++ [compiled.text], params ++ compiled.params}}
        error -> {:halt, error}
      end
    end)
  end

  defp bounded?(_ast, depth) when depth >= 32, do: false
  defp bounded?({kind, _value, _type}, _depth) when kind in [:literal, :field], do: true

  defp bounded?({_kind, args, _type}, depth) when is_list(args),
    do: Enum.all?(args, &bounded?(&1, depth + 1))

  defp bounded?(_, _), do: false
  defp nodes({kind, _, _}) when kind in [:literal, :field], do: 1
  defp nodes({_, args, _}), do: 1 + Enum.sum(Enum.map(args, &nodes/1))

  defp scalar?(value)
       when is_nil(value) or is_binary(value) or is_integer(value) or is_float(value) or
              is_boolean(value),
       do: true

  defp scalar?(%Decimal{}), do: true
  defp scalar?(_), do: false

  defp storage_type(type)
       when type in [:integer, "integer", :bigint, "bigint"], do: "bigint"

  defp storage_type(type) when type in [:boolean, "boolean"], do: "boolean"

  defp storage_type(type)
       when type in [:decimal, "decimal", :numeric, "numeric", :float, "float"], do: "numeric"

  defp storage_type(type)
       when type in [
              :string,
              "string",
              :text,
              "text",
              :uuid,
              "uuid"
            ],
       do: "text"

  defp storage_type(type) when type in [:date, "date"], do: "date"

  defp storage_type(type)
       when type in [
              :naive_datetime,
              "naive_datetime",
              :naive_datetime_usec,
              "naive_datetime_usec"
            ],
       do: "timestamp"

  defp storage_type(type)
       when type in [:utc_datetime, "utc_datetime", :utc_datetime_usec, "utc_datetime_usec"],
       do: "timestamptz"

  defp storage_type(_), do: nil

  defp invalid,
    do:
      {:error,
       Error.new(:invalid_write, "Invalid bounded PostgreSQL mutation expression",
         details: %{code: :invalid_write}
       )}
end
