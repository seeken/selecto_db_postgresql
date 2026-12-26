defmodule SelectoDBPostgreSQL.RuleCandidate do
  @moduledoc false

  alias Selecto.Write.{Error, RecordState, RuleCandidateRequest}
  alias SelectoDBPostgreSQL.{Adapter, Mutation}

  # Use assignment coercion, rather than an explicit cast (varchar casts can
  # silently truncate). The scratch row has the target's physical types and
  # collations, but no defaults, identities, triggers or business constraints.
  @columns_sql """
  SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod),
         a.atthasdef, a.attidentity <> '', a.attgenerated <> '', t.typtype,
         CASE WHEN a.attcollation = 0 THEN NULL ELSE
           pg_catalog.quote_ident(n.nspname) || '.' || pg_catalog.quote_ident(c.collname) END
  FROM pg_catalog.pg_attribute a
  JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
  LEFT JOIN pg_catalog.pg_collation c ON c.oid = a.attcollation
  LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.collnamespace
  WHERE a.attrelid = pg_catalog.to_regclass($1) AND a.attnum > 0 AND NOT a.attisdropped
  """

  def project(connection, %RuleCandidateRequest{} = request, opts) do
    with true <- request.operation in [:insert, :update, :delete],
         true <-
           request.format == "selecto.rule_candidate_request" and request.format_version == 1,
         true <-
           is_map(request.values) and is_map(request.field_types) and is_map(request.context),
         {:ok, relation} <- relation(request.relation),
         {:ok, _} <-
           Adapter.execute(
             connection,
             "LOCK TABLE " <> relation <> " IN ROW SHARE MODE",
             [],
             opts
           ),
         {:ok, %{rows: rows}} when rows != [] <-
           Adapter.execute(connection, @columns_sql, [relation], opts),
         schema = Map.new(rows, fn [field | facts] -> {field, facts} end),
         {:ok, request} <- available_dependencies(request, schema),
         {unread, request} = unread(request, &projectable?(request, schema, &1)),
         {:ok, fields, definitions} <- columns(request, schema),
         {:ok, projection} <- Mutation.select(request, schema) do
      connection
      |> project_row(request, fields, definitions, projection, schema, opts)
      |> with_unread(unread)
    else
      {:error, %Error{details: %{fields: _}}} = error -> error
      _ -> pending()
    end
  end

  defp relation(value) when is_atom(value), do: relation(Atom.to_string(value))

  defp relation(value) when is_binary(value) do
    parts = String.split(value, ".")

    if length(parts) in 1..2 and Enum.all?(parts, &(&1 != "")),
      do: {:ok, Enum.map_join(parts, ".", &Adapter.quote_identifier/1)},
      else: pending()
  end

  defp relation(_), do: pending()

  defp available_dependencies(request, schema) do
    types = Map.new(request.field_types, fn {field, type} -> {to_string(field), type} end)
    values = Map.new(request.values, fn {field, value} -> {to_string(field), value} end)
    dependencies = Map.get(request.context, :selecto_rule_candidate_dependencies, :all)
    dependencies = if dependencies == :all, do: Map.keys(types), else: dependencies

    if is_list(dependencies) do
      Enum.reduce_while(dependencies, {:ok, values}, fn field, {:ok, values} ->
        field = to_string(field)

        case Map.get(schema, field) do
          [_type, default, identity, generated, _kind, _collation] ->
            cond do
              not Map.has_key?(types, field) or generated ->
                {:halt, pending(field)}

              Map.has_key?(values, field) and not (identity and is_nil(values[field])) ->
                {:cont, {:ok, values}}

              request.operation == :insert and not default and not identity ->
                {:cont, {:ok, Map.put(values, field, nil)}}

              true ->
                {:halt, pending(field)}
            end

          _ ->
            {:halt, pending(field)}
        end
      end)
      |> case do
        {:ok, values} -> {:ok, %{request | values: values}}
        error -> error
      end
    else
      pending()
    end
  end

  # A column that no rule reads is left as it is when the private row cannot hold
  # it, such as one with a JSON value or an array.
  defp unread(request, projectable?) do
    case Map.get(request.context, :selecto_rule_candidate_dependencies, :all) do
      :all ->
        {%{}, request}

      dependencies ->
        read = MapSet.new(dependencies, &to_string/1)

        {unread, values} =
          Map.split_with(request.values, fn {field, _value} ->
            not MapSet.member?(read, to_string(field)) and not projectable?.(to_string(field))
          end)

        {unread, %{request | values: values}}
    end
  end

  defp with_unread({:ok, %RecordState{} = state}, unread) do
    values = Map.new(unread, fn {field, value} -> {to_string(field), value} end)
    {:ok, %{state | values: Map.merge(values, state.values)}}
  end

  defp with_unread(error, _unread), do: error

  # A generated or unknown column is not one to leave out: it is refused below.
  defp projectable?(request, schema, field) do
    type = Enum.find_value(request.field_types, fn {k, v} -> to_string(k) == field && v end)

    case Map.get(schema, field) do
      [declared, _default, _identity, false, kind, _collation] ->
        kind == "b" and scalar_type?(type) and compatible?(to_string(type), declared)

      _ ->
        true
    end
  end

  # An array type is a tuple, or is not among the declared types at all.
  defp scalar_type?(type), do: not is_nil(type) and (is_atom(type) or is_binary(type))

  defp columns(request, schema) do
    types = Map.new(request.field_types, fn {field, type} -> {to_string(field), type} end)

    request.values
    |> Enum.sort_by(fn {field, _} -> to_string(field) end)
    |> Enum.reduce_while({:ok, [], []}, fn {field, _value}, {:ok, fields, definitions} ->
      field = to_string(field)

      with {:ok, type} <- Map.fetch(types, field),
           [declared, _default, _identity, false, "b", collation] <- Map.get(schema, field),
           true <- compatible?(to_string(type), declared) do
        definition = Adapter.quote_identifier(field) <> " " <> declared
        definition = if collation, do: definition <> " COLLATE " <> collation, else: definition
        {:cont, {:ok, fields ++ [field], definitions ++ [definition]}}
      else
        _ -> {:halt, pending(field)}
      end
    end)
  end

  defp compatible?(kind, declared) when kind in ["integer", "bigint"],
    do: declared in ["smallint", "integer", "bigint"]

  defp compatible?("boolean", "boolean"), do: true

  defp compatible?(kind, declared) when kind in ["decimal", "numeric"],
    do: declared == "numeric" or String.starts_with?(declared, "numeric(")

  defp compatible?(kind, declared) when kind in ["string", "text"],
    do: declared == "text" or String.starts_with?(declared, ["character varying", "character("])

  defp compatible?("uuid", "uuid"), do: true
  defp compatible?("date", "date"), do: true

  defp compatible?(kind, declared) when kind in ["time", "time_usec"],
    do: Regex.match?(~r/\Atime(?:\(\d\))? without time zone\z/, declared)

  defp compatible?(kind, declared) when kind in ["naive_datetime", "naive_datetime_usec"],
    do:
      String.starts_with?(declared, "timestamp") and
        String.ends_with?(declared, "without time zone")

  defp compatible?(kind, declared) when kind in ["utc_datetime", "utc_datetime_usec"],
    do:
      String.starts_with?(declared, "timestamp") and String.ends_with?(declared, "with time zone")

  defp compatible?(_, _), do: false

  defp project_row(_connection, request, [], _definitions, _projection, _schema, _opts),
    do: {:ok, %RecordState{values: request.values, complete?: true, protection: :serializable}}

  defp project_row(connection, _request, fields, definitions, projection, schema, opts) do
    suffix = Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)
    table = Adapter.quote_identifier("selecto_rule_candidate_" <> suffix)
    savepoint = "selecto_rule_projection_" <> suffix

    with {:ok, _} <- Adapter.execute(connection, "SAVEPOINT " <> savepoint, [], opts) do
      result =
        try do
          with {:ok, _} <-
                 Adapter.execute(
                   connection,
                   "CREATE TEMP TABLE " <> table <> "(" <> Enum.join(definitions, ",") <> ")",
                   [],
                   opts
                 ),
               {:ok, _} <-
                 Adapter.execute(
                   connection,
                   "INSERT INTO " <> table <> " " <> projection.text,
                   projection.params,
                   opts
                 ),
               {:ok, %{rows: [row]}} <-
                 Adapter.execute(
                   connection,
                   "SELECT " <> readback(fields, schema) <> " FROM " <> table,
                   [],
                   opts
                 ) do
            {:ok,
             %RecordState{
               values: Map.new(Enum.zip(fields, row)),
               complete?: true,
               protection: :serializable
             }}
          else
            _ -> pending()
          end
        rescue
          _ -> pending()
        end

      with {:ok, _} <-
             Adapter.execute(connection, "ROLLBACK TO SAVEPOINT " <> savepoint, [], opts),
           {:ok, _} <- Adapter.execute(connection, "RELEASE SAVEPOINT " <> savepoint, [], opts) do
        result
      else
        _ -> pending()
      end
    else
      _ -> pending()
    end
  end

  defp readback(fields, schema) do
    Enum.map_join(fields, ", ", fn field ->
      quoted = Adapter.quote_identifier(field)
      # Postgrex decodes UUIDs as 16 bytes; rules consume their canonical text.
      case Map.fetch!(schema, field) do
        ["uuid" | _] -> "CAST(" <> quoted <> " AS text) AS " <> quoted
        _ -> quoted
      end
    end)
  end

  # The field is named: a rule reads it, or it cannot be left out.
  defp pending(field) do
    {:error, %Error{} = error} = pending()
    {:error, %{error | details: Map.put(error.details, :fields, [field])}}
  end

  defp pending,
    do:
      {:error,
       Error.new(:validation, "PostgreSQL cannot establish the stored rule candidate",
         details: %{code: :required_data_rule_pending, adapter: :postgresql}
       )}
end
