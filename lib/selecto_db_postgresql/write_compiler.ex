defmodule SelectoDBPostgreSQL.WriteCompiler do
  @moduledoc false

  alias Selecto.Builder.ExactCompare
  alias Selecto.DecimalText
  alias Selecto.SQL.TypedParam

  alias Selecto.Write.{
    AssociationRows,
    Command,
    Error,
    Members,
    Preview,
    ReferenceConditions,
    ReferenceGuards
  }

  @uuid ~r/\A[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\z/

  @spec preview(Command.t() | Selecto.Write.Batch.t(), keyword()) ::
          {:ok, Preview.t()} | {:error, Error.t()}
  def preview(%Selecto.Write.Batch{commands: commands}, opts) do
    with {:ok, statements} <- map_commands(commands, &compile(&1, opts)) do
      {:ok, %Preview{statements: statements, metadata: %{dialect: :postgresql, atomic?: true}}}
    end
  end

  def preview(%Command{} = command, opts) do
    with {:ok, statement} <- compile(command, opts) do
      {:ok, %Preview{statements: [statement], metadata: %{dialect: :postgresql}}}
    end
  end

  @spec compile(Command.t(), keyword()) ::
          {:ok, %{text: String.t(), params: [term()]}} | {:error, Error.t()}
  def compile(%Command{} = command, opts) do
    opts = write_opts(command, opts)

    case command.operation do
      :insert ->
        compile_insert(command, opts)

      :upsert ->
        compile_upsert(command, opts)

      :update ->
        compile_update(command, opts)

      :delete ->
        compile_delete(command, opts)

      operation ->
        {:error,
         Error.new(
           :unsupported_operation,
           "PostgreSQL adapter does not yet compile this write operation",
           details: %{operation: operation}
         )}
    end
  end

  @doc false
  # The statement that holds a generated key to its guards (ReferenceGuards.for_key/3).
  def compile_key_check(%Command{} = command, opts) do
    opts = write_opts(command, opts)

    with {:ok, assignments} <- compile_assignments(command.assignments, opts),
         {:ok, guards} <- compile_foreign_key_guards(command.metadata, assignments, 0),
         do: {:ok, %{text: "SELECT (#{guards.text})", params: guards.params}}
  end

  @doc false
  # Whether an update finds a row, for one whose guards let it write none.
  def compile_match(%Command{} = command, opts) do
    opts = write_opts(command, opts)

    with {:ok, predicate} <- compile_predicate(command.predicate, opts, 0) do
      {:ok,
       %{
         text:
           "SELECT EXISTS (SELECT 1 FROM #{quote_relation(command.relation)} WHERE #{predicate.text})",
         params: predicate.params
       }}
    end
  end

  defp write_opts(command, opts) do
    field_types = normalize_field_types(Map.get(command.metadata, :field_types, %{}))

    command
    |> predicate_opts(opts)
    |> Keyword.put(:write_field_types, field_types)
    |> Keyword.put(:mutation_field_types, field_types)
  end

  @doc false
  # The options for the predicate of a command, or of a request for its stored row.
  # Tenant and site columns compare by their bytes in it (Selecto.Builder.ExactCompare).
  def predicate_opts(%{metadata: metadata}, opts) do
    opts
    |> Keyword.put(:exact_fields, ExactCompare.write_fields(metadata))
    |> Keyword.put(:caller_predicates, Map.get(metadata, :caller_predicates, []))
  end

  defp normalize_field_types(field_types) when map_size(field_types) == 0, do: %{}

  defp normalize_field_types(field_types) do
    Map.new(field_types, fn {field, type} -> {to_string(field), type} end)
  end

  defp compile_insert(%Command{} = command, opts) do
    with {:ok, assignments} <- compile_assignments(command.assignments, opts),
         true <-
           assignments != [] or
             {:error, Error.new(:invalid_command, "insert requires at least one assignment")},
         {:ok, returning} <- compile_returning(command.returning) do
      {columns, values, params} = assignment_parts(assignments)

      with {:ok, guards} <-
             compile_foreign_key_guards(command.metadata, assignments, length(params)) do
        values_clause = guarded_values_clause(values, guards.text)

        {:ok,
         %{
           text:
             "INSERT INTO #{quote_relation(command.relation)} (#{Enum.join(columns, ", ")}) #{values_clause}#{returning}",
           params: params ++ guards.params
         }}
      end
    else
      {:error, _} = error -> error
    end
  end

  defp compile_upsert(%Command{} = command, opts) do
    with :ok <- reject_upsert_predicate(command),
         {:ok, assignments} <- compile_assignments(command.assignments, opts),
         true <-
           assignments != [] or
             {:error, Error.new(:invalid_command, "upsert requires at least one assignment")},
         {:ok, conflict_target} <- compile_conflict_target(command.metadata),
         {:ok, update_assignments} <-
           compile_upsert_update_fields(command.metadata, assignments),
         {:ok, returning} <- compile_returning(command.returning) do
      {columns, values, params} = assignment_parts(assignments)

      with {:ok, guards} <-
             compile_foreign_key_guards(command.metadata, assignments, length(params)) do
        conflict_action = compile_conflict_action(update_assignments)
        offset = length(params) + length(guards.params)

        {condition, condition_params} =
          if update_assignments == [],
            do: {"", []},
            else: conflict_condition(command, opts, offset)

        values_clause = guarded_values_clause(values, guards.text)

        {:ok,
         %{
           text:
             "INSERT INTO #{quote_relation(command.relation)} (#{Enum.join(columns, ", ")}) #{values_clause} ON CONFLICT (#{conflict_target}) #{conflict_action}#{condition}#{returning}",
           params: params ++ guards.params ++ condition_params
         }}
      end
    else
      {:error, _} = error -> error
    end
  end

  # A unique index finds "a" for "A" where the column's collation ignores case. That row
  # is another tenant's: it is updated only if its tenant is exactly the new one.
  defp conflict_condition(command, opts, offset) do
    exact =
      for field <- List.wrap(command.metadata[:conflict_target]), exact_field?(field, opts) do
        same_tenant("#{quote_relation(command.relation)}", field, true)
      end

    # The row that an upsert finds keeps its tenant.
    exact =
      exact ++
        for field <- Map.get(command.metadata, :stored_tenants, []) do
          table = quote_relation(command.relation)

          if ReferenceConditions.no_tenant?(command, field),
            do: "#{table}.#{quote_identifier(field)} IS NULL",
            else: same_tenant(table, field, exact_field?(field, opts))
        end

    {conditions, params} =
      case ReferenceConditions.conflict(
             command,
             SelectoDBPostgreSQL.Adapter,
             &guard_tenant/3,
             offset
           ) do
        nil -> {exact, []}
        {text, params} -> {exact ++ [text], params}
      end

    if conditions == [],
      do: {"", []},
      else: {" WHERE " <> Enum.join(conditions, " AND "), params}
  end

  defp same_tenant(table, field, exact?) do
    column = quote_identifier(field)

    equal = "#{table}.#{column} = EXCLUDED.#{column}"

    # same_bytes/3 is true for any two numbers: it stands beside `=`.
    if exact? do
      bytes =
        ExactCompare.same_bytes("#{table}.#{column}", "EXCLUDED.#{column}", :postgresql_guarded)

      IO.iodata_to_binary(["(", equal, " AND ", bytes, ")"])
    else
      equal
    end
  end

  defp guarded_values_clause(values, nil), do: "VALUES (#{Enum.join(values, ", ")})"

  defp guarded_values_clause(values, guard),
    do: "SELECT #{Enum.join(values, ", ")} WHERE #{guard}"

  defp compile_update(%Command{metadata: %{reference_only: true}} = command, opts) do
    with true <-
           not is_nil(command.predicate) or
             {:error,
              Error.new(:missing_predicate, "reference-only anchor requires a portable predicate")},
         true <-
           command.assignments == [] or
             {:error,
              Error.new(:invalid_command, "reference-only anchor cannot include assignments")},
         {:ok, projection} <- compile_anchor_projection(command.returning),
         {:ok, predicate} <- compile_predicate(command.predicate, opts, 0) do
      {:ok,
       %{
         text:
           "SELECT #{projection} FROM #{quote_relation(command.relation)} WHERE #{predicate.text} FOR UPDATE",
         params: predicate.params
       }}
    end
  end

  defp compile_update(%Command{} = command, opts) do
    with true <-
           not is_nil(command.predicate) or
             {:error, Error.new(:missing_predicate, "update requires a portable predicate")},
         {:ok, assignments} <- compile_assignments(command.assignments, opts),
         true <-
           assignments != [] or
             {:error, Error.new(:invalid_command, "update requires at least one assignment")},
         {columns, values, assignment_params} = assignment_parts(assignments),
         assignment_count = length(assignment_params),
         {:ok, predicate} <- compile_predicate(command.predicate, opts, assignment_count),
         {:ok, guards} <-
           compile_foreign_key_guards(
             command.metadata,
             assignments,
             assignment_count + length(predicate.params)
           ),
         {:ok, returning} <- compile_returning(command.returning) do
      set = Enum.zip_with(columns, values, &"#{&1} = #{&2}") |> Enum.join(", ")

      {:ok,
       %{
         text:
           "UPDATE #{quote_relation(command.relation)} SET #{set} WHERE #{predicate.text}#{guard_suffix(guards.text)}#{returning}",
         params: assignment_params ++ predicate.params ++ guards.params
       }}
    end
  end

  @doc false
  # Locks the rows that the command finds, or nil when nothing needs that. An UPDATE that
  # waits for a row goes on with the rows of other tables as they were before the wait, so
  # its check could not see what the other session changed in them. The lock waits instead.
  def compile_lock(%Command{} = command, opts) do
    case lock_predicate(command) do
      nil ->
        {:ok, nil}

      predicate ->
        with {:ok, predicate} <- compile_predicate(predicate, write_opts(command, opts), 0) do
          {:ok,
           %{
             text:
               "SELECT count(*) FROM (SELECT 1 FROM #{quote_relation(command.relation)} " <>
                 "WHERE #{predicate.text} FOR UPDATE) AS locked",
             params: predicate.params
           }}
        end
    end
  end

  defp lock_predicate(%Command{operation: :upsert} = command),
    do: if(ReferenceConditions.waits?(command), do: conflict_predicate(command))

  defp lock_predicate(%Command{predicate: predicate} = command) do
    Members.without(predicate) || if(ReferenceConditions.waits?(command), do: predicate)
  end

  # The stored row that an upsert finds.
  defp conflict_predicate(command) do
    target = command.metadata |> Map.get(:conflict_target, []) |> List.wrap()

    values =
      for field <- target,
          assignment = Enum.find(command.assignments, &(to_string(&1.field) == to_string(field))),
          do: {:eq, {:field, assignment.field}, assignment.value}

    if values != [] and length(values) == length(target), do: {:and, values}
  end

  defp compile_delete(%Command{predicate: nil}, _opts) do
    {:error, Error.new(:missing_predicate, "delete requires a portable predicate")}
  end

  defp compile_delete(%Command{} = command, opts) do
    with {:ok, predicate} <- compile_predicate(command.predicate, opts, 0),
         {:ok, returning} <- compile_returning(command.returning) do
      {:ok,
       %{
         text:
           "DELETE FROM #{quote_relation(command.relation)} WHERE #{predicate.text}#{returning}",
         params: predicate.params
       }}
    end
  end

  defp compile_assignments(assignments, opts) do
    assignments
    |> Enum.reduce_while({:ok, [], 0}, fn %{field: field, value: value},
                                          {:ok, acc, next_offset} ->
      case compile_field_value(field, value, opts, next_offset) do
        {:ok, %{text: text, params: params}} ->
          {:cont,
           {:ok,
            [%{field: field, column: quote_identifier(field), text: text, params: params} | acc],
            next_offset + length(params)}}

        {:error, _} = error ->
          {:halt, error}
      end
    end)
    |> case do
      {:ok, assignments, _offset} -> {:ok, Enum.reverse(assignments)}
      error -> error
    end
  end

  defp assignment_parts(assignments), do: assignment_parts(assignments, [], [], [])

  defp assignment_parts([], columns, values, params) do
    {:lists.reverse(columns), :lists.reverse(values), :lists.reverse(params)}
  end

  defp assignment_parts([assignment | rest], columns, values, params) do
    assignment_parts(
      rest,
      [assignment.column | columns],
      [assignment.text | values],
      :lists.reverse(assignment.params, params)
    )
  end

  # A guard proves the referenced row exists. A guard that names
  # `tenant_field` must also carry `tenant_value`; the referenced row must then
  # belong to that tenant. Its columns are qualified by a subquery alias so a
  # column missing from the referenced relation fails instead of resolving to
  # the outer write target.
  defp compile_foreign_key_guards(metadata, assignments, offset) do
    metadata
    |> ReferenceGuards.before()
    |> Enum.reduce_while({:ok, [], [], offset}, fn guard, {:ok, texts, params, next_offset} ->
      with %{field: field, relation: relation, target_field: target_field} <- guard,
           %{params: [value]} <-
             Enum.find(assignments, &(to_string(&1.field) == to_string(field))),
           true <- relation_ref?(relation) and field_ref?(target_field),
           {:ok, tenant} <- foreign_key_guard_tenant(guard),
           {:ok, presence} <- guard_presence(guard, tenant) do
        {text, guard_params} =
          foreign_key_guard_text(presence, relation, target_field, value, tenant, next_offset)

        {:cont, {:ok, [text | texts], params ++ guard_params, next_offset + length(guard_params)}}
      else
        _ ->
          {:halt,
           {:error,
            Error.new(
              :invalid_foreign_key_guard,
              "foreign-key guard must reference an assigned scalar value",
              details: %{guard: guard}
            )}}
      end
    end)
    |> case do
      {:ok, [], [], _offset} ->
        {:ok, %{text: nil, params: []}}

      {:ok, texts, params, _offset} ->
        {:ok, %{text: Enum.reverse(texts) |> Enum.join(" AND "), params: params}}

      error ->
        error
    end
  end

  defp foreign_key_guard_tenant(guard) do
    case {Map.fetch(guard, :tenant_field), Map.get(guard, :tenant_value)} do
      {:error, _value} ->
        {:ok, nil}

      {{:ok, tenant_field}, tenant_value} when not is_nil(tenant_value) ->
        if field_ref?(tenant_field), do: {:ok, {tenant_field, guard}}, else: :error

      _invalid ->
        :error
    end
  end

  defp foreign_key_guard_text(:required, relation, target_field, value, nil, offset) do
    {"EXISTS (SELECT 1 FROM #{quote_relation(relation)} WHERE " <>
       guard_equality(quote_identifier(target_field), "$#{offset + 1}") <> ")", [value]}
  end

  defp foreign_key_guard_text(
         presence,
         relation,
         target_field,
         value,
         {tenant_field, guard},
         offset
       ) do
    alias_name = quote_identifier("selecto_fk_parent")
    tenant_column = "#{alias_name}.#{quote_identifier(tenant_field)}"
    {scope, tenants} = guard_tenant(guard, tenant_column, offset + 1)

    {guard_exists(
       presence,
       "SELECT 1 FROM #{quote_relation(relation)} AS #{alias_name}",
       guard_equality("#{alias_name}.#{quote_identifier(target_field)}", "$#{offset + 1}"),
       scope
     ), [value | tenants]}
  end

  @doc false
  # The tenant column of a referenced row, held to the tenants of a guard.
  def guard_tenant(%{tenant_value: tenant} = guard, column, offset) do
    tenants = tenant |> List.wrap() |> Enum.map(&uuid_text/1)
    exact? = Map.get(guard, :tenant_exact, true) in [true, :server]
    uuids? = Enum.all?(tenants, &(is_binary(&1) and Regex.match?(@uuid, &1)))

    text =
      tenants
      |> Enum.with_index(offset + 1)
      |> Enum.map(fn {_tenant, index} ->
        cond do
          # The text form of a uuid, which the driver would not take for one. It is that of
          # the column if the domain does not say its type.
          uuids? and exact? ->
            "(#{column} IS NOT NULL AND " <>
              IO.iodata_to_binary(
                ExactCompare.same_bytes(column, "CAST($#{index} AS text)", :postgresql)
              ) <> ")"

          uuids? ->
            guard_equality(column, "CAST(CAST($#{index} AS text) AS uuid)")

          exact? ->
            ExactCompare.write_equality(column, "$#{index}", :postgresql_guarded)

          true ->
            guard_equality(column, "$#{index}")
        end
      end)
      |> any_of()

    {text, tenants}
  end

  # The driver returns a uuid as its bytes, such as the tenant of a stored parent.
  defp uuid_text(<<a::32, b::16, c::16, d::16, e::48>> = value) do
    if String.printable?(value) do
      value
    else
      Enum.map_join([{a, 8}, {b, 4}, {c, 4}, {d, 4}, {e, 12}], "-", fn {part, size} ->
        part |> Integer.to_string(16) |> String.downcase() |> String.pad_leading(size, "0")
      end)
    end
  end

  defp uuid_text(value), do: value

  defp guard_presence(guard, tenant) do
    case Map.get(guard, :presence, :required) do
      :required -> {:ok, :required}
      :optional when not is_nil(tenant) -> {:ok, :optional}
      _invalid -> :error
    end
  end

  # A guard with `presence: :optional` takes a missing row, but none of the key
  # that is not the tenant's.
  defp guard_exists(:required, from, key, scope), do: "EXISTS (#{from} WHERE #{key} AND #{scope})"

  defp guard_exists(:optional, from, key, scope),
    do: "NOT EXISTS (#{from} WHERE #{key} AND NOT COALESCE(#{scope}, FALSE))"

  defp any_of([text]), do: text
  defp any_of(texts), do: "(#{Enum.join(texts, " OR ")})"

  # Resolve equality like a read or the referenced key's native comparison.
  defp guard_equality(left, right), do: "#{left} = #{right}"

  defp guard_suffix(nil), do: ""
  defp guard_suffix(text), do: " AND " <> text

  defp relation_ref?(value) when is_atom(value), do: true
  defp relation_ref?(value) when is_binary(value), do: String.trim(value) != ""
  defp relation_ref?(_), do: false

  defp field_ref?(value) when is_atom(value), do: true
  defp field_ref?(value) when is_binary(value), do: String.trim(value) != ""
  defp field_ref?(_), do: false

  @doc false
  # The caller's own conditions (`metadata.caller_predicates`) keep the column's
  # collation, as in a read, beside the host's on the same column.
  def compile_predicate(predicate, opts \\ [], offset \\ 0) do
    opts =
      if predicate in Keyword.get(opts, :caller_predicates, []),
        do: Keyword.put(opts, :exact_fields, []),
        else: opts

    compile_condition(predicate, opts, offset)
  end

  defp compile_condition({:and, predicates}, opts, offset) when is_list(predicates),
    do: compile_predicate_list(predicates, " AND ", opts, offset)

  defp compile_condition({:or, predicates}, opts, offset) when is_list(predicates),
    do: compile_predicate_list(predicates, " OR ", opts, offset)

  defp compile_condition({:not, predicate}, opts, offset) do
    # Under a negation the exact form of = and IN would admit rows, not refuse them.
    opts = Keyword.update(opts, :negated, true, &not/1)

    with {:ok, compiled} <- compile_predicate(predicate, opts, offset) do
      {:ok, %{text: "NOT (#{compiled.text})", params: compiled.params}}
    end
  end

  defp compile_condition({:in, {:field, field}, values}, opts, offset)
       when is_list(values) and values != [] do
    opts = with_known_zone(opts, values)

    values
    |> Enum.reduce_while({:ok, [], [], offset}, fn value, {:ok, texts, params, next_offset} ->
      case compile_identity_value(field, value, opts, next_offset) do
        {:ok, compiled} ->
          {:cont,
           {:ok, [compiled.text | texts], :lists.reverse(compiled.params, params),
            next_offset + length(compiled.params)}}

        {:error, _} = error ->
          {:halt, error}
      end
    end)
    |> case do
      {:ok, texts, params, _next_offset} ->
        texts = :lists.reverse(texts)

        column = quote_field(field, opts)
        text = "#{column} IN (#{Enum.join(texts, ", ")})"

        text =
          if exact_condition?(field, opts) do
            same =
              Enum.zip_with(texts, values, fn text, value ->
                ExactCompare.same_member(column, text, value, :postgresql_guarded)
              end)

            "(#{text} AND (#{Enum.intersperse(same, " OR ")}))"
          else
            text
          end

        {:ok, %{text: text, params: :lists.reverse(params)}}

      error ->
        error
    end
  end

  defp compile_condition({operator, {:field, field}, value}, opts, offset)
       when operator in [:eq, :neq, :gt, :gte, :lt, :lte] do
    with {:ok, compiled_value} <- compile_identity_value(field, value, opts, offset) do
      operator_text = %{eq: "=", neq: "!=", gt: ">", gte: ">=", lt: "<", lte: "<="}[operator]

      column = quote_field(field, opts)

      text =
        if operator in [:eq, :neq] and
             (exact_condition?(field, opts, operator == :neq) or
                exact_value_field?(value, opts, operator == :neq)) do
          exact = ExactCompare.write_equality(column, compiled_value.text, :postgresql_guarded)
          if operator == :eq, do: exact, else: "NOT " <> exact
        else
          "#{column} #{operator_text} #{compiled_value.text}"
        end

      {:ok, %{text: text, params: compiled_value.params}}
    end
  end

  defp compile_condition({:member, {:field, field}, members}, opts, offset),
    do:
      {:ok,
       Members.condition(members, quote_field(field, opts), SelectoDBPostgreSQL.Adapter, offset)}

  defp compile_condition({:associated, association}, opts, offset) do
    AssociationRows.condition(
      association,
      SelectoDBPostgreSQL.Adapter,
      opts[:predicate_relation_alias],
      offset,
      &compile_predicate(&1, opts, &2)
    )
  end

  defp compile_condition({:is_null, {:field, field}}, opts, _offset),
    do: {:ok, %{text: "#{quote_field(field, opts)} IS NULL", params: []}}

  defp compile_condition({:not_null, {:field, field}}, opts, _offset),
    do: {:ok, %{text: "#{quote_field(field, opts)} IS NOT NULL", params: []}}

  defp compile_condition(predicate, _opts, _offset) do
    {:error,
     Error.new(:invalid_predicate, "unsupported portable PostgreSQL predicate",
       details: %{predicate: predicate}
     )}
  end

  defp exact_field?(field, opts), do: to_string(field) in Keyword.get(opts, :exact_fields, [])

  # Whether an equality or a list compares the bytes of the column, != with `negated?`: only
  # where a match admits a row. A limit of the host may only get narrower.
  defp exact_condition?(field, opts, negated? \\ false),
    do: Keyword.get(opts, :negated, false) == negated? and exact_field?(field, opts)

  defp exact_value_field?({:field, field}, opts, negated?),
    do: exact_condition?(field, opts, negated?)

  defp exact_value_field?(_value, _opts, _negated?), do: false

  defp compile_predicate_list([], _separator, _opts, _offset) do
    {:error, Error.new(:invalid_predicate, "boolean predicate groups must not be empty")}
  end

  defp compile_predicate_list(predicates, separator, opts, offset) do
    predicates
    |> Enum.reduce_while({:ok, [], [], offset}, fn predicate, {:ok, texts, params, next_offset} ->
      case compile_predicate(predicate, opts, next_offset) do
        {:ok, %{text: text, params: predicate_params}} ->
          {:cont,
           {:ok, [text | texts], :lists.reverse(predicate_params, params),
            next_offset + length(predicate_params)}}

        {:error, _} = error ->
          {:halt, error}
      end
    end)
    |> case do
      {:ok, texts, params, _offset} ->
        {:ok,
         %{
           text: "(" <> (texts |> :lists.reverse() |> Enum.join(separator)) <> ")",
           params: :lists.reverse(params)
         }}

      error ->
        error
    end
  end

  # Sync fallback predicates use the same portable parameter types as MERGE's
  # VALUES, so PostgreSQL cannot infer a narrower type from the target column.
  defp compile_identity_value(field, value, opts, offset) do
    with {:ok, compiled} <- compile_field_value(field, value, opts, offset) do
      cast = Map.get(Keyword.get(opts, :identity_parameter_casts, %{}), to_string(field))

      if compiled.params != [] and not is_nil(cast),
        do: {:ok, %{compiled | text: compiled.text <> cast}},
        else: {:ok, compiled}
    end
  end

  @doc false
  def portable_cast(type) when type in [:integer, "integer"], do: "::int8"
  def portable_cast(type) when type in [:float, "float"], do: "::float8"
  def portable_cast(type) when type in [:decimal, "decimal"], do: "::numeric"

  def portable_cast(type) when type in [:string, "string", :text, "text"],
    do: "::text"

  def portable_cast(type) when type in [:boolean, "boolean"], do: "::bool"
  def portable_cast(type) when type in [:date, "date"], do: "::date"

  def portable_cast(type)
      when type in [:datetime, "datetime", :naive_datetime, "naive_datetime"],
      do: "::timestamp"

  def portable_cast(type) when type in [:utc_datetime, "utc_datetime"],
    do: "::timestamptz"

  def portable_cast(type) when type in [:uuid, "uuid"], do: "::uuid"
  def portable_cast(type) when type in [:binary, "binary"], do: "::bytea"
  def portable_cast(_type), do: nil

  @doc false
  def compile_field_value(field, {:mutation, _} = value, opts, offset) do
    type = Map.get(Keyword.get(opts, :mutation_field_types, %{}), to_string(field))
    uuid? = type in [:uuid, "uuid"] or uuid_column?(field, opts)

    with {:ok, compiled} <- compile_value(value, opts, offset) do
      if uuid?,
        do: {:ok, %{compiled | text: "CAST(" <> compiled.text <> " AS uuid)"}},
        else: {:ok, compiled}
    end
  end

  def compile_field_value(field, {:literal, value}, opts, offset) when is_binary(value) do
    cond do
      Keyword.get(opts, :describe_write_parameters, false) ->
        with {:ok, compiled} <- compile_text_value(field, value, opts, offset) do
          params =
            case compiled.params do
              [single] -> [mark_write_parameter(field, single)]
              list -> Enum.map(list, &mark_write_parameter(field, &1))
            end

          {:ok, %{compiled | params: params}}
        end

      uuid_column?(field, opts) ->
        compile_uuid(field, value, opts, offset)

      true ->
        compile_text_value(field, value, opts, offset)
    end
  end

  # The driver has no message for one of these beside a decimal.
  def compile_field_value(field, {:literal, value}, opts, offset)
      when (is_atom(value) and not is_nil(value)) or
             (is_struct(value) and not is_struct(value, Decimal) and
                not is_struct(value, TypedParam)) do
    type = written_type(to_string(field), Keyword.get(opts, :write_field_types, %{}))

    if type in ["decimal", "numeric"],
      do: invalid_value("invalid decimal write value", to_string(field), type),
      else: compile_value({:literal, value}, opts, offset)
  end

  def compile_field_value(_field, value, opts, offset), do: compile_value(value, opts, offset)

  defp mark_write_parameter(field, value) when is_binary(value),
    do: %SelectoDBPostgreSQL.WriteParameter{field: field, value: value}

  defp mark_write_parameter(_field, value), do: value

  # The written relation's uuid columns, a domain over uuid included (the
  # adapter reads them before the command).
  defp uuid_column?(field, opts), do: to_string(field) in Keyword.get(opts, :uuid_columns, [])

  # A uuid or domain-over-uuid column: the text form is bound as the driver
  # encodes a uuid. A value that is no uuid refuses, typed. Capitals are the same
  # uuid here; the core compares a tenant with those of the host before.
  defp compile_uuid(_field, value, opts, offset) when byte_size(value) == 16,
    do: compile_value({:literal, value}, opts, offset)

  defp compile_uuid(field, value, opts, offset) do
    if Regex.match?(@uuid, value) do
      raw = value |> String.replace("-", "") |> Base.decode16!(case: :mixed)
      compile_value({:literal, raw}, opts, offset)
    else
      {:error,
       Error.new(:query_enforcement, "PostgreSQL refuses a value that is no canonical uuid",
         details: %{
           code: :query_rule_not_evaluable,
           reason: :invalid_uuid,
           field: to_string(field),
           adapter: :postgresql
         }
       )}
    end
  end

  @text_free ~w(integer bigint float boolean)
  @texts ~w(string text)

  defp compile_text_value(field, value, opts, offset) do
    types = Keyword.get(opts, :write_field_types, %{})

    if map_size(types) == 0 do
      compile_value({:literal, value}, opts, offset)
    else
      field_name = to_string(field)

      type = written_type(field_name, types)

      case typed_value(type, value) do
        {:ok, normalized} ->
          compile_value({:literal, normalized}, opts, offset)

        {:error, _} ->
          message =
            cond do
              type in ["decimal", "numeric"] -> "invalid decimal write value"
              type in @texts -> "the value is not valid text"
              type in @text_free -> "the value is not one of the column's type"
              true -> "invalid ISO temporal write value"
            end

          invalid_value(message, field_name, type)
      end
    end
  end

  defp invalid_value(message, field, type),
    do: {:error, Error.new(:invalid_value, message, details: %{field: field, type: type})}

  defp written_type(field, types) do
    case Map.fetch(types, field) do
      {:ok, type} ->
        to_string(type)

      :error ->
        Enum.find_value(types, fn {key, type} ->
          if to_string(key) == field, do: to_string(type)
        end)
    end
  end

  defp typed_value(type, value) when type in ["decimal", "numeric"] do
    with :error <- DecimalText.parse(value, DecimalText.limits()), do: {:error, :invalid_decimal}
  end

  # The driver takes no text for one of these, not even "12".
  defp typed_value(type, _value) when type in @text_free, do: {:error, :invalid_text}

  defp typed_value("date", value), do: Date.from_iso8601(value)

  defp typed_value(type, value) when type in ["naive_datetime", "naive_datetime_usec"],
    do: NaiveDateTime.from_iso8601(value)

  defp typed_value(type, value)
       when type in ["utc_datetime", "utc_datetime_usec", "datetime", "timestamptz"] do
    case DateTime.from_iso8601(value) do
      {:ok, datetime, _offset} -> {:ok, datetime}
      other -> other
    end
  end

  defp typed_value(type, value) when type in ["time", "time_usec"],
    do: Time.from_iso8601(value)

  # The server stores neither bytes that are not UTF-8 nor a NUL.
  defp typed_value(type, value) when type in @texts do
    text? = String.valid?(value) and :binary.match(value, <<0>>) == :nomatch

    # 16 bytes can be the value of a uuid column that the domain declares as text. The
    # server refuses them for a column of text.
    if text? or byte_size(value) == 16, do: {:ok, value}, else: {:error, :invalid_text}
  end

  defp typed_value(_type, value), do: {:ok, value}

  # Asks once for all the values of a list.
  defp with_known_zone(opts, values) do
    with true <- Enum.any?(values, &match?({:literal, %TypedParam{cast: :session_instant}}, &1)),
         {:ok, session_zone} <- Keyword.fetch(opts, :session_zone) do
      zone = session_zone.()
      Keyword.put(opts, :session_zone, fn -> zone end)
    else
      _not_needed -> opts
    end
  end

  @doc false
  def compile_value(value, opts \\ [], offset \\ 0)

  def compile_value({:mutation, ast}, opts, offset),
    do: SelectoDBPostgreSQL.Mutation.compile(ast, opts, offset)

  def compile_value({:literal, {:system, :now}}, _opts, _offset),
    do: {:ok, %{text: "CURRENT_TIMESTAMP", params: []}}

  # A reading in the session's zone binds as the instant that a read binds.
  def compile_value({:literal, %TypedParam{cast: :session_instant} = typed}, opts, offset) do
    case Keyword.fetch(opts, :session_zone) do
      {:ok, session_zone} ->
        with {:ok, zone} <- session_zone.(),
             do: parameter(TypedParam.instant(typed, zone), offset)

      :error ->
        parameter(typed, offset)
    end
  end

  def compile_value({:literal, {:system, :utc_now}}, _opts, _offset),
    do: {:ok, %{text: "(CURRENT_TIMESTAMP AT TIME ZONE 'UTC')", params: []}}

  def compile_value({:literal, value}, _opts, offset), do: parameter(value, offset)

  # A host-written text literal compared like the host's own query compares
  # it: an untyped SQL string literal the column's type resolves ('010' on an
  # integer column is 10), never a parameter typed by the column, which the
  # driver could not encode. Used by the post-image re-read only.
  def compile_value({:untyped_text, value}, _opts, _offset) when is_binary(value) do
    if String.contains?(value, <<0>>) do
      {:error, Error.new(:invalid_command, "text literals cannot contain NUL")}
    else
      escaped = value |> String.replace("\\", "\\\\") |> String.replace("'", "''")
      {:ok, %{text: "E'" <> escaped <> "'", params: []}}
    end
  end

  def compile_value({:context, key}, opts, offset) do
    context = Keyword.get(opts, :context, %{})

    case fetch_context(context, key) do
      {:ok, value} ->
        parameter(value, offset)

      :error ->
        {:error,
         Error.new(:missing_context, "required write context value is missing",
           details: %{key: key}
         )}
    end
  end

  def compile_value({:field, field}, opts, _offset),
    do: {:ok, %{text: quote_field(field, opts), params: []}}

  def compile_value({:unsafe_sql, _}, _opts, _offset),
    do: {:error, Error.new(:invalid_command, "raw SQL is not allowed in portable writes")}

  def compile_value({:unsafe_fragment, _}, _opts, _offset),
    do: {:error, Error.new(:invalid_command, "raw SQL is not allowed in portable writes")}

  def compile_value(value, _opts, offset), do: parameter(value, offset)

  defp parameter(%TypedParam{value: value} = typed, offset) do
    with {:ok, compiled} <- parameter(value, offset) do
      {:ok, %{compiled | text: typed |> TypedParam.sql(compiled.text) |> IO.iodata_to_binary()}}
    end
  end

  defp parameter(value, offset), do: {:ok, %{text: "$#{offset + 1}", params: [value]}}

  defp compile_anchor_projection(:all), do: {:ok, "*"}

  defp compile_anchor_projection(fields) when is_list(fields) and fields != [],
    do: {:ok, Enum.map_join(fields, ", ", &quote_identifier/1)}

  defp compile_anchor_projection(_returning) do
    {:error, Error.new(:invalid_command, "reference-only anchor requires returning fields")}
  end

  defp compile_returning(:none), do: {:ok, ""}
  defp compile_returning(:all), do: {:ok, " RETURNING *"}

  defp compile_returning(fields) when is_list(fields) do
    {:ok, " RETURNING " <> Enum.map_join(fields, ", ", &quote_identifier/1)}
  end

  defp compile_returning(value) do
    {:error,
     Error.new(:invalid_command, "invalid returning specification", details: %{returning: value})}
  end

  # ON CONFLICT ... DO UPDATE has no mutation predicate here; a scope predicate
  # on an upsert command would be silently dropped, so it is refused.
  defp reject_upsert_predicate(%Command{predicate: nil}), do: :ok

  defp reject_upsert_predicate(%Command{}) do
    {:error,
     Error.new(:invalid_command, "PostgreSQL upsert cannot enforce a command predicate",
       details: %{code: :upsert_predicate_unsupported}
     )}
  end

  defp compile_conflict_target(metadata) do
    case Map.get(metadata, :conflict_target) do
      fields when is_list(fields) and fields != [] ->
        with :ok <- ensure_declared_conflict_target(fields, metadata) do
          {:ok, Enum.map_join(fields, ", ", &quote_identifier/1)}
        end

      _ ->
        {:error,
         Error.new(:invalid_command, "upsert requires a non-empty conflict target",
           details: %{required: :conflict_target}
         )}
    end
  end

  # When the producer publishes the domain's declared targets, the selected
  # target must be one of them (column order is not significant).
  defp ensure_declared_conflict_target(fields, metadata) do
    case Map.fetch(metadata, :declared_conflict_targets) do
      :error ->
        :ok

      {:ok, declared} when is_list(declared) ->
        target = field_set(fields)

        if not is_nil(target) and Enum.any?(declared, &(field_set(&1) == target)) do
          :ok
        else
          undeclared_conflict_target(fields)
        end

      {:ok, _declared} ->
        undeclared_conflict_target(fields)
    end
  end

  defp field_set(fields) when is_list(fields) do
    if Enum.all?(fields, &field_ref?/1),
      do: fields |> Enum.map(&to_string/1) |> MapSet.new(),
      else: nil
  end

  defp field_set(_fields), do: nil

  defp undeclared_conflict_target(fields) do
    {:error,
     Error.new(:invalid_command, "upsert conflict target is not a declared conflict target",
       details: %{code: :undeclared_conflict_target, conflict_target: fields}
     )}
  end

  defp compile_upsert_update_fields(metadata, assignments) do
    case Map.fetch(metadata, :upsert_update_fields) do
      {:ok, fields} when is_list(fields) ->
        normalized_fields = Enum.map(fields, &to_string/1)
        assigned_fields = MapSet.new(assignments, &to_string(&1.field))

        cond do
          Enum.any?(fields, &(not field_ref?(&1))) ->
            invalid_upsert_update_fields(fields, :invalid_field)

          length(normalized_fields) != MapSet.size(MapSet.new(normalized_fields)) ->
            invalid_upsert_update_fields(fields, :duplicate_field)

          Enum.any?(normalized_fields, &(not MapSet.member?(assigned_fields, &1))) ->
            invalid_upsert_update_fields(fields, :field_not_assigned)

          true ->
            update_fields = MapSet.new(normalized_fields)

            {:ok, Enum.filter(assignments, &MapSet.member?(update_fields, to_string(&1.field)))}
        end

      _ ->
        {:error,
         Error.new(
           :invalid_command,
           "upsert requires a domain-governed update field list",
           details: %{required: :upsert_update_fields}
         )}
    end
  end

  defp invalid_upsert_update_fields(fields, reason) do
    {:error,
     Error.new(:invalid_command, "invalid domain-governed upsert update field list",
       details: %{upsert_update_fields: fields, reason: reason}
     )}
  end

  defp compile_conflict_action([]), do: "DO NOTHING"

  defp compile_conflict_action(assignments) do
    update_set =
      Enum.map_join(assignments, ", ", fn assignment ->
        "#{assignment.column} = EXCLUDED.#{assignment.column}"
      end)

    "DO UPDATE SET " <> update_set
  end

  defp map_commands(commands, fun) do
    commands
    |> Enum.reduce_while({:ok, []}, fn command, {:ok, acc} ->
      case fun.(command) do
        {:ok, statement} -> {:cont, {:ok, [statement | acc]}}
        {:error, _} = error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, statements} -> {:ok, Enum.reverse(statements)}
      error -> error
    end
  end

  defp quote_relation(relation) do
    relation
    |> to_string()
    |> String.split(".")
    |> Enum.map_join(".", &quote_identifier/1)
  end

  defp quote_identifier(identifier), do: SelectoDBPostgreSQL.Adapter.sql_name(identifier)

  defp quote_field(field, opts) do
    case Keyword.get(opts, :predicate_relation_alias) do
      nil -> quote_identifier(field)
      alias_name -> quote_identifier(alias_name) <> "." <> quote_identifier(field)
    end
  end

  defp fetch_context(context, key) when is_map(context) do
    cond do
      Map.has_key?(context, key) ->
        {:ok, Map.fetch!(context, key)}

      is_atom(key) and Map.has_key?(context, Atom.to_string(key)) ->
        {:ok, Map.fetch!(context, Atom.to_string(key))}

      true ->
        fetch_atom_context_key(context, key)
    end
  end

  defp fetch_context(_context, _key), do: :error

  defp fetch_atom_context_key(context, key) do
    case Enum.find(context, fn {context_key, _value} ->
           is_atom(context_key) and Atom.to_string(context_key) == to_string(key)
         end) do
      {_, value} -> {:ok, value}
      nil -> :error
    end
  end
end
