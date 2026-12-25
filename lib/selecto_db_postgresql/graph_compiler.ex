defmodule SelectoDBPostgreSQL.GraphCompiler do
  @moduledoc false

  alias Selecto.Write.{
    Command,
    Error,
    Graph,
    Preview,
    ReferenceConditions,
    ReferenceGuards,
    Result
  }

  alias Selecto.Write.Graph.{Materializer, Node, Row}
  alias SelectoDBPostgreSQL.WriteCompiler

  @row_id_column "__selecto_row_id"
  @existing_column "__selecto_existing"
  @action_column "__selecto_action"
  @reference_column "__selecto_reference"

  @spec preview(Graph.t(), pos_integer(), keyword()) ::
          {:ok, Preview.t()} | {:error, Error.t()}
  def preview(%Graph{} = graph, server_major, opts) do
    graph.nodes
    |> Enum.reduce_while({:ok, [], %{}, []}, fn node, {:ok, statements, results, merge_nodes} ->
      with {:ok, materialized} <- Materializer.materialize_node(node, results),
           {:ok, node_statements, used_merge?} <-
             preview_node(materialized, server_major, results, opts) do
        next_results = Map.merge(results, Materializer.symbolic_results(materialized))
        merge_nodes = append_merge_node(merge_nodes, node.id, used_merge?)
        {:cont, {:ok, statements ++ node_statements, next_results, merge_nodes}}
      else
        {:error, _} = error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, statements, _results, merge_nodes} ->
        {:ok,
         %Preview{
           statements: statements,
           metadata: %{
             dialect: :postgresql,
             atomic?: true,
             graph?: true,
             server_major: server_major,
             merge_nodes: merge_nodes
           }
         }}

      error ->
        error
    end
  end

  defp append_merge_node(nodes, id, used_merge?),
    do: if(used_merge?, do: nodes ++ [id], else: nodes)

  @spec merge_eligible?(Node.t(), pos_integer()) :: boolean()
  def merge_eligible?(%Node{strategy: :sync, rows: rows} = node, server_major)
      when server_major >= 17 and rows != [] do
    Enum.all?(rows, &merge_row_eligible?(&1, node)) and uniform_assignments?(rows) and
      merge_types_available?(node) and
      rows |> commands_by_operation() |> Enum.all?(&ReferenceConditions.together?(elem(&1, 1)))
  end

  def merge_eligible?(_node, _server_major), do: false

  @doc false
  # The parts of an eligible node, each written by a statement of its own. A MERGE
  # inserts in the order of the planner's join, and new rows take the keys that the
  # database makes in that order, so several of them get a MERGE whose join keeps
  # theirs. It is the last, since the one before deletes the rows that are missing.
  def merge_parts(%Node{rows: rows} = node) do
    case Enum.split_with(rows, &match?(%Row{command: %{operation: :insert}}, &1)) do
      {[_, _ | _] = inserts, others} ->
        added = %{node | rows: inserts, delete_missing?: false}

        if others != [] or node.delete_missing?,
          do: [%{node | rows: others}, added],
          else: [added]

      _one_or_none ->
        [node]
    end
  end

  @doc false
  def needs_identity_catalog?(node) do
    Enum.any?(node.identity_fields, fn field ->
      fetch_value(node.field_types, field) in [:string, "string", :text, "text"]
    end)
  end

  @doc false
  def fallback_options(%Node{strategy: :sync} = node, opts) do
    casts =
      Map.new(node.identity_fields, fn field ->
        portable = WriteCompiler.portable_cast(fetch_value(node.field_types, field))
        catalog = Map.get(Keyword.get(opts, :merge_identity_types, %{}), to_string(field))

        cast =
          if portable == "::text" and not is_nil(catalog),
            do: portable <> "::" <> catalog,
            else: portable

        {to_string(field), cast}
      end)

    Keyword.put(opts, :identity_parameter_casts, casts)
  end

  def fallback_options(_node, opts), do: opts

  @spec compile_merge(Node.t(), keyword()) ::
          {:ok, %{text: String.t(), params: [term()], metadata: map()}}
          | {:error, Error.t()}
  def compile_merge(%Node{} = node, opts) do
    identity_fields = Enum.map(node.identity_fields, &to_string/1)
    update_rows = Enum.filter(node.rows, &match?(%Row{command: %{operation: :update}}, &1))
    insert_rows = Enum.filter(node.rows, &match?(%Row{command: %{operation: :insert}}, &1))
    update_fields = assignment_fields(update_rows)
    insert_fields = assignment_fields(insert_rows)
    source_fields = Enum.uniq(identity_fields ++ update_fields ++ insert_fields)

    with true <-
           node.strategy == :sync or
             {:error, Error.new(:invalid_graph, "MERGE requires a sync graph node")},
         true <-
           merge_types_available?(node) or
             {:error,
              Error.new(:invalid_graph, "MERGE requires portable types for every source field")},
         true <-
           node.rows != [] or
             {:error, Error.new(:invalid_graph, "MERGE requires at least one source row")},
         {:ok, source} <-
           compile_source_rows(node.rows, source_fields, node.field_types, opts),
         {:ok, ownership} <-
           WriteCompiler.compile_predicate(
             node.sync_predicate,
             hd(node.rows).command
             |> WriteCompiler.predicate_opts(opts)
             |> Keyword.put(:predicate_relation_alias, "target"),
             length(source.params)
           ),
         {:ok, returning_fields} <- returning_fields(node.rows) do
      on = fn table ->
        Enum.map_join(identity_fields, " AND ", fn field ->
          source = "source.#{quote_identifier(field)}"

          # Only portable text needs the catalog type to preserve native string
          # equality. Casting other portable types can narrow the identity.
          # A connection-free preview retains its portable source types.
          source =
            case {fetch_value(node.field_types, field),
                  Map.fetch(Keyword.get(opts, :merge_identity_types, %{}), field)} do
              {portable, {:ok, type}} when portable in [:string, "string", :text, "text"] ->
                "CAST(#{source} AS #{type})"

              _ ->
                source
            end

          "#{table}.#{quote_identifier(field)} = #{source}"
        end)
      end

      {join, new?} = join(node, insert_rows, insert_fields, on)

      clauses =
        []
        |> add_update_clause(update_rows, update_fields, ownership.text)
        |> add_insert_clause(insert_rows, insert_fields, new?)
        |> add_delete_clause(node.delete_missing?, ownership.text)

      ownership_params =
        if update_rows != [] or node.delete_missing?, do: ownership.params, else: []

      {reference, reference_params} =
        reference_check(node.rows, length(source.params) + length(ownership_params))

      returning =
        [
          "source.#{quote_identifier(@row_id_column)} AS #{quote_identifier(@row_id_column)}",
          "merge_action() AS #{quote_identifier(@action_column)}"
        ] ++
          Enum.map(returning_fields, fn field ->
            "target.#{quote_identifier(field)} AS #{quote_identifier(field)}"
          end) ++ reference

      columns = [@row_id_column, @existing_column | source_fields]

      {:ok,
       %{
         text:
           "MERGE INTO #{quote_relation(node.relation)} AS target " <>
             "USING (VALUES #{source.text}) AS source (#{Enum.map_join(columns, ", ", &quote_identifier/1)}) " <>
             "ON #{join} #{Enum.join(clauses, " ")} RETURNING #{Enum.join(returning, ", ")}",
         params: source.params ++ ownership_params ++ reference_params,
         metadata: %{
           strategy: :merge,
           node_id: node.id,
           source_rows: length(node.rows),
           returning_fields: returning_fields
         }
       }}
    else
      {:error, _} = error -> error
    end
  end

  # Several new rows alone join no stored one: such a join keeps the order of the source.
  # A row with an identity is then new if no stored row has it.
  defp join(%Node{rows: rows, delete_missing?: false} = node, [_, _ | _] = rows, fields, on) do
    if Enum.all?(node.identity_fields, &(to_string(&1) in fields)) do
      {"FALSE",
       " AND NOT EXISTS (SELECT 1 FROM #{quote_relation(node.relation)} AS stored WHERE #{on.("stored")})"}
    else
      {"FALSE", ""}
    end
  end

  defp join(_node, _insert_rows, _fields, on), do: {on.("target"), ""}

  @spec merge_results(Node.t(), map()) ::
          {:ok, {map(), non_neg_integer()}} | {:error, Error.t()}
  def merge_results(%Node{} = node, %{rows: rows, columns: columns} = query_result) do
    mapped_rows = Enum.map(rows || [], &Map.new(Enum.zip(columns || [], &1)))

    source_rows =
      Enum.reject(mapped_rows, fn row -> is_nil(fetch_value(row, @row_id_column)) end)

    returned_ids = Enum.map(source_rows, &to_string(fetch_value(&1, @row_id_column)))
    expected_ids = Enum.map(node.rows, & &1.id)

    applied? = Enum.sort(returned_ids) == Enum.sort(expected_ids)
    fits? = Enum.all?(source_rows, &(Map.get(&1, @reference_column, true) == true))

    if applied? and fits? do
      results =
        Map.new(node.rows, fn row ->
          returned =
            Enum.find(source_rows, &(to_string(fetch_value(&1, @row_id_column)) == row.id))

          action = fetch_value(returned, @action_column)

          data =
            returned
            |> Map.drop([@row_id_column, @action_column, @reference_column])

          {row.id,
           %Result{
             operation: normalize_merge_action(action, row.command.operation),
             affected_rows: 1,
             rows: [data],
             metadata: %{dialect: :postgresql, strategy: :merge}
           }}
        end)

      affected = Map.get(query_result, :num_rows, length(mapped_rows))
      {:ok, {results, affected}}
    else
      if applied?,
        do: ReferenceGuards.refused(),
        else: unapplied(node, expected_ids, returned_ids)
    end
  end

  defp unapplied(node, expected_ids, returned_ids) do
    {:error,
     Error.new(:cardinality_mismatch, "MERGE did not apply every submitted graph row",
       details: %{expected_row_ids: expected_ids, actual_row_ids: returned_ids, node: node.id}
     )}
  end

  @doc false
  # Locks the stored rows of a node before its MERGE, or nil when nothing needs that
  # (`SelectoDBPostgreSQL.WriteCompiler.compile_lock/2`).
  def compile_lock(%Node{rows: rows} = node, opts) do
    updates = for %{command: %{operation: :update} = command} <- rows, do: command

    if Enum.any?(updates, &ReferenceConditions.waits?/1),
      do: WriteCompiler.compile_lock(%{hd(updates) | predicate: node.sync_predicate}, opts),
      else: {:ok, nil}
  end

  defp preview_node(node, server_major, results, opts) do
    if merge_eligible?(node, server_major) do
      node
      |> merge_parts()
      |> Enum.reduce_while({:ok, [], true}, fn part, {:ok, statements, true} ->
        case preview_part(part, results, opts) do
          {:ok, added} -> {:cont, {:ok, statements ++ added, true}}
          {:error, _} = error -> {:halt, error}
        end
      end)
    else
      with {:ok, statements} <- preview_rows(node, results, opts), do: {:ok, statements, false}
    end
  end

  defp preview_part(%Node{rows: []} = node, results, opts), do: preview_rows(node, results, opts)

  defp preview_part(node, _results, opts) do
    with {:ok, statement} <- compile_merge(node, opts), do: {:ok, [statement]}
  end

  defp preview_rows(node, results, opts) do
    with {:ok, commands} <- fallback_commands(node, results),
         do: compile_commands(commands, fallback_options(node, opts))
  end

  defp fallback_commands(%Node{strategy: :ordered} = node, _results),
    do: {:ok, Enum.map(node.rows, & &1.command)}

  defp fallback_commands(%Node{strategy: :sync} = node, _results) do
    row_results =
      node
      |> Materializer.symbolic_results()
      |> Map.new(fn {{_node_id, row_id}, result} -> {row_id, result} end)

    with {:ok, cleanup} <- Materializer.delete_missing_command(node, row_results) do
      commands = Enum.map(node.rows, & &1.command)
      {:ok, if(is_nil(cleanup), do: commands, else: commands ++ [cleanup])}
    end
  end

  defp compile_commands(commands, opts) do
    Enum.reduce_while(commands, {:ok, []}, fn command, {:ok, statements} ->
      case WriteCompiler.compile(command, opts) do
        {:ok, statement} -> {:cont, {:ok, statements ++ [statement]}}
        {:error, _} = error -> {:halt, error}
      end
    end)
  end

  defp merge_row_eligible?(%Row{command: %Command{} = command} = row, node) do
    no_guards? = Map.get(command.metadata, :foreign_key_guards, []) == []

    # A row with a post-image re-read or a bound-scope contract runs through the ordered
    # fallback, which applies them; MERGE applies none.
    unbound? =
      not Map.has_key?(command.metadata, :post_image) and
        Map.get(command.metadata, :bound_scope) != true

    command.operation in [:insert, :update] and no_guards? and unbound? and
      command.returning != :all and
      (command.operation == :insert or governed_update_predicate?(row, node))
  end

  defp governed_update_predicate?(row, node) do
    identity = Map.get(row.metadata, :identity, %{})

    identity_predicates =
      Enum.map(node.identity_fields, fn field ->
        {:eq, {:field, field}, {:literal, fetch_value(identity, field)}}
      end)

    actual = row.command.predicate |> flatten_and() |> canonical_predicates()

    expected =
      [node.sync_predicate | identity_predicates]
      |> Enum.flat_map(&flatten_and/1)
      |> canonical_predicates()

    actual == expected
  end

  defp commands_by_operation(rows),
    do: rows |> Enum.map(& &1.command) |> Enum.group_by(& &1.operation)

  # Whether each written row meets the conditions of its reference: one column for all
  # rows, whose check depends on whether the row is updated or inserted.
  defp reference_check(rows, offset) do
    commands = commands_by_operation(rows)

    {checks, {params, _offset}} =
      Enum.map_reduce([:update, :insert], {[], offset}, fn operation, {params, offset} ->
        with [command | _] <- Map.get(commands, operation, []),
             {text, added} <-
               ReferenceConditions.row(
                 command,
                 SelectoDBPostgreSQL.Adapter,
                 &WriteCompiler.guard_tenant/3,
                 offset: offset,
                 as: "target"
               ) do
          {text, {params ++ added, offset + length(added)}}
        else
          _no_check -> {nil, {params, offset}}
        end
      end)

    case checks do
      [nil, nil] ->
        {[], []}

      [update, insert] ->
        {[
           "CASE WHEN source.#{quote_identifier(@existing_column)} THEN #{update || "TRUE"} " <>
             "ELSE #{insert || "TRUE"} END AS #{quote_identifier(@reference_column)}"
         ], params}
    end
  end

  defp uniform_assignments?(rows) do
    rows
    |> commands_by_operation()
    |> Enum.all?(fn {_operation, commands} ->
      commands
      |> Enum.map(fn command ->
        Enum.map(command.assignments, &to_string(&1.field)) |> Enum.sort()
      end)
      |> Enum.uniq()
      |> length() == 1
    end)
  end

  defp merge_types_available?(node) do
    fields =
      Enum.uniq(Enum.map(node.identity_fields, &to_string/1) ++ all_assignment_fields(node.rows))

    Enum.all?(fields, fn field ->
      not is_nil(WriteCompiler.portable_cast(fetch_value(node.field_types, field)))
    end)
  end

  # A name may be an atom or text; a value stays what it is.
  defp canonical_predicates(predicates),
    do: predicates |> Enum.map(&inspect(field_names(&1))) |> Enum.sort()

  defp field_names({:field, field}) when is_atom(field), do: {:field, Atom.to_string(field)}
  defp field_names({:literal, _value} = literal), do: literal

  defp field_names(predicate) when is_tuple(predicate),
    do: predicate |> Tuple.to_list() |> Enum.map(&field_names/1) |> List.to_tuple()

  defp field_names(predicate), do: predicate

  defp flatten_and({:and, predicates}), do: Enum.flat_map(predicates, &flatten_and/1)
  defp flatten_and(nil), do: []
  defp flatten_and(predicate), do: [predicate]

  defp compile_source_rows(rows, fields, field_types, opts) do
    types = [:string, :boolean] ++ Enum.map(fields, &fetch_value(field_types, &1))

    rows
    |> Enum.reduce_while({:ok, [], [], 0}, fn row, {:ok, sql_rows, params, offset} ->
      values =
        [row.id, row.command.operation == :update] ++ Enum.map(fields, &source_value(row, &1))

      case compile_source_values(Enum.zip(values, types), opts, offset) do
        {:ok, texts, row_params} ->
          {:cont,
           {:ok, sql_rows ++ ["(" <> Enum.join(texts, ", ") <> ")"], params ++ row_params,
            offset + length(row_params)}}

        {:error, _} = error ->
          {:halt, error}
      end
    end)
    |> case do
      {:ok, sql_rows, params, _offset} ->
        {:ok, %{text: Enum.join(sql_rows, ", "), params: params}}

      error ->
        error
    end
  end

  defp compile_source_values(values_and_types, opts, offset) do
    Enum.reduce_while(values_and_types, {:ok, [], [], offset}, fn {value, type},
                                                                  {:ok, texts, params, next} ->
      case WriteCompiler.compile_value(normalize_source_value(value), opts, next) do
        {:ok, compiled} ->
          text = cast_source_parameter(compiled, type)

          {:cont,
           {:ok, texts ++ [text], params ++ compiled.params, next + length(compiled.params)}}

        {:error, _} = error ->
          {:halt, error}
      end
    end)
    |> case do
      {:ok, texts, params, _next} -> {:ok, texts, params}
      error -> error
    end
  end

  defp cast_source_parameter(%{params: [], text: text}, _type), do: text

  defp cast_source_parameter(compiled, type),
    do: compiled.text <> WriteCompiler.portable_cast(type)

  defp normalize_source_value({kind, _} = value) when kind in [:literal, :context, :field],
    do: value

  defp normalize_source_value(value), do: {:literal, value}

  defp source_value(row, field) do
    identity = Map.get(row.metadata, :identity, %{})

    case fetch_result_value(identity, field) do
      {:ok, value} ->
        value

      :error ->
        case Enum.find(row.command.assignments, &(to_string(&1.field) == to_string(field))) do
          %{value: value} -> value
          nil -> nil
        end
    end
  end

  defp assignment_fields([]), do: []

  defp assignment_fields([row | _]),
    do: Enum.map(row.command.assignments, &to_string(&1.field))

  defp all_assignment_fields(rows) do
    rows
    |> Enum.flat_map(fn row ->
      Enum.map(row.command.assignments, fn assignment -> to_string(assignment.field) end)
    end)
    |> Enum.uniq()
  end

  defp add_update_clause(clauses, [], _fields, _ownership), do: clauses

  defp add_update_clause(clauses, _rows, fields, ownership) do
    set =
      Enum.map_join(fields, ", ", fn field ->
        "#{quote_identifier(field)} = source.#{quote_identifier(field)}"
      end)

    clauses ++
      [
        "WHEN MATCHED AND source.#{quote_identifier(@existing_column)} AND #{ownership} " <>
          "THEN UPDATE SET #{set}",
        "WHEN MATCHED THEN DO NOTHING"
      ]
  end

  defp add_insert_clause(clauses, [], _fields, _new?), do: clauses

  defp add_insert_clause(clauses, _rows, fields, new?) do
    columns = Enum.map_join(fields, ", ", &quote_identifier/1)
    values = Enum.map_join(fields, ", ", &("source." <> quote_identifier(&1)))

    clauses ++
      [
        "WHEN NOT MATCHED AND source.#{quote_identifier(@existing_column)} = FALSE#{new?} " <>
          "THEN INSERT (#{columns}) VALUES (#{values})"
      ]
  end

  defp add_delete_clause(clauses, true, ownership),
    do: clauses ++ ["WHEN NOT MATCHED BY SOURCE AND #{ownership} THEN DELETE"]

  defp add_delete_clause(clauses, false, _ownership), do: clauses

  defp returning_fields(rows) do
    fields =
      rows |> Enum.flat_map(&command_returning_fields(&1.command)) |> Enum.uniq_by(&to_string/1)

    {:ok, fields}
  end

  defp command_returning_fields(%Command{returning: :all}), do: []
  defp command_returning_fields(%Command{returning: :none}), do: []
  defp command_returning_fields(%Command{returning: fields}) when is_list(fields), do: fields

  defp fetch_result_value(map, field) when is_map(map) do
    case Enum.find(map, fn {key, _value} -> to_string(key) == to_string(field) end) do
      {_key, value} -> {:ok, value}
      nil -> :error
    end
  end

  defp fetch_value(nil, _field), do: nil

  defp fetch_value(map, field) do
    case fetch_result_value(map, field) do
      {:ok, value} -> value
      :error -> nil
    end
  end

  defp normalize_merge_action(action, _fallback) when action in ["INSERT", "insert"], do: :insert
  defp normalize_merge_action(action, _fallback) when action in ["UPDATE", "update"], do: :update
  defp normalize_merge_action(_action, fallback), do: fallback

  defp quote_relation(relation) do
    relation |> to_string() |> String.split(".") |> Enum.map_join(".", &quote_identifier/1)
  end

  defp quote_identifier(identifier), do: SelectoDBPostgreSQL.Adapter.sql_name(identifier)
end
