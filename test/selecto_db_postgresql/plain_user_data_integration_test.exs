defmodule SelectoDBPostgreSQL.PlainUserDataIntegrationTest do
  use ExUnit.Case, async: false

  alias Selecto.Write.{CandidateRequest, CandidateState, Command, Graph}
  alias Selecto.Write.Graph.{Node, Row}
  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres

  setup do
    {:ok, connection} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
    Process.unlink(connection)
    on_exit(fn -> if Process.alive?(connection), do: GenServer.stop(connection) end)

    for sql <- [
          "CREATE EXTENSION IF NOT EXISTS citext",
          "CREATE TEMP TABLE plain_parents (code citext PRIMARY KEY, tenant citext, note text)",
          "CREATE TEMP TABLE plain_children (id integer PRIMARY KEY, parent_code citext REFERENCES plain_parents(code))",
          "INSERT INTO plain_parents VALUES ('Parent', 'Tenant', 'before')"
        ] do
      assert {:ok, _} = Adapter.execute(connection, sql, [], [])
    end

    %{connection: connection}
  end

  test "citext foreign-key guards accept the same case variants as reads and the real FK", %{
    connection: c
  } do
    # Establish the native FK result independently of the guard.
    assert {:ok, _} =
             Adapter.execute(c, "INSERT INTO plain_children VALUES (0, 'PARENT')", [], [])

    domain = %{
      name: "Plain parent",
      source: %{
        source_table: "plain_parents",
        primary_key: :code,
        fields: [:code],
        redact_fields: [],
        columns: %{code: %{type: :string}},
        associations: %{}
      },
      schemas: %{},
      joins: %{}
    }

    assert {:ok, {[["Parent"]], _, _}} =
             domain
             |> Selecto.configure!(c, adapter: Adapter, validate: false)
             |> Selecto.select(["code"])
             |> Selecto.filter({"code", "PARENT"})
             |> Selecto.execute()

    guard = %{field: :parent_code, relation: "pg_temp.plain_parents", target_field: :code}

    for {guard, id} <- [
          {guard, 1},
          {Map.merge(guard, %{tenant_field: :tenant, tenant_value: "TENANT"}), 2}
        ],
        operation <- [:insert, :update, :upsert] do
      assignments = [%{field: :parent_code, value: {:literal, "PARENT"}}]

      assignments =
        if operation == :update,
          do: assignments,
          else: [%{field: :id, value: {:literal, id}} | assignments]

      {:ok, command} =
        Command.new(%{
          operation: operation,
          relation: "pg_temp.plain_children",
          assignments: assignments,
          predicate: if(operation == :update, do: {:eq, {:field, :id}, {:literal, id}}),
          expected_cardinality: {:exactly, 1},
          metadata: %{
            foreign_key_guards: [guard],
            conflict_target: [:id],
            upsert_update_fields: [:parent_code]
          }
        })

      assert {:ok, %{affected_rows: 1}} = Adapter.execute_write_unsafe(c, command)
    end

    assert {:ok, %{rows: [[0, "PARENT"], [1, "PARENT"], [2, "PARENT"]]}} =
             Adapter.execute(c, "SELECT id, parent_code FROM plain_children ORDER BY id", [], [])
  end

  test "candidate child lookup uses native citext equality with its locked parent", %{
    connection: c
  } do
    assert {:ok, _} =
             Adapter.execute(c, "INSERT INTO plain_children VALUES (1, 'PARENT')", [], [])

    {:ok, parent} =
      Command.new(%{
        operation: :update,
        relation: "pg_temp.plain_parents",
        assignments: [%{field: :note, value: {:literal, "after"}}],
        predicate: {:eq, {:field, :code}, {:literal, "parent"}},
        expected_cardinality: {:exactly, 1}
      })

    request = %CandidateRequest{
      operation: :update,
      representation: :delta,
      relationship: "children",
      path: [:children],
      parent_command: parent,
      parent_key: :code,
      child_relation: "pg_temp.plain_children",
      child_key: :parent_code,
      identity_fields: ["id"],
      fields: ["id", "parent_code"],
      max_rows: 10
    }

    assert {:ok, %{affected_rows: 1}} =
             Adapter.execute_prepared_write_unsafe(c, fn loader ->
               assert {:ok,
                       %CandidateState{
                         complete?: true,
                         protection: :locked,
                         rows: [%{"id" => 1, "parent_code" => "PARENT"}]
                       }} = loader.(request)

               {:ok, parent, %{}}
             end)
  end

  test "sync MERGE matches citext identities before update, insert and missing-row cleanup", %{
    connection: c
  } do
    {:ok, major} = Adapter.server_version_major(c)

    assert {:ok, _} =
             Adapter.execute(
               c,
               "INSERT INTO plain_parents VALUES ('Stale', 'Tenant', 'remove')",
               [],
               []
             )

    ownership = {:eq, {:field, :tenant}, {:literal, "TENANT"}}

    {:ok, update} =
      Command.new(%{
        operation: :update,
        relation: "pg_temp.plain_parents",
        assignments: [%{field: :note, value: {:literal, "after"}}],
        predicate: {:and, [ownership, {:eq, {:field, :code}, {:literal, "PARENT"}}]},
        returning: [:code, :note],
        expected_cardinality: {:exactly, 1}
      })

    {:ok, insert} =
      Command.new(%{
        operation: :insert,
        relation: "pg_temp.plain_parents",
        assignments: [
          %{field: :code, value: {:literal, "New"}},
          %{field: :tenant, value: {:literal, "TENANT"}},
          %{field: :note, value: {:literal, "inserted"}}
        ],
        returning: [:code, :note],
        expected_cardinality: {:exactly, 1}
      })

    node = %Node{
      id: "parents",
      path: [],
      relation: "pg_temp.plain_parents",
      strategy: :sync,
      identity_fields: [:code],
      field_types: %{code: :string, tenant: :string, note: :string},
      sync_predicate: ownership,
      delete_missing?: true,
      rows: [
        %Row{id: "0", path: [0], command: update, metadata: %{identity: %{code: "PARENT"}}},
        %Row{id: "1", path: [1], command: insert, metadata: %{identity: %{code: "New"}}}
      ]
    }

    {:ok, graph} = Graph.new([node], {"parents", "0"})
    assert {:ok, result} = Adapter.execute_write_unsafe(c, graph)

    assert result.metadata.node_strategies["parents"] ==
             if(major >= 17, do: :merge, else: :ordered_fallback)

    assert {:ok, %{rows: [["New", "inserted"], ["Parent", "after"]]}} =
             Adapter.execute(c, "SELECT code, note FROM plain_parents ORDER BY code", [], [])

    # On PostgreSQL 17+, an insert carrying an existing identity matches ON
    # but cannot take the UPDATE clause, so MERGE reports an unapplied-row
    # mismatch. PostgreSQL 14-16's ordered INSERT raises the unique constraint.
    # Both paths roll back the entire graph.
    insert = %{
      insert
      | assignments: [
          %{field: :code, value: {:literal, "PARENT"}},
          %{field: :tenant, value: {:literal, "TENANT"}},
          %{field: :note, value: {:literal, "duplicate"}}
        ]
    }

    node = %{
      node
      | delete_missing?: false,
        rows: [
          %Row{id: "0", path: [0], command: insert, metadata: %{identity: %{code: "PARENT"}}}
        ]
    }

    {:ok, graph} = Graph.new([node], {"parents", "0"})
    expected_error = if major >= 17, do: :cardinality_mismatch, else: :native_constraint_violation
    assert {:error, %{type: ^expected_error}} = Adapter.execute_write_unsafe(c, graph)

    assert {:ok, %{rows: [["New", "inserted"], ["Parent", "after"]]}} =
             Adapter.execute(c, "SELECT code, note FROM plain_parents ORDER BY code", [], [])
  end

  test "char(n) sync identities update the full value without cleanup", %{connection: c} do
    assert_string_identity_sync(c, false)
  end

  test "char(n) sync identities update the full value with delete-missing", %{connection: c} do
    assert_string_identity_sync(c, true)
  end

  test "decimal identities do not round into an integer row", %{connection: c} do
    assert_non_string_identity_mismatch(c, "integer", "2", :decimal, Decimal.new("1.6"))
  end

  test "datetime identities do not discard time to match a date row", %{connection: c} do
    assert_non_string_identity_mismatch(
      c,
      "date",
      "'2026-12-04'",
      :datetime,
      ~N[2026-12-04 12:34:56]
    )
  end

  test "float identities do not narrow into a real row", %{connection: c} do
    assert_non_string_identity_mismatch(c, "real", "1", :float, 1.00000001)
  end

  test "integer identities outside int4 range remain unmatched", %{connection: c} do
    assert_non_string_identity_mismatch(c, "integer", "2", :integer, 3_000_000_000)
  end

  test "mixed sync rejects an insert matching a case variant of an existing citext identity", %{
    connection: c
  } do
    assert_mixed_insert_mismatch(c, "PARENT")
  end

  test "mixed sync rejects an insert matching the exact existing citext identity", %{
    connection: c
  } do
    assert_mixed_insert_mismatch(c, "Parent")
  end

  defp assert_mixed_insert_mismatch(c, insert_code) do
    for sql <- [
          "ALTER TABLE plain_parents ADD COLUMN extra text",
          "UPDATE plain_parents SET extra = 'keep'",
          "INSERT INTO plain_parents VALUES ('Other', 'Tenant', 'o', 'okeep')"
        ] do
      assert {:ok, _} = Adapter.execute(c, sql, [], [])
    end

    ownership = {:eq, {:field, :tenant}, {:literal, "TENANT"}}

    {:ok, update} =
      Command.new(%{
        operation: :update,
        relation: "pg_temp.plain_parents",
        assignments: [
          %{field: :note, value: {:literal, "upd"}},
          %{field: :extra, value: {:literal, "upd-extra"}}
        ],
        predicate: {:and, [ownership, {:eq, {:field, :code}, {:literal, "Other"}}]},
        returning: [:code, :note],
        expected_cardinality: {:exactly, 1}
      })

    {:ok, insert} =
      Command.new(%{
        operation: :insert,
        relation: "pg_temp.plain_parents",
        assignments: [
          %{field: :code, value: {:literal, insert_code}},
          %{field: :tenant, value: {:literal, "TENANT"}},
          %{field: :note, value: {:literal, "hijack"}}
        ],
        returning: [:code, :note],
        expected_cardinality: {:exactly, 1}
      })

    node = %Node{
      id: "parents",
      path: [],
      relation: "pg_temp.plain_parents",
      strategy: :sync,
      identity_fields: [:code],
      field_types: %{code: :string, tenant: :string, note: :string, extra: :string},
      sync_predicate: ownership,
      delete_missing?: true,
      rows: [
        %Row{id: "0", path: [0], command: update, metadata: %{identity: %{code: "Other"}}},
        %Row{id: "1", path: [1], command: insert, metadata: %{identity: %{code: insert_code}}}
      ]
    }

    {:ok, graph} = Graph.new([node], {"parents", "0"})
    {:ok, major} = Adapter.server_version_major(c)

    # Exercise the 14-16 ordered dispatch on this server as well as native MERGE.
    # Ordered INSERT reports the unique constraint; MERGE reports an unapplied row.
    for server_major <- [14, 15, 16, major] do
      assert {:error, error} =
               Adapter.execute_write_unsafe(c, graph, server_version_major: server_major)

      if server_major >= 17 do
        assert error.type == :cardinality_mismatch
        assert error.details.actual_row_ids == ["0"]
        assert error.details.expected_row_ids == ["0", "1"]
      else
        assert error.type == :native_constraint_violation
      end

      assert {:ok, %{rows: [["Other", "o", "okeep"], ["Parent", "before", "keep"]]}} =
               Adapter.execute(
                 c,
                 "SELECT code, note, extra FROM plain_parents ORDER BY code",
                 [],
                 []
               )
    end
  end

  defp assert_non_string_identity_mismatch(c, column_type, stored, type, identity) do
    for sql <- [
          "CREATE TEMP TABLE plain_numbers (code #{column_type} PRIMARY KEY, tenant text, note text)",
          "INSERT INTO plain_numbers VALUES (#{stored}, 'TENANT', 'before')"
        ] do
      assert {:ok, _} = Adapter.execute(c, sql, [], [])
    end

    graph = sync_update_graph("pg_temp.plain_numbers", type, identity, true)

    assert {:error, %{type: :cardinality_mismatch}} = Adapter.execute_write_unsafe(c, graph)

    # The unmatched source must roll back missing-row cleanup as well.
    assert {:ok, %{rows: [["before"]]}} =
             Adapter.execute(c, "SELECT note FROM plain_numbers", [], [])
  end

  defp assert_string_identity_sync(c, delete_missing?) do
    for sql <- [
          "CREATE TEMP TABLE plain_chars (code char(3) PRIMARY KEY, tenant text, note text)",
          "INSERT INTO plain_chars VALUES ('A', 'TENANT', 'single'), ('ABC', 'TENANT', 'before')",
          "CREATE DOMAIN pg_temp.plain_code AS citext CHECK (length(VALUE) < 10)",
          "CREATE TEMP TABLE plain_domains (code pg_temp.plain_code PRIMARY KEY, tenant text, note text)",
          "INSERT INTO plain_domains VALUES ('Abc', 'TENANT', 'before')",
          "CREATE TYPE pg_temp.plain_mood AS ENUM ('ok', 'sad')",
          "CREATE TEMP TABLE plain_enums (code pg_temp.plain_mood PRIMARY KEY, tenant text, note text)",
          "INSERT INTO plain_enums VALUES ('ok', 'TENANT', 'before')"
        ] do
      assert {:ok, _} = Adapter.execute(c, sql, [], [])
    end

    for {table, identity, type} <- [
          {"plain_chars", "ABC", :string},
          {"plain_domains", "ABC", :text},
          {"plain_enums", "ok", :string}
        ] do
      graph = sync_update_graph("pg_temp." <> table, type, identity, delete_missing?)
      assert {:ok, result} = Adapter.execute_write_unsafe(c, graph)
      {:ok, major} = Adapter.server_version_major(c)

      assert result.metadata.node_strategies["identity"] ==
               if(major >= 17, do: :merge, else: :ordered_fallback)

      expected =
        case table do
          "plain_chars" when not delete_missing? -> [["A", "single"], ["ABC", "after"]]
          "plain_chars" -> [["ABC", "after"]]
          "plain_domains" -> [["Abc", "after"]]
          "plain_enums" -> [["ok", "after"]]
        end

      assert {:ok, %{rows: ^expected}} =
               Adapter.execute(c, "SELECT code::text, note FROM #{table} ORDER BY code", [], [])
    end
  end

  defp sync_update_graph(relation, type, identity, delete_missing?) do
    ownership = {:eq, {:field, :tenant}, {:literal, "TENANT"}}

    {:ok, update} =
      Command.new(%{
        operation: :update,
        relation: relation,
        assignments: [%{field: :note, value: {:literal, "after"}}],
        predicate: {:and, [ownership, {:eq, {:field, :code}, {:literal, identity}}]},
        returning: [:code, :note],
        expected_cardinality: {:exactly, 1}
      })

    node = %Node{
      id: "identity",
      path: [],
      relation: relation,
      strategy: :sync,
      identity_fields: [:code],
      field_types: %{code: type, tenant: :string, note: :string},
      sync_predicate: ownership,
      delete_missing?: delete_missing?,
      rows: [%Row{id: "0", path: [0], command: update, metadata: %{identity: %{code: identity}}}]
    }

    {:ok, graph} = Graph.new([node], {"identity", "0"})
    graph
  end
end
