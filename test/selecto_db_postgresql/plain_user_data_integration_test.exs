Code.require_file("../support/wire_trace.exs", __DIR__)

defmodule SelectoDBPostgreSQL.PlainUserDataIntegrationTest do
  use ExUnit.Case, async: false

  alias Selecto.Write.{CandidateRequest, CandidateState, Command, Graph}
  alias Selecto.Write.Graph.{Node, Row}
  alias SelectoDBPostgreSQL.{Adapter, WireTrace}
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres

  setup_all do
    {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
    installed = "SELECT EXISTS (SELECT FROM pg_extension WHERE extname = 'citext')"
    {:ok, %{rows: [[installed?]]}} = Adapter.execute(admin, installed, [], [])

    unless installed? do
      {:ok, _} = Adapter.execute(admin, "CREATE EXTENSION citext", [], [])

      on_exit(fn ->
        {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
        # The last test's session may still be dropping its temporary tables.
        {:ok, _} = Adapter.execute(admin, "DROP EXTENSION citext CASCADE", [], [])
      end)
    end

    :ok
  end

  setup do
    {:ok, connection} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
    Process.unlink(connection)
    on_exit(fn -> if Process.alive?(connection), do: GenServer.stop(connection) end)

    for sql <- [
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
          {Map.merge(guard, %{tenant_field: :tenant, tenant_value: "Tenant"}), 2}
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

    # The tenant of the referenced row is compared exactly.
    {:ok, command} =
      Command.new(%{
        operation: :insert,
        relation: "pg_temp.plain_children",
        assignments: [
          %{field: :id, value: {:literal, 3}},
          %{field: :parent_code, value: {:literal, "PARENT"}}
        ],
        expected_cardinality: {:exactly, 1},
        metadata: %{
          foreign_key_guards: [
            Map.merge(guard, %{tenant_field: :tenant, tenant_value: "TENANT"})
          ]
        }
      })

    assert {:error, %{type: :cardinality_mismatch}} = Adapter.execute_write_unsafe(c, command)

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

  for path <- [:native, :fallback] do
    describe "#{path} graph identity comparisons" do
      @describetag graph_path: path

      setup %{connection: c} do
        {:ok, native_major} = Adapter.server_version_major(c)
        opts = if unquote(path) == :fallback, do: [server_version_major: 16], else: []
        %{graph_opts: opts, graph_major: Keyword.get(opts, :server_version_major, native_major)}
      end

      test "sync MERGE matches citext identities before update, insert and missing-row cleanup",
           %{
             connection: c,
             graph_opts: opts,
             graph_major: major
           } do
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
        assert {:ok, result} = Adapter.execute_write_unsafe(c, graph, opts)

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

        expected_error =
          if major >= 17, do: :cardinality_mismatch, else: :native_constraint_violation

        assert {:error, %{type: ^expected_error}} = Adapter.execute_write_unsafe(c, graph, opts)

        assert {:ok, %{rows: [["New", "inserted"], ["Parent", "after"]]}} =
                 Adapter.execute(c, "SELECT code, note FROM plain_parents ORDER BY code", [], [])
      end

      test "char(n) sync identities update the full value without cleanup", %{
        connection: c,
        graph_opts: opts
      } do
        assert_string_identity_sync(c, false, opts)
      end

      test "char(n) sync identities update the full value with delete-missing", %{
        connection: c,
        graph_opts: opts
      } do
        assert_string_identity_sync(c, true, opts)
      end

      test "decimal identities do not round into an integer row", %{
        connection: c,
        graph_opts: opts
      } do
        assert_identity_mismatch(c, "integer", "2", :decimal, Decimal.new("1.6"), opts)
      end

      test "datetime identities do not discard time to match a date row", %{
        connection: c,
        graph_opts: opts
      } do
        assert_identity_mismatch(
          c,
          "date",
          "'2026-12-04'",
          :datetime,
          ~N[2026-12-04 12:34:56],
          opts
        )
      end

      test "float identities do not narrow into a real row", %{connection: c, graph_opts: opts} do
        assert_identity_mismatch(c, "real", "1", :float, 1.00000001, opts)
      end

      test "integer identities outside int4 range remain unmatched", %{
        connection: c,
        graph_opts: opts
      } do
        assert_identity_mismatch(c, "integer", "2", :integer, 3_000_000_000, opts)
      end

      test "mixed sync rejects an insert matching a case variant of an existing citext identity",
           %{
             connection: c,
             graph_opts: opts
           } do
        assert_mixed_insert_mismatch(c, "PARENT", opts)
      end

      test "mixed sync rejects an insert matching the exact existing citext identity", %{
        connection: c,
        graph_opts: opts
      } do
        assert_mixed_insert_mismatch(c, "Parent", opts)
      end

      test "string identities do not discard time to match a date row", %{
        connection: c,
        graph_opts: opts
      } do
        assert_identity_mismatch(
          c,
          "date",
          "'2026-12-04'",
          :string,
          "2026-12-04 23:59",
          opts
        )
      end

      test "string identities do not round into a real row", %{connection: c, graph_opts: opts} do
        assert_identity_mismatch(c, "real", "1", :string, "1.00000001", opts)
      end

      test "string identities do not truncate to a name row", %{connection: c, graph_opts: opts} do
        stored = "'" <> String.duplicate("a", 63) <> "'"
        assert_identity_mismatch(c, "name", stored, :string, String.duplicate("a", 70), opts)
      end

      test "string identities keep lossless native uuid equality", %{
        connection: c,
        graph_opts: opts
      } do
        assert_identity_sync_cleanup(
          c,
          "uuid",
          ["'0a1b2c3d-0000-4000-8000-00000000000a'", "'0a1b2c3d-0000-4000-8000-00000000000b'"],
          :string,
          "0A1B2C3D-0000-4000-8000-00000000000A",
          [["0a1b2c3d-0000-4000-8000-00000000000a", "after"]],
          opts
        )
      end

      test "missing-row cleanup compares stored identities of a wider column type", %{
        connection: c,
        graph_opts: opts
      } do
        assert_identity_sync_cleanup(
          c,
          "numeric",
          ["2", "3"],
          :integer,
          2,
          [["2", "after"]],
          opts
        )
      end

      test "string identities do not take native inet equality", %{
        connection: c,
        graph_opts: opts
      } do
        assert_identity_mismatch(
          c,
          "inet",
          "'192.0.2.1'",
          :string,
          "192.0.2.1/32",
          opts
        )
      end
    end
  end

  defp assert_mixed_insert_mismatch(c, insert_code, opts) do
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
    for server_major <- Enum.uniq([14, 15, 16, Keyword.get(opts, :server_version_major, major)]) do
      {result, queries} =
        WireTrace.calls(fn ->
          Adapter.execute_write_unsafe(c, graph, server_version_major: server_major)
        end)

      assert {:error, error} = result
      assert Enum.count(queries, &String.contains?(&1, "selecto_guard_column_types")) == 1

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

  defp assert_identity_mismatch(c, column_type, stored, type, identity, opts) do
    for sql <- [
          "CREATE TEMP TABLE plain_numbers (code #{column_type} PRIMARY KEY, tenant text, note text)",
          "INSERT INTO plain_numbers VALUES (#{stored}, 'TENANT', 'before')"
        ] do
      assert {:ok, _} = Adapter.execute(c, sql, [], [])
    end

    graph = sync_update_graph("pg_temp.plain_numbers", type, identity, true)

    {:ok, prior_update} =
      Command.new(%{
        operation: :update,
        relation: "pg_temp.plain_parents",
        assignments: [%{field: :note, value: {:literal, "transient"}}],
        predicate: {:eq, {:field, :code}, {:literal, "Parent"}},
        returning: [:code],
        expected_cardinality: {:exactly, 1}
      })

    prior = %Node{
      id: "prior",
      path: [:prior],
      relation: "pg_temp.plain_parents",
      strategy: :ordered,
      rows: [%Row{id: "0", path: [], command: prior_update}]
    }

    {:ok, graph} = Graph.new([prior | graph.nodes], graph.root)

    assert {:ok, %{rows: before}} =
             Adapter.execute(c, "SELECT code::text, tenant, note FROM plain_numbers", [], [])

    {:ok, native_major} = Adapter.server_version_major(c)
    major = Keyword.get(opts, :server_version_major, native_major)
    {result, frames} = WireTrace.frames(fn -> Adapter.execute_write_unsafe(c, graph, opts) end)

    assert {:ok, %{rows: [["before"]]}} =
             Adapter.execute(c, "SELECT note FROM plain_parents", [], [])

    catalog_queries = Enum.count(frames, &String.contains?(&1, "selecto_guard_column_types"))
    assert catalog_queries == if(type == :string, do: 1, else: 0)

    # Read back the complete identity as well as the payload before checking
    # the refusal, so a wrong-row success leaves evidence of the changed row.
    assert {:ok, %{rows: ^before}} =
             Adapter.execute(c, "SELECT code::text, tenant, note FROM plain_numbers", [], [])

    if major < 17 do
      cast =
        %{
          decimal: "numeric",
          datetime: "timestamp",
          float: "float8",
          integer: "int8",
          string: "text"
        }[type]

      assert IO.iodata_to_binary(frames) =~ ~r/\bcode = \$\d+::#{cast}/
    end

    assert {:error, error} = result

    expected_error =
      if type == :string and column_type != "name",
        do: :execution_failed,
        else: :cardinality_mismatch

    assert error.type == expected_error, "#{inspect(error)} (server major #{major})"

    # On MERGE a mismatch rolls back missing-row cleanup. The fallback refuses
    # before cleanup. Both paths also roll back the earlier graph node above.
  end

  defp assert_identity_sync_cleanup(c, column_type, stored, type, identity, expected, opts) do
    values = Enum.map_join(stored, ", ", &"(#{&1}, 'TENANT', 'before')")

    for sql <- [
          "CREATE TEMP TABLE plain_cleanup (code #{column_type} PRIMARY KEY, tenant text, note text)",
          "INSERT INTO plain_cleanup VALUES #{values}"
        ] do
      assert {:ok, _} = Adapter.execute(c, sql, [], [])
    end

    graph = sync_update_graph("pg_temp.plain_cleanup", type, identity, true)
    {:ok, native_major} = Adapter.server_version_major(c)
    major = Keyword.get(opts, :server_version_major, native_major)

    assert {:ok, result} = Adapter.execute_write_unsafe(c, graph, opts)

    assert result.metadata.node_strategies["identity"] ==
             if(major >= 17, do: :merge, else: :ordered_fallback)

    assert {:ok, %{rows: ^expected}} =
             Adapter.execute(
               c,
               "SELECT code::text, note FROM plain_cleanup ORDER BY code",
               [],
               []
             )
  end

  defp assert_string_identity_sync(c, delete_missing?, opts) do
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
      {result, queries} = WireTrace.calls(fn -> Adapter.execute_write_unsafe(c, graph, opts) end)
      assert {:ok, result} = result
      assert Enum.count(queries, &String.contains?(&1, "selecto_guard_column_types")) == 1
      {:ok, native_major} = Adapter.server_version_major(c)
      major = Keyword.get(opts, :server_version_major, native_major)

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
