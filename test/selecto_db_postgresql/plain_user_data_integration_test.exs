defmodule SelectoDBPostgreSQL.PlainUserDataIntegrationTest do
  use ExUnit.Case, async: false

  alias Selecto.Write.{CandidateRequest, CandidateState, Command}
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
end
