defmodule SelectoDBPostgreSQL.PG18PG19Test do
  use ExUnit.Case, async: true

  alias Selecto.Write.{Command, Error}
  alias SelectoDBPostgreSQL.PG18

  describe "PG 18+ RETURNING OLD/NEW audit diffs (SEL-315)" do
    test "refuses a command whose checks the statement would not carry" do
      cmd = %Command{
        operation: :update,
        relation: "orders",
        assignments: [%{field: "status", value: {:literal, "shipped"}}],
        predicate: {:eq, {:field, "id"}, {:literal, 42}}
      }

      governed = [
        post_image: %{predicate: {:eq, {:field, "tenant_id"}, {:literal, 7}}},
        query_enforcement: %{version: 1},
        bound_scope: true,
        tenant_fields: ["tenant_id"],
        insert_admission: %{policy: :any},
        foreign_key_guards: [%{field: "customer_id"}],
        reference_only: true
      ]

      for server_major <- [17, 18], fields <- [["status"], []] do
        compile = &PG18.compile_write_with_diff(&1, fields, [server_major: server_major] ++ &2)

        for {key, value} <- governed do
          assert {key, {:error, %Error{type: :ungoverned_write}}} =
                   {key, compile.(%{cmd | metadata: %{key => value}}, [])}
        end

        assert {:error, %Error{type: :ungoverned_write}} = compile.(cmd, authorization: :any)

        # Metadata that asks for no check.
        assert {:ok, _} = compile.(%{cmd | metadata: %{tenant_fields: [], field_types: %{}}}, [])
      end
    end

    test "refuses the command of a governed update that is limited to a tenant" do
      domain = %{
        name: "Orders",
        source: %{
          source_table: "orders",
          primary_key: :id,
          tenant_field: :tenant_id,
          fields: [:id, :tenant_id, :status],
          redact_fields: [],
          columns: %{
            id: %{type: :integer},
            tenant_id: %{type: :integer},
            status: %{type: :string}
          },
          associations: %{}
        },
        schemas: %{},
        joins: %{},
        writes: %{operations: %{update: %{enabled: true}}, fields: %{status: %{updatable: true}}}
      }

      assert {:ok, command, _context} =
               domain
               |> SelectoUpdato.new()
               |> SelectoUpdato.update(%{status: "shipped"})
               |> SelectoUpdato.filter({"id", 42})
               |> SelectoUpdato.PortableCommand.compile(tenant_id: 7)

      assert {:error, %Error{type: :ungoverned_write}} =
               PG18.compile_write_with_diff(command, ["status"], server_major: 18)
    end

    test "gates RETURNING OLD/NEW behind server_major >= 18" do
      cmd = %Command{
        operation: :update,
        relation: "orders",
        assignments: [%{field: "status", value: {:literal, "shipped"}}],
        predicate: {:eq, {:field, "id"}, {:literal, 42}},
        returning: ["id"]
      }

      assert {:ok, res17} =
               PG18.compile_write_with_diff(cmd, ["status", "total_cents"], server_major: 17)

      refute res17.used_old_new?
      refute res17.statement.text =~ "OLD."

      assert {:ok, res18} =
               PG18.compile_write_with_diff(cmd, ["status", "total_cents"], server_major: 18)

      assert res18.used_old_new?
      assert res18.statement.text =~ ~s(OLD."status" AS "__selecto_old_status")
      assert res18.statement.text =~ ~s(NEW."status" AS "__selecto_new_status")
      assert res18.statement.text =~ ~s(OLD."total_cents" AS "__selecto_old_total_cents")
      assert res18.statement.text =~ ~s(NEW."total_cents" AS "__selecto_new_total_cents")

      diff =
        PG18.extract_row_diff(
          %{
            "__selecto_old_status" => "open",
            "__selecto_new_status" => "shipped",
            "__selecto_old_total_cents" => 5000,
            "__selecto_new_total_cents" => 5000
          },
          ["status", "total_cents"]
        )

      assert diff == %{
               before: %{"status" => "open", "total_cents" => 5000},
               after: %{"status" => "shipped", "total_cents" => 5000},
               changed_fields: ["status"]
             }
    end
  end

  describe "PG 19 WAIT FOR LSN and pg_plan_advice (SEL-316)" do
    test "builds validated WAIT FOR LSN and rejects SQL injection" do
      assert {:error, _} = PG18.wait_for_lsn_sql("0/1757090", server_major: 18)

      assert {:ok, sql} =
               PG18.wait_for_lsn_sql("0/1757090",
                 server_major: 19,
                 mode: "standby_replay",
                 timeout_ms: 500,
                 no_throw: true
               )

      assert sql ==
               "WAIT FOR LSN '0/1757090' WITH (MODE 'standby_replay', TIMEOUT '500ms', NO_THROW)"

      assert {:error, _} = PG18.wait_for_lsn_sql("0/1'; DROP TABLE orders;--", server_major: 19)
      assert {:error, _} = PG18.wait_for_lsn_sql("0/1757090", server_major: 19, mode: "bad")
    end

    test "builds transaction-local pg_plan_advice set_config and rejects injection" do
      assert {:ok, %{text: sql, params: [advice]}} =
               PG18.plan_advice_sql("INDEX_SCAN(orders idx_orders_t_id)", is_local: true)

      assert sql == "SELECT set_config('pg_plan_advice.advice', $1, true)"
      assert advice == "INDEX_SCAN(orders idx_orders_t_id)"

      assert {:error, _} = PG18.plan_advice_sql("INDEX_SCAN(o i); DROP TABLE orders;")
    end
  end
end
