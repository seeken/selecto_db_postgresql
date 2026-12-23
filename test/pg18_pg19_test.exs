defmodule SelectoDBPostgreSQL.PG18PG19Test do
  use ExUnit.Case, async: true

  alias Selecto.Write.Command
  alias SelectoDBPostgreSQL.PG18

  describe "PG 18+ RETURNING OLD/NEW audit diffs (SEL-315)" do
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
