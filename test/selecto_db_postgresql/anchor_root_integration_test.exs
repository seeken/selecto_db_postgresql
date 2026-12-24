defmodule SelectoDBPostgreSQL.AnchorRootIntegrationTest do
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions
  use ExUnit.Case, async: false

  alias Selecto.Error
  alias SelectoDBPostgreSQL.Adapter

  @moduletag :postgres

  setup do
    {:ok, connection} = Adapter.connect(ConnectionOptions.options())
    Process.unlink(connection)

    on_exit(fn ->
      if Process.alive?(connection), do: GenServer.stop(connection)
    end)

    execute!(connection, """
    CREATE TEMP TABLE selecto_anchor_orders (
      id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
      tenant_id integer NOT NULL,
      status text NOT NULL,
      version integer NOT NULL DEFAULT 1,
      update_count integer NOT NULL DEFAULT 0
    )
    """)

    execute!(connection, """
    CREATE OR REPLACE FUNCTION pg_temp.bump_anchor_order_updates()
    RETURNS trigger AS $$
    BEGIN
      NEW.update_count := OLD.update_count + 1;
      RETURN NEW;
    END;
    $$ LANGUAGE plpgsql
    """)

    execute!(connection, """
    CREATE TRIGGER trg_bump_anchor_order_updates
    BEFORE UPDATE ON selecto_anchor_orders
    FOR EACH ROW EXECUTE FUNCTION pg_temp.bump_anchor_order_updates()
    """)

    execute!(connection, """
    CREATE TEMP TABLE selecto_anchor_items (
      id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
      tenant_id integer NOT NULL,
      order_id bigint NOT NULL REFERENCES selecto_anchor_orders(id),
      sku text NOT NULL,
      quantity integer NOT NULL
    )
    """)

    execute!(connection, """
    CREATE TEMP TABLE selecto_anchor_audit (
      id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
      tenant_id integer NOT NULL,
      note text NOT NULL
    )
    """)

    %{connection: connection}
  end

  defp execute!(connection, sql, params \\ []) do
    assert {:ok, result} = Adapter.execute(connection, sql, params, [])
    result
  end

  defp order_domain(opts \\ []) do
    row_revision = Keyword.get(opts, :row_revision)

    item_domain = %{
      name: "selecto_anchor_items",
      source: %{
        source_table: "selecto_anchor_items",
        primary_key: :id,
        tenant_field: :tenant_id,
        fields: [:id, :tenant_id, :order_id, :sku, :quantity],
        redact_fields: [],
        columns: %{
          id: %{type: :integer},
          tenant_id: %{type: :integer},
          order_id: %{type: :integer},
          sku: %{type: :string},
          quantity: %{type: :integer}
        },
        associations: %{}
      },
      schemas: %{},
      joins: %{},
      writes: %{
        operations: %{
          insert: %{enabled: true, returning: :all},
          update: %{enabled: true, returning: :all},
          delete: %{enabled: true, returning: :none}
        },
        fields: %{
          sku: %{insertable: true, updatable: true, required_on: [:insert]},
          quantity: %{insertable: true, updatable: true, required_on: [:insert]},
          order_id: %{insertable: true, updatable: false},
          tenant_id: %{insertable: true, immutable: true, required_on: [:insert]}
        },
        scope: %{
          tenant: %{field: :tenant_id, required: true, satisfied_by: [:trusted_context]}
        }
      }
    }

    writes =
      %{
        operations: %{
          insert: %{enabled: true, returning: :all},
          update: %{enabled: true, returning: :all},
          delete: %{enabled: true, returning: :none}
        },
        fields: %{
          status: %{insertable: true, updatable: true},
          version: %{insertable: true, updatable: true},
          tenant_id: %{insertable: true, immutable: true, required_on: [:insert]}
        },
        scope: %{
          tenant: %{field: :tenant_id, required: true, satisfied_by: [:trusted_context]}
        },
        relationships: %{
          items: %{
            writable: true,
            cardinality: :many,
            ownership: :composition,
            domain: item_domain,
            parent_key: :id,
            child_key: :order_id,
            identity_fields: [:id],
            allowed_ops: [:insert, :update, :delete],
            write: %{modes: [:delta, :append_only]}
          }
        }
      }
      |> then(fn w ->
        if row_revision, do: Map.put(w, :row_revision, row_revision), else: w
      end)

    %{
      name: "selecto_anchor_orders",
      source: %{
        source_table: "selecto_anchor_orders",
        primary_key: :id,
        tenant_field: :tenant_id,
        fields: [:id, :tenant_id, :status, :version, :update_count],
        redact_fields: [],
        columns: %{
          id: %{type: :integer},
          tenant_id: %{type: :integer},
          status: %{type: :string},
          version: %{type: :integer},
          update_count: %{type: :integer}
        },
        associations: %{}
      },
      schemas: %{},
      joins: %{},
      writes: writes
    }
  end

  defp audit_domain do
    %{
      name: "selecto_anchor_audit",
      source: %{
        source_table: "selecto_anchor_audit",
        primary_key: :id,
        tenant_field: :tenant_id,
        fields: [:id, :tenant_id, :note],
        redact_fields: [],
        columns: %{
          id: %{type: :integer},
          tenant_id: %{type: :integer},
          note: %{type: :string}
        },
        associations: %{}
      },
      schemas: %{},
      joins: %{},
      writes: %{
        operations: %{
          insert: %{enabled: true, returning: :all}
        },
        fields: %{
          note: %{insertable: true, required_on: [:insert]},
          tenant_id: %{insertable: true, immutable: true, required_on: [:insert]}
        },
        scope: %{
          tenant: %{field: :tenant_id, required: true, satisfied_by: [:trusted_context]}
        }
      }
    }
  end

  test "executes child-only anchor update without firing parent UPDATE trigger", %{
    connection: connection
  } do
    %{rows: [[order_id]]} =
      execute!(
        connection,
        "INSERT INTO selecto_anchor_orders (tenant_id, status, version) VALUES ($1, $2, $3) RETURNING id",
        [7, "open", 1]
      )

    %{rows: [[item1_id]]} =
      execute!(
        connection,
        "INSERT INTO selecto_anchor_items (tenant_id, order_id, sku, quantity) VALUES ($1, $2, $3, $4) RETURNING id",
        [7, order_id, "SKU-A", 1]
      )

    %{rows: [[item2_id]]} =
      execute!(
        connection,
        "INSERT INTO selecto_anchor_items (tenant_id, order_id, sku, quantity) VALUES ($1, $2, $3, $4) RETURNING id",
        [7, order_id, "SKU-B", 2]
      )

    {:ok, engine} = Selecto.configure(order_domain(), connection, adapter: Adapter)
    engine = Selecto.with_tenant(engine, %{tenant_id: 7})

    op =
      SelectoUpdato.new(engine)
      |> SelectoUpdato.filter({:id, order_id})
      |> SelectoUpdato.anchor(%{
        items: %{
          create: [%{sku: "SKU-C", quantity: 4}],
          update: [%{id: item1_id, quantity: 9}],
          delete: [%{id: item2_id}]
        }
      })

    assert {:ok, preview} = SelectoUpdato.preview(op)
    assert [anchor_stmt | child_stmts] = preview.statements
    assert anchor_stmt.text =~ ~r/\ASELECT \* FROM selecto_anchor_orders WHERE .* FOR UPDATE\z/
    refute Enum.any?(preview.statements, &(&1.text =~ ~r/\AUPDATE selecto_anchor_orders/))
    assert length(child_stmts) == 3

    # Explicit returning list projects only the requested columns
    assert {:ok, narrow_preview} = op |> SelectoUpdato.returning([:id]) |> SelectoUpdato.preview()
    assert [narrow_anchor | _] = narrow_preview.statements
    assert narrow_anchor.text =~ ~r/\ASELECT id FROM selecto_anchor_orders WHERE .* FOR UPDATE\z/

    assert {:ok, result} = SelectoUpdato.execute(op)
    # 3 child mutations, 0 parent mutations
    assert result.affected_rows == 3

    # Parent UPDATE trigger MUST NOT have fired
    assert %{rows: [["open", 1, 0]]} =
             execute!(
               connection,
               "SELECT status, version, update_count FROM selecto_anchor_orders WHERE id = $1",
               [order_id]
             )

    assert %{rows: [["SKU-A", 9], ["SKU-C", 4]]} =
             execute!(
               connection,
               "SELECT sku, quantity FROM selecto_anchor_items WHERE order_id = $1 ORDER BY sku",
               [order_id]
             )
  end

  test "enforces row_revision and tenant isolation on anchor roots", %{connection: connection} do
    %{rows: [[order_id]]} =
      execute!(
        connection,
        "INSERT INTO selecto_anchor_orders (tenant_id, status, version) VALUES ($1, $2, $3) RETURNING id",
        [7, "open", 1]
      )

    domain = order_domain(row_revision: %{column: :version, required: true})

    {:ok, engine_t7} = Selecto.configure(domain, connection, adapter: Adapter)
    engine_t7 = Selecto.with_tenant(engine_t7, %{tenant_id: 7})

    {:ok, engine_t9} = Selecto.configure(domain, connection, adapter: Adapter)
    engine_t9 = Selecto.with_tenant(engine_t9, %{tenant_id: 9})

    # Read current revision token
    assert {:ok, {_rows, _cols, _aliases}, %{row_revisions: [token]}} =
             engine_t7
             |> Selecto.select(["id", "status"])
             |> Selecto.filter([{"id", order_id}])
             |> Selecto.execute_with_metadata()

    # Missing required revision refuses before writing children
    op_missing =
      SelectoUpdato.new(engine_t7)
      |> SelectoUpdato.filter({:id, order_id})
      |> SelectoUpdato.anchor(%{items: %{create: [%{sku: "NO-REV", quantity: 1}]}})

    assert {:error, %Error{code: :row_revision_required}} = SelectoUpdato.execute(op_missing)

    # Valid revision succeeds without updating parent
    op_valid =
      SelectoUpdato.new(engine_t7)
      |> SelectoUpdato.filter({:id, order_id})
      |> SelectoUpdato.row_revision(token)
      |> SelectoUpdato.anchor(%{items: %{create: [%{sku: "OK-REV", quantity: 3}]}})

    assert {:ok, _} = SelectoUpdato.execute(op_valid)

    # Bump parent version concurrently -> old token is now stale
    execute!(connection, "UPDATE selecto_anchor_orders SET version = 2 WHERE id = $1", [order_id])

    op_stale =
      SelectoUpdato.new(engine_t7)
      |> SelectoUpdato.filter({:id, order_id})
      |> SelectoUpdato.row_revision(token)
      |> SelectoUpdato.anchor(%{items: %{create: [%{sku: "STALE-REV", quantity: 1}]}})

    assert {:error, %Error{code: :stale_revision}} = SelectoUpdato.execute(op_stale)

    # Cross-tenant anchor refuses cleanly
    op_cross =
      SelectoUpdato.new(engine_t9)
      |> SelectoUpdato.filter({:id, order_id})
      |> SelectoUpdato.row_revision(token)
      |> SelectoUpdato.anchor(%{items: %{create: [%{sku: "CROSS", quantity: 1}]}})

    assert {:error, %Error{code: :stale_revision}} = SelectoUpdato.execute(op_cross)

    assert %{rows: [["OK-REV", 3]]} =
             execute!(
               connection,
               "SELECT sku, quantity FROM selecto_anchor_items WHERE order_id = $1",
               [order_id]
             )
  end

  test "Selecto.join_transaction/2 rolls back both domains atomically on PostgreSQL", %{
    connection: connection
  } do
    {:ok, orders_engine} = Selecto.configure(order_domain(), connection, adapter: Adapter)
    orders_engine = Selecto.with_tenant(orders_engine, %{tenant_id: 7})

    {:ok, audit_engine} = Selecto.configure(audit_domain(), connection, adapter: Adapter)
    audit_engine = Selecto.with_tenant(audit_engine, %{tenant_id: 7})

    # 1. Both domains commit together
    assert {:ok, :committed} =
             Selecto.transaction(orders_engine, fn tx_orders ->
               tx_audit = Selecto.join_transaction!(audit_engine, tx_orders)

               assert {:ok, _} =
                        SelectoUpdato.new(tx_orders)
                        |> SelectoUpdato.insert(%{status: "committed"})
                        |> SelectoUpdato.execute()

               assert {:ok, _} =
                        SelectoUpdato.new(tx_audit)
                        |> SelectoUpdato.insert(%{note: "joined-ok"})
                        |> SelectoUpdato.execute()

               :committed
             end)

    assert %{rows: [[1]]} = execute!(connection, "SELECT count(*) FROM selecto_anchor_orders")
    assert %{rows: [[1]]} = execute!(connection, "SELECT count(*) FROM selecto_anchor_audit")

    # 2. Failure on joined domain rolls back writes on the primary domain too
    assert {:error, %Error{}} =
             Selecto.transaction(orders_engine, fn tx_orders ->
               tx_audit = Selecto.join_transaction!(audit_engine, tx_orders)

               assert {:ok, _} =
                        SelectoUpdato.new(tx_orders)
                        |> SelectoUpdato.insert(%{status: "should-rollback"})
                        |> SelectoUpdato.execute()

               # Missing required field :note -> governed failure poisons shared tx
               _ =
                 SelectoUpdato.new(tx_audit)
                 |> SelectoUpdato.insert(%{})
                 |> SelectoUpdato.execute()

               :ignored
             end)

    assert %{rows: [[1]]} = execute!(connection, "SELECT count(*) FROM selecto_anchor_orders")
    assert %{rows: [[1]]} = execute!(connection, "SELECT count(*) FROM selecto_anchor_audit")
  end
end
