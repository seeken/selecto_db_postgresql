defmodule SelectoDBPostgreSQL.GraphCompilerTest do
  use ExUnit.Case, async: true

  alias Selecto.Write.{Command, Graph}
  alias Selecto.Write.Graph.{Binding, Node, Row}
  alias SelectoDBPostgreSQL.{Adapter, GraphCompiler}

  test "PostgreSQL 17 preview uses MERGE RETURNING for an eligible owned sync node" do
    graph = graph!()

    assert {:ok, preview} =
             Adapter.preview_write(:unused, graph, server_version_major: 17)

    assert length(preview.statements) == 2
    assert preview.metadata.merge_nodes == ["items"]

    merge = Enum.at(preview.statements, 1)
    assert merge.text =~ "MERGE INTO order_items AS target"
    assert merge.text =~ ~s|ON target.id = source.id|
    assert merge.text =~ ~s|source.__selecto_existing = FALSE|
    assert merge.text =~ "$1::text, $2::bool, $3::int8"
    refute merge.text =~ "pg_catalog."
    refute merge.text =~ "OPERATOR("
    assert merge.text =~ ~s|WHEN MATCHED AND source.__selecto_existing AND|
    assert merge.text =~ "WHEN NOT MATCHED"
    assert merge.text =~ "WHEN NOT MATCHED BY SOURCE"
    assert merge.text =~ "merge_action()"
    assert merge.text =~ "RETURNING"
    refute merge.text =~ "Repo"
  end

  test "PostgreSQL 15 and 16 use atomic ordered fallback when MERGE lacks required semantics" do
    for server_major <- [15, 16] do
      assert {:ok, preview} =
               Adapter.preview_write(:unused, graph!(), server_version_major: server_major)

      assert preview.metadata.merge_nodes == []
      assert length(preview.statements) == 4
      refute Enum.any?(preview.statements, &String.contains?(&1.text, "MERGE INTO"))

      assert Enum.at(preview.statements, 1).text =~ "UPDATE order_items "
      assert Enum.at(preview.statements, 2).text =~ "INSERT INTO order_items "
      assert Enum.at(preview.statements, 3).text =~ "DELETE FROM order_items "
    end
  end

  test "MERGE result validation fails closed when any submitted source row had no action" do
    node = graph!().nodes |> Enum.at(1)

    query_result = %{
      columns: ["__selecto_row_id", "__selecto_action", "id"],
      rows: [["0", "UPDATE", 11]],
      num_rows: 1
    }

    assert {:error, %{type: :cardinality_mismatch, details: %{actual_row_ids: ["0"]}}} =
             GraphCompiler.merge_results(node, query_result)
  end

  test "an extra row predicate makes the node ineligible rather than silently weakening policy" do
    graph = graph!()
    node = Enum.at(graph.nodes, 1)
    [existing, new] = node.rows

    guarded = %{
      existing.command
      | predicate:
          {:and, [existing.command.predicate, {:eq, {:field, :state}, {:literal, "editable"}}]}
    }

    guarded_node = %{node | rows: [%{existing | command: guarded}, new]}

    refute GraphCompiler.merge_eligible?(guarded_node, 17)
  end

  test "direct adapter graph calls validate before preview or transaction dispatch" do
    malformed = %Graph{nodes: [:not_a_node], root: {"root", "root"}}

    assert {:error, %{type: :invalid_graph}} =
             Adapter.preview_write(:unused, malformed, server_version_major: 17)

    assert {:error, %{type: :invalid_graph}} =
             Adapter.execute_write_unsafe(:unused, malformed, server_version_major: 17)
  end

  test "graph commands reject identifiers that collide after normalization" do
    graph = graph!()
    [root_node | remaining_nodes] = graph.nodes
    [root_row] = root_node.rows
    duplicate_returning = %{root_row.command | returning: [:id, "id"]}

    malformed = %{
      graph
      | nodes: [
          %{root_node | rows: [%{root_row | command: duplicate_returning}]} | remaining_nodes
        ]
    }

    assert {:error, %{type: :invalid_command}} =
             Adapter.preview_write(:unused, malformed, server_version_major: 17)

    assert {:error, %{type: :invalid_command}} =
             Adapter.execute_write_unsafe(:unused, malformed, server_version_major: 17)
  end

  test "MERGE takes a row whose predicate names its fields as text or as atoms" do
    %{nodes: [_root, node]} = graph!()

    with_id = fn node, named, id ->
      predicate =
        {:and, [{:eq, {:field, named}, id}, {:eq, {:field, "tenant_id"}, {:literal, 7}}]}

      put_in(node.rows, [
        %{hd(node.rows) | command: %{hd(node.rows).command | predicate: predicate}}
      ])
    end

    node = %{node | sync_predicate: {:eq, {:field, :tenant_id}, {:literal, 7}}}

    for identity <- [:id, "id"], named <- [:id, "id"] do
      node = with_id.(%{node | identity_fields: [identity]}, named, {:literal, 11})
      assert GraphCompiler.merge_eligible?(node, 17)
    end

    # Another field, or another value, is no predicate that a MERGE applies.
    refute GraphCompiler.merge_eligible?(with_id.(node, :sku, {:literal, 11}), 17)
    refute GraphCompiler.merge_eligible?(with_id.(node, :id, {:literal, "11"}), 17)
    refute GraphCompiler.merge_eligible?(with_id.(node, :id, {:literal, :"11"}), 17)
  end

  test "several new rows have a MERGE of their own, after the changed and missing ones" do
    %{nodes: [root, node]} = graph = graph!()
    [changed, new] = node.rows

    preview = fn rows, delete_missing? ->
      node = %{node | rows: rows, delete_missing?: delete_missing?}

      assert {:ok, %{metadata: %{merge_nodes: ["items"]}} = preview} =
               Adapter.preview_write(:unused, %{graph | nodes: [root, node]},
                 server_version_major: 17
               )

      preview.statements |> tl() |> Enum.map(& &1.text)
    end

    others = [new, %{new | id: "2", path: [:items, 2]}]

    assert [first, last] = preview.([changed | others], true)
    assert first =~ "ON target.id = source.id WHEN MATCHED"
    assert first =~ "WHEN NOT MATCHED BY SOURCE"
    refute first =~ "THEN INSERT"
    assert last =~ "ON FALSE WHEN NOT MATCHED AND source.__selecto_existing = FALSE THEN INSERT"
    refute last =~ "BY SOURCE"

    assert ["DELETE FROM order_items " <> _, ^last] = preview.(others, true)
    assert [^last] = preview.(others, false)
    assert [one] = preview.([changed, new], true)
    assert one =~ "THEN INSERT"
  end

  defp graph! do
    root =
      command!(%{
        operation: :insert,
        relation: :orders,
        assignments: [
          %{field: :tenant_id, value: {:literal, 7}},
          %{field: :reference, value: {:literal, "SO-100"}}
        ],
        returning: [:id]
      })

    existing =
      command!(%{
        operation: :update,
        relation: :order_items,
        assignments: [%{field: :quantity, value: {:literal, 3}}],
        predicate:
          {:and,
           [
             {:eq, {:field, :id}, {:literal, 11}},
             {:eq, {:field, :tenant_id}, {:literal, 7}}
           ]},
        returning: [:id],
        expected_cardinality: {:exactly, 1}
      })

    new =
      command!(%{
        operation: :insert,
        relation: :order_items,
        assignments: [
          %{field: :sku, value: {:literal, "NEW"}},
          %{field: :quantity, value: {:literal, 1}},
          %{field: :tenant_id, value: {:literal, 7}}
        ],
        returning: [:id],
        expected_cardinality: {:exactly, 1}
      })

    binding = %Binding{
      field: :order_id,
      from_node: "root",
      from_row: "root",
      from_field: :id
    }

    nodes = [
      %Node{
        id: "root",
        path: [],
        relation: :orders,
        strategy: :ordered,
        rows: [%Row{id: "root", path: [], command: root}]
      },
      %Node{
        id: "items",
        path: [:items],
        relation: :order_items,
        strategy: :sync,
        identity_fields: [:id],
        field_types: %{
          id: :integer,
          sku: :string,
          quantity: :integer,
          tenant_id: :integer,
          order_id: :integer
        },
        sync_predicate:
          {:and,
           [
             {:eq, {:field, :order_id}, {:generated, "root", "root", :id}},
             {:eq, {:field, :tenant_id}, {:literal, 7}}
           ]},
        delete_missing?: true,
        rows: [
          %Row{
            id: "0",
            path: [:items, 0],
            command: existing,
            bindings: [binding],
            metadata: %{identity: %{id: 11}}
          },
          %Row{
            id: "1",
            path: [:items, 1],
            command: new,
            bindings: [binding],
            metadata: %{identity: %{}}
          }
        ]
      }
    ]

    {:ok, graph} = Graph.new(nodes, {"root", "root"})
    graph
  end

  defp command!(attrs) do
    {:ok, command} = Command.new(attrs)
    command
  end
end
