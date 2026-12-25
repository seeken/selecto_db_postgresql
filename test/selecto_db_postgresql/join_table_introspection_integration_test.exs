defmodule SelectoDBPostgreSQL.JoinTableIntrospectionIntegrationTest do
  # `expand: true` finds the many-to-many associations of a table. The join table may say
  # whose row it is, with a tenant column of its own.
  use ExUnit.Case, async: false

  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres
  @moduletag :requires_db

  setup do
    {:ok, connection} = Adapter.connect(ConnectionOptions.options())
    Process.unlink(connection)
    schema = "selecto_join_tables_#{System.unique_integer([:positive])}"
    run!(connection, "CREATE SCHEMA #{schema}")

    on_exit(fn ->
      run!(connection, "DROP SCHEMA #{schema} CASCADE")
      GenServer.stop(connection)
    end)

    for {name, tenant} <- [tenants: "", orders: ", tenant_id int", tags: ", tenant_id int"] do
      unique = if tenant == "", do: "", else: ", UNIQUE (tenant_id, id)"
      run!(connection, "CREATE TABLE #{schema}.#{name} (id int PRIMARY KEY#{tenant}#{unique})")
    end

    %{connection: connection, schema: schema}
  end

  defp run!(connection, sql) do
    assert {:ok, result} = Adapter.execute(connection, sql, [], [])
    result
  end

  defp tags(context, columns, opts \\ []) do
    %{connection: connection, schema: schema} = context
    columns = String.replace(columns, "REFERENCES ", "REFERENCES #{schema}.")
    run!(connection, "CREATE TABLE #{schema}.order_tags (#{columns})")
    opts = [schema: schema, expand: true] ++ opts
    assert {:ok, table} = Adapter.introspect_table(connection, "orders", opts)
    table.associations[:tags]
  end

  @keys "order_id int REFERENCES orders (id), tag_id int REFERENCES tags (id)"

  for {name, columns} <- [
        {"no tenant column", @keys},
        {"a tenant column", "tenant_id int, #{@keys}"},
        {"a tenant column with a foreign key", "tenant_id int REFERENCES tenants (id), #{@keys}"},
        {"the tenant column in both foreign keys",
         "tenant_id int, order_id int, tag_id int, " <>
           "FOREIGN KEY (tenant_id, order_id) REFERENCES orders (tenant_id, id), " <>
           "FOREIGN KEY (tenant_id, tag_id) REFERENCES tags (tenant_id, id)"}
      ] do
    test "a join table with #{name} is found", context do
      assert %{
               association_type: :many_to_many,
               related_table: "tags",
               related_key: :id,
               join_through: "order_tags",
               join_keys: [order_id: :id, tag_id: :id]
             } = tags = tags(context, unquote(columns))

      scope = Enum.map([:source_scope_key, :through_scope_key, :target_scope_key], &tags[&1])

      if unquote(columns) =~ "(tenant_id, tag_id)",
        do: assert(scope == [:tenant_id, :tenant_id, :tenant_id]),
        else: assert(scope == [nil, nil, nil])
    end
  end

  test "the caller names another tenant column", context do
    columns = "org_id int REFERENCES tenants (id), #{@keys}"
    assert %{join_through: "order_tags"} = tags(context, columns, tenant_field: "org_id")
  end

  test "a table with data of its own, or with another third key, is no join table", context do
    assert tags(context, "tenant_id int, position int, #{@keys}") == nil
    run!(context.connection, "DROP TABLE #{context.schema}.order_tags")
    assert tags(context, "org_id int REFERENCES tenants (id), #{@keys}") == nil
  end

  test "a foreign key of several columns pairs them in its order", context do
    %{connection: connection, schema: schema} = context

    # The referenced columns are in another order than the table has them.
    run!(connection, """
    CREATE TABLE #{schema}.invoices (
      id int PRIMARY KEY, tenant_id int, order_id int, region int, code int,
      FOREIGN KEY (order_id, tenant_id) REFERENCES #{schema}.orders (id, tenant_id)
    )
    """)

    run!(connection, "CREATE TABLE #{schema}.shops (code int, region int, UNIQUE (region, code))")

    run!(
      connection,
      "CREATE TABLE #{schema}.areas (a int, b int, tenant_id int, UNIQUE (tenant_id, a, b))"
    )

    run!(connection, """
    ALTER TABLE #{schema}.invoices
      ADD FOREIGN KEY (region, code) REFERENCES #{schema}.shops (region, code),
      ADD COLUMN area_id int,
      ADD FOREIGN KEY (tenant_id, region, area_id) REFERENCES #{schema}.areas (tenant_id, a, b)
    """)

    for expand <- [false, true] do
      opts = [schema: schema, expand: expand]
      assert {:ok, invoices} = Adapter.introspect_table(connection, "invoices", opts)

      assert keys(invoices.associations) == %{
               order: [:order_id, :id, :tenant_id, :tenant_id, nil],
               code: [:code, :code, :region, :region, nil],
               area: [:area_id, :b, :region, :a, [tenant_id: :tenant_id]]
             }
    end

    opts = [schema: schema, expand: true]
    assert {:ok, orders} = Adapter.introspect_table(connection, "orders", opts)
    assert keys(orders.associations) == %{invoices: [:id, :order_id, :tenant_id, :tenant_id, nil]}
  end

  defp keys(associations) do
    names = [:owner_key, :related_key, :source_scope_key, :target_scope_key, :unpaired_keys]
    Map.new(associations, fn {name, a} -> {name, Enum.map(names, &a[&1])} end)
  end
end
