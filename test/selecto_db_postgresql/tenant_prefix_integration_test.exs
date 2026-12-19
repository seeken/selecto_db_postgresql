defmodule SelectoDBPostgreSQL.TenantPrefixIntegrationTest do
  use ExUnit.Case, async: false
  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions
  @moduletag :postgres

  defmodule Repo do
    use Ecto.Repo, otp_app: :selecto_db_postgresql, adapter: Ecto.Adapters.Postgres
  end

  setup do
    {:ok, c} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 2))
    Process.unlink(c)
    n = System.unique_integer([:positive])
    a = "tenant_a_#{n}"
    b = "tenant_b_#{n}"
    table = "selecto_cert_prefix_#{n}"
    child = "selecto_cert_prefix_child_#{n}"
    for schema <- [a, b], do: sql(c, "CREATE SCHEMA #{schema}")

    for {schema, amount, label} <- [
          {"public", 10, "public"},
          {a, 100, "tenant_a"},
          {b, 200, "tenant_b"}
        ] do
      sql(c, "CREATE TABLE #{schema}.#{table} (id int PRIMARY KEY, name text, amount int)")
      sql(c, "CREATE TABLE #{schema}.#{child} (id int PRIMARY KEY, parent_id int, title text)")
      sql(c, "INSERT INTO #{schema}.#{table} VALUES (1, '#{label}', #{amount})")
      sql(c, "INSERT INTO #{schema}.#{child} VALUES (1, 1, '#{label}_child')")
    end

    sql(c, "INSERT INTO public.#{table} VALUES (2, 'public_extra', 20)")

    sql(
      c,
      "INSERT INTO #{b}.#{table} VALUES (2, 'tenant_b_extra', 201), (3, 'tenant_b_last', 202)"
    )

    on_exit(fn ->
      {:ok, d} = Adapter.connect(ConnectionOptions.options())
      for schema <- [a, b], do: sql(d, "DROP SCHEMA #{schema} CASCADE")
      sql(d, "DROP TABLE public.#{table}, public.#{child}")
      GenServer.stop(d)
      if Process.alive?(c), do: GenServer.stop(c)
    end)

    domain = domain(table, child)
    # Cache assertions isolate prefix behavior from the separate sampled-clock transaction.
    q = Selecto.configure!(domain, c, adapter: Adapter) |> Selecto.timezone("UTC")

    %{
      c: c,
      a: a,
      b: b,
      table: table,
      child: child,
      domain: domain,
      base: q,
      q: Selecto.with_tenant(q, %{prefix: a, required: true, tenant_mode: :schema})
    }
  end

  defp relation(table, fields) do
    %{
      source_table: table,
      primary_key: :id,
      fields: Keyword.keys(fields),
      redact_fields: [],
      columns: Map.new(fields, fn {k, type} -> {k, %{type: type}} end),
      associations: %{}
    }
  end

  defp domain(table, child) do
    root = relation(table, id: :integer, name: :string, amount: :integer)

    root =
      put_in(root.associations, %{
        children: %{
          queryable: :children,
          field: :children,
          owner_key: :id,
          related_key: :parent_id
        }
      })

    %{
      name: "prefix_fixture",
      source: root,
      schemas: %{children: relation(child, id: :integer, parent_id: :integer, title: :string)},
      joins: %{children: %{type: :left}},
      writes: %{
        operations: %{
          insert: %{enabled: true},
          update: %{enabled: true},
          delete: %{enabled: true},
          upsert: %{enabled: true, conflict_targets: [[:id]]}
        },
        fields: Map.new([:id, :name, :amount], &{&1, %{insertable: true, updatable: true}})
      }
    }
  end

  defp sql(c, statement) do
    {:ok, result} = Adapter.execute(c, statement, [], [])
    result.rows
  end

  defp rows(query, opts \\ []) do
    assert {:ok, {rows, _, _}} = Selecto.execute(query, opts)
    rows
  end

  defp unchanged(ctx) do
    for {schema, label, amount} <- [
          {"public", "public", 10},
          {ctx.a, "tenant_a", 100},
          {ctx.b, "tenant_b", 200}
        ] do
      expected =
        [[1, label, amount]] ++
          case schema do
            "public" -> [[2, "public_extra", 20]]
            schema when schema == ctx.b -> [[2, "tenant_b_extra", 201], [3, "tenant_b_last", 202]]
            _ -> []
          end

      assert sql(ctx.c, "SELECT id, name, amount FROM #{schema}.#{ctx.table} ORDER BY id") ==
               expected

      assert sql(ctx.c, "SELECT title FROM #{schema}.#{ctx.child}") == [[label <> "_child"]]
    end
  end

  test "all eager, metadata, one, count, sum, stream and transaction reads route", ctx do
    q = Selecto.select(ctx.q, ["id", "name", "amount"])
    {statement, []} = Selecto.to_sql(q)
    assert statement =~ ~s("#{ctx.a}".#{ctx.table})
    assert rows(q) == [[1, "tenant_a", 100]]
    assert {:ok, {[[1, "tenant_a", 100]], _, _}, _} = Selecto.execute_with_metadata(q)
    assert {:ok, {[1, "tenant_a", 100], _}} = Selecto.execute_one(q)
    assert {:ok, 1, _} = Selecto.execute_count_with_metadata(q)
    assert {:ok, 100, _} = Selecto.execute_projection_sum_with_metadata(q, "amount")
    assert {:ok, stream} = Selecto.execute_stream(q)
    assert [{{[1, "tenant_a", 100], _}, _, _}] = Enum.to_list(stream)
    assert {:ok, [[1, "tenant_a", 100]]} = Selecto.transaction(q, fn tx -> rows(tx) end)
  end

  test "exports, shape, cache namespaces and explain route", ctx do
    q = ctx.q |> Selecto.select(["name", "amount"]) |> Selecto.filter({"id", 1})

    for format <- [:csv, :json] do
      assert {:ok, output} = Selecto.execute(q, format: format)
      assert inspect(output) =~ "tenant_a"
      refute inspect(output) =~ "public"
    end

    shaped = Selecto.select_shape(ctx.q, ["name", "amount"])
    assert {:ok, [["tenant_a", 100]]} = Selecto.execute_shape(shaped)

    other =
      ctx.base
      |> Selecto.with_tenant(%{prefix: ctx.b})
      |> Selecto.select(["name", "amount"])
      |> Selecto.filter({"id", 1})

    assert rows(q, cache: true) == [["tenant_a", 100]]
    assert rows(other, cache: true) == [["tenant_b", 200]]
    hits = Selecto.Performance.QueryCache.stats().hits
    assert rows(q, cache: true) == [["tenant_a", 100]]
    assert Selecto.Performance.QueryCache.stats().hits > hits
    assert {:ok, plan} = Selecto.explain(q, verbose: true)
    assert inspect(plan.rows) =~ "#{ctx.a}.#{ctx.table}"
  end

  test "physical associations and ad hoc joins route", ctx do
    assert rows(Selecto.select(ctx.q, ["name", "children.title"])) == [
             ["tenant_a", "tenant_a_child"]
           ]

    q =
      ctx.q
      |> Selecto.join(:detail,
        source: ctx.child,
        type: :left,
        owner_key: :id,
        related_key: :parent_id,
        fields: %{title: %{type: :string}}
      )
      |> Selecto.select(["name", "detail.title"])

    assert rows(q) == [["tenant_a", "tenant_a_child"]]
  end

  defp child_query(ctx) do
    %{ctx.domain | source: ctx.domain.schemas.children, schemas: %{}, joins: %{}}
    |> Selecto.configure!(ctx.c, adapter: Adapter)
    |> Selecto.select(["parent_id", "title"])
  end

  test "CTE, subquery, LATERAL and local VALUES route physical bodies only", ctx do
    q =
      ctx.q
      |> Selecto.with_cte("details", fn -> child_query(ctx) end,
        join: [owner_key: :id, related_key: :parent_id, fields: %{title: %{type: :string}}]
      )
      |> Selecto.select(["name", "details.title"])

    assert rows(q) == [["tenant_a", "tenant_a_child"]]

    q =
      ctx.q
      |> Selecto.DynamicJoin.join_subquery(:detail, child_query(ctx),
        on: [%{left: "id", right: "parent_id"}]
      )
      |> Selecto.select(["name", "detail.title"])

    assert rows(q) == [["tenant_a", "tenant_a_child"]]

    q =
      ctx.q
      |> Selecto.lateral_join(:left, fn _ -> child_query(ctx) end, "lat")
      |> Selecto.select(["name", "lat.title"])

    assert rows(q) == [["tenant_a", "tenant_a_child"]]

    q =
      ctx.q
      |> Selecto.with_values([[1, "local"]], columns: ["parent_id", "title"], as: "local_values")
      |> Selecto.join(:v,
        source: "local_values",
        type: :left,
        owner_key: :id,
        related_key: :parent_id,
        fields: %{title: %{type: :string}}
      )
      |> Selecto.select(["name", "v.title"])

    assert rows(q) == [["tenant_a", "local"]]
  end

  test "set operands and aggregates route", ctx do
    q = Selecto.select(ctx.q, ["name"])
    assert rows(Selecto.union(q, q)) == [["tenant_a"]]
    assert rows(Selecto.intersect(q, q)) == [["tenant_a"]]
    excluded = ctx.q |> Selecto.filter({"amount", 10}) |> Selecto.select(["name"])
    assert rows(Selecto.except(q, excluded)) == [["tenant_a"]]

    error =
      assert_raise Selecto.PolicyViolation, fn ->
        Selecto.union(
          q,
          Selecto.select(Selecto.with_tenant(ctx.base, %{prefix: ctx.b}), ["name"])
        )
      end

    assert error.type == :mixed_tenant_scopes
    assert rows(Selecto.select(ctx.q, [{:sum, "amount"}])) == [[100]]

    grouped =
      ctx.q
      |> Selecto.select(["name", {:sum, "amount"}])
      |> Selecto.group_by({:grouping_sets, [["name"], []]})

    assert Enum.sort(rows(grouped)) == Enum.sort([["tenant_a", 100], [nil, 100]])
  end

  test "declared and execution prefix conflicts refuse; same schema remains valid", ctx do
    q = Selecto.select(ctx.q, ["name"])

    for fun <- [
          &Selecto.execute/2,
          &Selecto.execute_with_metadata/2,
          &Selecto.execute_one/2,
          &Selecto.execute_count_with_metadata/2,
          &Selecto.execute_stream/2
        ] do
      assert {:error, %{code: :tenant_prefix_mismatch}} = fun.(q, prefix: ctx.b)
    end

    assert rows(q, prefix: ctx.a) == [["tenant_a"]]

    for schema <- ["public", ctx.b] do
      domain = put_in(ctx.domain, [:source, :source_schema], schema)

      bad =
        domain
        |> Selecto.configure!(ctx.c, adapter: Adapter)
        |> Selecto.with_tenant(%{prefix: ctx.a})

      assert {:error, %{code: :tenant_prefix_mismatch}} = Selecto.execute(bad)
    end

    domain = put_in(ctx.domain, [:source, :source_schema], ctx.a)

    good =
      domain
      |> Selecto.configure!(ctx.c, adapter: Adapter)
      |> Selecto.with_tenant(%{prefix: ctx.a})
      |> Selecto.select(["name"])

    assert rows(good) == [["tenant_a"]]
    unchanged(ctx)
  end

  test "invalid identifiers, execution-only prefixes, missing schemas and raw boundary refuse",
       ctx do
    for prefix <- ["", "tenant.a", "tenant-a", "a\"b", "a; SELECT 1", "é", "1a", 12] do
      assert_raise Selecto.Error, fn -> Selecto.with_tenant(ctx.base, %{prefix: prefix}) end
      assert {:error, %{code: :invalid_identifier}} = Selecto.execute(ctx.q, prefix: prefix)
    end

    assert {:error, %{code: :invalid_tenant_context}} = Selecto.execute(ctx.base, prefix: ctx.a)

    missing =
      ctx.base
      |> Selecto.with_tenant(%{prefix: "tenant_missing_schema"})
      |> Selecto.select(["name"])

    assert {:error, %Selecto.Error{details: %{sqlstate: "42P01"}}} = Selecto.execute(missing)

    assert {:error, %Selecto.Error{details: %{sqlstate: "42P01"}}} =
             Selecto.execute_with_metadata(missing)

    assert {:error, %Selecto.Error{details: %{sqlstate: "42P01"}}} =
             Selecto.execute_count_with_metadata(missing)

    assert {:error, %Selecto.Error{details: %{sqlstate: "42P01"}}} = Selecto.explain(missing)

    case Selecto.execute_stream(missing) do
      {:error, %Selecto.Error{details: %{sqlstate: "42P01"}}} ->
        :ok

      {:ok, stream} ->
        error = assert_raise Selecto.Error, fn -> Enum.to_list(stream) end
        assert error.details.sqlstate == "42P01"
    end

    assert {:error, %{code: :unsupported_feature}} =
             Adapter.execute(ctx.c, "SELECT 1", [], prefix: ctx.a)

    assert {:error, %{code: :unsupported_feature}} =
             Adapter.stream(ctx.c, "SELECT 1", [], prefix: ctx.a)

    assert {:error, %{code: :unsupported_feature}} =
             Adapter.transaction(ctx.c, fn _ -> flunk("must not transact") end, prefix: ctx.a)

    unchanged(ctx)
  end

  test "every governed write, Multi, nested graph and DirectWrite refuses without effects", ctx do
    operations = [
      SelectoUpdato.insert(SelectoUpdato.new(ctx.domain), %{id: 2, name: "new", amount: 2}),
      SelectoUpdato.update(SelectoUpdato.new(ctx.domain), %{name: "changed"}),
      SelectoUpdato.upsert(SelectoUpdato.new(ctx.domain), %{id: 1, name: "changed", amount: 2}),
      SelectoUpdato.delete(SelectoUpdato.new(ctx.domain))
    ]

    for op <- operations do
      assert {:error, %{code: :unsupported_feature}} = SelectoUpdato.execute(op, ctx.q)
      unchanged(ctx)
    end

    assert {:error, %{code: :unsupported_feature}} =
             SelectoUpdato.run(%SelectoUpdato.Multi{operations: [one: hd(operations)]}, ctx.q)

    assert {:error, %{code: :unsupported_feature}} =
             Selecto.Write.execute_prepared_unsafe(ctx.q, fn _ -> flunk("must not prepare") end)

    direct = %{"operation" => "update", "changes" => %{"name" => "changed"}, "filters" => []}

    assert {:error, %{code: :unsupported_feature}} =
             SelectoUpdato.DirectWrite.execute(ctx.domain, ctx.q, direct)

    assert {:error, %{code: :unsupported_feature}} = Selecto.Write.execute_unsafe(ctx.q, nil)

    assert_raise Selecto.Error, ~r/prefix-routed/, fn ->
      SelectoUpdato.QueryEnforcement.capture(ctx.q)
    end

    unchanged(ctx)
  end

  test "named query members, related filters and nested shapes route", ctx do
    domain =
      Map.put(ctx.domain, :query_members, %{
        ctes: %{
          details: %{
            source: "children",
            query: %{"select" => ["parent_id", "title"]},
            join: %{owner_key: "id", related_key: "parent_id", type: "left"}
          }
        }
      })

    q =
      domain
      |> Selecto.configure!(ctx.c, adapter: Adapter)
      |> Selecto.with_tenant(%{prefix: ctx.a})
      |> Selecto.with_cte(:details)
      |> Selecto.select(["name", "details.title"])

    assert rows(q) == [["tenant_a", "tenant_a_child"]]

    q =
      ctx.q
      |> Selecto.filter(Selecto.Expr.related_exists("children", {"title", "tenant_a_child"}))
      |> Selecto.select(["name"])

    assert rows(q) == [["tenant_a"]]
    q = Selecto.select_shape(ctx.q, ["name", ["children.title"]])
    assert {:ok, [["tenant_a", [["tenant_a_child"]]]]} = Selecto.execute_shape(q)
  end

  test "retargets, mixed nested prefixes, raw fragments and transaction conflicts refuse", ctx do
    q = ctx.q |> Selecto.retarget(:children) |> Selecto.select(["title"])
    assert {:error, %{code: :unsupported_feature}} = Selecto.execute(q)

    for outer <- [ctx.base, ctx.q] do
      sub = child_query(ctx) |> Selecto.with_tenant(%{prefix: ctx.b})

      q =
        outer
        |> Selecto.DynamicJoin.join_subquery(:detail, sub,
          on: [%{left: "id", right: "parent_id"}]
        )
        |> Selecto.select(["name", "detail.title"])

      assert {:error, %{code: :tenant_prefix_mismatch}} = Selecto.execute(q)
      refusal = assert_raise Selecto.Builder.ScopeRefusal, fn -> Selecto.to_sql(q) end
      assert refusal.error.code == :tenant_prefix_mismatch
    end

    q =
      ctx.q
      |> Selecto.filter({:raw_sql_filter, "EXISTS (SELECT 1 FROM public.#{ctx.table})"})
      |> Selecto.select(["name"])

    assert {:error, %{code: :unsupported_feature}} = Selecto.execute(q)

    assert {:error, %{code: :tenant_prefix_mismatch}} =
             Selecto.transaction(ctx.q, fn _ -> flunk("must not transact") end, prefix: ctx.b)

    assert {:error, %{code: :tenant_prefix_mismatch}} = Selecto.explain(ctx.q, prefix: ctx.b)
    unchanged(ctx)
  end

  test "engine-bound, graph, batch, prepared and explicit write options refuse before effects",
       ctx do
    op = ctx.q |> Selecto.write() |> SelectoUpdato.update(%{name: "changed"})
    assert {:error, %{code: :unsupported_feature}} = SelectoUpdato.execute(op)
    assert {:error, %{code: :unsupported_feature}} = SelectoUpdato.preview(op)

    assert {:error, %{code: :unsupported_feature}} =
             SelectoUpdato.DirectWrite.execute_graph(ctx.domain, ctx.q, %{name: "changed"})

    assert {:error, %{code: :unsupported_feature}} =
             SelectoUpdato.DirectWrite.execute_batch(ctx.domain, ctx.q, [%{}])

    assert {:error, %{code: :unsupported_feature}} =
             Selecto.Write.execute_prepared(ctx.q, fn _ -> flunk("must not prepare") end)

    assert {:error, %{code: :tenant_prefix_mismatch}} =
             SelectoUpdato.execute(op, ctx.q, prefix: ctx.b)

    assert {:error, %{code: :invalid_tenant_context}} =
             SelectoUpdato.execute(
               SelectoUpdato.update(SelectoUpdato.new(ctx.domain), %{name: "changed"}),
               ctx.base,
               prefix: ctx.a
             )

    assert {:error, %{code: :unsupported_feature}} =
             SelectoUpdato.execute(
               SelectoUpdato.update(SelectoUpdato.new(ctx.domain), %{name: "changed"}),
               ctx.base,
               context: %{tenant: %{prefix: ctx.a}}
             )

    unchanged(ctx)
  end

  test "engine-bound writes cannot discard their read context through another target", ctx do
    op =
      ctx.q
      |> Selecto.write()
      |> SelectoUpdato.filters([{"id", 1}])
      |> SelectoUpdato.update(%{name: "changed"})

    for target <- [ctx.base, Selecto.with_tenant(ctx.base, %{prefix: ctx.b})] do
      assert {:error, %{code: :unsupported_feature}} = SelectoUpdato.execute(op, target)
      assert {:error, %{code: :unsupported_feature}} = SelectoUpdato.preview(op, target)

      assert {:error, %{code: :unsupported_feature}} =
               SelectoUpdato.run(%SelectoUpdato.Multi{operations: [one: op]}, target)
    end

    # Different non-prefix read contexts also refuse without changing the
    # established same-context row-tenant write behavior.
    attached = Selecto.with_tenant(ctx.base, %{required_filters: [{"id", 1}]})
    row_op = attached |> Selecto.write() |> SelectoUpdato.update(%{name: "changed"})
    assert {:error, %{code: :tenant_context_mismatch}} = SelectoUpdato.execute(row_op, ctx.base)
    assert {:error, %{code: :tenant_context_mismatch}} = SelectoUpdato.preview(row_op, ctx.base)

    assert {:error, %{code: :tenant_context_mismatch}} =
             SelectoUpdato.run(%SelectoUpdato.Multi{operations: [one: row_op]}, ctx.base)

    unchanged(ctx)
  end

  test "write tenant prefixes build and return structured refusals at dispatch", ctx do
    for tenant <- [%{tenant_id: 1, prefix: ctx.a}, %{"prefix" => ctx.a}, %{prefix: false}] do
      op =
        ctx.domain
        |> SelectoUpdato.new()
        |> SelectoUpdato.with_tenant(tenant)
        |> SelectoUpdato.filters([{"id", 1}])
        |> SelectoUpdato.update(%{name: "changed"})

      assert {:error, %Selecto.Error{type: :unsupported_feature}} =
               SelectoUpdato.execute(op, ctx.base)

      assert {:error, %Selecto.Error{type: :unsupported_feature}} =
               SelectoUpdato.preview(op, ctx.base)

      assert {:error, %Selecto.Error{type: :unsupported_feature}} =
               SelectoUpdato.run(%SelectoUpdato.Multi{operations: [one: op]}, ctx.base)
    end

    unchanged(ctx)
  end

  test "host context prefix metadata writes only the intended declared table", ctx do
    domain = put_in(ctx.domain, [:source, :source_schema], ctx.a)
    target = Selecto.configure!(domain, ctx.c, adapter: Adapter)

    op =
      target
      |> Selecto.write()
      |> SelectoUpdato.filters([{"id", 1}])
      |> SelectoUpdato.update(%{name: "metadata_write"})

    assert {:ok, _} = SelectoUpdato.preview(op, target, context: %{actor_id: 1, prefix: "SKU-"})
    assert {:ok, _} = SelectoUpdato.execute(op, target, context: %{actor_id: 1, prefix: "SKU-"})
    assert sql(ctx.c, "SELECT name FROM #{ctx.a}.#{ctx.table} WHERE id=1") == [["metadata_write"]]
    sql(ctx.c, "UPDATE #{ctx.a}.#{ctx.table} SET name='tenant_a' WHERE id=1")
    unchanged(ctx)
  end

  test "declared table functions require the exact prefix and scalars keep their names", ctx do
    function = "selecto_cert_function_#{ctx.table}"

    for schema <- ["public", ctx.a, ctx.b] do
      sql(
        ctx.c,
        "CREATE FUNCTION #{schema}.#{function}(text) RETURNS TABLE(title text) LANGUAGE SQL AS 'SELECT title FROM #{schema}.#{ctx.child}'"
      )
    end

    on_exit(fn ->
      {:ok, c} = Adapter.connect(ConnectionOptions.options())
      sql(c, "DROP FUNCTION public.#{function}(text)")
      GenServer.stop(c)
    end)

    # Bare and qualified scalar names remain exactly as declared.
    functions = fn name ->
      %{
        "detail" => %{
          kind: :table,
          sql_name: name,
          args: [%{name: :value, type: :string, source: :selector}],
          returns: %{columns: %{title: %{type: :string}}},
          allowed_in: [:lateral, :query_member]
        },
        "bare_scalar" => %{
          kind: :scalar,
          sql_name: "lower",
          args: [%{name: :value, type: :string, source: :selector}],
          returns: :string,
          allowed_in: [:select]
        },
        "qualified_scalar" => %{
          kind: :scalar,
          sql_name: "pg_catalog.upper",
          args: [%{name: :value, type: :string, source: :selector}],
          returns: :string,
          allowed_in: [:select]
        }
      }
    end

    make = fn name ->
      ctx.domain
      |> Map.put(:functions, functions.(name))
      |> Selecto.configure!(ctx.c, adapter: Adapter)
      |> Selecto.with_tenant(%{prefix: ctx.a})
    end

    for name <- [function, "public.#{function}", "#{ctx.b}.#{function}"] do
      q =
        make.(name)
        |> Selecto.lateral_join(:left, Selecto.udf_table("detail", ["name"]), "detail")
        |> Selecto.select(["name", "detail.title"])

      assert {:error, %{code: :unsupported_feature}} = Selecto.execute(q)
      error = assert_raise Selecto.Builder.ScopeRefusal, fn -> Selecto.to_sql(q) end
      assert error.error.code == :unsupported_feature

      members =
        put_in(ctx.domain, [:functions], functions.(name))
        |> Map.put(:query_members, %{
          laterals: %{
            detail: %{
              source: Selecto.udf_table("detail", ["name"]),
              as: "detail",
              join_type: :left
            }
          }
        })

      member_query =
        members
        |> Selecto.configure!(ctx.c, adapter: Adapter)
        |> Selecto.with_tenant(%{prefix: ctx.a})
        |> Selecto.with_lateral(:detail)
        |> Selecto.select(["name", "detail.title"])

      assert {:error, %{code: :unsupported_feature}} = Selecto.execute(member_query)
    end

    q = make.("#{ctx.a}.#{function}")

    joined =
      q
      |> Selecto.lateral_join(:left, Selecto.udf_table("detail", ["name"]), "detail")
      |> Selecto.select(["name", "detail.title"])

    assert rows(joined) == [["tenant_a", "tenant_a_child"]]
    {sql, _} = Selecto.to_sql(joined)
    assert sql =~ ~s|#{ctx.a}.#{function}(|

    member_domain =
      ctx.domain
      |> Map.put(:functions, functions.("#{ctx.a}.#{function}"))
      |> Map.put(:query_members, %{
        laterals: %{
          detail: %{
            source: Selecto.udf_table("detail", ["name"]),
            as: "detail",
            join_type: :left
          }
        }
      })

    member_query =
      member_domain
      |> Selecto.configure!(ctx.c, adapter: Adapter)
      |> Selecto.with_tenant(%{prefix: ctx.a})
      |> Selecto.with_lateral(:detail)
      |> Selecto.select(["name", "detail.title"])

    assert rows(member_query) == [["tenant_a", "tenant_a_child"]]

    # A callback-built CTE has no attached prefix of its own; its declared
    # function data source must still honor the enclosing tenant context.
    for name <- [function, "#{ctx.a}.#{function}"] do
      cte_query =
        ctx.q
        |> Selecto.with_cte(
          "function_details",
          fn ->
            ctx.domain
            |> Map.put(:functions, functions.(name))
            |> Selecto.configure!(ctx.c, adapter: Adapter)
            |> Selecto.lateral_join(:left, Selecto.udf_table("detail", ["name"]), "detail")
            |> Selecto.select(["id", "detail.title"])
          end,
          join: [owner_key: :id, related_key: :id, fields: %{title: %{type: :string}}]
        )
        |> Selecto.select(["name", "function_details.title"])

      if name == function do
        assert {:error, %{code: :unsupported_feature}} = Selecto.execute(cte_query)
      else
        assert rows(cte_query) == [["tenant_a", "tenant_a_child"]]
      end
    end

    scalar =
      Selecto.select(q, [{:udf, "bare_scalar", ["name"]}, {:udf, "qualified_scalar", ["name"]}])

    assert rows(scalar) == [["tenant_a", "TENANT_A"]]
    {sql, _} = Selecto.to_sql(scalar)
    assert sql =~ "lower("
    assert sql =~ "pg_catalog.upper("
    unchanged(ctx)
  end

  defp assert_nested_prefix_refusal(query) do
    for compile <- [
          &Selecto.to_sql/1,
          &Selecto.gen_sql(&1, []),
          &Selecto.gen_sql_with_joins(&1, [])
        ] do
      refusal = assert_raise Selecto.Builder.ScopeRefusal, fn -> compile.(query) end
      assert refusal.error.details.code == :tenant_prefix_mismatch
      refute Selecto.Tenant.Prefix.compiling?()
    end

    assert {:error, %{code: :tenant_prefix_mismatch, details: %{code: :tenant_prefix_mismatch}}} =
             Selecto.execute(query)
  end

  defp prefixed_callback_cte(query, ctx) do
    query
    |> Selecto.with_cte(
      "callback_details",
      fn ->
        child_query(ctx) |> Selecto.with_tenant(%{prefix: ctx.a})
      end,
      join: [owner_key: :id, related_key: :parent_id, fields: %{title: %{type: :string}}]
    )
    |> Selecto.select(["name", "callback_details.title"])
  end

  test "unprefixed CTE refuses a callback returning a prefixed query", ctx do
    assert_nested_prefix_refusal(prefixed_callback_cte(ctx.base, ctx))
    unchanged(ctx)
  end

  test "unprefixed LATERAL refuses a callback returning a prefixed query", ctx do
    query =
      ctx.base
      |> Selecto.lateral_join(
        :left,
        fn _ ->
          child_query(ctx) |> Selecto.with_tenant(%{prefix: ctx.a})
        end,
        "details"
      )
      |> Selecto.select(["name", "details.title"])

    assert_nested_prefix_refusal(query)
    unchanged(ctx)
  end

  test "unprefixed subquery refuses a nested callback returning a prefixed query", ctx do
    # join_subquery compiles once at construction. Change only the callback's
    # returned context afterwards to exercise compilation of the stored query.
    Process.put(:callback_prefix, nil)

    sub =
      ctx.base
      |> Selecto.with_cte(
        "callback_details",
        fn ->
          query = child_query(ctx)

          case Process.get(:callback_prefix) do
            nil -> query
            prefix -> Selecto.with_tenant(query, %{prefix: prefix})
          end
        end,
        join: [owner_key: :id, related_key: :parent_id, fields: %{title: %{type: :string}}]
      )
      |> Selecto.select(["id", "callback_details.title"])

    query =
      ctx.base
      |> Selecto.DynamicJoin.join_subquery(:detail, sub, on: [%{left: "id", right: "id"}])
      |> Selecto.select(["name", "detail.title"])

    Process.put(:callback_prefix, ctx.a)
    assert_nested_prefix_refusal(query)
    unchanged(ctx)
  end

  test "unprefixed set operand refuses a callback returning a prefixed query", ctx do
    left = prefixed_callback_cte(ctx.base, ctx)
    right = Selecto.select(ctx.base, ["name", "children.title"])
    assert_nested_prefix_refusal(Selecto.union(left, right))
    unchanged(ctx)
  end

  test "unprefixed query member refuses a callback returning a prefixed query", ctx do
    domain =
      Map.put(ctx.domain, :query_members, %{
        ctes: %{
          details: %{
            query_builder: fn -> child_query(ctx) |> Selecto.with_tenant(%{prefix: ctx.a}) end,
            join: %{owner_key: :id, related_key: :parent_id, type: :left}
          }
        }
      })

    query =
      domain
      |> Selecto.configure!(ctx.c, adapter: Adapter)
      |> Selecto.with_cte(:details)
      |> Selecto.select(["name", "details.title"])

    assert_nested_prefix_refusal(query)
    unchanged(ctx)
  end

  test "mixed-case schema routes both physical tables and matching table functions", ctx do
    schema = "TenantMix_#{System.unique_integer([:positive])}"
    function = "prefix_details"
    sql(ctx.c, ~s(CREATE SCHEMA "#{schema}"))

    on_exit(fn ->
      {:ok, c} = Adapter.connect(ConnectionOptions.options())
      sql(c, ~s(DROP SCHEMA "#{schema}" CASCADE))
      GenServer.stop(c)
    end)

    for {table, fields, values} <- [
          {ctx.table, "id int, name text, amount int", "1, 'mixed_tenant', 300"},
          {ctx.child, "id int, parent_id int, title text", "1, 1, 'mixed_child'"}
        ] do
      sql(ctx.c, ~s|CREATE TABLE "#{schema}".#{table} (#{fields})|)
      sql(ctx.c, ~s|INSERT INTO "#{schema}".#{table} VALUES (#{values})|)
    end

    sql(
      ctx.c,
      ~s|CREATE FUNCTION "#{schema}".#{function}(text) RETURNS TABLE(title text) LANGUAGE SQL AS 'SELECT title FROM "#{schema}".#{ctx.child}'|
    )

    domain =
      Map.put(ctx.domain, :functions, %{
        "detail" => %{
          kind: :table,
          sql_name: "#{schema}.#{function}",
          args: [%{name: :value, type: :string, source: :selector}],
          returns: %{columns: %{title: %{type: :string}}},
          allowed_in: [:lateral]
        }
      })

    query =
      domain
      |> Selecto.configure!(ctx.c, adapter: Adapter)
      |> Selecto.with_tenant(%{prefix: schema})
      |> Selecto.lateral_join(:left, Selecto.udf_table("detail", ["name"]), "detail")
      |> Selecto.select(["name", "children.title", "detail.title"])

    {statement, []} = Selecto.to_sql(query)
    assert statement =~ ~s("#{schema}".#{ctx.table})
    assert statement =~ ~s("#{schema}".#{ctx.child})
    assert statement =~ ~s|"#{schema}".#{function}(|
    assert rows(query) == [["mixed_tenant", "mixed_child", "mixed_child"]]
    unchanged(ctx)
  end

  test "malformed write tenants return structured refusals without effects", ctx do
    operation =
      SelectoUpdato.new(ctx.domain)
      |> SelectoUpdato.filters([{"id", 1}])
      |> SelectoUpdato.update(%{name: "must_not_change"})

    for tenant <- [[1, 2], ["tenant_a"], [{"prefix", ctx.a}], 1.5, {:tenant, 1}] do
      for opts <- [
            [tenant: tenant],
            [context: %{tenant: tenant}],
            [context: %{"tenant" => tenant}],
            [context: [tenant: tenant]]
          ] do
        assert {:error, %{details: %{code: :invalid_tenant_context}}} =
                 SelectoUpdato.execute(operation, ctx.base, opts)

        assert {:error, %{details: %{code: :invalid_tenant_context}}} =
                 SelectoUpdato.preview(operation, ctx.base, opts)
      end

      built = SelectoUpdato.with_tenant(operation, tenant)

      assert {:error, %{details: %{code: :invalid_tenant_context}}} =
               SelectoUpdato.execute(built, ctx.base)

      assert {:error, %{details: %{code: :invalid_tenant_context}}} =
               SelectoUpdato.preview(built, ctx.base)

      assert {:error, %{details: %{code: :invalid_tenant_context}}} =
               SelectoUpdato.run(%SelectoUpdato.Multi{operations: [one: built]}, ctx.base)
    end

    assert {:error, %{details: %{code: :unsupported_feature}}} =
             SelectoUpdato.execute(
               SelectoUpdato.with_tenant(operation, %{prefix: ctx.a}),
               ctx.base
             )

    unchanged(ctx)
  end

  test "unprefixed builders match the original direct compiler callback count", ctx do
    Process.put(:prefix_callback_count, 0)

    builder = fn ->
      Process.put(:prefix_callback_count, Process.get(:prefix_callback_count) + 1)
      child_query(ctx)
    end

    q =
      ctx.base
      |> Selecto.with_cte("callback_details", builder,
        join: [owner_key: :id, related_key: :parent_id, fields: %{title: %{type: :string}}]
      )
      |> Selecto.lateral_join(:left, fn _ -> builder.() end, "callback_lateral")
      |> Selecto.select(["name", "callback_details.title"])

    # 36a7f2c gen_sql_with_joins delegates directly to this compiler.
    Process.put(:prefix_callback_count, 0)
    Selecto.Builder.Sql.build_with_joins(q, [])
    baseline = Process.get(:prefix_callback_count)
    assert baseline > 0
    Process.put(:prefix_callback_count, 0)
    Selecto.to_sql(q)
    assert Process.get(:prefix_callback_count) == baseline
    Process.put(:prefix_callback_count, 0)
    Selecto.gen_sql_with_joins(q, [])
    assert Process.get(:prefix_callback_count) == baseline
    Process.put(:prefix_callback_count, 0)
    assert length(rows(q)) == 2

    # Executed against 36a7f2c with this associated domain: at most 10 callbacks (8 after hot-path dedup).
    assert Process.get(:prefix_callback_count) <= 10
    assert Process.get(:prefix_callback_count) >= baseline
  end

  test "a separately governed declared-schema domain executes all four write controls", ctx do
    domain = put_in(ctx.domain, [:source, :source_schema], ctx.a)
    target = Selecto.configure!(domain, ctx.c, adapter: Adapter)
    build = fn -> SelectoUpdato.new(domain) end

    assert {:ok, _} =
             SelectoUpdato.execute(
               SelectoUpdato.insert(build.(), %{id: 2, name: "new", amount: 2}),
               target
             )

    assert sql(ctx.c, "SELECT name FROM #{ctx.a}.#{ctx.table} WHERE id=2") == [["new"]]

    op =
      build.() |> SelectoUpdato.filters([{"id", 1}]) |> SelectoUpdato.update(%{name: "changed"})

    assert {:ok, _} = SelectoUpdato.execute(op, target)
    assert sql(ctx.c, "SELECT name FROM #{ctx.a}.#{ctx.table} WHERE id=1") == [["changed"]]
    op = build.() |> SelectoUpdato.upsert(%{id: 1, name: "upserted", amount: 102})
    assert {:ok, _} = SelectoUpdato.execute(op, target)

    assert sql(ctx.c, "SELECT name,amount FROM #{ctx.a}.#{ctx.table} WHERE id=1") == [
             ["upserted", 102]
           ]

    assert {:ok, _} =
             SelectoUpdato.execute(
               build.() |> SelectoUpdato.filters([{"id", 2}]) |> SelectoUpdato.delete(),
               target
             )

    assert sql(ctx.c, "SELECT id,name,amount FROM #{ctx.a}.#{ctx.table}") == [
             [1, "upserted", 102]
           ]

    assert sql(ctx.c, "SELECT id,name,amount FROM public.#{ctx.table} ORDER BY id") == [
             [1, "public", 10],
             [2, "public_extra", 20]
           ]

    assert sql(ctx.c, "SELECT id,name,amount FROM #{ctx.b}.#{ctx.table} ORDER BY id") == [
             [1, "tenant_b", 200],
             [2, "tenant_b_extra", 201],
             [3, "tenant_b_last", 202]
           ]
  end

  test "recursive members and embedded subquery predicates retain physical routing", ctx do
    domain =
      Map.put(ctx.domain, :query_members, %{
        ctes: %{
          tree: %{
            kind: "recursive",
            source: "children",
            max_depth: 2,
            base: %{"select" => ["id", "parent_id", "title"], "filter" => ["eq", "id", 1]},
            step: %{"select" => ["id", "parent_id", "title"]},
            step_join: %{owner_key: "parent_id", related_key: "id"},
            join: %{owner_key: "id", related_key: "id", type: "inner"}
          }
        }
      })

    q =
      domain
      |> Selecto.configure!(ctx.c, adapter: Adapter)
      |> Selecto.with_tenant(%{prefix: ctx.a})
      |> Selecto.with_cte(:tree)
      |> Selecto.select(["name", "tree.title"])

    assert rows(q) == [["tenant_a", "tenant_a_child"], ["tenant_a", "tenant_a_child"]]

    sub =
      child_query(ctx)
      |> Selecto.replace_select(["parent_id"])
      |> Selecto.filter({"title", "tenant_a_child"})

    q = ctx.q |> Selecto.filter({"id", {:subquery, :in, sub}}) |> Selecto.select(["name"])
    assert rows(q) == [["tenant_a"]]
    domain = put_in(ctx.domain, [:source, :source_schema], "public")
    sub = domain |> Selecto.configure!(ctx.c, adapter: Adapter) |> Selecto.select(["id"])
    q = ctx.q |> Selecto.filter({"id", {:subquery, :in, sub}}) |> Selecto.select(["name"])
    assert {:error, %{code: :tenant_prefix_mismatch}} = Selecto.execute(q)
  end

  test "multiple native subquery levels qualify while nested host fragments refuse", ctx do
    inner =
      child_query(ctx)
      |> Selecto.DynamicJoin.join_subquery(:again, child_query(ctx),
        on: [%{left: "parent_id", right: "parent_id"}]
      )

    q =
      ctx.q
      |> Selecto.DynamicJoin.join_subquery(:detail, inner,
        on: [%{left: "id", right: "parent_id"}]
      )
      |> Selecto.select(["name", "detail.title"])

    assert rows(q) == [["tenant_a", "tenant_a_child"]]

    raw =
      child_query(ctx)
      |> Selecto.filter({:raw_sql_filter, "EXISTS (SELECT 1 FROM public.#{ctx.table})"})

    inner =
      child_query(ctx)
      |> Selecto.DynamicJoin.join_subquery(:again, raw,
        on: [%{left: "parent_id", right: "parent_id"}]
      )

    q =
      ctx.q
      |> Selecto.DynamicJoin.join_subquery(:detail, inner,
        on: [%{left: "id", right: "parent_id"}]
      )
      |> Selecto.select(["name", "detail.title"])

    assert {:error, %{code: :unsupported_feature}} = Selecto.execute(q)
    refute Selecto.Tenant.Prefix.compiling?()
  end

  test "repository, named connection, managed pool and raw runtime boundaries retain routing",
       ctx do
    {:ok, _} = Application.ensure_all_started(:ecto_sql)
    start_supervised!({Repo, ConnectionOptions.options()})

    start_supervised!(
      {Postgrex, Keyword.put(ConnectionOptions.options(), :name, __MODULE__.NamedConnection)},
      id: :prefix_named
    )

    {:ok, pool_ref} =
      Adapter.start_pool(
        ConnectionOptions.options(),
        %{pool_size: 2, max_overflow: 0, connection_timeout: 5_000, checkout_timeout: 5_000},
        __MODULE__.Pool
      )

    on_exit(fn -> Selecto.ConnectionPool.stop_pool(pool_ref) end)

    for connection <- [Repo, __MODULE__.NamedConnection, {:pool, pool_ref}] do
      q =
        ctx.domain
        |> Selecto.configure!(connection, adapter: Adapter)
        |> Selecto.with_tenant(%{prefix: ctx.a})
        |> Selecto.select(["name"])

      assert rows(q) == [["tenant_a"]]
      assert {:ok, {[["tenant_a"]], _, _}, _} = Selecto.execute_with_metadata(q)
      assert {:ok, 1, _} = Selecto.execute_count_with_metadata(q)
      assert {:ok, [["tenant_a"]]} = Selecto.transaction(q, fn tx -> rows(tx) end)
    end

    runtime = Selecto.Runtime.Context.new(Adapter, ctx.c)

    assert {:error, %{code: :unsupported_feature}} =
             Selecto.DBContext.execute(runtime, "SELECT 1", [], prefix: ctx.a)

    assert {:error, %{code: :unsupported_feature}} =
             Selecto.Executor.execute_with_adapter(Adapter, ctx.c, "SELECT 1", [], [],
               prefix: ctx.a
             )

    unchanged(ctx)
  end
end
