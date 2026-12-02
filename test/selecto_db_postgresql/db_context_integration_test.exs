Code.require_file("../support/wire_trace.exs", __DIR__)

defmodule SelectoDBPostgreSQL.DBContextIntegrationTest do
  use ExUnit.Case, async: false
  alias SelectoDBPostgreSQL.{Adapter, WireTrace}
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions
  @moduletag :postgres
  @role "selecto_test_context_user"
  @context [role: @role, settings: %{"app.tenant_id" => "7"}]

  defmodule ContextRepo do
    use Ecto.Repo, otp_app: :selecto_db_postgresql, adapter: Ecto.Adapters.Postgres
  end

  setup do
    {:ok, pool} = Postgrex.start_link(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
    Process.unlink(pool)
    on_exit(fn -> if Process.alive?(pool), do: GenServer.stop(pool) end)

    for sql <- [
          "DO $$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='#{@role}') THEN CREATE ROLE #{@role}; END IF; END $$",
          "DROP TABLE IF EXISTS selecto_test_context_items",
          "CREATE TABLE selecto_test_context_items (id integer PRIMARY KEY, tenant_id integer, name text)",
          "INSERT INTO selecto_test_context_items VALUES (1,7,'a'),(2,7,'b'),(3,8,'c')",
          "GRANT SELECT,INSERT,UPDATE,DELETE ON selecto_test_context_items TO #{@role}",
          "ALTER TABLE selecto_test_context_items ENABLE ROW LEVEL SECURITY",
          "CREATE POLICY tenant ON selecto_test_context_items USING (tenant_id::text = NULLIF(current_setting('app.tenant_id',true),''))"
        ],
        do: Postgrex.query!(pool, sql, [])

    runtime =
      Selecto.DBContext.configure(Adapter, pool,
        allowed_roles: [@role],
        allowed_settings: ["app."]
      )

    engine = Selecto.configure!(domain(), runtime, adapter: Adapter)
    %{pool: pool, engine: engine, runtime: runtime}
  end

  defp domain do
    %{
      name: "SyntheticContext",
      source: %{
        source_table: "selecto_test_context_items",
        primary_key: :id,
        fields: [:id, :tenant_id, :name],
        columns: %{id: %{type: :integer}, tenant_id: %{type: :integer}, name: %{type: :string}},
        associations: %{}
      },
      schemas: %{},
      joins: %{},
      writes: %{
        operations: %{update: %{enabled: true, bulk: true, expected_cardinality: :many}},
        fields: %{name: %{updatable: true}}
      }
    }
  end

  defp query(engine), do: engine |> Selecto.select(["id"]) |> Selecto.order_by(["id"])

  defp update(engine, id),
    do:
      engine
      |> SelectoUpdato.new()
      |> SelectoUpdato.filters([{"id", id}])
      |> SelectoUpdato.update(%{name: "changed"})
      |> SelectoUpdato.expected_cardinality(:many)

  defp rows(engine, opts), do: Selecto.execute(query(engine), opts)

  test "owned reads/count/metadata/sum and streams confine and reset the same connection", ctx do
    assert {:ok, {[[1], [2]], _, _}} = rows(ctx.engine, db_context: @context, cache: true)
    other = [role: @role, settings: %{"app.tenant_id" => "8"}]
    assert {:ok, {[[3]], _, _}} = rows(ctx.engine, db_context: other, cache: true)

    assert {:ok, {[[1], [2]], _, _}, _} =
             Selecto.execute_with_metadata(query(ctx.engine), db_context: @context)

    assert {:ok, 2, _} =
             Selecto.execute_count_with_metadata(query(ctx.engine), db_context: @context)

    assert {:ok, 3, _} =
             Selecto.execute_projection_sum_with_metadata(query(ctx.engine), "id",
               db_context: @context
             )

    assert {:ok, stream} =
             Selecto.execute_stream(query(ctx.engine), db_context: other, max_rows: 1)

    assert [{{[3], _}, _, _}] = Enum.to_list(stream)

    assert %{rows: [[true, nil]]} =
             Postgrex.query!(
               ctx.pool,
               "SELECT current_user = session_user, NULLIF(current_setting('app.tenant_id', true),'')",
               []
             )
  end

  test "constructor config is retained and direct adapter reads cannot evade required or binding",
       ctx do
    {:ok, runtime} =
      Adapter.connect(
        Keyword.merge(ConnectionOptions.options(),
          allowed_roles: [@role],
          allowed_settings: ["app."],
          db_context: :required
        )
      )

    try do
      assert {:error, %{code: :db_context_required}} =
               Adapter.execute(runtime, "SELECT id FROM selecto_test_context_items", [], [])

      assert {:ok, %{rows: [[1], [2]]}} =
               Adapter.execute(
                 runtime,
                 "SELECT id FROM selecto_test_context_items ORDER BY id",
                 [],
                 db_context: @context
               )

      assert {:error, %{code: :db_context_required}} =
               SelectoUpdato.execute(update(Selecto.configure!(domain(), runtime), 1), [])
    after
      Adapter.disconnect(runtime)
    end

    managed =
      Selecto.configure!(
        domain(),
        Keyword.merge(ConnectionOptions.options(),
          allowed_roles: [@role],
          allowed_settings: ["app."],
          db_context: :required
        ),
        adapter: Adapter,
        pool: true,
        pool_options: [pool_size: 1]
      )

    try do
      assert {:error, %{code: :db_context_required}} = rows(managed, [])
      assert {:ok, {[[1], [2]], _, _}} = rows(managed, db_context: @context)
    after
      Selecto.ConnectionPool.stop_pool(managed.connection)
    end

    binding =
      Selecto.DBContext.configure(Adapter, ctx.pool,
        allowed_roles: [@role],
        allowed_settings: ["app."],
        tenant_binding: %{setting: "app.tenant_id"}
      )

    assert {:error, %{code: :db_context_tenant_mismatch}} =
             Adapter.execute(binding, "SELECT 1", [], db_context: @context)
  end

  test "caller mismatch preserves role/settings/deadline and writes refuse before savepoint",
       ctx do
    assert {:ok, :ok} =
             Postgrex.transaction(ctx.pool, fn conn ->
               Postgrex.query!(
                 conn,
                 "SELECT set_config('role',$1,true),set_config('app.tenant_id','8',true),set_config('statement_timeout','9s',true)",
                 [@role]
               )

               engine = Selecto.with_runtime_connection(ctx.engine, conn)

               assert {:error, %{code: :db_context_mismatch}} =
                        rows(engine, db_context: @context, timeout: 1000)

               assert {:error, %{code: :db_context_mismatch}} =
                        SelectoUpdato.execute(update(engine, 1), engine, db_context: @context)

               assert %{rows: [[@role, "8", "9s"]]} =
                        Postgrex.query!(
                          conn,
                          "SELECT current_user,current_setting('app.tenant_id'),current_setting('statement_timeout')",
                          []
                        )

               other = [role: @role, settings: %{"app.tenant_id" => "8"}]
               assert {:ok, {[[3]], _, _}} = rows(engine, db_context: other, timeout: 1000)
               assert %{rows: [["9s"]]} = Postgrex.query!(conn, "SHOW statement_timeout", [])

               assert {:ok, stream} =
                        Selecto.execute_stream(query(engine), db_context: other, max_rows: 1)

               assert [{{[3], _}, _, _}] = Enum.to_list(stream)
               assert DBConnection.status(conn) == :transaction
               :ok
             end)
  end

  test "owned transaction callbacks install context and nested mismatches cannot be inherited",
       ctx do
    assert {:ok, :matched} =
             Selecto.transaction(
               ctx.engine,
               fn engine ->
                 assert {:ok, {[[1], [2]], _, _}} = rows(engine, db_context: @context)
                 :matched
               end,
               db_context: @context
             )

    assert {:error, %{code: :db_context_mismatch}} =
             Selecto.transaction(
               ctx.engine,
               fn engine ->
                 other = [role: @role, settings: %{"app.tenant_id" => "8"}]
                 assert {:error, %{code: :db_context_mismatch}} = rows(engine, db_context: other)
                 :ignored
               end,
               db_context: @context
             )

    assert %{rows: [[true, nil]]} =
             Postgrex.query!(
               ctx.pool,
               "SELECT current_user = session_user, NULLIF(current_setting('app.tenant_id',true),'')",
               []
             )
  end

  test "Ecto own and caller transaction callbacks enforce the same context boundary", _ctx do
    start_supervised!(
      {ContextRepo, Keyword.merge(ConnectionOptions.options(), pool_size: 1, log: false)}
    )

    runtime =
      Selecto.DBContext.configure(Adapter, ContextRepo,
        allowed_roles: [@role],
        allowed_settings: ["app."]
      )

    engine = Selecto.configure!(domain(), runtime, adapter: Adapter)

    assert {:ok, :matched} =
             Selecto.transaction(
               engine,
               fn engine ->
                 assert {:ok, {[[1], [2]], _, _}} = rows(engine, db_context: @context)
                 :matched
               end,
               db_context: @context
             )

    assert {:ok, :preserved} =
             ContextRepo.transaction(fn ->
               Ecto.Adapters.SQL.query!(
                 ContextRepo,
                 "SELECT set_config('role',$1,true),set_config('app.tenant_id','8',true)",
                 [@role]
               )

               assert {:error, %{code: :db_context_mismatch}} =
                        Selecto.transaction(
                          engine,
                          fn _ -> flunk("mismatched callback entered") end,
                          db_context: @context
                        )

               assert {:error, %{code: :db_context_mismatch}} =
                        SelectoUpdato.execute(update(engine, 1), engine, db_context: @context)

               assert %{rows: [[@role, "8"]]} =
                        Ecto.Adapters.SQL.query!(
                          ContextRepo,
                          "SELECT current_user,current_setting('app.tenant_id')",
                          []
                        )

               :preserved
             end)

    assert %{rows: [[true, nil]]} =
             Ecto.Adapters.SQL.query!(
               ContextRepo,
               "SELECT current_user = session_user,NULLIF(current_setting('app.tenant_id',true),'')",
               []
             )
  end

  test "settings-only and nonexistent/unsafe roles refuse and failed admission never runs business SQL",
       ctx do
    assert {:error, %{code: :db_context_role_refused}} =
             rows(ctx.engine, db_context: [settings: %{"app.tenant_id" => "7"}])

    runtime =
      Selecto.DBContext.configure(Adapter, ctx.pool,
        allowed_roles: ["selecto_test_context_missing"],
        allowed_settings: ["app."]
      )

    engine = Selecto.configure!(domain(), runtime, adapter: Adapter)

    {result, calls} =
      WireTrace.calls(fn ->
        rows(engine,
          db_context: [
            role: "selecto_test_context_missing",
            settings: %{"app.tenant_id" => "private-setting"}
          ]
        )
      end)

    assert {:error, %{code: :db_context_role_refused} = error} = result
    refute inspect(error) =~ "private-setting"

    refute Enum.any?(
             calls,
             &(is_binary(&1) and String.contains?(&1, "FROM selecto_test_context_items"))
           )

    assert {:error, %{code: :db_context_role_refused}} =
             SelectoUpdato.execute(update(engine, 1), engine,
               db_context: [role: "selecto_test_context_missing"]
             )

    assert %{rows: [[true]]} = Postgrex.query!(ctx.pool, "SELECT current_user = session_user", [])
  end

  test "single/batch/direct writes retain context and policy confinement", ctx do
    assert {:ok, %{affected_rows: 1}} =
             SelectoUpdato.execute(update(ctx.engine, 1), ctx.engine, db_context: @context)

    assert {:ok, %{affected_rows: 0}} =
             SelectoUpdato.execute(update(ctx.engine, 3), ctx.engine, db_context: @context)

    multi = %SelectoUpdato.Multi{operations: [a: update(ctx.engine, 1), b: update(ctx.engine, 3)]}

    assert {:ok, %{a: %{affected_rows: 1}, b: %{affected_rows: 0}}} =
             SelectoUpdato.run(multi, ctx.engine, db_context: @context)

    command = %{
      "operation" => "update",
      "relation" => "root",
      "assignments" => %{"name" => "direct"},
      "predicate" => %{"field" => "id", "op" => "eq", "value" => 1}
    }

    assert {:ok, %{affected_rows: 1}} =
             SelectoUpdato.DirectWrite.execute(domain(), ctx.engine, command,
               db_context: @context
             )

    assert %{rows: [[3, "c"]]} =
             Postgrex.query!(
               ctx.pool,
               "SELECT id,name FROM selecto_test_context_items WHERE id=3",
               []
             )
  end

  test "graph and native action execution propagate context to their shared write boundary",
       ctx do
    d = domain()
    fields = Map.new([:id, :tenant_id, :name], &{&1, %{insertable: true, updatable: &1 == :name}})

    d =
      d
      |> put_in([:writes, :fields], fields)
      |> put_in([:writes, :operations, :insert], %{enabled: true})

    d =
      d
      |> Map.put(:capabilities, %{"synthetic.rename" => %{operations: [:action, :update]}})
      |> Map.put(:actions, %{
        rename: %{
          type: :detail_action,
          capability: "synthetic.rename",
          execution: %{kind: :updato, operation: :update, set: %{name: "action"}}
        }
      })

    Postgrex.query!(
      ctx.pool,
      "ALTER TABLE selecto_test_context_items ADD COLUMN parent_id integer",
      []
    )

    Postgrex.query!(
      ctx.pool,
      "ALTER TABLE selecto_test_context_items ALTER COLUMN id ADD GENERATED BY DEFAULT AS IDENTITY (START WITH 5)",
      []
    )

    child =
      d
      |> put_in([:writes, :fields, :tenant_id, :updatable], true)
      |> put_in([:writes, :fields, :id, :updatable], true)
      |> update_in([:source, :fields], &(&1 ++ [:parent_id]))
      |> put_in([:source, :columns, :parent_id], %{type: :integer})

    d =
      put_in(d, [:writes, :relationships], %{
        children: %{
          writable: true,
          cardinality: :many,
          ownership: :owned,
          allowed_ops: [:insert],
          domain: child,
          child_key: :parent_id,
          parent_key: :id,
          strategy: :sync,
          identity_fields: [:id]
        }
      })

    engine = Selecto.configure!(d, ctx.runtime, adapter: Adapter)

    graph =
      engine
      |> SelectoUpdato.new()
      |> SelectoUpdato.insert(%{
        id: 4,
        tenant_id: 7,
        name: "graph",
        children: [%{tenant_id: 7, name: "child"}]
      })

    assert {:ok, %Selecto.Write.Graph{}, _} = SelectoUpdato.PortableCommand.compile(graph)
    assert {:ok, _} = SelectoUpdato.execute(graph, engine, db_context: @context)
    action = engine |> Selecto.action(:rename) |> SelectoUpdato.target(1)

    assert {:ok, %{affected_rows: 1}} =
             SelectoUpdato.execute(action,
               db_context: @context,
               capability_resolver: fn _, _, _ -> :enabled end
             )

    foreign = engine |> Selecto.action(:rename) |> SelectoUpdato.target(3)

    assert {:error, %{type: :cardinality_mismatch, details: %{actual: 0}}} =
             SelectoUpdato.execute(foreign,
               db_context: @context,
               capability_resolver: fn _, _, _ -> :enabled end
             )

    assert %{rows: [[1, "action"], [2, "b"], [3, "c"], [4, "graph"], [5, "child"]]} =
             Postgrex.query!(
               ctx.pool,
               "SELECT id,name FROM selecto_test_context_items ORDER BY id",
               []
             )
  end

  test "role-only telemetry and read audit omit setting values", ctx do
    parent = self()

    options = %{
      observer: fn record -> send(parent, {:context_record, record}) end,
      audit: fn record -> send(parent, {:context_audit, record}) end,
      audit_metadata: %{actor_ref: "synthetic"},
      domain: "SyntheticContext",
      fingerprint: "sha256:" <> String.duplicate("a", 64),
      domains: %{"SyntheticContext" => "sha256:" <> String.duplicate("a", 64)},
      fields: ["id"],
      profiles: ["synthetic"],
      validated_intent: %{"profile" => "synthetic", "shape" => "detail", "fields" => ["id"]}
    }

    assert {:ok, _} =
             Selecto.Telemetry.Runtime.scope(options, fn ->
               rows(ctx.engine,
                 db_context: [
                   role: @role,
                   settings: %{"app.tenant_id" => "7", "app.private" => "PRIVATE-CONTEXT-MARKER"}
                 ]
               )
             end)

    records = drain_records([])

    assert Enum.any?(records, fn record ->
             get_in(record, [:attributes, "selecto.db_context.role"]) == @role
           end)

    assert Enum.any?(records, &(Map.get(&1, :db_context_role) == @role))
    refute inspect(records) =~ "PRIVATE-CONTEXT-MARKER"
    refute inspect(records) =~ "app.private"
  end

  defp drain_records(records) do
    receive do
      {:context_record, record} -> drain_records([record | records])
      {:context_audit, record} -> drain_records([record | records])
    after
      0 -> records
    end
  end

  test "role cache is bound to the actual session identity", ctx do
    assert {:ok, _} = rows(ctx.engine, db_context: @context)
    {result, calls} = WireTrace.calls(fn -> rows(ctx.engine, db_context: @context) end)
    assert {:ok, _} = result

    assert Enum.any?(
             calls,
             &(is_binary(&1) and String.contains?(&1, "session_user::pg_catalog.text OPERATOR"))
           )

    DBConnection.run(ctx.pool, fn conn ->
      Postgrex.query!(conn, "SET SESSION AUTHORIZATION #{@role}", [])

      try do
        # This identity may set itself, and the live SQL must test the changed
        # login rather than use the preceding superuser's cached grant.
        assert {:ok, _} =
                 rows(Selecto.with_runtime_connection(ctx.engine, conn), db_context: @context)
      after
        Postgrex.query!(conn, "SET SESSION AUTHORIZATION DEFAULT", [])
      end
    end)
  end

  test "wire exchanges are measured for native driver operations", ctx do
    baseline = Selecto.configure!(domain(), ctx.pool, adapter: Adapter)

    operations = [
      {"generated_read", fn engine, opts -> rows(engine, opts) end},
      {"hand_built_read",
       fn engine, opts ->
         Adapter.execute(
           engine.connection,
           "SELECT id FROM selecto_test_context_items ORDER BY id",
           [],
           Keyword.merge([selecto_read: true], adapter_opts(engine, opts))
         )
       end},
      {"governed_write",
       fn engine, opts -> SelectoUpdato.execute(update(engine, 1), engine, opts) end}
    ]

    measures =
      Enum.map(operations, fn {name, operation} ->
        # Warm named application statements and the successful role cache.
        assert {:ok, _} = operation.(baseline, [])
        assert {:ok, _} = operation.(ctx.engine, db_context: @context)
        {base, a} = WireTrace.frames(fn -> operation.(baseline, []) end)
        {context, b} = WireTrace.frames(fn -> operation.(ctx.engine, db_context: @context) end)
        assert {:ok, _} = base
        assert {:ok, _} = context
        %{operation: name, baseline: length(a), context: length(b), delta: length(b) - length(a)}
      end)

    stream_op = fn engine, opts ->
      {:ok, stream} = Selecto.execute_stream(query(engine), Keyword.merge([max_rows: 1], opts))
      Enum.take(stream, 1)
    end

    # Stream I/O belongs to a pinned producer task. Observe actual socket sends
    # across that task too, restricted to this disposable server's TCP port.
    stream_op.(baseline, [])
    stream_op.(ctx.engine, db_context: @context)
    {_, a} = all_frames(fn -> stream_op.(baseline, []) end)
    {_, b} = all_frames(fn -> stream_op.(ctx.engine, db_context: @context) end)

    measures =
      measures ++
        [
          %{
            operation: "bounded_stream_one_fetch_close",
            baseline: length(a),
            context: length(b),
            delta: length(b) - length(a)
          }
        ]

    measures =
      Postgrex.transaction(ctx.pool, fn conn ->
        Postgrex.query!(
          conn,
          "SELECT set_config('role',$1,true),set_config('app.tenant_id','7',true)",
          [@role]
        )

        rows(Selecto.with_runtime_connection(ctx.engine, conn), db_context: @context)

        {_, a} =
          WireTrace.frames(fn -> rows(Selecto.with_runtime_connection(baseline, conn), []) end)

        {_, b} =
          WireTrace.frames(fn ->
            rows(Selecto.with_runtime_connection(ctx.engine, conn), db_context: @context)
          end)

        measures ++
          [
            %{
              operation: "caller_owned_generated_read",
              baseline: length(a),
              context: length(b),
              delta: length(b) - length(a)
            }
          ]
      end)
      |> elem(1)

    # Additional declared settings stay in the same parameterized statement.
    {_, one} = WireTrace.frames(fn -> rows(ctx.engine, db_context: @context) end)

    {_, many} =
      WireTrace.frames(fn ->
        rows(ctx.engine,
          db_context: [role: @role, settings: %{"app.tenant_id" => "7", "app.other" => "private"}]
        )
      end)

    assert length(one) == length(many)

    if path = System.get_env("DBCTX_WIRE_REPORT"),
      do: File.write!(path, Jason.encode!(measures, pretty: true))

    IO.puts("DB context wire exchanges: " <> Jason.encode!(measures))
  end

  defp all_frames(fun) do
    caller = self()
    port = ConnectionOptions.options()[:port]
    tracer = spawn_link(fn -> collect_frames(caller, port, []) end)
    :erlang.trace_pattern({:gen_tcp, :send, 2}, true, [:global])
    :erlang.trace(:all, true, [:call, {:tracer, tracer}])

    result =
      try do
        fun.()
      after
        :erlang.trace(:all, false, [:call])
        :erlang.trace_pattern({:gen_tcp, :send, 2}, false, [:global])
      end

    delivered = :erlang.trace_delivered(:all)

    receive do
      {:trace_delivered, :all, ^delivered} -> :ok
    after
      1000 -> flunk("wire trace delivery timed out")
    end

    send(tracer, :collect)

    receive do
      {:frames, frames} -> {result, frames}
    after
      1000 -> flunk("wire tracer did not finish")
    end
  end

  defp collect_frames(caller, port, frames) do
    receive do
      {:trace, _, :call, {:gen_tcp, :send, [socket, bytes]}} ->
        frames =
          case :inet.peername(socket) do
            {:ok, {_, ^port}} -> [IO.iodata_to_binary(bytes) | frames]
            _ -> frames
          end

        collect_frames(caller, port, frames)

      :collect ->
        send(caller, {:frames, Enum.reverse(frames)})
    end
  end

  defp adapter_opts(engine, opts) do
    {:ok, opts} = Selecto.DBContext.prepare(engine, opts)
    opts
  end
end
