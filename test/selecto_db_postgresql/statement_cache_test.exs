Code.require_file("../support/wire_trace.exs", __DIR__)

defmodule SelectoDBPostgreSQL.StatementCacheTest do
  # The `:statement_cache` setting (on by default): a statement is prepared once per connection
  # under a hash-slot name, so a repeated statement costs one round trip
  # (Bind/Execute) instead of two (Parse/Describe, then Bind/Execute). A name
  # the server lost or whose result type changed is prepared again, and
  # `statement_cache: false` is the opt-out for transaction-mode poolers.
  use ExUnit.Case, async: false

  alias Selecto.Write.{Batch, Command, Error}
  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions
  alias SelectoDBPostgreSQL.WireTrace
  alias SelectoDBPostgreSQL.WriteParameter

  setup do
    previous = Application.fetch_env(:selecto_db_postgresql, :statement_cache)

    on_exit(fn ->
      case previous do
        {:ok, value} -> Application.put_env(:selecto_db_postgresql, :statement_cache, value)
        :error -> Application.delete_env(:selecto_db_postgresql, :statement_cache)
      end
    end)

    :ok
  end

  describe "unnamed/1" do
    test "drops a statement name, from the caller's options too" do
      assert Adapter.unnamed(timeout: 5) == [timeout: 5]
      assert Adapter.unnamed(cache_statement: "x") == []
    end
  end

  describe "statement_cache_opts/3" do
    test "is on (256 slots) by default" do
      Application.delete_env(:selecto_db_postgresql, :statement_cache)

      assert Adapter.statement_cache_opts("SELECT 1", [], timeout: 5) == [
               cache_statement: "selecto_#{:erlang.phash2("SELECT 1", 256)}",
               timeout: 5
             ]
    end

    test "leaves a statement unnamed when the cache is off (false or 0)" do
      for off <- [false, 0, nil, -1, :yes] do
        Application.put_env(:selecto_db_postgresql, :statement_cache, off)
        assert Adapter.statement_cache_opts("SELECT 1", [], []) == []
        assert Adapter.statement_cache_opts("SELECT 1", [], cache_statement: "q") == []
      end
    end

    test "names a statement by a hash slot of its SQL" do
      Application.put_env(:selecto_db_postgresql, :statement_cache, 1024)
      name = "selecto_#{:erlang.phash2("SELECT 1", 1024)}"
      assert Adapter.statement_cache_opts("SELECT 1", [], []) == [cache_statement: name]

      Application.put_env(:selecto_db_postgresql, :statement_cache, 1)

      assert Adapter.statement_cache_opts("SELECT 1", [], []) ==
               Adapter.statement_cache_opts("SELECT 2", [], [])
    end

    test "keeps commented and unprepared statements unnamed while caching WriteParameter statements" do
      Application.put_env(:selecto_db_postgresql, :statement_cache, true)

      assert Adapter.statement_cache_opts("SELECT 1", [], comment: "x") == [comment: "x"]
      assert Adapter.statement_cache_opts("SELECT 1", [], prepared: false) == [prepared: false]

      marked = [%WriteParameter{field: :id, value: "x"}]
      assert WriteParameter.marked?(marked)

      expected_name = "selecto_#{:erlang.phash2("SELECT $1", 256)}"

      assert Adapter.statement_cache_opts("SELECT $1", marked, []) == [
               cache_statement: expected_name
             ]

      assert Adapter.statement_cache_opts("SELECT $1", marked, comment: "x") == [comment: "x"]

      assert Adapter.statement_cache_opts("SELECT $1", marked, prepared: false) == [
               prepared: false
             ]

      Application.put_env(:selecto_db_postgresql, :statement_cache, false)
      assert Adapter.statement_cache_opts("SELECT $1", marked, []) == []
    end
  end

  describe "live" do
    @describetag :postgres

    setup do
      opts = Keyword.put(ConnectionOptions.options(), :pool_size, 1)
      {:ok, c} = Adapter.connect(opts)
      Process.unlink(c)
      table = "selecto_cache_#{System.unique_integer([:positive])}"

      for sql <- [
            "CREATE TABLE public.#{table} (id int PRIMARY KEY, org text NOT NULL)",
            "INSERT INTO public.#{table} VALUES (1, 't1'), (2, 't2')"
          ],
          do: Postgrex.query!(c, sql, [])

      on_exit(fn ->
        if Process.alive?(c), do: GenServer.stop(c)
        {:ok, d} = Postgrex.start_link(opts)
        Postgrex.query!(d, "DROP TABLE IF EXISTS public.#{table}", [])
        GenServer.stop(d)
      end)

      %{connection: c, table: table}
    end

    defp domain(table) do
      %{
        name: "U",
        source: %{
          source_table: table,
          primary_key: :id,
          tenant_field: :org,
          fields: [:id, :org],
          redact_fields: [],
          columns: %{id: %{type: :integer}, org: %{type: :string}},
          associations: %{}
        },
        schemas: %{},
        joins: %{}
      }
    end

    defp read(c, table) do
      domain(table)
      |> Selecto.configure!(c, adapter: Adapter, validate: false)
      |> Selecto.timezone("UTC")
      |> Selecto.with_tenant("t1")
      |> Selecto.select(["id"])
    end

    defp prepared(c) do
      Postgrex.query!(c, "SELECT name FROM pg_catalog.pg_prepared_statements", []).rows
      |> List.flatten()
    end

    test "by default a repeated read is one round trip on a named statement", ctx do
      Application.delete_env(:selecto_db_postgresql, :statement_cache)
      assert {:ok, {[[1]], _, _}} = Selecto.execute(read(ctx.connection, ctx.table))

      {result, frames} =
        WireTrace.frames(fn -> Selecto.execute(read(ctx.connection, ctx.table)) end)

      assert {:ok, {[[1]], _, _}} = result
      assert length(frames) == 1
      assert [name] = prepared(ctx.connection)
      assert name =~ ~r/\Aselecto_\d+\z/
    end

    test "the pooler opt-out: off, nothing is named and every read prepares again", ctx do
      for off <- [false, 0] do
        Application.put_env(:selecto_db_postgresql, :statement_cache, off)

        for _ <- 1..2 do
          {result, frames} =
            WireTrace.frames(fn -> Selecto.execute(read(ctx.connection, ctx.table)) end)

          assert {:ok, {[[1]], _, _}} = result
          # Parse/Describe, then Bind/Execute, each time (one send when named).
          assert length(frames) >= 2
        end

        {:ok, stream} =
          Adapter.stream(ctx.connection, "SELECT id FROM public.#{ctx.table}", [],
            selecto_read: true
          )

        assert length(Enum.to_list(stream)) == 2
        assert prepared(ctx.connection) == []
      end
    end

    test "statements sharing a slot replace each other and return their own rows", ctx do
      Application.put_env(:selecto_db_postgresql, :statement_cache, 1)

      for _ <- 1..2 do
        assert {:ok, %{rows: [[1]]}} = Adapter.execute(ctx.connection, "SELECT 1", [], [])
        assert {:ok, %{rows: [["two"]]}} = Adapter.execute(ctx.connection, "SELECT 'two'", [], [])
      end

      assert prepared(ctx.connection) == ["selecto_0"]
    end

    test "a statement whose result type changed under DDL is prepared again", ctx do
      c = ctx.connection
      sql = "SELECT * FROM public.#{ctx.table} WHERE id = $1"
      opts = [selecto_read: true, selecto_generated: true]

      assert {:ok, %{rows: [[1, "t1"]]}} = Adapter.execute(c, sql, [1], opts)
      assert [name] = prepared(c)

      Postgrex.query!(c, "ALTER TABLE public.#{ctx.table} ADD COLUMN n int DEFAULT 7", [])
      assert {:ok, %{rows: [[1, "t1", 7]]}} = Adapter.execute(c, sql, [1], opts)

      Postgrex.query!(c, "ALTER TABLE public.#{ctx.table} ALTER COLUMN n TYPE text", [])
      assert {:ok, %{rows: [[1, "t1", "7"]]}} = Adapter.execute(c, sql, [1], opts)

      # Still named, and one round trip again.
      {result, frames} = WireTrace.frames(fn -> Adapter.execute(c, sql, [1], opts) end)
      assert {:ok, %{rows: [[1, "t1", "7"]]}} = result
      assert length(frames) == 1
      assert prepared(c) == [name]
    end

    test "a statement the server dropped (26000) is prepared again", ctx do
      c = ctx.connection

      for discard <- ["DEALLOCATE ALL", "DISCARD ALL"] do
        assert {:ok, {[[1]], _, _}} = Selecto.execute(read(c, ctx.table))
        assert [_name] = prepared(c)

        Postgrex.query!(c, discard, [])
        assert prepared(c) == []

        {result, statements} = WireTrace.calls(fn -> Selecto.execute(read(c, ctx.table)) end)
        assert {:ok, {[[1]], _, _}} = result
        # The failed Bind, then the statement again.
        assert [statement, statement] = statements
        assert [_name] = prepared(c)
      end
    end

    test "inside a transaction an invalidated statement fails as the server said", ctx do
      c = ctx.connection
      sql = "SELECT id FROM public.#{ctx.table} WHERE id = $1"
      assert {:ok, %{rows: [[1]]}} = Adapter.execute(c, sql, [1], [])
      Postgrex.query!(c, "DEALLOCATE ALL", [])

      assert {:error, :rollback} =
               Postgrex.transaction(c, fn tx ->
                 assert {:error, %Postgrex.Error{postgres: %{pg_code: "26000"}}} =
                          Adapter.execute(tx, sql, [1], [])
               end)

      assert {:ok, %{rows: [[1]]}} = Adapter.execute(c, sql, [1], [])
    end

    test "a name the session already holds is never bound: the read runs unnamed", ctx do
      c = ctx.connection

      # On one pooled connection, so the names outlive each checkout.
      for slot <- 0..255 do
        Postgrex.query!(c, "PREPARE selecto_#{slot} AS SELECT 2, 't2'::text", [])
      end

      for _ <- 1..3 do
        assert {:ok, {[[1]], _, _}} = Selecto.execute(read(c, ctx.table))
      end

      assert length(prepared(c)) == 256
    end

    test "writes run in a transaction on named statements", ctx do
      c = ctx.connection
      update = "UPDATE public.#{ctx.table} SET org = org WHERE id = $1"

      for _ <- 1..3 do
        assert {:ok, {:ok, %{num_rows: 1}}} =
                 Postgrex.transaction(c, fn tx -> Adapter.execute(tx, update, [1], []) end)
      end

      assert [_name] = prepared(c)
    end

    test "warm governed writes with textual WriteParameters run in 3 round trips (BEGIN, Bind/Execute, COMMIT)",
         ctx do
      Application.delete_env(:selecto_db_postgresql, :statement_cache)
      c = ctx.connection

      {:ok, update_cmd} =
        Command.new(%{
          operation: :update,
          relation: "public.#{ctx.table}",
          assignments: [%{field: :org, value: {:literal, "t1"}}],
          predicate:
            {:and,
             [
               {:eq, {:field, :id}, {:literal, 1}},
               {:eq, {:field, :org}, {:literal, "t1"}}
             ]},
          metadata: %{tenant_fields: [:org]},
          expected_cardinality: {:exactly, 1}
        })

      # Cold write: BEGIN (1) + Close/Parse/Describe (2) + Bind/Execute (3) + COMMIT (4).
      {cold_result, cold_frames} =
        WireTrace.frames(fn -> Adapter.execute_write_unsafe(c, update_cmd, []) end)

      assert {:ok, %{affected_rows: 1}} = cold_result
      assert length(cold_frames) == 4
      assert Enum.count(cold_frames, &String.contains?(&1, "UPDATE")) == 1

      # Warm write: BEGIN (1) + Bind/Execute (2) + COMMIT (3).
      {warm_result, warm_frames} =
        WireTrace.frames(fn -> Adapter.execute_write_unsafe(c, update_cmd, []) end)

      assert {:ok, %{affected_rows: 1}} = warm_result
      assert length(warm_frames) == 3
      assert Enum.count(warm_frames, &String.contains?(&1, "UPDATE")) == 0

      # Public Postgrex.query/4 observability is preserved.
      {called_result, calls} =
        WireTrace.calls(fn -> Adapter.execute_write_unsafe(c, update_cmd, []) end)

      assert {:ok, %{affected_rows: 1}} = called_result
      assert [sql] = calls
      assert sql =~ "UPDATE public.#{ctx.table}"
      assert [name] = prepared(c)
      assert name =~ ~r/\Aselecto_\d+\z/
    end

    test "warm 10-command write batch with WriteParameters runs in 12 round trips (BEGIN + 10x1 + COMMIT)",
         ctx do
      Application.delete_env(:selecto_db_postgresql, :statement_cache)
      c = ctx.connection

      {:ok, batch} =
        Batch.new(
          Enum.map(1..10, fn _ ->
            {:ok, cmd} =
              Command.new(%{
                operation: :update,
                relation: "public.#{ctx.table}",
                assignments: [%{field: :org, value: {:literal, "t1"}}],
                predicate:
                  {:and,
                   [
                     {:eq, {:field, :id}, {:literal, 1}},
                     {:eq, {:field, :org}, {:literal, "t1"}}
                   ]},
                metadata: %{tenant_fields: [:org]},
                expected_cardinality: {:exactly, 1}
              })

            cmd
          end)
        )

      assert {:ok, results} = Adapter.execute_write_unsafe(c, batch, [])
      assert length(results) == 10

      {warm_result, warm_frames} =
        WireTrace.frames(fn -> Adapter.execute_write_unsafe(c, batch, []) end)

      assert {:ok, warm_results} = warm_result
      assert length(warm_results) == 10
      # BEGIN (1) + 10 cached Bind/Execute (10) + COMMIT (1) = 12 RTs (down from 32).
      assert length(warm_frames) == 12
    end

    test "statement_cache off leaves writes unnamed with zero server prepared statements", ctx do
      c = ctx.connection

      {:ok, cmd} =
        Command.new(%{
          operation: :update,
          relation: "public.#{ctx.table}",
          assignments: [%{field: :org, value: {:literal, "t1"}}],
          predicate: {:eq, {:field, :id}, {:literal, 1}},
          expected_cardinality: {:exactly, 1}
        })

      for off <- [false, 0] do
        Application.put_env(:selecto_db_postgresql, :statement_cache, off)
        assert {:ok, %{affected_rows: 1}} = Adapter.execute_write_unsafe(c, cmd, [])
        assert prepared(c) == []
      end
    end

    test "cached writes recover from DEALLOCATE ALL, DISCARD ALL, DDL type changes, and still roll back cardinality mismatches",
         ctx do
      Application.delete_env(:selecto_db_postgresql, :statement_cache)
      c = ctx.connection
      uuid = "0000000a-0000-0000-0000-000000000001"

      {:ok, update_cmd} =
        Command.new(%{
          operation: :update,
          relation: "public.#{ctx.table}",
          assignments: [%{field: :org, value: {:literal, "t1"}}],
          predicate:
            {:and,
             [
               {:eq, {:field, :id}, {:literal, 1}},
               {:eq, {:field, :org}, {:literal, "t1"}}
             ]},
          metadata: %{tenant_fields: [:org]},
          expected_cardinality: {:exactly, 1}
        })

      assert {:ok, %{affected_rows: 1}} = Adapter.execute_write_unsafe(c, update_cmd, [])
      assert [_name] = prepared(c)

      # DEALLOCATE ALL between owned writes transparently re-prepares.
      Postgrex.query!(c, "DEALLOCATE ALL", [])
      assert prepared(c) == []
      assert {:ok, %{affected_rows: 1}} = Adapter.execute_write_unsafe(c, update_cmd, [])
      assert [_name] = prepared(c)

      # DEALLOCATE ALL inside a caller-owned transaction also recovers via savepoint.
      Postgrex.query!(c, "DEALLOCATE ALL", [])

      assert {:ok, {:ok, %{affected_rows: 1}}} =
               Postgrex.transaction(c, fn tx ->
                 Adapter.execute_write_unsafe(tx, update_cmd, [])
               end)

      # Cardinality mismatch still rolls back tentative writes when statement is cached.
      {:ok, bad_card} =
        Command.new(%{
          operation: :update,
          relation: "public.#{ctx.table}",
          assignments: [%{field: :org, value: {:literal, "rolled-back"}}],
          predicate: {:eq, {:field, :id}, {:literal, 1}},
          expected_cardinality: {:exactly, 2}
        })

      assert {:error, %Error{type: :cardinality_mismatch}} =
               Adapter.execute_write_unsafe(c, bad_card, [])

      assert %{rows: [["t1"]]} =
               Postgrex.query!(c, "SELECT org FROM public.#{ctx.table} WHERE id = 1", [])

      # DDL changing UPDATE predicate column text -> uuid -> text recovers and enforces UUID rules.
      Postgrex.query!(c, "CREATE TEMP TABLE selecto_ddl_upd (id int PRIMARY KEY, org text)", [])
      Postgrex.query!(c, "INSERT INTO selecto_ddl_upd VALUES (1, $1)", [uuid])

      upd = fn org_val ->
        {:ok, cmd} =
          Command.new(%{
            operation: :update,
            relation: "selecto_ddl_upd",
            assignments: [%{field: :org, value: {:literal, org_val}}],
            predicate:
              {:and,
               [
                 {:eq, {:field, :id}, {:literal, 1}},
                 {:eq, {:field, :org}, {:literal, org_val}}
               ]},
            metadata: %{tenant_fields: [:org]},
            expected_cardinality: {:exactly, 1}
          })

        Adapter.execute_write_unsafe(c, cmd, [])
      end

      assert {:ok, %{affected_rows: 1}} = upd.(uuid)
      Postgrex.query!(c, "ALTER TABLE selecto_ddl_upd ALTER org TYPE uuid USING org::uuid", [])

      # Capitals are the same uuid, though another text.
      assert {:ok, %{affected_rows: 1}} = upd.(String.upcase(uuid))
      assert {:ok, %{affected_rows: 1}} = upd.(uuid)

      Postgrex.query!(c, "ALTER TABLE selecto_ddl_upd ALTER org TYPE text USING org::text", [])
      Postgrex.query!(c, "UPDATE selecto_ddl_upd SET org = 'not-a-uuid' WHERE id = 1", [])
      assert {:ok, %{affected_rows: 1}} = upd.("not-a-uuid")
    end

    test "text is never sent over the simple protocol", ctx do
      c = ctx.connection
      table = "public.#{ctx.table}"
      rows = fn -> elem(Adapter.execute(c, "SELECT count(*) FROM #{table}", [], []), 1).rows end

      for sql <- [
            "COMMIT; DELETE FROM #{table} WHERE id = 2",
            "COMMIT; DELETE FROM #{table} WHERE id = 2; BEGIN",
            "ROLLBACK; DELETE FROM #{table} WHERE id = 2",
            "BEGIN; DELETE FROM #{table} WHERE id = 2",
            "SAVEPOINT s; DELETE FROM #{table} WHERE id = 2"
          ] do
        assert {:error, _} = Adapter.execute(c, sql, [], selecto_read: true)
        assert {:error, _} = Adapter.execute(c, sql, [], [])
        assert rows.() == [[2]]
        assert DBConnection.run(c, &DBConnection.status/1) == :idle
      end

      for sql <- ["COMMIT", "ROLLBACK", "BEGIN", "SAVEPOINT q"] do
        assert {:error, %{details: %{reason: :hand_built_not_a_read}}} =
                 Adapter.execute(c, sql, [], selecto_read: true)

        assert DBConnection.run(c, &DBConnection.status/1) == :idle
      end

      # One statement is the extended protocol's own rule.
      assert {:error, %Postgrex.Error{postgres: %{code: :syntax_error}}} =
               Adapter.execute(c, "SELECT 1; SELECT 2", [], selecto_read: true)

      assert DBConnection.run(c, &DBConnection.status/1) == :idle

      assert {:ok, %{rows: [[1]]}} = Adapter.execute(c, "SELECT 1;", [], selecto_read: true)
    end
  end
end
