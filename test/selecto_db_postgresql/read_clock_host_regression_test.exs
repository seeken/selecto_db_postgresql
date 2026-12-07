defmodule SelectoDBPostgreSQL.ReadClockHostRegressionTest do
  use ExUnit.Case, async: false
  @moduletag :postgres
  alias SelectoDBPostgreSQL.Adapter, as: A

  defmodule Repo do
    use Ecto.Repo, otp_app: :selecto_db_postgresql, adapter: Ecto.Adapters.Postgres
  end

  defmodule CatchAdapter do
    for {f, arity} <- A.__info__(:functions), f != :transaction do
      args = Macro.generate_arguments(arity, __MODULE__)
      def unquote(f)(unquote_splicing(args)), do: A.unquote(f)(unquote_splicing(args))
    end

    def transaction(conn, fun, opts) do
      A.transaction(
        conn,
        fn tx ->
          try do
            fun.(tx)
          catch
            :throw, {:joined_clock_rollback, _} -> :intercepted
          end
        end,
        opts
      )
    end
  end

  setup do
    opts =
      Keyword.put(SelectoDBPostgreSQL.Verification.ConnectionOptions.options(), :pool_size, 1)

    pool = start_supervised!({Postgrex, opts})
    table = "ro_review_#{System.unique_integer([:positive])}"

    for sql <- [
          "CREATE TABLE #{table} (id integer PRIMARY KEY)",
          "INSERT INTO #{table} VALUES (1)",
          "CREATE TABLE #{table}_log (id integer)",
          "CREATE FUNCTION #{table}_write() RETURNS integer LANGUAGE plpgsql AS $$ BEGIN INSERT INTO #{table}_log VALUES (1); RETURN 1; END $$",
          "CREATE VIEW #{table}_view AS SELECT id, #{table}_write() AS written FROM #{table}"
        ],
        do: Postgrex.query!(pool, sql, [])

    on_exit(fn ->
      {:ok, p} = Postgrex.start_link(opts)
      Postgrex.query!(p, "DROP VIEW #{table}_view", [])
      Postgrex.query!(p, "DROP FUNCTION #{table}_write()", [])
      Postgrex.query!(p, "DROP TABLE #{table}_log, #{table}", [])
      GenServer.stop(p)
    end)

    %{pool: pool, opts: opts, table: table}
  end

  def engine(conn, table) do
    Selecto.configure!(
      %{
        name: "Review",
        source: %{
          source_table: table,
          primary_key: :id,
          fields: [:id, :written],
          columns: %{id: %{type: :integer}, written: %{type: :integer}},
          associations: %{}
        },
        schemas: %{},
        joins: %{},
        custom_columns: %{
          "raw" => %{
            type: :integer,
            select: "#{String.replace_suffix(table, "_view", "")}_write()"
          },
          "failing" => %{type: :integer, select: "1 / 0"},
          "constant" => %{type: :integer, select: "1"},
          "locked" => %{
            type: :integer,
            select: "(SELECT id FROM #{table} WHERE id = 1 FOR UPDATE)"
          }
        }
      },
      conn,
      adapter: A
    )
  end

  def zone(q, :omitted), do: q
  def zone(q, :explicit), do: Selecto.timezone(q, "UTC")
  def label(_tag, x), do: x

  test "host transaction reads neither use nor publish shared cache entries", c do
    start_supervised!({Repo, Keyword.put(c.opts, :log, false)})

    for kind <- [:postgrex, :repo], z <- [:explicit, :omitted], warm? <- [false, true] do
      pool = if kind == :repo, do: Repo, else: c.pool
      opts = [cache: true, cache_namespace: "#{c.table}_#{kind}_#{z}_#{warm?}"]
      query = fn conn -> engine(conn, c.table) |> Selecto.select(["id"]) |> zone(z) end
      outside = fn -> Selecto.execute(query.(pool) |> zone(:explicit), opts) end

      if warm?, do: assert({:ok, {[[1]], _, _}} = outside.())

      read = fn tx ->
        insert = "INSERT INTO #{c.table} VALUES (99)"
        if kind == :repo, do: Repo.query!(insert), else: Postgrex.query!(tx, insert, [])
        send(self(), {:inside, Selecto.execute(query.(tx), opts)})
        if kind == :repo, do: Repo.rollback(:done), else: Postgrex.rollback(tx, :done)
      end

      result =
        if kind == :repo,
          do: Repo.transaction(fn -> read.(Repo) end),
          else: Postgrex.transaction(c.pool, read)

      assert {:error, :done} = result
      assert_received {:inside, {:ok, {rows, _, _}}}
      assert Enum.sort(rows) == [[1], [99]]
      assert {:ok, {[[1]], _, _}} = outside.()
    end
  end

  test "host Postgrex transaction: adapter refusal must leave same usability for either zone",
       c do
    results =
      for z <- [:explicit, :omitted] do
        r =
          Postgrex.transaction(c.pool, fn tx ->
            q = engine(tx, c.table) |> zone(z)
            # A refused hand-built write: no failing SQL has been sent.
            result =
              Selecto.ReadClock.with_read(q, [], fn scoped ->
                A.execute(
                  scoped.runtime.connection,
                  "WITH changed AS (INSERT INTO #{c.table}_log VALUES (1) RETURNING id) SELECT * FROM changed",
                  [],
                  selecto_read: true
                )
              end)

            status = DBConnection.status(tx)
            write = Postgrex.query(tx, "INSERT INTO #{c.table}_log VALUES (2)", [])
            {result, status, write}
          end)

        label("host_refusal_#{z}", r)
        r
      end

    assert Enum.all?(results, &match?({:ok, {{:error, _}, :transaction, {:ok, _}}}, &1))
  end

  test "raw host BEGIN: SQL error and second read keep the host aborted", c do
    results =
      for z <- [:explicit, :omitted] do
        DBConnection.run(c.pool, fn tx ->
          Postgrex.query!(tx, "BEGIN", [])

          result =
            engine(tx, c.table) |> Selecto.select(["failing"]) |> zone(z) |> Selecto.execute()

          status = DBConnection.status(tx)
          second = engine(tx, c.table) |> Selecto.select(["id"]) |> zone(z) |> Selecto.execute()
          after_second = DBConnection.status(tx)
          next_write = Postgrex.query(tx, "INSERT INTO #{c.table}_log VALUES (99)", [])
          Postgrex.query!(tx, "ROLLBACK", [])

          persisted =
            Postgrex.query!(tx, "SELECT count(*) FROM #{c.table}_log WHERE id = 99", []).rows

          label("raw_error_#{z}", {result, status, second, after_second, next_write, persisted})
          assert status == :error
          assert after_second == :error
          assert persisted == [[0]]
          assert {:error, %Postgrex.Error{postgres: %{pg_code: "25P02"}}} = next_write
          second
        end)
      end

    assert hd(results) == List.last(results)
  end

  test "raw host BEGIN: non-SQL refusal restores deadline and keeps writes", c do
    for z <- [:explicit, :omitted] do
      DBConnection.run(c.pool, fn tx ->
        Postgrex.query!(tx, "BEGIN", [])
        Postgrex.query!(tx, "SET LOCAL statement_timeout = '3210ms'", [])

        result =
          Selecto.ReadClock.with_read(
            engine(tx, c.table) |> zone(z),
            [timeout: 5000],
            fn scoped ->
              A.execute(scoped.runtime.connection, "DELETE FROM #{c.table}", [],
                selecto_read: true
              )
            end
          )

        assert {:error, _} = result
        assert DBConnection.status(tx) == :transaction
        assert Postgrex.query!(tx, "SHOW statement_timeout", []).rows == [["3210ms"]]
        assert {:ok, _} = Postgrex.query(tx, "INSERT INTO #{c.table}_log VALUES (3)", [])
        Postgrex.query!(tx, "ROLLBACK", [])
      end)
    end
  end

  test "host callback started in a clock scope preserves host writes", c do
    results =
      for z <- [:explicit, :omitted] do
        q = engine(c.pool, c.table) |> Selecto.select(["constant"]) |> zone(z)

        result =
          Selecto.ReadClock.with_read(q, [], fn scoped ->
            Selecto.transaction(scoped, fn host ->
              read = Selecto.execute(host)
              tx = host.runtime.connection
              status = DBConnection.status(tx)
              ro = Postgrex.query(tx, "SHOW transaction_read_only", [])
              write = Postgrex.query(tx, "INSERT INTO #{c.table}_log VALUES (4)", [])
              label("nested_host_#{z}", {read, ro, status, write})
              {read, status, write}
            end)
          end)

        label("callback_host_#{z}", result)
        result
      end

    assert Enum.all?(results, &match?({:ok, {{:ok, _}, :transaction, {:ok, _}}}, &1))
  end

  test "host callback clears clock metadata only within its own scope", c do
    q = engine(c.pool, c.table) |> Selecto.select(["constant"])

    assert {:error, %Selecto.Error{details: %{reason: :read_only_read}}} =
             Selecto.ReadClock.with_read(q, [], fn clock ->
               assert clock.runtime.metadata.read_clock_owned

               assert {:ok, :host} =
                        Selecto.transaction(clock, fn host ->
                          refute Map.has_key?(host.runtime.metadata, :read_clock_owned)
                          refute Map.has_key?(host.runtime.metadata, :read_clock_stream_owned)
                          assert {:ok, _} = Selecto.execute(host)

                          assert {:ok, _} =
                                   Postgrex.query(
                                     host.runtime.connection,
                                     "INSERT INTO #{c.table}_log VALUES (11)",
                                     []
                                   )

                          :host
                        end)

               assert clock.runtime.metadata.read_clock_owned
               # The outer mixed read still receives read-only protection after return.
               clock |> Selecto.select(["raw"]) |> Selecto.execute()
             end)

    assert Postgrex.query!(c.pool, "SELECT count(*) FROM #{c.table}_log", []).rows == [[0]]
  end

  test "Repo and Sandbox no-results refusals leave host writes usable", c do
    start_supervised!({Repo, Keyword.merge(c.opts, log: false, pool: Ecto.Adapters.SQL.Sandbox)})
    :ok = Ecto.Adapters.SQL.Sandbox.mode(Repo, :manual)

    for z <- [:explicit, :omitted] do
      :ok = Ecto.Adapters.SQL.Sandbox.checkout(Repo)

      try do
        read = fn ->
          q =
            engine(Repo, c.table)
            |> Selecto.select(["id"])
            |> Selecto.filter([{"id", 999}])
            |> zone(z)

          assert {:error, %Selecto.Error{code: :no_results}} = Selecto.execute_one(q)

          assert {:ok, _} =
                   Ecto.Adapters.SQL.query(Repo, "INSERT INTO #{c.table}_log VALUES (12)", [])

          :read
        end

        assert :read = read.()
        assert {:ok, :read} = Repo.transaction(read)
      after
        Ecto.Adapters.SQL.Sandbox.checkin(Repo)
      end
    end

    assert Postgrex.query!(c.pool, "SELECT count(*) FROM #{c.table}_log", []).rows == [[0]]
  end

  test "clock ownership is query scoped, isolated and cleaned", c do
    other = start_supervised!({Postgrex, c.opts}, id: :other)
    q = engine(c.pool, c.table) |> Selecto.select(["id"])

    assert {:ok, _} =
             Selecto.ReadClock.with_read(q, [], fn scoped ->
               tx = scoped.runtime.connection
               assert scoped.runtime.metadata.read_clock_owned
               assert Process.get({A, :read_clock, tx.pool_ref}) == nil

               assert {:ok, _} =
                        Selecto.execute(
                          engine(other, c.table <> "_view")
                          |> Selecto.select(["written"])
                        )

               assert {:ok, _} =
                        Task.async(fn ->
                          assert Process.get({A, :read_clock, tx.pool_ref}) == nil

                          Selecto.execute(
                            engine(other, c.table <> "_view")
                            |> Selecto.select(["written"])
                          )
                        end)
                        |> Task.await()

               assert {:error, _} = Task.async(fn -> Selecto.execute(scoped) end) |> Task.await()
               Selecto.execute(scoped)
             end)

    assert Enum.all?(Process.get_keys(), fn
             {A, key, _} when key in [:read_clock, :joined_clock] -> false
             _ -> true
           end)

    assert Postgrex.query!(c.pool, "SHOW transaction_read_only", []).rows == [["off"]]
  end

  test "public clock callback: Repo.transaction must remain writable", c do
    start_supervised!({Repo, Keyword.put(c.opts, :log, false)})

    results =
      for z <- [:explicit, :omitted] do
        clock = fn ->
          r =
            Repo.transaction(fn ->
              q = engine(Repo, c.table) |> Selecto.select(["constant"]) |> Selecto.timezone("UTC")
              read = Selecto.execute(q)
              ro = Ecto.Adapters.SQL.query(Repo, "SHOW transaction_read_only", [])
              write = Ecto.Adapters.SQL.query(Repo, "INSERT INTO #{c.table}_log VALUES (5)", [])
              label("public_callback_#{z}", {read, ro, write})
              {read, ro, write}
            end)

          send(self(), {:host_result, z, r})
          ~U[2026-12-07 12:00:00Z]
        end

        outer = engine(Repo, c.table) |> Selecto.select(["id"]) |> zone(z)
        label("outer_callback_#{z}", Selecto.execute(outer, clock: clock))

        receive do
          {:host_result, ^z, r} -> r
        after
          1000 -> :no_callback
        end
      end

    assert Enum.all?(results, &match?({:ok, {{:ok, _}, {:ok, %{rows: [["off"]]}}, {:ok, _}}}, &1))
  end

  test "generated deadline locks and disabled read_only_reads remain writable", c do
    sql = "SELECT id FROM #{c.table} FOR UPDATE"

    for z <- [:explicit, :omitted] do
      q = engine(c.pool, c.table) |> zone(z)

      assert {:ok, _} =
               Selecto.ReadClock.with_read(q, [timeout: 5000], fn scoped ->
                 A.execute(scoped.runtime.connection, sql, [],
                   selecto_read: true,
                   selecto_generated: true,
                   timeout: 5000
                 )
               end)
    end

    previous = Application.fetch_env(:selecto_db_postgresql, :read_only_reads)
    Application.put_env(:selecto_db_postgresql, :read_only_reads, false)

    try do
      q = engine(c.pool, c.table <> "_view") |> Selecto.select(["written"])

      for z <- [:explicit, :omitted],
          do: assert({:ok, _} = Selecto.execute(zone(q, z), timeout: 5000))
    after
      case previous do
        {:ok, v} -> Application.put_env(:selecto_db_postgresql, :read_only_reads, v)
        :error -> Application.delete_env(:selecto_db_postgresql, :read_only_reads)
      end
    end
  end

  test "generated streams discard writes equally on pool and Repo", c do
    start_supervised!({Repo, Keyword.put(c.opts, :log, false)})
    previous = Application.fetch_env(:selecto_db_postgresql, :read_only_reads)
    Application.put_env(:selecto_db_postgresql, :read_only_reads, false)

    try do
      results =
        for handle <- [c.pool, Repo], z <- [:explicit, :omitted] do
          Postgrex.query!(c.pool, "TRUNCATE #{c.table}_log", [])
          q = engine(handle, c.table <> "_view") |> Selecto.select(["written"]) |> zone(z)
          {:ok, stream} = Selecto.execute_stream(q)
          rows = Enum.to_list(stream)
          log = Postgrex.query!(c.pool, "SELECT count(*) FROM #{c.table}_log", []).rows
          label("stream_#{inspect(handle)}_#{z}", {rows, log})
          log
        end

      assert Enum.all?(results, &(&1 == [[0]]))
    after
      case previous do
        {:ok, v} -> Application.put_env(:selecto_db_postgresql, :read_only_reads, v)
        :error -> Application.delete_env(:selecto_db_postgresql, :read_only_reads)
      end
    end
  end

  test "public execute_one refusal must not poison a Postgrex host transaction", c do
    results =
      for z <- [:explicit, :omitted] do
        r =
          Postgrex.transaction(c.pool, fn tx ->
            q =
              engine(tx, c.table)
              |> Selecto.select(["id"])
              |> Selecto.filter([{"id", 999}])
              |> zone(z)

            read = Selecto.execute_one(q)
            write = Postgrex.query(tx, "INSERT INTO #{c.table}_log VALUES (6)", [])
            label("execute_one_#{z}", {read, write})
            {read, write}
          end)

        label("execute_one_transaction_#{z}", r)
        r
      end

    assert Enum.all?(results, &match?({:ok, {{:error, _}, {:ok, _}}}, &1))
  end

  test "rescue between a joined clock error and raw host retains writes", c do
    for z <- [:explicit, :omitted] do
      DBConnection.run(c.pool, fn tx ->
        Postgrex.query!(tx, "BEGIN", [])
        q = engine(tx, c.table) |> Selecto.select(["id"]) |> zone(z)

        recovered =
          try do
            Selecto.execute(q, clock: fn -> raise "host clock failed" end)
          rescue
            e in RuntimeError -> e.message
          end

        assert recovered == "host clock failed"
        assert DBConnection.status(tx) == :transaction
        assert {:ok, _} = Postgrex.query(tx, "INSERT INTO #{c.table}_log VALUES (7)", [])
        Postgrex.query!(tx, "ROLLBACK", [])
      end)
    end
  end

  test "catcher between joined clock and callback preserves the read refusal", c do
    DBConnection.run(c.pool, fn tx ->
      Postgrex.query!(tx, "BEGIN", [])
      q = engine(tx, c.table) |> Selecto.select(["id"]) |> Selecto.filter([{"id", 999}])
      q = %{q | adapter: CatchAdapter, runtime: %{q.runtime | adapter: CatchAdapter}}
      assert {:error, %Selecto.Error{code: :no_results}} = Selecto.execute_one(q)
      assert DBConnection.status(tx) == :transaction
      assert {:ok, _} = Postgrex.query(tx, "INSERT INTO #{c.table}_log VALUES (8)", [])
      Postgrex.query!(tx, "ROLLBACK", [])
    end)
  end

  test "db_context host success restores deadline for both zones", c do
    role = c.table <> "_role"
    Postgrex.query!(c.pool, "CREATE ROLE #{role}", [])
    Postgrex.query!(c.pool, "GRANT SELECT, INSERT ON #{c.table}, #{c.table}_log TO #{role}", [])

    try do
      for z <- [:explicit, :omitted] do
        DBConnection.run(c.pool, fn tx ->
          Postgrex.query!(tx, "BEGIN", [])
          Postgrex.query!(tx, "SET LOCAL ROLE #{role}", [])
          Postgrex.query!(tx, "SET LOCAL statement_timeout = '3100ms'", [])
          Postgrex.query!(tx, "SELECT set_config('app.review', 'yes', true)", [])

          runtime =
            Selecto.DBContext.configure!(A, tx, allowed_roles: [role], allowed_settings: ["app."])

          q = engine(runtime, c.table) |> Selecto.select(["id"]) |> zone(z)
          opts = [timeout: 5000, db_context: [role: role, settings: %{"app.review" => "yes"}]]
          assert {:ok, _} = Selecto.execute(q, opts)
          assert Postgrex.query!(tx, "SHOW statement_timeout", []).rows == [["3100ms"]]
          assert Postgrex.query!(tx, "SHOW transaction_read_only", []).rows == [["off"]]
          assert {:ok, _} = Postgrex.query(tx, "INSERT INTO #{c.table}_log VALUES (9)", [])
          Postgrex.query!(tx, "ROLLBACK", [])
        end)
      end
    after
      Postgrex.query!(c.pool, "DROP OWNED BY #{role}", [])
      Postgrex.query!(c.pool, "DROP ROLE #{role}", [])
    end
  end

  test "ordinary SQL errors have equal public values and release the pool of one", c do
    q = engine(c.pool, c.table) |> Selecto.select(["failing"])
    assert {:error, expected} = Selecto.execute(zone(q, :explicit))
    assert {:error, actual} = Selecto.execute(q)
    assert actual == expected
    assert Postgrex.query!(c.pool, "SHOW transaction_read_only", []).rows == [["off"]]

    assert Enum.all?(Process.get_keys(), fn
             {A, key, _} when key in [:read_clock, :joined_clock] -> false
             _ -> true
           end)
  end

  test "Sandbox failed reads preserve the explicit-zone host behavior", c do
    start_supervised!({Repo, Keyword.merge(c.opts, log: false, pool: Ecto.Adapters.SQL.Sandbox)})
    :ok = Ecto.Adapters.SQL.Sandbox.mode(Repo, :manual)

    results =
      for z <- [:explicit, :omitted] do
        :ok = Ecto.Adapters.SQL.Sandbox.checkout(Repo)

        try do
          q = engine(Repo, c.table) |> zone(z)
          first = q |> Selecto.select(["failing"]) |> Selecto.execute()
          second = q |> Selecto.select(["id"]) |> Selecto.execute()
          write = Ecto.Adapters.SQL.query(Repo, "INSERT INTO #{c.table}_log VALUES (10)", [])
          label("sandbox_error_#{z}", {first, second, write})
          {first, second, match?({:ok, _}, write)}
        after
          Ecto.Adapters.SQL.Sandbox.checkin(Repo)
        end
      end

    assert hd(results) == List.last(results)
    assert Postgrex.query!(c.pool, "SELECT count(*) FROM #{c.table}_log", []).rows == [[0]]
  end
end
