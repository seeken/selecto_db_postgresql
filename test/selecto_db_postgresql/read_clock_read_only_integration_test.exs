Code.require_file("../support/wire_trace.exs", __DIR__)

defmodule SelectoDBPostgreSQL.ReadClockReadOnlyIntegrationTest do
  use ExUnit.Case, async: false

  alias SelectoDBPostgreSQL.{Adapter, WireTrace}
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres

  defmodule Repo do
    use Ecto.Repo, otp_app: :selecto_db_postgresql, adapter: Ecto.Adapters.Postgres
  end

  setup do
    # With the default 256 names, two statements of one test sometimes share one,
    # and preparing them again adds round trips.
    previous = Application.get_env(:selecto_db_postgresql, :statement_cache, true)
    Application.put_env(:selecto_db_postgresql, :statement_cache, 1_000_000)
    on_exit(fn -> Application.put_env(:selecto_db_postgresql, :statement_cache, previous) end)

    opts = Keyword.put(ConnectionOptions.options(), :pool_size, 1)
    pool = start_supervised!({Postgrex, opts})
    table = "ro_clock_#{System.unique_integer([:positive])}"

    for sql <- [
          "CREATE TABLE #{table} (id integer PRIMARY KEY)",
          "INSERT INTO #{table} VALUES (1)",
          "CREATE TABLE #{table}_log (id integer)",
          "CREATE FUNCTION #{table}_write() RETURNS integer LANGUAGE plpgsql AS $$ BEGIN INSERT INTO #{table}_log VALUES (1); RETURN 1; END $$",
          "CREATE VIEW #{table}_view AS SELECT id, #{table}_write() AS written FROM #{table}",
          "CREATE ROLE #{table}_role",
          "GRANT SELECT, INSERT ON #{table}, #{table}_log, #{table}_view TO #{table}_role"
        ],
        do: Postgrex.query!(pool, sql, [])

    on_exit(fn ->
      {:ok, cleanup} = Postgrex.start_link(opts)

      for sql <- [
            "DROP VIEW #{table}_view",
            "DROP FUNCTION #{table}_write()",
            "DROP TABLE #{table}_log, #{table}",
            "DROP ROLE #{table}_role"
          ],
          do: Postgrex.query!(cleanup, sql, [])

      GenServer.stop(cleanup)
    end)

    %{pool: pool, table: table, opts: opts}
  end

  defp engine(connection, table) do
    Selecto.configure!(
      %{
        name: "ReadClockReadOnly",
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
          "locked" => %{
            type: :integer,
            select: "(SELECT id FROM #{table} WHERE id = 1 FOR UPDATE)"
          }
        }
      },
      connection,
      adapter: Adapter
    )
  end

  defp query(connection, table), do: engine(connection, table) |> Selecto.select(["raw"])

  defp operation(:execute, query, opts), do: Selecto.execute(query, opts)
  defp operation(:metadata, query, opts), do: Selecto.execute_with_metadata(query, opts)

  defp operation(:count, query, opts),
    do: query |> Selecto.select([{:count, "*"}]) |> Selecto.execute(opts)

  defp operation(:count_metadata, query, opts),
    do: Selecto.execute_count_with_metadata(query, opts)

  defp operation(:stream, query, opts) do
    with {:ok, stream} <- Selecto.execute_stream(query, opts), do: Enum.to_list(stream)
  rescue
    error in Selecto.Error -> {:error, error}
  end

  defp assert_read_only(result) do
    assert {:error, %Selecto.Error{} = error} = result
    assert error.message == "PostgreSQL refuses a read that tried to write"
    assert error.details.reason == :read_only_read
    error
  end

  defp assert_clean(ctx) do
    assert Postgrex.query!(ctx.pool, "SELECT count(*) FROM #{ctx.table}_log", []).rows == [[0]]
    assert Postgrex.query!(ctx.pool, "SHOW transaction_read_only", []).rows == [["off"]]
  end

  for mode <- [:execute, :metadata, :count, :count_metadata, :stream],
      context? <- [false, true] do
    test "#{mode} restores read-only protection with context=#{context?}", ctx do
      connection =
        if unquote(context?),
          do:
            Selecto.DBContext.configure!(Adapter, ctx.pool,
              allowed_roles: [ctx.table <> "_role"],
              allowed_settings: ["app."]
            ),
          else: ctx.pool

      opts =
        if unquote(context?),
          do: [db_context: [role: ctx.table <> "_role", settings: %{"app.ro_clock" => "yes"}]],
          else: []

      # A predicate forces the writing function to run even in count queries.
      read = query(connection, ctx.table) |> Selecto.filter([{"raw", 1}])
      explicit = operation(unquote(mode), Selecto.timezone(read, "UTC"), opts)
      expected = assert_read_only(explicit)
      actual = operation(unquote(mode), read, opts)
      assert_read_only(actual)
      assert elem(actual, 1) == expected
      assert_clean(ctx)
    end
  end

  for handle <- [:pool, :pool_tuple, :checkout, :repo], kind <- [:mixed, :deadline] do
    test "#{handle} protects a clock-owned #{kind} read", ctx do
      run = fn connection ->
        {read, opts} =
          if unquote(kind) == :mixed,
            do: {query(connection, ctx.table), []},
            else:
              {engine(connection, ctx.table <> "_view") |> Selecto.select(["written"]),
               [timeout: 5_000]}

        assert_read_only(Selecto.execute(read, opts))
      end

      case unquote(handle) do
        :pool ->
          run.(ctx.pool)

        :pool_tuple ->
          run.({:pool, ctx.pool})

        :checkout ->
          DBConnection.run(ctx.pool, run)

        :repo ->
          start_supervised!({Repo, Keyword.put(ctx.opts, :log, false)})
          run.(Repo)
      end

      assert_clean(ctx)
    end
  end

  for mode <- [:execute, :stream], text <- [:write, :lock] do
    test "clock-owned hand-built #{mode} refuses #{text} text", ctx do
      sql =
        case unquote(text) do
          :write ->
            "WITH changed AS (INSERT INTO #{ctx.table}_log VALUES (1) RETURNING id) SELECT * FROM changed"

          :lock ->
            "SELECT id FROM #{ctx.table} FOR UPDATE"
        end

      opts = if unquote(mode) == :stream, do: [read_clock_stream: true], else: []

      result =
        Selecto.ReadClock.with_read(engine(ctx.pool, ctx.table), opts, fn scoped ->
          read_opts = [
            selecto_read: true,
            selecto_read_clock_owned: scoped.runtime.metadata.read_clock_owned
          ]

          case unquote(mode) do
            :execute ->
              Adapter.execute(scoped.runtime.connection, sql, [], read_opts)

            :stream ->
              try do
                with {:ok, rows} <-
                       Adapter.stream(
                         scoped.runtime.connection,
                         sql,
                         [],
                         Keyword.put(read_opts, :selecto_read_stream, true)
                       ),
                     do: {:ok, Enum.to_list(rows)}
              rescue
                error in Selecto.Error -> {:error, error}
              end
          end
        end)

      assert_read_only(result)
      assert_clean(ctx)
    end
  end

  test "set operands share the protected clock transaction", ctx do
    left = query(ctx.pool, ctx.table)
    right = query(ctx.pool, ctx.table)
    read = Selecto.union(left, right)
    assert_read_only(Selecto.execute(read))
    assert_clean(ctx)
  end

  test "raw text that locks rows is refused alike with either zone", ctx do
    read = engine(ctx.pool, ctx.table) |> Selecto.select(["locked"])

    for opts <- [[], [timeout: 5_000]] do
      assert {:error, omitted} = Selecto.execute(read, opts)
      assert {:error, explicit} = read |> Selecto.timezone("UTC") |> Selecto.execute(opts)
      assert omitted == explicit
      assert omitted.message == "PostgreSQL refuses a read that tried to write"
    end
  end

  test "host Selecto nesting, Postgrex and raw BEGIN retain write access", ctx do
    write = fn connection ->
      assert Postgrex.query!(connection, "SHOW transaction_read_only", []).rows == [["off"]]
      Postgrex.query!(connection, "INSERT INTO #{ctx.table}_log VALUES (2)", [])
    end

    read = query(ctx.pool, ctx.table)

    assert {:ok, :ok} =
             Selecto.transaction(read, fn outer ->
               assert {:ok, :ok} =
                        Selecto.transaction(outer, fn inner ->
                          assert {:ok, _} = Selecto.execute(inner, timeout: 5_000)
                          write.(inner.runtime.connection)
                          :ok
                        end)

               write.(outer.runtime.connection)
               :ok
             end)

    assert {:ok, :ok} =
             Postgrex.transaction(ctx.pool, fn tx ->
               assert {:ok, _} = Selecto.execute(query(tx, ctx.table), timeout: 5_000)
               write.(tx)
               :ok
             end)

    DBConnection.run(ctx.pool, fn conn ->
      Postgrex.query!(conn, "BEGIN", [])

      try do
        assert {:ok, _} = Selecto.execute(query(conn, ctx.table), timeout: 5_000)
        write.(conn)
      after
        Postgrex.query!(conn, "ROLLBACK", [])
      end
    end)
  end

  test "Repo transactions, raw BEGIN and Sandbox retain write access", ctx do
    start_supervised!(
      {Repo, Keyword.merge(ctx.opts, log: false, pool: Ecto.Adapters.SQL.Sandbox)}
    )

    :ok = Ecto.Adapters.SQL.Sandbox.mode(Repo, :manual)
    :ok = Ecto.Adapters.SQL.Sandbox.checkout(Repo)

    read = fn ->
      assert {:ok, _} = Selecto.execute(query(Repo, ctx.table), timeout: 5_000)
      assert Ecto.Adapters.SQL.query!(Repo, "SHOW transaction_read_only", []).rows == [["off"]]
      Ecto.Adapters.SQL.query!(Repo, "INSERT INTO #{ctx.table}_log VALUES (3)", [])
      :ok
    end

    assert :ok = read.()
    assert {:ok, :ok} = Repo.transaction(read)
    :ok = Ecto.Adapters.SQL.Sandbox.checkin(Repo)
    :ok = Ecto.Adapters.SQL.Sandbox.checkout(Repo, sandbox: false)

    Repo.checkout(
      fn ->
        Ecto.Adapters.SQL.query!(Repo, "BEGIN", [])

        try do
          read.()
        after
          Ecto.Adapters.SQL.query!(Repo, "ROLLBACK", [])
        end
      end,
      sandbox: false
    )
  end

  test "generated reads without a deadline retain explicit-zone behavior", ctx do
    read = engine(ctx.pool, ctx.table <> "_view") |> Selecto.select(["written"])

    for read <- [read, Selecto.timezone(read, "UTC")] do
      assert {:ok, {[[1]], _, _}} = Selecto.execute(read)
    end

    assert Postgrex.query!(ctx.pool, "SELECT count(*) FROM #{ctx.table}_log", []).rows == [[2]]
  end

  test "mixed reads stay protected when generated read-only enforcement is disabled", ctx do
    previous = Application.fetch_env(:selecto_db_postgresql, :read_only_reads)
    Application.put_env(:selecto_db_postgresql, :read_only_reads, false)

    on_exit(fn ->
      case previous do
        {:ok, value} -> Application.put_env(:selecto_db_postgresql, :read_only_reads, value)
        :error -> Application.delete_env(:selecto_db_postgresql, :read_only_reads)
      end
    end)

    assert_read_only(Selecto.execute(query(ctx.pool, ctx.table)))
    assert_clean(ctx)
  end

  test "raw host context reads preserve admission and host writes", ctx do
    DBConnection.run(ctx.pool, fn conn ->
      Postgrex.query!(conn, "BEGIN", [])
      Postgrex.query!(conn, "SET LOCAL ROLE #{ctx.table}_role", [])
      Postgrex.query!(conn, "SELECT set_config('app.ro_clock', 'yes', true)", [])

      runtime =
        Selecto.DBContext.configure!(Adapter, conn,
          allowed_roles: [ctx.table <> "_role"],
          allowed_settings: ["app."]
        )

      read = query(runtime, ctx.table)
      opts = [db_context: [role: ctx.table <> "_role", settings: %{"app.ro_clock" => "yes"}]]

      try do
        assert {:ok, _} = Selecto.execute(read, opts)
        assert Postgrex.query!(conn, "SHOW transaction_read_only", []).rows == [["off"]]
        Postgrex.query!(conn, "INSERT INTO #{ctx.table}_log VALUES (4)", [])

        assert {:error, %{code: :db_context_mismatch}} =
                 Selecto.execute(read,
                   db_context: [
                     role: ctx.table <> "_role",
                     settings: %{"app.ro_clock" => "wrong"}
                   ]
                 )

        Postgrex.query!(conn, "INSERT INTO #{ctx.table}_log VALUES (5)", [])
      after
        Postgrex.query!(conn, "ROLLBACK", [])
      end
    end)

    assert_clean(ctx)
  end

  test "failed reads in raw BEGIN leave rollback to the host", ctx do
    DBConnection.run(ctx.pool, fn conn ->
      Postgrex.query!(conn, "BEGIN", [])
      read = engine(conn, ctx.table) |> Selecto.select(["failing"])
      assert {:error, _} = Selecto.execute(read)
      assert DBConnection.status(conn) == :error
      assert {:ok, _} = Postgrex.query(conn, "ROLLBACK", [])
      assert Postgrex.query!(conn, "SELECT 1", []).rows == [[1]]
    end)
  end

  for mode <- [:deadline, :context] do
    test "generated clock reads add no wire trips for #{mode}", ctx do
      {connection, opts, frames_expected} =
        case unquote(mode) do
          :deadline ->
            {ctx.pool, [timeout: 5_000], 8}

          :context ->
            runtime =
              Selecto.DBContext.configure!(Adapter, ctx.pool,
                allowed_roles: [ctx.table <> "_role"],
                allowed_settings: ["app."]
              )

            {runtime,
             [db_context: [role: ctx.table <> "_role", settings: %{"app.ro_clock" => "yes"}]], 6}
        end

      read = engine(connection, ctx.table) |> Selecto.select(["id"]) |> Selecto.as_of("yesterday")
      assert {:ok, _} = Selecto.execute(read, opts)
      {result, frames} = WireTrace.frames(fn -> Selecto.execute(read, opts) end)
      assert {:ok, {[[1]], _, _}} = result
      assert length(frames) == frames_expected
    end
  end

  test "ordinary generated clock reads keep their wire shape", ctx do
    read = engine(ctx.pool, ctx.table) |> Selecto.select(["id"]) |> Selecto.as_of("yesterday")
    assert {:ok, _} = Selecto.execute(read)
    {result, frames} = WireTrace.frames(fn -> Selecto.execute(read) end)
    assert {:ok, {[[1]], _, _}} = result
    # BEGIN, one prepared clock sample, one prepared read, COMMIT.
    assert length(frames) == 4
  end

  for handle <- [:pool_tuple, :pool_map, :managed_pool, :checkout, :repo] do
    test "#{handle} runs a read that uses no clock", ctx do
      run = fn connection ->
        read = engine(connection, ctx.table) |> Selecto.select(["id"])

        for opts <- [[], [timeout: 5_000]],
            query <- [read, Selecto.timezone(read, "UTC"), Selecto.as_of(read, "yesterday")] do
          assert {:ok, {[[1]], ["id"], ["id"]}} = Selecto.execute(query, opts)
        end
      end

      case unquote(handle) do
        :pool_tuple ->
          run.({:pool, ctx.pool})

        :pool_map ->
          run.({:pool, %{pool: ctx.pool}})

        :managed_pool ->
          {:ok, pool} = Selecto.ConnectionPool.start_pool(ctx.opts, adapter: Adapter)
          run.({:pool, pool})
          Selecto.ConnectionPool.stop_pool(pool)

        :checkout ->
          DBConnection.run(ctx.pool, run)

        :repo ->
          start_supervised!({Repo, Keyword.put(ctx.opts, :log, false)})
          run.(Repo)
      end
    end
  end

  test "a read that uses no clock is one round trip, with no transaction", ctx do
    read = engine(ctx.pool, ctx.table) |> Selecto.select(["id"]) |> Selecto.filter([{"id", 1}])
    assert {:ok, _} = Selecto.execute(read)
    {result, frames} = WireTrace.frames(fn -> Selecto.execute(read) end)
    assert {:ok, {[[1]], _, _}} = result
    assert length(frames) == 1

    {result, calls} = WireTrace.calls(fn -> Selecto.execute(read) end)
    assert {:ok, {[[1]], _, _}} = result
    refute Enum.any?(calls, &(IO.iodata_to_binary(&1) =~ ~r/BEGIN|TimeZone|CURRENT_DATE/i))
  end
end
