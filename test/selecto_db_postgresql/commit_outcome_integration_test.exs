Code.require_file("../support/commit_proxy.exs", __DIR__)

defmodule SelectoDBPostgreSQL.CommitOutcomeIntegrationTest do
  @moduledoc """
  What a write says when its COMMIT fails: that the outcome is unknown when no answer
  came, and the server's refusal when one did.

  Every test needs a PostgreSQL server. A TCP relay loses the connection.
  """
  use ExUnit.Case, async: false

  alias SelectoDBPostgreSQL.{Adapter, CommitProxy}
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres
  @moduletag :capture_log

  @unknown "The connection was lost while the write was being saved. It may have been saved."

  defmodule Repo do
    use Ecto.Repo, otp_app: :selecto_db_postgresql, adapter: Ecto.Adapters.Postgres
  end

  setup_all do
    schema = "selecto_commit_#{System.unique_integer([:positive])}"
    options = Keyword.put(ConnectionOptions.options(), :parameters, search_path: schema)
    {:ok, _} = Application.ensure_all_started(:ecto_sql)
    {:ok, direct} = options |> Keyword.put(:pool_size, 1) |> Postgrex.start_link()
    Process.unlink(direct)

    for statement <- [
          "CREATE SCHEMA #{schema}",
          "CREATE TABLE #{schema}.places (id int PRIMARY KEY)",
          "CREATE TABLE #{schema}.orders (id int PRIMARY KEY, tenant_id int NOT NULL, " <>
            "reference text, status text NOT NULL DEFAULT 'open', place_id int " <>
            "REFERENCES #{schema}.places (id) DEFERRABLE INITIALLY DEFERRED, " <>
            "UNIQUE (tenant_id, reference) DEFERRABLE INITIALLY DEFERRED)",
          "CREATE TABLE #{schema}.lines (id int PRIMARY KEY, tenant_id int NOT NULL, " <>
            "order_id int NOT NULL REFERENCES #{schema}.orders (id), note text)",
          # `raise 40001` as a reference fails the COMMIT with that SQLSTATE.
          "CREATE FUNCTION #{schema}.refuse() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN " <>
            "IF NEW.reference LIKE 'raise %' THEN RAISE EXCEPTION 'secret text' " <>
            "USING ERRCODE = substr(NEW.reference, 7); END IF; RETURN NULL; END $$",
          "CREATE CONSTRAINT TRIGGER refuse AFTER INSERT OR UPDATE ON #{schema}.orders " <>
            "DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION #{schema}.refuse()"
        ],
        do: Postgrex.query!(direct, statement, [])

    on_exit(fn ->
      {:ok, admin} = Postgrex.start_link(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
      Postgrex.query!(admin, "DROP SCHEMA #{schema} CASCADE", [])
    end)

    %{direct: direct, options: options}
  end

  setup %{direct: direct, options: options} do
    Postgrex.query!(direct, "TRUNCATE orders, lines", [])

    Postgrex.query!(
      direct,
      "INSERT INTO orders VALUES (1, 7, 'one'), (2, 8, 'two')",
      []
    )

    proxy = CommitProxy.start(Keyword.fetch!(options, :port))
    lossy = Keyword.merge(options, port: proxy.port, pool_size: 1, backoff_min: 10)
    {:ok, pool} = Postgrex.start_link(lossy)
    Process.unlink(pool)
    on_exit(fn -> if Process.alive?(pool), do: GenServer.stop(pool) end)
    %{proxy: proxy, pool: pool, lossy: lossy}
  end

  for form <- [:insert, :update, :batch, :nested, :action, :effects] do
    describe "#{form} on a pool" do
      @describetag form: form

      test "that loses the answer to COMMIT is of unknown outcome, saved once", ctx do
        CommitProxy.arm(ctx.proxy, :lose_answer)
        assert_unknown(write(ctx.form, ctx.pool))
        assert CommitProxy.fired?(ctx.proxy)
        assert saved?(ctx.direct, ctx.form)

        # The pool has another connection for the next write.
        assert {:ok, _result} = write(:insert, ctx.pool, 50)
      end

      test "that a FATAL error ends at COMMIT is of unknown outcome", ctx do
        CommitProxy.arm(ctx.proxy, {:fatal, "57P01"})
        assert_unknown(write(ctx.form, ctx.pool))
        assert saved?(ctx.direct, ctx.form)
      end

      # The driver runs the transaction of `effects` and does not show the server's answer.
      if form != :effects do
        test "whose COMMIT is answered with ROLLBACK is a failure", ctx do
          CommitProxy.arm(ctx.proxy, :rollback)
          assert {:error, error} = write(ctx.form, ctx.pool)
          refute error.code == :transaction_outcome_unknown
          refute saved?(ctx.direct, ctx.form)
        end
      end

      test "that loses the connection before COMMIT is an ordinary failure", ctx do
        CommitProxy.arm(ctx.proxy, :lose_before)
        assert {:error, error} = write(ctx.form, ctx.pool)
        assert CommitProxy.fired?(ctx.proxy)
        refute error.code == :transaction_outcome_unknown
        refute saved?(ctx.direct, ctx.form)
      end
    end
  end

  test "a connection that the host holds is not used again", ctx do
    CommitProxy.arm(ctx.proxy, :lose_answer)

    DBConnection.run(ctx.pool, fn held ->
      assert_unknown(write(:insert, held))
      assert DBConnection.status(held) == :error
      assert {:error, _closed} = Postgrex.query(held, "SELECT 1", [])
    end)

    assert saved?(ctx.direct, :insert)
  end

  test "an answer that does not come within the time limit is no answer", ctx do
    CommitProxy.arm(ctx.proxy, :hold_answer)

    assert_unknown(DBConnection.run(ctx.pool, &write(:insert, &1), timeout: 1_000))
    assert saved?(ctx.direct, :insert)
  end

  describe "an Ecto repository" do
    setup %{lossy: lossy} do
      Application.put_env(:selecto_db_postgresql, Repo, lossy)
      {:ok, repo} = Repo.start_link()
      Process.unlink(repo)
      on_exit(fn -> if Process.alive?(repo), do: Supervisor.stop(repo) end)
      :ok
    end

    test "that loses the answer to COMMIT is of unknown outcome", ctx do
      CommitProxy.arm(ctx.proxy, :lose_answer)
      assert_unknown(write(:insert, Repo))
      assert saved?(ctx.direct, :insert)
    end

    test "has the server's refusal of COMMIT", ctx do
      assert {:error, %{type: :native_constraint_violation} = error} =
               write(:insert, Repo, 10, place_id: 99)

      assert error.details.category == :foreign_key_violation
      refute saved?(ctx.direct, :insert)
    end

    test "that loses the connection before COMMIT is an ordinary failure", ctx do
      CommitProxy.arm(ctx.proxy, :lose_before)
      assert {:error, error} = write(:insert, Repo)
      refute error.code == :transaction_outcome_unknown
    end

    test "says the same of the host's own transaction with Selecto", ctx do
      CommitProxy.arm(ctx.proxy, :lose_answer)
      assert_unknown(Selecto.transaction(engine(Repo), &write_in(&1, 10)))
      assert saved?(ctx.direct, :insert)
    end
  end

  for form <- [:insert, :effects], connection <- [:pool, :held] do
    test "a refusal of COMMIT is the answer of #{form} on a #{connection} connection", ctx do
      write = fn attrs ->
        if unquote(connection) == :pool,
          do: write(unquote(form), ctx.pool, 10, attrs),
          else: DBConnection.run(ctx.pool, &write(unquote(form), &1, 10, attrs))
      end

      assert {:error, %{type: :native_constraint_violation, details: foreign}} =
               write.(place_id: 99)

      assert foreign.category == :foreign_key_violation

      assert {:error, %{type: :native_constraint_violation, details: unique}} =
               write.(reference: "one")

      assert unique.category == :unique_violation
      assert unique.columns == ["tenant_id", "reference"]

      for sqlstate <- ["40001", "40P01"] do
        assert {:error, error} = write.(reference: "raise #{sqlstate}")
        assert error.details.sqlstate == sqlstate
        refute error.code == :transaction_outcome_unknown
        refute inspect(error) =~ "secret"
      end

      # The server cannot say either.
      assert_unknown(write.(reference: "raise 40003"))

      refute saved?(ctx.direct, :insert)
      assert {:ok, _result} = write(:insert, ctx.pool)
    end
  end

  test "a transaction that an effect left failed is a failure", ctx do
    result =
      ctx.pool
      |> engine()
      |> Selecto.write()
      |> SelectoUpdato.insert(order(10, []))
      |> SelectoUpdato.execute(
        committed_effect_sink: fn transaction, _result, _context ->
          {:error, _ignored} = Postgrex.query(transaction, "SELECT 1 / 0", [])
          :ok
        end
      )

    assert {:error, error} = result
    refute error.code == :transaction_outcome_unknown
    refute saved?(ctx.direct, :insert)
  end

  describe "Selecto.transaction/3" do
    test "is of unknown outcome without an answer to COMMIT, and does not run twice", ctx do
      CommitProxy.arm(ctx.proxy, :lose_answer)

      assert_unknown(
        Selecto.transaction(engine(ctx.pool), fn tx ->
          send(self(), :ran)
          write_in(tx, 10)
        end)
      )

      assert_received :ran
      refute_received :ran
      assert saved?(ctx.direct, :insert)
    end

    test "has the server's refusal of COMMIT", ctx do
      assert {:error, error} =
               Selecto.transaction(engine(ctx.pool), &write_in(&1, 10, place_id: 99))

      assert error.details.category == :foreign_key_violation
      refute saved?(ctx.direct, :insert)
    end

    test "leaves the COMMIT to the host's transaction", ctx do
      CommitProxy.arm(ctx.proxy, :lose_answer)

      assert_raise DBConnection.ConnectionError, fn ->
        Postgrex.transaction(ctx.pool, fn held ->
          assert {:ok, _result} = Selecto.transaction(engine(held), &write_in(&1, 10))
        end)
      end
    end
  end

  defp assert_unknown(result) do
    assert {:error, error} = result
    assert error.code == :transaction_outcome_unknown
    assert error.type == :transaction_outcome_unknown
    assert error.message == @unknown
    assert error.details == %{transaction_state: :unknown}
  end

  defp write_in(tx, id, attrs \\ []) do
    {:ok, _result} =
      tx |> Selecto.write() |> SelectoUpdato.insert(order(id, attrs)) |> SelectoUpdato.execute()
  end

  defp write(form, connection, id \\ 10, attrs \\ [])

  defp write(:insert, connection, id, attrs) do
    connection
    |> engine()
    |> Selecto.write()
    |> SelectoUpdato.insert(order(id, attrs))
    |> SelectoUpdato.execute()
  end

  defp write(:update, connection, _id, _attrs) do
    connection
    |> engine()
    |> Selecto.write()
    |> SelectoUpdato.update(%{status: "changed"})
    |> SelectoUpdato.filter({"id", 1})
    |> SelectoUpdato.execute()
  end

  defp write(:batch, connection, id, _attrs) do
    SelectoUpdato.multi()
    |> SelectoUpdato.multi_insert(:first, orders(), order(id, []))
    |> SelectoUpdato.multi_insert(:second, orders(), order(id + 1, []))
    |> SelectoUpdato.run(engine(connection))
  end

  defp write(:nested, connection, id, _attrs) do
    attrs = Map.put(order(id, []), :lines, [%{id: id, note: "new"}])
    engine = engine(connection)
    engine |> Selecto.write() |> SelectoUpdato.insert(attrs) |> SelectoUpdato.execute()
  end

  defp write(:action, connection, _id, _attrs) do
    connection
    |> engine()
    |> Selecto.action(:archive)
    |> SelectoUpdato.target(1)
    |> SelectoUpdato.execute(capability_resolver: fn _, _, _ -> :enabled end)
  end

  # A committed effect has the driver run the transaction.
  defp write(:effects, connection, id, attrs) do
    connection
    |> engine()
    |> Selecto.write()
    |> SelectoUpdato.insert(order(id, attrs))
    |> SelectoUpdato.execute(committed_effect_sink: fn _transaction, _result, _context -> :ok end)
  end

  defp order(id, attrs), do: Map.merge(%{id: id, reference: "new #{id}"}, Map.new(attrs))

  defp saved?(direct, form) do
    [[orders, lines, one]] =
      Postgrex.query!(
        direct,
        "SELECT (SELECT count(*) FROM orders WHERE id > 9), (SELECT count(*) FROM lines), " <>
          "(SELECT status FROM orders WHERE id = 1)",
        []
      ).rows

    {orders, lines, one} ==
      case form do
        :update -> {0, 0, "changed"}
        :action -> {0, 0, "archived"}
        :batch -> {2, 0, "open"}
        :nested -> {1, 1, "open"}
        _insert -> {1, 0, "open"}
      end
  end

  defp engine(connection) do
    orders()
    |> Selecto.configure!(connection, adapter: Adapter)
    |> Selecto.with_tenant(7)
  end

  defp orders do
    "orders"
    |> domain(%{reference: :string, status: :string, place_id: :integer})
    |> put_in([:writes, :transitions], %{status: %{"open" => ["archived"]}})
    |> put_in([:writes, :relationships], %{
      lines: %{
        writable: true,
        cardinality: :many,
        ownership: :owned,
        allowed_ops: [:insert],
        child_key: :order_id,
        domain: domain("lines", %{order_id: :integer, note: :string})
      }
    })
    |> Map.merge(%{
      capabilities: %{"orders.archive" => %{operations: [:action, :update]}},
      actions: %{
        archive: %{
          type: :transition,
          capability: "orders.archive",
          transition: %{field: :status, from: "open", to: "archived"},
          execution: %{kind: :updato, operation: :update, set: %{status: "archived"}}
        }
      }
    })
  end

  defp domain(table, columns) do
    columns = Map.merge(columns, %{id: :integer, tenant_id: :integer})

    %{
      name: table,
      source: %{
        source_table: table,
        primary_key: :id,
        tenant_field: :tenant_id,
        fields: Map.keys(columns),
        columns: Map.new(columns, fn {name, type} -> {name, %{type: type}} end),
        associations: %{}
      },
      schemas: %{},
      joins: %{},
      writes: %{
        operations: %{insert: %{enabled: true}, update: %{enabled: true}},
        fields:
          Map.new(columns, fn {name, _} -> {name, %{insertable: true, updatable: true}} end),
        scope: %{tenant: %{required: true, field: :tenant_id}}
      }
    }
  end
end

defmodule SelectoDBPostgreSQL.CommitRefusalTest do
  # Needs no server.
  use ExUnit.Case, async: true

  alias SelectoDBPostgreSQL.Adapter

  test "commit_refused?/1 needs an answer of the server that says so" do
    server = &%Postgrex.Error{postgres: %{pg_code: &1, code: nil, severity: &2}}

    for sqlstate <- ~w(23503 23505 40001 40P01 57014),
        do:
          assert(
            {sqlstate, true} == {sqlstate, Adapter.commit_refused?(server.(sqlstate, "ERROR"))}
          )

    for sqlstate <- ~w(08006 40003 57P01 57P02 57P03 53100 58030),
        do: refute(Adapter.commit_refused?(server.(sqlstate, "ERROR")))

    refute Adapter.commit_refused?(server.("XX000", "PANIC"))

    # The severity comes in the server's language.
    for sqlstate <- ~w(23503 40001 P0001),
        do: assert(Adapter.commit_refused?(server.(sqlstate, "FEHLER")))

    for severity <- ["FATAL", "SCHWERWIEGEND"],
        do: refute(Adapter.commit_refused?(server.("25P02", severity)))

    refute Adapter.commit_refused?(%DBConnection.ConnectionError{message: "closed"})
    refute Adapter.commit_refused?({:connection_exit, :timeout})
  end
end
