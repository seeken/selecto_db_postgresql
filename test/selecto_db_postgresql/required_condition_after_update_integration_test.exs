defmodule SelectoDBPostgreSQL.RequiredConditionAfterUpdateIntegrationTest do
  @moduledoc """
  An updated row stays within the conditions that the host requires, unless the
  domain lists the fields that it reads in `writes.scope.may_leave`.

  Ticket 1 is open and ticket 2 closed.
  """
  use ExUnit.Case, async: false

  alias Selecto.Tenant
  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres

  @runs [:execute, :multi, :nested]

  setup do
    schema = "selecto_required_condition_#{System.unique_integer([:positive])}"
    {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
    sql(admin, "CREATE SCHEMA #{schema}")

    {:ok, db} =
      ConnectionOptions.options()
      |> Keyword.put(:pool_size, 2)
      |> Keyword.put(:parameters, search_path: schema)
      |> Adapter.connect()

    for statement <- [
          "CREATE TABLE boards (id INTEGER PRIMARY KEY, name VARCHAR(20))",
          "CREATE TABLE tickets (id INTEGER PRIMARY KEY, board_id INTEGER, status VARCHAR(20), " <>
            "owner INTEGER, note VARCHAR(20))",
          "INSERT INTO boards VALUES (1, 'one')",
          "INSERT INTO tickets VALUES (1, 1, 'open', 7, 'old'), (2, 1, 'closed', 7, 'old')"
        ],
        do: sql(db, statement)

    on_exit(fn ->
      {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
      sql(admin, "DROP SCHEMA #{schema} CASCADE")
    end)

    %{db: db}
  end

  @open {"status", "open"}

  # Where the host can require it, and the writes to try.
  @conditions [
    domain: @runs,
    host_filter: [:execute, :multi],
    required: [:execute, :multi],
    context: [:execute],
    guard: [:execute]
  ]

  test "an update cannot take a row out of a condition of the host", %{db: db} do
    for {by, runs} <- [{:engine_domain, @runs} | @conditions], run <- runs do
      write = &change(db, run, by, tickets(), &1)

      for status <- ["closed", nil, "Open"] do
        assert {by, run, status, write.(%{"status" => status})} ==
                 {by, run, status, :query_rule_violation}

        assert {by, run, status(db)} == {by, run, [["open"], ["closed"]]}
      end

      assert {by, run, write.(%{"note" => "new"})} == {by, run, :ok}
      assert {by, run, write.(%{"status" => "open", "note" => "old"})} == {by, run, :ok}
    end
  end

  test "it may leave a condition on fields that the domain lists, and no other", %{db: db} do
    domain = may_leave(tickets(), ["status"])

    for {by, runs} <- @conditions, run <- runs do
      write = &change(db, run, by, domain, &1)
      assert {by, run, write.(%{"status" => "closed"})} == {by, run, :ok}
      assert {by, run, status(db)} == {by, run, [["closed"], ["closed"]]}

      # The condition still chooses the rows.
      refute write.(%{"note" => "new"}) == :ok
      sql(db, "UPDATE tickets SET status = 'open' WHERE id = 1")
    end

    # A condition that reads another field too binds.
    mixed = Map.put(domain, :required_filters, [{:or, [@open, {"owner", 8}]}])

    assert run(:execute, configure(db, mixed), mixed, %{"status" => "closed"}) ==
             :query_rule_violation

    changes = %{"status" => "closed", "owner" => 8}
    assert run(:execute, configure(db, mixed), mixed, changes) == :ok
  end

  test "the engine's own domain has to list the field as well", %{db: db} do
    for {engine, expected} <- [
          {tickets(), :query_rule_violation},
          {may_leave(tickets(), ["owner"]), :query_rule_violation},
          {may_leave(tickets(), ["owner", "status"]), :ok}
        ],
        # The write's domain may require the same.
        required <- [[], [@open]] do
      engine = engine |> Map.put(:required_filters, [@open]) |> then(&configure(db, &1))
      written = tickets() |> may_leave(["status"]) |> Map.put(:required_filters, required)

      for run <- @runs do
        assert {expected, run, run(run, engine, written, %{"status" => "closed"})} ==
                 {expected, run, expected}

        sql(db, "UPDATE tickets SET status = 'open' WHERE id = 1")
      end
    end
  end

  test "the filters of a caller choose rows alone", %{db: db} do
    engine = configure(db, tickets())
    query = Selecto.filter(engine, @open)
    operation = tickets() |> SelectoUpdato.new() |> SelectoUpdato.enforce_query(query)
    assert execute(operation, engine, %{"status" => "closed"}) == :ok
    sql(db, "UPDATE tickets SET status = 'open' WHERE id = 1")

    # A query that the host makes the scope of this write binds, as before.
    domain = may_leave(tickets(), ["status"])
    engine = configure(db, domain)
    query = Selecto.filter(engine, @open)

    operation =
      domain |> SelectoUpdato.new() |> SelectoUpdato.enforce_query(query, host_scope: true)

    assert execute(operation, engine, %{"status" => "closed"}) == :query_rule_violation
  end

  test "a trigger cannot take it out either", %{db: db} do
    sql(
      db,
      "CREATE FUNCTION close_ticket() RETURNS trigger LANGUAGE plpgsql AS " <>
        "$$ BEGIN NEW.status := 'closed'; RETURN NEW; END $$"
    )

    sql(
      db,
      "CREATE TRIGGER close BEFORE UPDATE ON tickets FOR EACH ROW " <>
        "EXECUTE FUNCTION close_ticket()"
    )

    domain = Map.put(tickets(), :required_filters, [@open])

    assert run(:execute, configure(db, domain), domain, %{"note" => "new"}) ==
             :query_rule_violation

    domain = may_leave(domain, ["status"])
    assert run(:execute, configure(db, domain), domain, %{"note" => "new"}) == :ok
  end

  defp change(db, run, :domain, domain, changes) do
    domain = Map.put(domain, :required_filters, [@open])
    run(run, configure(db, domain), domain, changes)
  end

  defp change(db, run, :engine_domain, domain, changes) do
    engine = configure(db, Map.put(domain, :required_filters, [@open]))
    run(run, engine, domain, changes)
  end

  defp change(db, run, :host_filter, domain, changes),
    do: run(run, db |> configure(domain) |> Tenant.host_filter(@open), domain, changes)

  defp change(db, run, :required, domain, changes),
    do: run(run, db |> configure(domain) |> Tenant.require_tenant_filter(@open), domain, changes)

  defp change(db, :execute, :context, domain, changes) do
    engine = configure(db, domain)
    context = %{required_filters: [@open]}
    domain |> SelectoUpdato.new() |> execute(engine, changes, context: context)
  end

  defp change(db, :execute, :guard, domain, changes) do
    engine = configure(db, domain)
    query = Tenant.host_filter(engine, @open)

    domain
    |> SelectoUpdato.new()
    |> SelectoUpdato.enforce_query(query)
    |> execute(engine, changes)
  end

  defp run(:execute, engine, domain, changes),
    do: domain |> SelectoUpdato.new() |> execute(engine, changes)

  defp run(:multi, engine, domain, changes) do
    SelectoUpdato.multi()
    |> SelectoUpdato.multi_update(:ticket, domain, filters: [{"id", 1}], changes: changes)
    |> SelectoUpdato.run(engine)
    |> outcome()
  end

  # The conditions of the ticket's domain and of its engine's hold a child too.
  defp run(:nested, engine, domain, changes) do
    relationship = %{
      writable: true,
      cardinality: :many,
      ownership: :owned,
      allowed_ops: [:update],
      domain: domain,
      child_key: :board_id,
      parent_key: :id,
      strategy: :sync,
      identity_fields: [:id],
      write: %{modes: [:delta], update: true}
    }

    boards = domain("boards", id: :integer, name: :string)
    boards = put_in(boards, [:writes, :relationships], %{tickets: relationship})
    items = %{"mode" => "delta", "update" => [Map.put(changes, "id", 1)]}

    boards
    |> SelectoUpdato.new()
    |> SelectoUpdato.update(%{"name" => "new", "tickets" => items})
    |> SelectoUpdato.filter({"id", 1})
    |> SelectoUpdato.execute(engine)
    |> outcome()
  end

  defp execute(operation, engine, changes, opts \\ []) do
    operation
    |> SelectoUpdato.update(changes)
    |> SelectoUpdato.filter({"id", 1})
    |> SelectoUpdato.execute(engine, opts)
    |> outcome()
  end

  defp outcome({:ok, _result}), do: :ok
  defp outcome({:error, error}), do: Map.get(error.details, :code, error.type)
  defp outcome({:error, _step, error, _changes}), do: outcome({:error, error})

  defp configure(db, domain), do: Selecto.configure!(domain, db, adapter: Adapter)
  defp may_leave(domain, fields), do: put_in(domain, [:writes, :scope], %{may_leave: fields})
  defp status(db), do: sql(db, "SELECT status FROM tickets ORDER BY id")

  defp sql(db, statement) do
    {:ok, %{rows: rows}} = Adapter.execute(db, statement, [], [])
    rows
  end

  defp tickets do
    domain("tickets",
      id: :integer,
      board_id: :integer,
      status: :string,
      owner: :integer,
      note: :string
    )
  end

  defp domain(table, columns) do
    %{
      name: table,
      source: %{
        source_table: table,
        primary_key: :id,
        fields: Keyword.keys(columns),
        redact_fields: [],
        columns: Map.new(columns, fn {name, type} -> {name, %{type: type}} end),
        associations: %{}
      },
      schemas: %{},
      joins: %{},
      writes: %{
        operations: %{update: %{enabled: true}},
        fields: Map.new(columns, fn {name, _type} -> {name, %{updatable: name != :id}} end)
      }
    }
  end
end
