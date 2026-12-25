Code.require_file("test/support/confirmation_cases.exs", Mix.Project.deps_paths()[:selecto])

defmodule SelectoDBPostgreSQL.ConfirmationCasesTest do
  # The shared cases of a person's confirmation, on PostgreSQL.
  use ExUnit.Case, async: false

  # Before the cases, which define the tests that it marks.
  @moduletag :postgres
  use SelectoTest.ConfirmationCases

  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  setup_all do
    options =
      Keyword.merge(ConnectionOptions.options(),
        pool_size: 1,
        parameters: [search_path: "confirmation"]
      )

    {:ok, connection} = Adapter.connect(options)
    {:ok, second} = Adapter.connect(options)
    db = %{adapter: Adapter, connection: connection, time: "timestamptz", second: second}

    for statement <- ["DROP SCHEMA IF EXISTS confirmation CASCADE", "CREATE SCHEMA confirmation"],
        do: sql(db, statement)

    create(db)

    on_exit(fn ->
      {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
      {:ok, _} = Adapter.execute(admin, "DROP SCHEMA confirmation CASCADE", [], [])
    end)

    %{db: db}
  end

  test "a preview works where nothing may be written", %{db: db} do
    token = review(pay(engine(db))).token
    sql(db, "SET default_transaction_read_only = on")

    try do
      assert review(pay(engine(db))).token == token
    after
      sql(db, "SET default_transaction_read_only = off")
    end
  end

  test "the rows are those of the schema that the domain names", %{db: db} do
    in_schema = &put_in(&1, [:source, :source_schema], "confirmation")
    shown = %{required: true, show: ["total", "state"]}

    # Another table of that name comes first on the path of the connection.
    sql(db, "CREATE TEMPORARY TABLE confirm_orders AS SELECT * FROM confirm_orders")
    sql(db, "UPDATE confirm_orders SET total = 1")

    try do
      action = pay(engine(db, domain(shown, in_schema)))
      assert %{row: %{"total" => 100}, token: token} = review(action)
      assert code(execute(action, yes(token))) == :ok
      assert sql(db, "SELECT state FROM confirmation.confirm_orders WHERE id = 1") == [["paid"]]

      revised = &(&1 |> in_schema.() |> put_in([:writes, :row_revision], %{columns: ["total"]}))
      domain = domain(shown, revised)
      revision = Selecto.RowRevision.token(domain, Adapter, %{"id" => 2, "total" => 100})

      write =
        domain
        |> SelectoUpdato.new()
        |> SelectoUpdato.filter({"id", 2})
        |> SelectoUpdato.update(%{note: "x"})
        |> SelectoUpdato.row_revision(revision)

      assert code(SelectoUpdato.execute(write, engine(db, domain))) == :ok
    after
      sql(db, "DROP TABLE pg_temp.confirm_orders")
    end
  end
end
