defmodule SelectoDBPostgreSQL.TextSearchRankIntegrationTest do
  use ExUnit.Case, async: false

  import Selecto.Expr, only: [asc: 1, desc: 1]

  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres

  setup do
    {:ok, connection} = Adapter.connect(ConnectionOptions.options())
    Process.unlink(connection)
    on_exit(fn -> if Process.alive?(connection), do: GenServer.stop(connection) end)

    Postgrex.query!(
      connection,
      "CREATE TEMP TABLE selecto_rank_live (id integer PRIMARY KEY, name text, body text, doc tsvector)",
      []
    )

    Postgrex.query!(
      connection,
      """
      INSERT INTO selecto_rank_live
      SELECT id, name, body, to_tsvector(body) FROM (VALUES
        (1, 'one mention', 'lathe guard'),
        (2, 'three mentions', 'lathe lathe lathe tooling'),
        (3, 'no mention', 'drill press'),
        (4, 'quoted', 'it''s a lathe')
      ) AS v(id, name, body)
      """,
      []
    )

    columns = %{
      id: %{type: :integer},
      name: %{type: :string},
      body: %{type: :string},
      doc: %{type: :tsvector}
    }

    domain = %{
      name: "Text search rank integration",
      source: %{
        source_table: "selecto_rank_live",
        source_schema: "pg_temp",
        primary_key: :id,
        fields: Map.keys(columns),
        redact_fields: [],
        columns: columns,
        associations: %{}
      },
      schemas: %{},
      joins: %{}
    }

    %{selecto: Selecto.configure!(domain, connection, adapter: Adapter, validate: false)}
  end

  test "binds the search text and orders by the rank alias", %{selecto: selecto} do
    query =
      selecto
      |> Selecto.select(["id"])
      |> Selecto.text_search_rank(["doc"], as: "score", query: "lathe", mode: :plain)
      |> Selecto.filter({:text_search, "doc", "lathe"})
      |> Selecto.order_by([desc("score"), asc("id")])

    {sql, params} = Selecto.to_sql(query)
    assert sql =~ ~r/plainto_tsquery\(\$\d+\)/i
    refute sql =~ "'lathe'"
    assert "lathe" in params

    {:ok, {rows, _columns, _aliases}} = Selecto.execute(query)
    assert Enum.map(rows, &hd/1) == [2, 1, 4]
  end

  test "search text with quotes and backslashes stays a value", %{selecto: selecto} do
    for text <- ["it's", "o''brien \\' lathe", "lathe'); DROP TABLE selecto_rank_live; --"] do
      query =
        selecto
        |> Selecto.select(["id"])
        |> Selecto.text_search_rank(["doc"], as: "score", query: text)
        |> Selecto.order_by([desc("score"), asc("id")])

      {sql, params} = Selecto.to_sql(query)
      refute sql =~ "DROP"
      assert params == [text]
      assert {:ok, {[_, _, _, _], _, _}} = Selecto.execute(query)
    end
  end

  test "the configuration form orders by its alias too", %{selecto: selecto} do
    query =
      selecto
      |> Selecto.select(["id"])
      |> Selecto.text_search_rank(["body"], as: "score", query: "lathe", configuration: "simple")
      |> Selecto.order_by([desc("score"), asc("id")])

    {:ok, {rows, _columns, _aliases}} = Selecto.execute(query)
    assert Enum.map(rows, &hd/1) == [2, 1, 4, 3]
  end
end
