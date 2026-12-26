Code.require_file("test/support/bound_group_cases.exs", Mix.Project.deps_paths()[:selecto])

defmodule SelectoDBPostgreSQL.BoundGroupTest do
  # Groups by expressions with values of the query, on PostgreSQL.
  use ExUnit.Case, async: false

  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions
  alias SelectoTest.BoundGroupCases

  @moduletag :postgres

  test "a grouped expression may hold values of the query" do
    {:ok, connection} =
      ConnectionOptions.options() |> Keyword.put(:pool_size, 1) |> Adapter.connect()

    # Temporary tables end with the one connection of this test.
    for "CREATE TABLE" <> _ = statement <- BoundGroupCases.statements(),
        do: create(connection, String.replace(statement, "CREATE", "CREATE TEMPORARY"))

    for "INSERT" <> _ = statement <- BoundGroupCases.statements(),
        do: create(connection, statement)

    BoundGroupCases.check(Adapter, connection, BoundGroupCases.plain())
    BoundGroupCases.check(Adapter, connection, BoundGroupCases.subtotals())
  end

  defp create(connection, statement),
    do: {:ok, _} = Adapter.execute(connection, statement, [], [])
end
