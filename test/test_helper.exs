ExUnit.start()
ExUnit.configure(exclude: [postgres: true])

# Tests that need a server refuse to start without one that the environment names.
if Enum.any?(ExUnit.configuration()[:include], &(&1 == :postgres or match?({:postgres, _}, &1))),
  do: SelectoDBPostgreSQL.Verification.ConnectionOptions.options()

defmodule PostgreSQLWait do
  import ExUnit.Assertions, only: [flunk: 1]

  def await_lock(db, holder, waiter) do
    poll(db, holder, waiter, System.monotonic_time(:millisecond) + 5_000)
  end

  defp poll(db, holder, waiter, deadline) do
    sql = """
    SELECT 1 FROM pg_locks
    WHERE NOT granted AND pid = $1 AND $2 = ANY(pg_blocking_pids(pid))
    """

    case Postgrex.query!(db, sql, [waiter, holder]).rows do
      [[1]] ->
        :ok

      [] ->
        if System.monotonic_time(:millisecond) >= deadline,
          do: flunk("backend #{waiter} never waited on #{holder}")

        Process.sleep(10)
        poll(db, holder, waiter, deadline)
    end
  end
end
