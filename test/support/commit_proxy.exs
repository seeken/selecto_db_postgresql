defmodule SelectoDBPostgreSQL.CommitProxy do
  @moduledoc false
  # A TCP relay to the test's PostgreSQL that can lose a connection where a network does.
  # `arm/2` sets what happens to the next message of that kind; it then relays again.
  #
  #   * `:lose_answer`: COMMIT reaches the server, and its answer does not come back
  #   * `:hold_answer`: as `:lose_answer`, but the connection stays open
  #   * `:lose_before`: the connection ends at the first INSERT or UPDATE, unsent
  #   * `:rollback`: COMMIT arrives as ROLLBACK, whose answer the server gives
  #   * `{:fatal, sqlstate}`: COMMIT reaches the server, and a FATAL error comes back

  @commit <<?Q, 11::32, "COMMIT", 0>>
  @rollback <<?Q, 13::32, "ROLLBACK", 0>>
  @socket [:binary, packet: :raw, active: false, nodelay: true]

  def start(target_port) do
    {:ok, mode} = Agent.start_link(fn -> :relay end)
    {:ok, listener} = :gen_tcp.listen(0, [ip: {127, 0, 0, 1}] ++ @socket)
    {:ok, port} = :inet.port(listener)
    acceptor = spawn_link(fn -> accept(listener, target_port, mode) end)
    :ok = :gen_tcp.controlling_process(listener, acceptor)
    %{port: port, mode: mode}
  end

  def arm(%{mode: mode}, value), do: Agent.update(mode, fn _ -> value end)

  @doc "Whether what was armed has happened."
  def fired?(%{mode: mode}), do: Agent.get(mode, &(&1 == :relay))

  defp accept(listener, target_port, mode) do
    with {:ok, client} <- :gen_tcp.accept(listener) do
      {:ok, server} = :gen_tcp.connect({127, 0, 0, 1}, target_port, @socket)
      {:ok, answer} = Agent.start_link(fn -> :relay end)
      spawn(fn -> from_client(client, server, mode, answer) end)
      spawn(fn -> from_server(client, server, answer) end)
      accept(listener, target_port, mode)
    end
  end

  defp from_client(client, server, mode, answer) do
    with {:ok, data} <- :gen_tcp.recv(client, 0),
         {:ok, data} <- pass(data, take(mode, data), answer),
         :ok <- :gen_tcp.send(server, data) do
      from_client(client, server, mode, answer)
    else
      _closed -> close(client, server)
    end
  end

  defp take(mode, data) do
    commit? = :binary.match(data, @commit) != :nomatch
    write? = :binary.match(data, ["INSERT INTO", "UPDATE ", "insert into", "update "]) != :nomatch

    Agent.get_and_update(mode, fn
      :lose_before when write? -> {:lose_before, :relay}
      armed when armed not in [:relay, :lose_before] and commit? -> {armed, :relay}
      other -> {:relay, other}
    end)
  end

  defp pass(data, :relay, _answer), do: {:ok, data}
  defp pass(_data, :lose_before, _answer), do: :lost
  defp pass(data, :rollback, _answer), do: {:ok, String.replace(data, @commit, @rollback)}

  defp pass(data, fault, answer) do
    Agent.update(answer, fn _ -> fault end)
    {:ok, data}
  end

  # The server has carried out the COMMIT once it answers.
  defp from_server(client, server, answer) do
    with {:ok, data} <- :gen_tcp.recv(server, 0),
         :relay <- Agent.get(answer, & &1),
         :ok <- :gen_tcp.send(client, data) do
      from_server(client, server, answer)
    else
      {:fatal, sqlstate} ->
        fields = ["SFATAL", 0, "VFATAL", 0, "C", sqlstate, 0, "Mthe session ends", 0, 0]
        :gen_tcp.send(client, [<<?E, IO.iodata_length(fields) + 4::32>>, fields])
        close(client, server)

      :hold_answer ->
        :ok

      _closed ->
        close(client, server)
    end
  end

  defp close(client, server) do
    :gen_tcp.close(client)
    :gen_tcp.close(server)
  end
end
