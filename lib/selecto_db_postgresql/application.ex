defmodule SelectoDBPostgreSQL.Application do
  @moduledoc false
  use Application

  @impl true
  def start(_type, _args) do
    Supervisor.start_link([SelectoDBPostgreSQL.DBContext.RoleCache],
      strategy: :one_for_one,
      name: SelectoDBPostgreSQL.Supervisor
    )
  end
end
