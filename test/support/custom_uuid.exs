defmodule SelectoDBPostgreSQL.Verification.CustomUUID do
  @moduledoc false

  alias Postgrex.Extensions.UUID
  @behaviour Postgrex.Extension

  def init(opts), do: UUID.init(Keyword.put_new(opts, :decode_binary, :copy))
  defdelegate matching(state), to: UUID
  defdelegate format(state), to: UUID
  defdelegate encode(state), to: UUID
  defdelegate decode(state), to: UUID
end

Postgrex.Types.define(
  SelectoDBPostgreSQL.Verification.CustomUUIDTypes,
  [SelectoDBPostgreSQL.Verification.CustomUUID],
  []
)
