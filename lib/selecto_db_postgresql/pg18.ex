defmodule SelectoDBPostgreSQL.PG18 do
  @moduledoc """
  PostgreSQL 18 & 19 native SQL enhancements for `SelectoDBPostgreSQL`:

    * **PG 18 `RETURNING OLD.*, NEW.*` (`SEL-315`)** — Statements that return
      before/after audit diffs of an `UPDATE`, `DELETE`, `INSERT`, or `UPSERT` in
      one round trip, gated behind `server_major >= 18`. They are no governed
      writes.
    * **PG 19 `WAIT FOR LSN` (`SEL-316`)** — Validated read-your-writes replica
      barrier statements (`standby_replay`, `standby_write`, `standby_flush`,
      `primary_flush`).
    * **PG 19 `pg_plan_advice` / `pg_stash_advice` (`SEL-316`)** — Governed
      transaction-local or stashed plan advice statements to lock multi-tenant
      index plans against skewed-tenant plan flips.
  """

  alias Selecto.Write.{Command, Error}
  alias SelectoDBPostgreSQL.WriteCompiler

  @old_prefix "__selecto_old_"
  @new_prefix "__selecto_new_"
  @valid_wait_modes ~w(standby_replay standby_write standby_flush primary_flush)

  # What the adapter still has to check or lock around the statement of a command.
  @evidence [
    :post_image,
    :query_enforcement,
    :bound_scope,
    :tenant_fields,
    :insert_admission,
    :foreign_key_guards,
    :reference_conditions,
    :stored_tenants,
    :reference_only
  ]

  @doc """
  Compiles a write command with PG 18+ `RETURNING OLD."col", NEW."col"` projections
  when `server_major >= 18`.

  Returns `{:ok, %{statement: stmt, used_old_new?: true, diff_fields: fields}}`
  on PG 18+, or `{:ok, %{statement: stmt, used_old_new?: false, diff_fields: fields}}`
  on PG <= 17 so callers can fall back cleanly to a pre-read `SELECT ... FOR UPDATE`.

  It only returns a statement. Whoever runs that statement makes no governed write:
  nothing checks the domain, the tenant, the host's limits, or the rows it stores. So a
  command that `SelectoUpdato` has bound to such checks, or an `:authorization` among
  the options, is refused with `:ungoverned_write` on every server version. Run those
  with `SelectoUpdato.execute/2`.
  """
  @spec compile_write_with_diff(Command.t(), [String.t() | atom()], keyword()) ::
          {:ok, map()} | {:error, Error.t()}
  def compile_write_with_diff(%Command{} = command, diff_fields, opts \\ [])
      when is_list(diff_fields) do
    server_major = Keyword.get(opts, :server_major, 0)
    fields = Enum.map(diff_fields, &to_string/1)

    cond do
      governed?(command, opts) ->
        {:error,
         Error.new(
           :ungoverned_write,
           "a statement with a diff does not carry the checks of a governed write",
           details: %{operation: command.operation, relation: command.relation}
         )}

      fields == [] or not is_integer(server_major) or server_major < 18 or
          command.operation not in [:insert, :update, :upsert, :delete] ->
        with {:ok, stmt} <- WriteCompiler.compile(command, opts) do
          {:ok, %{statement: stmt, used_old_new?: false, diff_fields: fields}}
        end

      true ->
        base_cmd = %{command | returning: :none}

        with {:ok, stmt} <- WriteCompiler.compile(base_cmd, opts) do
          existing_ret =
            case command.returning do
              :none -> []
              :all -> ["*"]
              list when is_list(list) -> Enum.map(list, &quote_ident/1)
            end

          diff_ret =
            Enum.flat_map(fields, fn field ->
              q = quote_ident(field)

              [
                "OLD.#{q} AS #{quote_ident(@old_prefix <> field)}",
                "NEW.#{q} AS #{quote_ident(@new_prefix <> field)}"
              ]
            end)

          text =
            String.trim(stmt.text) <> " RETURNING " <> Enum.join(existing_ret ++ diff_ret, ", ")

          {:ok,
           %{
             statement: %{stmt | text: text},
             used_old_new?: true,
             diff_fields: fields
           }}
        end
    end
  end

  defp governed?(%Command{metadata: metadata}, opts) do
    not is_nil(Keyword.get(opts, :authorization)) or
      Enum.any?(@evidence, &(Map.get(metadata || %{}, &1) not in [nil, [], false]))
  end

  @doc """
  Extracts `%{before: map(), after: map(), changed_fields: [String.t()]}` from
  a row returned by `compile_write_with_diff/3` on PG 18+.
  """
  @spec extract_row_diff(map(), [String.t() | atom()]) :: map()
  def extract_row_diff(row, diff_fields) when is_map(row) and is_list(diff_fields) do
    fields = diff_fields |> Enum.map(&to_string/1) |> Enum.sort()

    {before_map, after_map, changed} =
      Enum.reduce(fields, {%{}, %{}, []}, fn field, {b_acc, a_acc, c_acc} ->
        bv = Map.get(row, @old_prefix <> field)
        av = Map.get(row, @new_prefix <> field)
        c_acc = if bv != av, do: [field | c_acc], else: c_acc
        {Map.put(b_acc, field, bv), Map.put(a_acc, field, av), c_acc}
      end)

    %{before: before_map, after: after_map, changed_fields: Enum.reverse(changed)}
  end

  @doc """
  Builds a validated PostgreSQL 19 `WAIT FOR LSN` statement for read-your-writes
  routing across read replicas.

  Options:
    * `:server_major` — must be `>= 19`
    * `:mode` — `"standby_replay"` | `"standby_write"` | `"standby_flush"` | `"primary_flush"`
    * `:timeout_ms` — integer `1..300_000`
    * `:no_throw` — boolean (default `false`)
  """
  @spec wait_for_lsn_sql(String.t(), keyword()) :: {:ok, String.t()} | {:error, Error.t()}
  def wait_for_lsn_sql(lsn, opts \\ []) when is_binary(lsn) do
    server_major = Keyword.get(opts, :server_major, 19)
    mode = Keyword.get(opts, :mode)
    timeout_ms = Keyword.get(opts, :timeout_ms)
    no_throw = Keyword.get(opts, :no_throw, false) == true

    cond do
      not is_integer(server_major) or server_major < 19 ->
        {:error, Error.new(:unsupported_version, "WAIT FOR LSN requires PostgreSQL 19+")}

      not valid_lsn?(lsn) ->
        {:error, Error.new(:invalid_lsn, "invalid PostgreSQL LSN format", details: %{lsn: lsn})}

      not is_nil(mode) and to_string(mode) not in @valid_wait_modes ->
        {:error,
         Error.new(:invalid_wait_mode, "unsupported WAIT FOR LSN mode", details: %{mode: mode})}

      not is_nil(timeout_ms) and
          (not is_integer(timeout_ms) or timeout_ms < 1 or timeout_ms > 300_000) ->
        {:error,
         Error.new(:invalid_timeout, "WAIT FOR LSN timeout_ms must be between 1 and 300000")}

      true ->
        clauses =
          []
          |> maybe_append(mode, &"MODE '#{&1}'")
          |> maybe_append(timeout_ms, &"TIMEOUT '#{&1}ms'")
          |> maybe_append(if(no_throw, do: true, else: nil), fn _ -> "NO_THROW" end)

        sql =
          case clauses do
            [] -> "WAIT FOR LSN '#{lsn}'"
            list -> "WAIT FOR LSN '#{lsn}' WITH (#{Enum.join(list, ", ")})"
          end

        {:ok, sql}
    end
  end

  @doc """
  Builds a validated PG 19 `pg_plan_advice.advice` transaction-local `set_config`
  call (safe for PgBouncer transaction pooling).
  """
  @spec plan_advice_sql(String.t(), keyword()) ::
          {:ok, %{text: String.t(), params: [String.t()]}} | {:error, Error.t()}
  def plan_advice_sql(advice, opts \\ []) when is_binary(advice) do
    trimmed = String.trim(advice)
    is_local = Keyword.get(opts, :is_local, true) == true

    cond do
      trimmed == "" or byte_size(trimmed) > 2048 or not safe_advice?(trimmed) ->
        {:error, Error.new(:invalid_plan_advice, "unsafe or empty PG 19 plan advice string")}

      true ->
        local_lit = if is_local, do: "true", else: "false"

        {:ok,
         %{
           text: "SELECT set_config('pg_plan_advice.advice', $1, #{local_lit})",
           params: [trimmed]
         }}
    end
  end

  defp valid_lsn?(lsn), do: Regex.match?(~r/\A[0-9A-Fa-f]{1,8}\/[0-9A-Fa-f]{1,8}\z/, lsn)

  defp safe_advice?(s) do
    not String.contains?(s, ["--", "/*", "*/"]) and
      Regex.match?(~r/\A[A-Za-z0-9 \t\n_.,(){}\/\-@!]+\z/, s)
  end

  defp maybe_append(list, nil, _fmt), do: list
  defp maybe_append(list, val, fmt), do: list ++ [fmt.(val)]

  defp quote_ident(name) do
    escaped = name |> to_string() |> String.replace("\"", "\"\"")
    ~s("#{escaped}")
  end
end
