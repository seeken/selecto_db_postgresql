defmodule SelectoDBPostgreSQL.TableCatalog do
  @moduledoc false

  # The physical facts `information_schema` does not report, or reports
  # ambiguously: indexes, constraints with their actions and key order, and
  # identity and generated columns. `Adapter.introspect_table/3` adds them to its
  # result. Each query takes the schema and the table as parameters.

  alias SelectoDBPostgreSQL.Identifier

  @columns_sql """
  SELECT
    a.attname::text,
    a.attidentity::text,
    a.attgenerated::text,
    CASE WHEN a.attgenerated <> '' THEN pg_catalog.pg_get_expr(d.adbin, d.adrelid) END
  FROM pg_catalog.pg_attribute a
  JOIN pg_catalog.pg_class t ON t.oid = a.attrelid
  JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
  LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
  WHERE n.nspname = $1 AND t.relname = $2
    AND a.attnum > 0 AND NOT a.attisdropped
  ORDER BY a.attnum
  """

  @constraints_sql """
  SELECT
    c.conname::text,
    c.contype::text,
    ARRAY(
      SELECT a.attname::text
      FROM unnest(c.conkey) WITH ORDINALITY AS k(attnum, position)
      JOIN pg_catalog.pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.attnum
      ORDER BY k.position
    ),
    fn.nspname::text,
    ft.relname::text,
    ARRAY(
      SELECT a.attname::text
      FROM unnest(c.confkey) WITH ORDINALITY AS k(attnum, position)
      JOIN pg_catalog.pg_attribute a ON a.attrelid = c.confrelid AND a.attnum = k.attnum
      ORDER BY k.position
    ),
    c.confdeltype::text,
    c.confupdtype::text,
    CASE WHEN c.contype = 'c' THEN pg_catalog.pg_get_expr(c.conbin, c.conrelid) END
  FROM pg_catalog.pg_constraint c
  JOIN pg_catalog.pg_class t ON t.oid = c.conrelid
  JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
  LEFT JOIN pg_catalog.pg_class ft ON ft.oid = c.confrelid
  LEFT JOIN pg_catalog.pg_namespace fn ON fn.oid = ft.relnamespace
  WHERE n.nspname = $1 AND t.relname = $2
    AND c.contype IN ('p', 'u', 'c', 'f')
  ORDER BY c.conname
  """

  @indexes_sql """
  SELECT
    ic.relname::text,
    ARRAY(
      SELECT COALESCE(
        a.attname::text,
        pg_catalog.pg_get_indexdef(i.indexrelid, k.position::int, true)
      )
      FROM unnest(i.indkey) WITH ORDINALITY AS k(attnum, position)
      LEFT JOIN pg_catalog.pg_attribute a
        ON a.attrelid = i.indrelid AND a.attnum = k.attnum AND k.attnum <> 0
      WHERE k.position <= i.indnkeyatts
      ORDER BY k.position
    ),
    i.indisunique,
    am.amname::text,
    pg_catalog.pg_get_expr(i.indpred, i.indrelid),
    i.indisvalid,
    EXISTS (
      SELECT 1 FROM pg_catalog.pg_constraint c
      WHERE c.conindid = i.indexrelid AND c.contype IN ('p', 'u', 'x')
    )
  FROM pg_catalog.pg_index i
  JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid
  JOIN pg_catalog.pg_am am ON am.oid = ic.relam
  JOIN pg_catalog.pg_class t ON t.oid = i.indrelid
  JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
  WHERE n.nspname = $1 AND t.relname = $2
  ORDER BY ic.relname
  """

  @actions %{
    "a" => :no_action,
    "r" => :restrict,
    "c" => :cascade,
    "n" => :set_null,
    "d" => :set_default
  }

  # The Selecto type by storage, keeping widths that the query type drops.
  @physical_types %{
    "int2" => :smallint,
    "int4" => :integer,
    "int8" => :bigint,
    "numeric" => :decimal,
    "float4" => :float,
    "float8" => :float,
    "varchar" => :string,
    "bpchar" => :string,
    "text" => :text,
    "citext" => :string,
    "bool" => :boolean,
    "date" => :date,
    "time" => :time,
    "timetz" => :time,
    "timestamp" => :naive_datetime,
    "timestamptz" => :utc_datetime,
    "uuid" => :uuid,
    "json" => :json,
    "jsonb" => :json,
    "bytea" => :binary
  }

  @type query :: (String.t(), [String.t()] -> {:ok, map()} | {:error, term()})
  @type physical_type :: atom() | String.t() | {:array, physical_type()}

  @doc """
  Reads a table's physical facts. `query` runs a statement with parameters.
  """
  @spec read(query(), String.t(), String.t()) :: {:ok, map()} | {:error, term()}
  def read(query, table, schema) do
    params = [schema, table]

    with {:ok, columns} <- rows(query, @columns_sql, params, :column_facts_query_failed),
         {:ok, constraints} <- rows(query, @constraints_sql, params, :constraints_query_failed),
         {:ok, indexes} <- rows(query, @indexes_sql, params, :indexes_query_failed) do
      {:ok,
       %{
         columns: Map.new(columns, &column/1),
         primary_key_constraint: constraints |> of_type("p") |> Enum.map(&key/1) |> List.first(),
         unique_constraints: constraints |> of_type("u") |> Enum.map(&key/1),
         check_constraints: constraints |> of_type("c") |> Enum.map(&check/1),
         foreign_keys: constraints |> of_type("f") |> Enum.flat_map(&foreign_key/1),
         indexes: Enum.map(indexes, &index/1)
       }}
    end
  end

  @doc """
  The portable type of a column's storage. A user-defined type is a string, as
  it is in queries; an unmapped built-in type keeps its own name.
  """
  @spec physical_type(String.t(), String.t()) :: physical_type()
  def physical_type("ARRAY", "_" <> element), do: {:array, physical_type(element, element)}
  def physical_type("USER-DEFINED", _udt_name), do: :string
  def physical_type(_data_type, udt_name), do: Map.get(@physical_types, udt_name, udt_name)

  defp rows(query, sql, params, tag) do
    case query.(sql, params) do
      {:ok, %{rows: rows}} -> {:ok, rows || []}
      {:error, reason} -> {:error, {tag, reason}}
    end
  end

  defp column([name, identity, generated, expression]) do
    {Identifier.to_atom!(name),
     %{
       identity: identity(identity),
       generated: generated not in [nil, ""],
       generated_expression: expression
     }}
  end

  defp identity("a"), do: :always
  defp identity("d"), do: :by_default
  defp identity(_none), do: nil

  defp of_type(constraints, type), do: Enum.filter(constraints, &(Enum.at(&1, 1) == type))

  defp key([name, _type, columns | _rest]), do: %{name: name, columns: atoms(columns)}

  defp check([name, _type, _columns, _schema, _table, _foreign, _delete, _update, expression]),
    do: %{name: name, expression: expression}

  # One entry per column, in key order, as in the foreign keys read for
  # associations.
  defp foreign_key([name, _type, columns, schema, table, foreign, delete, update, _check]) do
    for {column, foreign_column} <- Enum.zip(atoms(columns), atoms(foreign)) do
      %{
        constraint_name: name,
        column_name: column,
        foreign_table_schema: schema,
        foreign_table_name: table,
        foreign_column_name: foreign_column,
        on_delete: Map.get(@actions, delete),
        on_update: Map.get(@actions, update)
      }
    end
  end

  # An expression column is its SQL text, which is not an identifier.
  defp index([name, columns, unique, method, predicate, valid, constraint]) do
    %{
      name: name,
      columns: columns,
      unique: unique,
      method: method,
      predicate: predicate,
      valid: valid,
      constraint: constraint
    }
  end

  defp atoms(names), do: Enum.map(names, &Identifier.to_atom!/1)
end
