defmodule SelectoDBPostgreSQL.GraphDomainInference do
  @moduledoc false
  alias Selecto.Domain.Contract.Shared.Core
  alias Selecto.Write.Error
  alias SelectoDBPostgreSQL.Adapter

  @edge_sql """
  SELECT count(*) = 1 AND bool_and(
    k.confrelid = pg_catalog.to_regclass($3) AND
    k.confkey = ARRAY[p.attnum]::smallint[] AND
    cardinality(k.conkey) = 1 AND k.convalidated AND NOT k.condeferrable AND
    c.attnotnull AND c.attgenerated = '' AND p.attgenerated = '' AND
    c.atttypid = p.atttypid AND c.atttypmod = p.atttypmod AND
    c.attcollation = p.attcollation AND COALESCE(coll.collisdeterministic, true)
  )
  FROM pg_catalog.pg_constraint k
  JOIN pg_catalog.pg_attribute c ON c.attrelid = k.conrelid AND c.attname = $2
    AND c.attnum = ANY(k.conkey) AND NOT c.attisdropped
  JOIN pg_catalog.pg_attribute p ON p.attrelid = pg_catalog.to_regclass($3)
    AND p.attname = $4 AND NOT p.attisdropped
  LEFT JOIN pg_catalog.pg_collation coll ON coll.oid = p.attcollation
  WHERE k.contype = 'f' AND k.conrelid = pg_catalog.to_regclass($1)
  """

  @unique_sql """
  SELECT EXISTS (
    SELECT 1 FROM pg_catalog.pg_index i
    JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attname = $2
    WHERE i.indrelid = pg_catalog.to_regclass($1) AND i.indisunique
      AND i.indisvalid AND i.indisready AND i.indimmediate AND i.indnkeyatts = 1
      AND i.indkey[0] = a.attnum AND i.indpred IS NULL AND i.indexprs IS NULL
  )
  """

  # Creation-only imports can establish composition without granting cleanup,
  # update or deletion. Each inferred edge must exist physically and point to a
  # unique parent. The same facts are rechecked before native graph dispatch.
  def infer(connection, domain, opts) do
    with {:ok, inferred, edges, _count} <- domain(connection, domain, opts, 0, 0) do
      {:ok, %{domain: inferred, edges: edges}}
    end
  end

  # Holding relation locks until graph dispatch prevents concurrent DDL from
  # invalidating the catalog proof. Ordinary row writes can still proceed.
  def require_declared_edge(connection, {child, child_key, parent, parent_key}, opts) do
    with true <- Enum.all?([child, child_key, parent, parent_key], &identifier?/1),
         {:ok, _} <-
           Adapter.execute(
             connection,
             "LOCK TABLE " <>
               quote_name(parent) <> ", " <> quote_name(child) <> " IN ROW SHARE MODE",
             [],
             opts
           ),
         {:ok, %{rows: [[true]]}} <-
           Adapter.execute(
             connection,
             @edge_sql,
             [quote_name(child), child_key, quote_name(parent), parent_key],
             opts
           ) do
      :ok
    else
      _ -> refusal()
    end
  end

  def require_declared_edge(_, _, _), do: refusal()

  def validate(connection, %Selecto.Write.Graph{metadata: metadata}, opts) do
    case Map.get(metadata, :catalog_inferred_edges) do
      nil ->
        :ok

      edges when is_list(edges) and length(edges) in 1..128 ->
        Enum.reduce_while(edges, :ok, fn edge, :ok ->
          case require_declared_edge(connection, edge, opts) do
            :ok -> {:cont, :ok}
            error -> {:halt, error}
          end
        end)

      _ ->
        refusal()
    end
  end

  defp unique_child?(connection, child, field, opts) do
    with {:ok, %{rows: [[unique]]}} <-
           Adapter.execute(connection, @unique_sql, [quote_name(child), field], opts) do
      {:ok, unique}
    else
      _ -> refusal()
    end
  end

  defp quote_name(name), do: Adapter.quote_identifier(name)

  defp domain(_connection, _domain, _opts, depth, count) when depth >= 32 or count >= 128,
    do: refusal()

  defp domain(connection, domain, opts, depth, count) when is_map(domain) do
    source = Core.map_value(domain, :source)
    writes = Core.map_value(domain, :writes)
    relationships = Core.map_value(writes, :relationships) || %{}

    with true <- is_map(source) and is_map(writes) and is_map(relationships),
         true <-
           Core.map_value(Core.map_value(Core.map_value(writes, :operations), :insert), :enabled) ==
             true,
         parent when is_binary(parent) <- Core.map_value(source, :source_table),
         true <- identifier?(parent),
         {:ok, relationships, edges, count} <-
           Enum.reduce_while(relationships, {:ok, %{}, [], count + 1}, fn {name, spec},
                                                                          {:ok, declared, edges,
                                                                           count} ->
             with true <- is_map(spec) and Core.map_value(spec, :writable) == true,
                  allowed when is_list(allowed) <- Core.map_value(spec, :allowed_ops),
                  true <- allowed in [["insert"], [:insert]],
                  child_domain when is_map(child_domain) <- Core.map_value(spec, :domain),
                  child_source when is_map(child_source) <- Core.map_value(child_domain, :source),
                  child when is_binary(child) <- Core.map_value(child_source, :source_table),
                  true <- identifier?(child),
                  parent_key <- name(Core.map_value(spec, :parent_key)),
                  child_key <- name(Core.map_value(spec, :child_key)),
                  true <- identifier?(parent_key) and identifier?(child_key),
                  edge = {child, child_key, parent, parent_key},
                  :ok <- require_declared_edge(connection, edge, opts),
                  {:ok, unique} <- unique_child?(connection, child, child_key, opts),
                  cardinality = if(unique, do: :one, else: :many),
                  true <-
                    Core.map_value(spec, :cardinality) in [
                      nil,
                      cardinality,
                      to_string(cardinality)
                    ],
                  true <-
                    Core.map_value(spec, :ownership) in [
                      nil,
                      :owned,
                      "owned",
                      :composition,
                      "composition"
                    ],
                  {:ok, child_domain, child_edges, count} <-
                    domain(connection, child_domain, opts, depth + 1, count) do
               spec =
                 spec
                 |> Map.put(:domain, child_domain)
                 |> Map.put(:cardinality, cardinality)
                 |> Map.put(:ownership, :composition)

               {:cont,
                {:ok, Map.put(declared, name, spec), edges ++ [edge] ++ child_edges, count}}
             else
               _ -> {:halt, refusal()}
             end
           end) do
      {:ok, Map.put(domain, :writes, Map.put(writes, :relationships, relationships)), edges,
       count}
    else
      _ -> refusal()
    end
  end

  defp domain(_, _, _, _, _), do: refusal()

  defp name(value) when is_atom(value) and not is_nil(value), do: Atom.to_string(value)
  defp name(value) when is_binary(value), do: value
  defp name(_), do: nil

  defp identifier?(name) when is_binary(name),
    do: Regex.match?(~r/\A[A-Za-z_][A-Za-z0-9_]*\z/, name)

  defp identifier?(_), do: false

  defp refusal,
    do:
      {:error,
       Error.new(
         :validation,
         "PostgreSQL cannot prove creation-only graph relationship inference",
         details: %{code: :owned_key_comparison_not_evaluable}
       )}
end
