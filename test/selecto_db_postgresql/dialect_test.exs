defmodule SelectoDBPostgreSQL.DialectTest do
  alias Selecto.SQL.Params
  use ExUnit.Case, async: true

  alias Selecto.Dialect.Bucket.Expression, as: BucketExpression
  alias Selecto.Dialect.Collection.Operation, as: CollectionOperation
  alias Selecto.Dialect.DateTime.Operation, as: DateTimeOperation
  alias Selecto.Dialect.Hierarchy.Adjacency
  alias Selecto.Dialect.Json.Operation, as: JsonOperation
  alias Selecto.Dialect.Predicate.Comparison
  alias Selecto.Dialect.TableFunction.Join, as: TableFunctionJoin
  alias Selecto.Dialect.Text.Normalization, as: TextNormalization
  alias Selecto.Dialect.View.{Definition, Index, Refresh}
  alias SelectoDBPostgreSQL.Dialect

  defp sql(iodata), do: IO.iodata_to_binary(iodata)

  test "table functions declare the value column addressed by unnest selections" do
    join = %TableFunctionJoin{
      join_type: :cross,
      source_sql: ["UNNEST(", ~s|"selecto_root"."tags"|, ")", ""],
      alias: "product_tag",
      source_kind: :table_function
    }

    assert {:ok, rendered} = Dialect.render_table_function_join(join, %{})

    assert sql(rendered) ==
             ~s|CROSS JOIN LATERAL UNNEST("selecto_root"."tags") AS product_tag("value")|
  end

  test "lateral subqueries retain their published output column names" do
    join = %TableFunctionJoin{
      join_type: :left,
      source_sql: "(SELECT count(*) AS total)",
      alias: "counts",
      source_kind: :subquery
    }

    assert {:ok, rendered} = Dialect.render_table_function_join(join, %{})
    assert sql(rendered) == "LEFT JOIN LATERAL (SELECT count(*) AS total) AS counts ON true"
  end

  test "lateral aliases retain uppercase letters through identifier quoting" do
    join = %TableFunctionJoin{
      join_type: :left,
      source_sql: "(SELECT count(*) AS total)",
      alias: "Stats",
      source_kind: :subquery
    }

    assert {:ok, rendered} = Dialect.render_table_function_join(join, %{})
    assert sql(rendered) == ~s|LEFT JOIN LATERAL (SELECT count(*) AS total) AS "Stats" ON true|
  end

  test "table functions with ordinality declare both value and position" do
    join = %TableFunctionJoin{
      join_type: :cross,
      source_sql: ["UNNEST(", ~s|"selecto_root"."tags"|, ")", ""],
      alias: "product_tag",
      ordinality_alias: "position",
      source_kind: :table_function
    }

    assert {:ok, rendered} = Dialect.render_table_function_join(join, %{})

    assert sql(rendered) ==
             ~s|CROSS JOIN LATERAL UNNEST("selecto_root"."tags") WITH ORDINALITY AS product_tag("value", "position")|
  end

  test "an arbitrary function's ordinality cannot guess its output signature" do
    join = %TableFunctionJoin{
      join_type: :cross,
      source_sql: ["JSONB_EACH", "(", "payload", ")"],
      alias: "items",
      source_kind: :table_function,
      ordinality_alias: "position"
    }

    assert {:error, %Selecto.Error{}} = Dialect.render_table_function_join(join, %{})
  end

  test "collection aggregates are rendered entirely by the PostgreSQL dialect" do
    fragment = %CollectionOperation{
      operation: :array_agg,
      clause: :select,
      column: ~s("selecto_root"."name"),
      distinct: true,
      order_by: [{~s("selecto_root"."created_at"), :desc}],
      options: %{}
    }

    assert {:ok, rendered} = Dialect.render_collection_operation(fragment, %{})

    assert sql(rendered) ==
             ~s|ARRAY_AGG(DISTINCT "selecto_root"."name" ORDER BY "selecto_root"."created_at" DESC)|
  end

  test "collection expressions and adapter-owned parameters retain their shape" do
    cat = %CollectionOperation{
      operation: :array_cat,
      clause: :select,
      column: ~s("left_tags"),
      order_by: [],
      options: %{value_expression: ~s("right_tags")}
    }

    assert {:ok, rendered_cat} = Dialect.render_collection_operation(cat, %{})
    assert sql(rendered_cat) == ~s|ARRAY_CAT("left_tags", "right_tags")|

    position = %CollectionOperation{
      operation: :array_position,
      clause: :select,
      column: ~s("tags"),
      value: "needle",
      order_by: [],
      options: %{start: 2}
    }

    assert {:ok, {rendered_position, ["needle", 2]}} =
             Dialect.render_collection_operation(position, %{})

    assert rendered_position == [
             "ARRAY_POSITION(",
             ~s("tags"),
             ", ",
             {:param, "needle"},
             ", ",
             {:param, 2},
             ")"
           ]
  end

  test "array constructors are rendered by the PostgreSQL collection dialect" do
    fragment = %CollectionOperation{
      operation: :array_constructor,
      clause: :select,
      value: [{:param, "one"}, ", ", {:param, "two"}],
      order_by: [],
      options: %{}
    }

    assert {:ok, rendered} = Dialect.render_collection_operation(fragment, %{})
    assert rendered == ["ARRAY[", fragment.value, "]"]
  end

  test "PostgreSQL adjacency-list hierarchy SQL is adapter-owned" do
    adjacency = %Adjacency{
      cte_name: "category_hierarchy",
      source_table: ~s("categories"),
      id_field: ~s("id"),
      parent_field: ~s("parent_id"),
      depth_limit: 5,
      filter: [[~s(c."active" = ), {:param, true}]],
      pair_fields: [~s("tenant_id")]
    }

    assert {:ok, adjacency_sql} = Dialect.render_hierarchy_adjacency(adjacency, %{})

    assert {finalized, [true, 5, true]} =
             Params.finalize(adjacency_sql, adapter: SelectoDBPostgreSQL.Adapter)

    assert finalized =~ ~s|SELECT c.*, 0 AS level, CAST(c."id" AS TEXT) AS path|
    assert finalized =~ ~s(WHERE c."parent_id" IS NULL AND c."active" = $1)
    assert finalized =~ ~s(ON c."parent_id" = h."id" AND c."tenant_id" = h."tenant_id")
    assert finalized =~ ~s(WHERE h.level < $2 AND c."active" = $3)
  end

  test "portable JSON aggregate nodes accept core-prepared expressions" do
    aggregate = %JsonOperation{
      operation: :json_agg,
      clause: :select,
      options: %{column_sql: ~s("selecto_root"."payload")}
    }

    object_aggregate = %JsonOperation{
      operation: :json_object_agg,
      clause: :select,
      options: %{
        key_sql: ~s("selecto_root"."key"),
        value_sql: ~s("selecto_root"."value")
      }
    }

    assert {:ok, rendered_aggregate} = Dialect.render_json_operation(aggregate, %{})
    assert sql(rendered_aggregate) == ~s|json_agg("selecto_root"."payload")|

    ordered_aggregate = %JsonOperation{
      aggregate
      | options: %{
          column_sql: ~s("selecto_root"."payload"),
          order_by_sql: ~s("selecto_root"."id" ASC)
        }
    }

    assert {:ok, rendered_ordered} = Dialect.render_json_operation(ordered_aggregate, %{})

    assert sql(rendered_ordered) ==
             ~s|json_agg("selecto_root"."payload" ORDER BY "selecto_root"."id" ASC)|

    assert {:ok, rendered_object} = Dialect.render_json_operation(object_aggregate, %{})

    assert sql(rendered_object) ==
             ~s|json_object_agg("selecto_root"."key", "selecto_root"."value")|
  end

  test "PostgreSQL date functions are adapter-owned typed operations" do
    truncate = %DateTimeOperation{
      operation: :truncate,
      clause: :select,
      expression: ~s("created_at"),
      part: :month
    }

    part = %DateTimeOperation{
      operation: :extract_part,
      clause: :select,
      expression: ~s("created_at"),
      part: :epoch
    }

    age = %DateTimeOperation{
      operation: :age,
      clause: :select,
      expression: ~s("finished_at"),
      second_expression: ~s("started_at")
    }

    assert {:ok, rendered_truncate} = Dialect.render_datetime_operation(truncate, %{})
    assert sql(rendered_truncate) == ~s|DATE_TRUNC('month', "created_at")|

    assert {:ok, rendered_part} = Dialect.render_datetime_operation(part, %{})
    assert sql(rendered_part) == ~s|DATE_PART('epoch', "created_at")|

    assert {:ok, rendered_age} = Dialect.render_datetime_operation(age, %{})
    assert sql(rendered_age) == ~s|AGE("finished_at", "started_at")|
  end

  test "PostgreSQL owns formatted, timezone-aware, and epoch-backed datetime SQL" do
    fragment = %DateTimeOperation{
      operation: :format,
      clause: :select,
      expression: ~s("occurred_at_epoch"),
      options: %{
        format: "YYYY-MM",
        epoch_storage: :unix_seconds,
        timezone: "America/Denver"
      }
    }

    assert {:ok, rendered} = Dialect.render_datetime_operation(fragment, %{})

    assert sql(rendered) ==
             ~s|TO_CHAR(TO_TIMESTAMP("occurred_at_epoch") AT TIME ZONE 'America/Denver', 'YYYY-MM')|
  end

  test "a TIMESTAMPTZ instant formats as its wall clock in the zone" do
    fragment = %DateTimeOperation{
      operation: :format,
      clause: :select,
      expression: ~s("placed_at"),
      options: %{format: "YYYY-MM-DD", timezone: "America/Denver", source_type: :utc_datetime}
    }

    assert {:ok, rendered} = Dialect.render_datetime_operation(fragment, %{})

    assert sql(rendered) ==
             ~s|TO_CHAR(("placed_at" AT TIME ZONE 'America/Denver'), 'YYYY-MM-DD')|
  end

  test "PostgreSQL owns text normalization and case-insensitive comparison SQL" do
    normalization = %TextNormalization{
      expression: ~s("title"),
      exclude_articles: ["a", "an", "the"],
      ignore_case: true
    }

    comparison = %Comparison{
      operation: :case_insensitive_like,
      left: ~s("title"),
      right: {:param, "%office%"}
    }

    assert {:ok, normalized} = Dialect.render_text_normalization(normalization, %{})
    assert sql(normalized) =~ "REGEXP_REPLACE"
    assert sql(normalized) =~ "LOWER("

    assert {:ok, rendered_comparison} = Dialect.render_comparison(comparison, %{})
    assert rendered_comparison == [~s("title"), " ", "ILIKE", " ", {:param, "%office%"}]
  end

  test "PostgreSQL owns year and prefix bucket SQL" do
    year_bucket = %BucketExpression{
      kind: :year_increment,
      expression: ~s("created_at"),
      increment: 5,
      temporal_options: %{}
    }

    prefix_bucket = %BucketExpression{
      kind: :text_prefix,
      expression: ~s("title"),
      prefix_length: 2,
      exclude_articles: ["a", "an", "the"],
      ignore_case: true
    }

    assert {:ok, rendered_year} = Dialect.render_bucket(year_bucket, %{})
    assert sql(rendered_year) =~ "DATE_PART('year', \"created_at\")"
    assert sql(rendered_year) =~ "FLOOR"

    assert {:ok, rendered_prefix} = Dialect.render_bucket(prefix_bucket, %{})
    assert sql(rendered_prefix) =~ "REGEXP_REPLACE"
    assert sql(rendered_prefix) =~ "UPPER(LEFT("
  end

  test "view publication SQL is owned and safely quoted by the PostgreSQL dialect" do
    definition = %Definition{
      kind: :materialized_view,
      database_name: "reporting.daily_totals",
      query_sql: "SELECT 1"
    }

    refresh = %Refresh{database_name: "reporting.daily_totals", concurrently: true}

    index = %Index{
      database_name: "reporting.daily_totals",
      index_name: "daily totals unique",
      columns: ["account id", "day"],
      unique: true,
      concurrently: true
    }

    assert {:ok, rendered_definition} = Dialect.render_view_definition(definition, %{})

    assert sql(rendered_definition) ==
             ~s(CREATE MATERIALIZED VIEW "reporting"."daily_totals" AS\nSELECT 1;)

    assert {:ok, rendered_refresh} = Dialect.render_view_refresh(refresh, %{})

    assert sql(rendered_refresh) ==
             ~s(REFRESH MATERIALIZED VIEW CONCURRENTLY "reporting"."daily_totals";)

    assert {:ok, rendered_index} = Dialect.render_view_index(index, %{})

    assert sql(rendered_index) ==
             ~s|CREATE UNIQUE INDEX CONCURRENTLY "daily totals unique" ON "reporting"."daily_totals" ("account id", "day");|
  end

  test "unknown collection operations fail with structured capability evidence" do
    fragment = %CollectionOperation{
      operation: :not_a_postgresql_collection_operation,
      clause: :select,
      order_by: [],
      options: %{}
    }

    assert {:error,
            %Selecto.Error{
              type: :validation_error,
              details: %{
                operation: :not_a_postgresql_collection_operation,
                unsupported_feature: :collection_operation
              }
            }} = Dialect.render_collection_operation(fragment, %{})
  end
end
