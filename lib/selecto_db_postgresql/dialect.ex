defmodule SelectoDBPostgreSQL.Dialect do
  @moduledoc false

  alias Selecto.DB.Dialect, as: DBDialect
  alias Selecto.Dialect.Bucket.Expression, as: BucketExpression
  alias Selecto.Dialect.Collection.Operation, as: CollectionOperation
  alias Selecto.Dialect.DateTime.Operation, as: DateTimeOperation
  alias Selecto.Dialect.Hierarchy.Adjacency
  alias Selecto.Dialect.Json.ArrayContains
  alias Selecto.Dialect.Json.ArrayContainsAll
  alias Selecto.Dialect.Json.Contains
  alias Selecto.Dialect.Json.Extraction
  alias Selecto.Dialect.Json.KeyExists
  alias Selecto.Dialect.Json.Operation
  alias Selecto.Dialect.Predicate.Comparison
  alias Selecto.Dialect.TableFunction.Join, as: TableFunctionJoin
  alias Selecto.Dialect.Text.Normalization, as: TextNormalization
  alias Selecto.Dialect.TextSearch.Predicate
  alias Selecto.Dialect.TextSearch.Rank
  alias Selecto.Dialect.View.Definition
  alias Selecto.Dialect.View.Index
  alias Selecto.Dialect.View.Refresh
  alias Selecto.Dialect.Window.FrameBoundary
  alias Selecto.SQL.QualifiedIdentifier

  @behaviour DBDialect

  @computed_cast_types %{
    "string" => "TEXT",
    "integer" => "BIGINT",
    "decimal" => "NUMERIC",
    "boolean" => "BOOLEAN",
    "date" => "DATE",
    "utc_datetime" => "TIMESTAMPTZ"
  }

  if {:render_instant_comparison, 2} in DBDialect.behaviour_info(:callbacks) do
    @impl true
  end

  def render_instant_comparison(
        %{
          __struct__: Selecto.Dialect.Instant.Comparison,
          operation: operation,
          expression: expression,
          value: {:param, decimal},
          source_type: type,
          storage: storage
        } = fragment,
        _selecto
      )
      when map_size(fragment) == 6 and operation in [:eq, :ne, :gt, :gte, :lt, :lte] and
             type in [:utc_datetime, :timestamptz, :epoch_datetime] and
             storage in [nil, :naive_utc] and
             is_binary(decimal) and byte_size(decimal) <= 32 do
    if computed_expression?(expression) and
         Regex.match?(~r/\A-?(?:0|[1-9][0-9]{0,11})(?:\.[0-9]{1,9})?\z/, decimal) do
      operator = %{eq: "=", ne: "<>", gt: ">", gte: ">=", lt: "<", lte: "<="}[operation]

      clock =
        if storage == :naive_utc, do: expression, else: ["(", expression, " AT TIME ZONE 'UTC')"]

      left = instant_numeric_expression(type, expression, clock)

      # The AST carries canonical decimal text. Postgrex must infer TEXT for
      # that parameter before PostgreSQL converts it to exact NUMERIC; an
      # inferred NUMERIC bind requires a driver-native Decimal instead.
      {:ok,
       ["(", left, " ", operator, " CAST(CAST(", {:param, decimal}, " AS TEXT) AS NUMERIC))"]}
    else
      invalid_instant_comparison()
    end
  end

  def render_instant_comparison(_, _), do: invalid_instant_comparison()

  defp instant_numeric_expression(:epoch_datetime, expression, _clock),
    do: ["CAST(", expression, " AS NUMERIC)"]

  defp instant_numeric_expression(_type, _expression, clock) do
    [
      "((CAST(TO_CHAR(",
      clock,
      ", 'J') AS NUMERIC) - 2440588) * 86400 + CAST(TO_CHAR(",
      clock,
      ", 'SSSS.US') AS NUMERIC))"
    ]
  end

  defp invalid_instant_comparison do
    {:error,
     Selecto.Error.validation_error("Invalid PostgreSQL exact instant comparison", %{
       unsupported_feature: :exact_instant_comparisons
     })}
  end

  # Older Core pins do not declare this optional callback. A module-tagged map
  # with the exact fragment shape lets this companion ship before newer Core.
  if {:render_computed_value, 2} in DBDialect.behaviour_info(:callbacks) do
    @impl true
  end

  def render_computed_value(
        %{
          __struct__: Selecto.Dialect.ComputedValue,
          operation: :local_clock,
          expression: value,
          path: [zone]
        },
        _query
      ),
      do: {:ok, ["(", value, " AT TIME ZONE ", zone, ")"]}

  def render_computed_value(
        %{
          __struct__: Selecto.Dialect.ComputedValue,
          operation: :date_anchor,
          expression: today,
          path: [kind, months, days]
        },
        _query
      )
      when kind in [:today, :week, :month, :quarter, :year] and is_integer(months) and
             is_integer(days) do
    value =
      if kind == :today,
        do: today,
        else: ["CAST(DATE_TRUNC('", Atom.to_string(kind), "', ", today, ") AS DATE)"]

    value =
      if months == 0,
        do: value,
        else: ["CAST(", value, " + INTERVAL '", Integer.to_string(months), " months' AS DATE)"]

    value =
      if days == 0,
        do: value,
        else: ["CAST(", value, " + INTERVAL '", Integer.to_string(days), " days' AS DATE)"]

    {:ok, value}
  end

  def render_computed_value(
        %{
          __struct__: Selecto.Dialect.ComputedValue,
          operation: :calendar_bound,
          expression: value,
          type: type,
          path: zones
        },
        _query
      ) do
    instant =
      case zones do
        [] -> ["CAST(", value, " AS TIMESTAMPTZ)"]
        [zone] -> ["(CAST(", value, " AS TIMESTAMP) AT TIME ZONE ", zone, ")"]
      end

    sql =
      case type do
        "date" -> ["CAST(", value, " AS DATE)"]
        "datetime" -> ["CAST(", value, " AS TIMESTAMP)"]
        "naive_utc" -> ["(", instant, " AT TIME ZONE 'UTC')"]
        "epoch_seconds" -> ["CAST(EXTRACT(EPOCH FROM ", instant, ") AS BIGINT)"]
        "epoch_ms" -> ["CAST(EXTRACT(EPOCH FROM ", instant, ") * 1000 AS BIGINT)"]
        "instant" -> instant
      end

    {:ok, sql}
  end

  def render_computed_value(
        %{__struct__: Selecto.Dialect.ComputedValue, operation: :month_day, expression: value},
        _query
      ),
      do: {:ok, ["(EXTRACT(MONTH FROM ", value, ") * 100 + EXTRACT(DAY FROM ", value, "))"]}

  def render_computed_value(
        %{
          __struct__: Selecto.Dialect.ComputedValue,
          operation: :months_between,
          expression: [start, finish]
        },
        _query
      ),
      do:
        {:ok,
         [
           "((EXTRACT(YEAR FROM CAST(",
           finish,
           " AS DATE)) * 12 + EXTRACT(MONTH FROM CAST(",
           finish,
           " AS DATE))) - (EXTRACT(YEAR FROM CAST(",
           start,
           " AS DATE)) * 12 + EXTRACT(MONTH FROM CAST(",
           start,
           " AS DATE))))"
         ]}

  def render_computed_value(
        %{__struct__: Selecto.Dialect.ComputedValue, operation: :read_clock, expression: value},
        _query
      ),
      do: {:ok, ["CAST(CAST(", value, " AS TEXT) AS TIMESTAMPTZ) AT TIME ZONE 'UTC'"]}

  def render_computed_value(
        %{
          __struct__: Selecto.Dialect.ComputedValue,
          operation: :period_bound,
          expression: value,
          type: type
        },
        _query
      ),
      do:
        {:ok,
         [
           "CAST(CAST(",
           value,
           " AS TEXT) AS ",
           case type do
             "date" -> "DATE"
             "instant" -> "TIMESTAMPTZ"
             _ -> "TIMESTAMP"
           end,
           ")"
         ]}

  def render_computed_value(
        %{
          __struct__: Selecto.Dialect.ComputedValue,
          operation: operation,
          expression: [start, finish],
          type: "decimal",
          path: []
        },
        _selecto
      )
      when operation in [:hours_between, :fractional_days_between] do
    divisor = if operation == :hours_between, do: "3600.0", else: "86400.0"

    {:ok,
     [
       "((EXTRACT(EPOCH FROM ",
       finish,
       ") - EXTRACT(EPOCH FROM ",
       start,
       ")) / ",
       divisor,
       ")"
     ]}
  end

  def render_computed_value(
        %{
          __struct__: Selecto.Dialect.ComputedValue,
          operation: :epoch_datetime,
          expression: value,
          type: unit,
          path: []
        },
        _selecto
      )
      when unit in ["seconds", "milliseconds"] do
    scale = if unit == "milliseconds", do: "1000.0", else: "1.0"
    {:ok, ["(TO_TIMESTAMP(", value, " / ", scale, ") AT TIME ZONE 'UTC')"]}
  end

  def render_computed_value(
        %{
          __struct__: Selecto.Dialect.ComputedValue,
          operation: :cast,
          expression: expression,
          type: type,
          path: []
        } = fragment,
        _selecto
      )
      when map_size(fragment) == 5 do
    with {:ok, target} <- Map.fetch(@computed_cast_types, type),
         true <- computed_expression?(expression) do
      {:ok, computed_cast(expression, target)}
    else
      _ -> invalid_computed_value(:cast)
    end
  end

  def render_computed_value(
        %{
          __struct__: Selecto.Dialect.ComputedValue,
          operation: :json_text,
          expression: expression,
          type: nil,
          path: [_ | _] = path
        } = fragment,
        _selecto
      )
      when map_size(fragment) == 5 do
    if computed_expression?(expression) and Enum.all?(path, &computed_path_marker?/1) do
      {:ok,
       [
         "JSONB_EXTRACT_PATH_TEXT(CAST(",
         expression,
         " AS JSONB), ",
         Enum.intersperse(path, ", "),
         ")"
       ]}
    else
      invalid_computed_value(:json_text)
    end
  end

  # Whole calendar days from start to end: the difference of their dates.
  def render_computed_value(
        %{
          __struct__: Selecto.Dialect.ComputedValue,
          operation: :days_between,
          expression: [start, finish],
          type: "integer",
          path: []
        } = fragment,
        _selecto
      )
      when map_size(fragment) == 5 do
    if computed_expression?(start) and computed_expression?(finish),
      do: {:ok, ["(CAST(", finish, " AS DATE) - CAST(", start, " AS DATE))"]},
      else: invalid_computed_value(:days_between)
  end

  # The form of CAST(value AS TEXT) in a session of that zone, else in this one.
  def render_computed_value(
        %{
          __struct__: Selecto.Dialect.ComputedValue,
          operation: :instant_text,
          expression: value,
          path: [zone, offset]
        },
        _selecto
      ) do
    zone = zone || "current_setting('TimeZone')"
    local = ["(", value, " AT TIME ZONE ", zone, ")"]
    text = ["CAST(", local, " AS TEXT)"]

    if offset == false do
      {:ok, text}
    else
      utc = ["(", value, " AT TIME ZONE 'UTC')"]

      {:ok,
       [
         ["(", text, " || CASE WHEN NOT ISFINITE(", value, ") THEN ''"],
         [" ELSE CASE WHEN ", local, " < ", utc, " THEN '-' ELSE '+' END"],
         [" || REPLACE(TO_CHAR(GREATEST(", local, " - ", utc, ", ", utc, " - ", local, ")"],
         ", 'HH24:MI'), ':00', '') END)"
       ]}
    end
  end

  # Text with a zone or an offset after its time names an instant by itself.
  def render_computed_value(
        %{
          __struct__: Selecto.Dialect.ComputedValue,
          operation: :text_instant,
          expression: value,
          path: [zone]
        },
        _selecto
      ) do
    {:ok,
     [
       ["(CASE WHEN CAST(", value, " AS TEXT) ~ ':[0-9.]+ *([A-Za-z]|[+-])'"],
       [" THEN CAST(", value, " AS TIMESTAMPTZ)"],
       [" ELSE CAST(", value, " AS TIMESTAMP) AT TIME ZONE ", zone, " END)"]
     ]}
  end

  def render_computed_value(_fragment, _selecto), do: invalid_computed_value(:unknown)

  @doc false
  # A string literal under a cast goes from text to the target (Selecto's
  # compiler asks): '1.5' is no integer here, as natively.
  def casts_literals_from_text?, do: true

  # Postgrex encodes a parameter by the type the statement gives it: a string
  # cast to another type binds as text, and the server converts it.
  defp computed_cast({:param, value} = expression, target)
       when is_binary(value) and target != "TEXT",
       do: ["CAST(CAST(", expression, " AS TEXT) AS ", target, ")"]

  defp computed_cast(expression, target), do: ["CAST(", expression, " AS ", target, ")"]

  defp computed_expression?(expression),
    do: computed_sql?(expression) and computed_sql_present?(expression)

  defp computed_sql?(value) when is_binary(value), do: true
  defp computed_sql?(value) when is_integer(value), do: value in 0..255
  defp computed_sql?({:param, _value}), do: true
  defp computed_sql?(value) when is_list(value), do: Enum.all?(value, &computed_sql?/1)
  defp computed_sql?(_value), do: false

  defp computed_sql_present?(value) when is_binary(value), do: byte_size(value) > 0

  defp computed_sql_present?(value) when is_list(value),
    do: Enum.any?(value, &computed_sql_present?/1)

  defp computed_sql_present?(_value), do: true

  defp computed_path_marker?({:param, segment}) when is_binary(segment),
    do: Regex.match?(~r/\A[A-Za-z0-9_]+\z/, segment)

  defp computed_path_marker?(_marker), do: false

  defp invalid_computed_value(operation) do
    {:error,
     Selecto.Error.validation_error("Invalid PostgreSQL computed-value fragment", %{
       operation: operation,
       unsupported_feature: :computed_value
     })}
  end

  @impl true
  def render_interval(%Selecto.Dialect.Interval{amount: amount, unit: unit}, _selecto) do
    {:ok, ["interval '", Integer.to_string(amount), " ", Atom.to_string(unit), "'"]}
  end

  @impl true
  def render_datetime_operation(%DateTimeOperation{operation: :truncate} = operation, _selecto),
    do: {:ok, truncate_sql(operation)}

  def render_datetime_operation(%DateTimeOperation{} = operation, _selecto) do
    expression = datetime_expression(operation)

    datetime_operation(operation, expression)
  end

  defp datetime_operation(%DateTimeOperation{operation: :current_timestamp}, _expression) do
    {:ok, "NOW()"}
  end

  defp datetime_operation(%DateTimeOperation{operation: :age} = operation, expression)
       when is_nil(operation.second_expression) do
    {:ok, ["AGE(", expression, ")"]}
  end

  defp datetime_operation(%DateTimeOperation{operation: :age} = operation, expression) do
    {:ok, ["AGE(", expression, ", ", operation.second_expression, ")"]}
  end

  defp datetime_operation(%DateTimeOperation{operation: :extract_part} = operation, expression)
       when operation.part == :weekday_sunday_one do
    {:ok, ["CAST(TO_CHAR(", expression, ", 'D') AS INTEGER)"]}
  end

  defp datetime_operation(%DateTimeOperation{operation: :extract_part} = operation, expression) do
    {:ok, ["DATE_PART('", Atom.to_string(operation.part), "', ", expression, ")"]}
  end

  defp datetime_operation(%DateTimeOperation{operation: :format} = operation, expression) do
    format = operation.options |> Map.fetch!(:format) |> to_string() |> escape_literal()
    {:ok, ["TO_CHAR(", expression, ", '", format, "')"]}
  end

  defp datetime_operation(%DateTimeOperation{operation: :elapsed_days}, expression) do
    {:ok, ["CURRENT_DATE - DATE(", expression, ")"]}
  end

  defp datetime_operation(
         %DateTimeOperation{operation: :temporal_cutoff} = operation,
         _expression
       ) do
    amount = Map.fetch!(operation.options, :amount)

    clock =
      case Map.fetch!(operation.options, :clock) do
        :current_date -> "CURRENT_DATE"
        :current_timestamp -> "NOW()"
      end

    {:ok,
     {[
        operation.expression,
        " > (",
        clock,
        " - (",
        {:param, amount},
        " * INTERVAL '1 ",
        Atom.to_string(operation.part),
        "'))"
      ], [amount]}}
  end

  defp datetime_operation(%DateTimeOperation{operation: unsupported}, _expression) do
    {:error,
     Selecto.Error.validation_error("PostgreSQL does not support this datetime operation", %{
       operation: unsupported,
       unsupported_feature: :datetime_operation
     })}
  end

  # DATE_TRUNC keeps its operand's type. A date would go through timestamptz,
  # so it is read as midnight first; a naive UTC column goes through its instant
  # and back.
  defp truncate_sql(%DateTimeOperation{expression: expression, options: options} = operation) do
    unit = ["'", Atom.to_string(operation.part), "', "]

    case {Map.get(options, :source_type), Map.get(options, :timezone)} do
      {:date, _zone} ->
        ["DATE_TRUNC(", unit, "CAST(", expression, " AS TIMESTAMP))"]

      {:naive_datetime, zone} when is_binary(zone) ->
        utc = " AT TIME ZONE 'UTC'"
        ["DATE_TRUNC(", unit, expression, utc, ", '", escape_literal(zone), "')", utc]

      {_type, zone} when is_binary(zone) ->
        ["DATE_TRUNC(", unit, expression, ", '", escape_literal(zone), "')"]

      _no_zone ->
        ["DATE_TRUNC(", unit, expression, ")"]
    end
  end

  defp datetime_expression(%DateTimeOperation{} = operation) do
    expression =
      case Map.get(operation.options, :epoch_storage) do
        :unix_seconds -> ["TO_TIMESTAMP(", operation.expression, ")"]
        :unix_milliseconds -> ["TO_TIMESTAMP((", operation.expression, ") / 1000.0)"]
        _ -> operation.expression
      end

    case Map.get(operation.options, :timezone) do
      timezone when is_binary(timezone) and timezone != "" ->
        timezone = escape_literal(timezone)

        datetime_in_timezone(operation, expression, timezone)

      _ ->
        expression
    end
  end

  defp datetime_in_timezone(operation, expression, timezone) do
    case Map.get(operation.options, :epoch_storage) do
      storage when storage in [:unix_seconds, :unix_milliseconds] ->
        [expression, " AT TIME ZONE '", timezone, "'"]

      # A TIMESTAMPTZ value is an instant: its wall clock in the zone,
      # whatever the session's TimeZone.
      _ when :erlang.map_get(:source_type, operation.options) in [:utc_datetime, :timestamptz] ->
        ["(", expression, " AT TIME ZONE '", timezone, "')"]

      _ ->
        storage_timezone =
          operation.options
          |> Map.get(:storage_timezone, "Etc/UTC")
          |> to_string()
          |> escape_literal()

        [
          "(",
          expression,
          " AT TIME ZONE '",
          storage_timezone,
          "') AT TIME ZONE '",
          timezone,
          "'"
        ]
    end
  end

  @impl true
  def render_text_normalization(%TextNormalization{} = normalization, _selecto) do
    {:ok, text_normalization_sql(normalization)}
  end

  @impl true
  def render_comparison(%Comparison{} = comparison, _selecto) do
    operator =
      case comparison.operation do
        :case_insensitive_like -> "ILIKE"
        :case_insensitive_not_like -> "NOT ILIKE"
      end

    {:ok, [comparison.left, " ", operator, " ", comparison.right]}
  end

  @impl true
  def render_bucket(%BucketExpression{} = bucket, _selecto) do
    with :ok <- validate_bucket(bucket) do
      {:ok, bucket_sql(bucket)}
    end
  end

  defp bucket_sql(%BucketExpression{kind: :numeric_ranges} = bucket) do
    range_case_sql(bucket.expression, bucket.ranges)
  end

  defp bucket_sql(%BucketExpression{kind: :numeric_increment} = bucket) do
    increment_bucket_sql(bucket.expression, bucket.increment)
  end

  defp bucket_sql(%BucketExpression{kind: :year_increment} = bucket) do
    expression = bucket_datetime_expression(bucket)
    increment_bucket_sql(["DATE_PART('year', ", expression, ")"], bucket.increment)
  end

  defp bucket_sql(%BucketExpression{kind: :date_relative_ranges} = bucket) do
    expression = bucket_datetime_expression(bucket)
    date_range_case_sql(["DATE(", expression, ")"], bucket.ranges)
  end

  defp bucket_sql(%BucketExpression{kind: :elapsed_days_ranges} = bucket) do
    expression = bucket_datetime_expression(bucket)
    range_case_sql(["CURRENT_DATE - DATE(", expression, ")"], bucket.ranges)
  end

  defp bucket_sql(%BucketExpression{kind: :year_ranges} = bucket) do
    expression = bucket_datetime_expression(bucket)
    range_case_sql(["DATE_PART('year', ", expression, ")"], bucket.ranges)
  end

  # Calendar months ago: 0 is this month, 1 last month.
  defp bucket_sql(%BucketExpression{kind: :month_ranges} = bucket) do
    expression = bucket_datetime_expression(bucket)

    range_case_sql(
      [
        "((DATE_PART('year', CURRENT_DATE) * 12 + DATE_PART('month', CURRENT_DATE)) - ",
        "(DATE_PART('year', ",
        expression,
        ") * 12 + DATE_PART('month', ",
        expression,
        ")))"
      ],
      bucket.ranges
    )
  end

  defp bucket_sql(%BucketExpression{kind: :text_prefix} = bucket) do
    normalized =
      text_normalization_sql(%TextNormalization{
        expression: bucket.expression,
        exclude_articles: bucket.exclude_articles,
        ignore_case: bucket.ignore_case
      })

    [
      "CASE WHEN ",
      normalized,
      " = '' THEN 'Other' ELSE UPPER(LEFT(",
      normalized,
      ", ",
      Integer.to_string(bucket.prefix_length),
      ")) END"
    ]
  end

  defp increment_bucket_sql(expression, increment_value) do
    increment = Integer.to_string(increment_value)

    bucket_start = [
      "CAST(FLOOR(CAST(",
      expression,
      " AS NUMERIC) / ",
      increment,
      ") AS BIGINT) * ",
      increment
    ]

    [
      "CASE WHEN ",
      expression,
      " IS NULL THEN 'Other' ELSE CAST((",
      bucket_start,
      ") AS TEXT) || '-' || CAST(((",
      bucket_start,
      ") + ",
      Integer.to_string(increment_value - 1),
      ") AS TEXT) END"
    ]
  end

  defp range_case_sql(expression, ranges) do
    clauses =
      Enum.map(ranges, fn
        {min, max, label} when is_integer(min) and is_integer(max) and min == max ->
          [
            "WHEN ",
            expression,
            " = ",
            Integer.to_string(min),
            " THEN '",
            escape_literal(label),
            "'"
          ]

        {min, max, label} when is_integer(min) and is_integer(max) ->
          [
            "WHEN ",
            expression,
            " >= ",
            Integer.to_string(min),
            " AND ",
            expression,
            " <= ",
            Integer.to_string(max),
            " THEN '",
            escape_literal(label),
            "'"
          ]

        {min, :infinity, label} when is_integer(min) ->
          [
            "WHEN ",
            expression,
            " >= ",
            Integer.to_string(min),
            " THEN '",
            escape_literal(label),
            "'"
          ]

        {:negative_infinity, max, label} when is_integer(max) ->
          [
            "WHEN ",
            expression,
            " <= ",
            Integer.to_string(max),
            " THEN '",
            escape_literal(label),
            "'"
          ]
      end)

    ["CASE ", Enum.intersperse(clauses, " "), " ELSE 'Other' END"]
  end

  defp date_range_case_sql(expression, ranges) do
    clauses =
      Enum.map(ranges, fn
        {min, max, label} when is_integer(min) and is_integer(max) and min == max ->
          [
            "WHEN ",
            expression,
            " = CURRENT_DATE - INTERVAL '",
            Integer.to_string(min),
            " day' THEN '",
            escape_literal(label),
            "'"
          ]

        {min, max, label} when is_integer(min) and is_integer(max) ->
          [
            "WHEN ",
            expression,
            " BETWEEN CURRENT_DATE - INTERVAL '",
            Integer.to_string(max),
            " day' AND CURRENT_DATE - INTERVAL '",
            Integer.to_string(min),
            " day' THEN '",
            escape_literal(label),
            "'"
          ]

        {min, :infinity, label} when is_integer(min) ->
          [
            "WHEN ",
            expression,
            " <= CURRENT_DATE - INTERVAL '",
            Integer.to_string(min),
            " day' THEN '",
            escape_literal(label),
            "'"
          ]

        {"today", "today", _label} ->
          ["WHEN ", expression, " = CURRENT_DATE THEN 'Today'"]

        {"yesterday", "yesterday", _label} ->
          ["WHEN ", expression, " = CURRENT_DATE - INTERVAL '1 day' THEN 'Yesterday'"]

        {"tomorrow", "tomorrow", _label} ->
          ["WHEN ", expression, " = CURRENT_DATE + INTERVAL '1 day' THEN 'Tomorrow'"]
      end)

    ["CASE ", Enum.intersperse(clauses, " "), " ELSE 'Other' END"]
  end

  defp text_normalization_sql(%TextNormalization{} = normalization) do
    trimmed = ["BTRIM(COALESCE(CAST(", normalization.expression, " AS TEXT), ''))"]

    article_normalized =
      case normalization.exclude_articles do
        [] ->
          trimmed

        articles ->
          pattern =
            Enum.map_join(articles, "|", &Regex.escape/1)

          [
            "REGEXP_REPLACE(",
            trimmed,
            ", '^(",
            escape_literal(pattern),
            ")([[:space:]]+|$)', '', 'i')"
          ]
      end

    if normalization.ignore_case,
      do: ["LOWER(", article_normalized, ")"],
      else: article_normalized
  end

  defp bucket_datetime_expression(%BucketExpression{} = bucket) do
    datetime_expression(%DateTimeOperation{
      operation: :extract_part,
      clause: :select,
      expression: bucket.expression,
      options: bucket.temporal_options
    })
  end

  defp validate_bucket(%BucketExpression{kind: kind, increment: increment})
       when kind in [:numeric_increment, :year_increment] and is_integer(increment) and
              increment > 0,
       do: :ok

  defp validate_bucket(%BucketExpression{kind: :text_prefix, prefix_length: prefix_length})
       when is_integer(prefix_length) and prefix_length > 0,
       do: :ok

  defp validate_bucket(%BucketExpression{kind: kind, ranges: ranges})
       when kind in [
              :numeric_ranges,
              :date_relative_ranges,
              :elapsed_days_ranges,
              :year_ranges,
              :month_ranges
            ] and
              is_list(ranges) and ranges != [],
       do: :ok

  defp validate_bucket(%BucketExpression{} = bucket) do
    {:error,
     Selecto.Error.validation_error("Invalid PostgreSQL bucket expression", %{
       kind: bucket.kind,
       unsupported_feature: :bucket_expression
     })}
  end

  @impl true
  def render_json_extraction(%Extraction{} = fragment, _selecto) do
    column_ref = qualified_column(fragment.column, fragment.table_alias)

    extraction = json_at(column_ref, fragment.path, fragment.as_text)
    {:ok, cast_json(extraction, fragment.cast)}
  end

  # `->` with a text finds object keys only, and may have an index. A number can be
  # an array element as well, which `#>` finds.
  defp json_at(document, [key], as_text) do
    if to_string(key) =~ ~r/\A\s*[+-]?\d+\z/ do
      [document, if(as_text, do: " #>> ", else: " #> "), json_segments([key])]
    else
      [document, if(as_text, do: "->>", else: "->"), "'", escape_literal(key), "'"]
    end
  end

  defp json_at(document, keys, as_text),
    do: [document, if(as_text, do: "#>>", else: "#>"), json_segments(keys)]

  defp json_segments([]), do: "'{}'"

  defp json_segments(keys) do
    ["ARRAY[", keys |> Enum.map(&["'", escape_literal(&1), "'"]) |> Enum.intersperse(", "), "]"]
  end

  @impl true
  def render_json_contains(%Contains{} = fragment, _selecto) do
    encoded = fragment.value |> Jason.encode!() |> escape_literal()
    {:ok, [qualified_column(fragment.column, fragment.table_alias), " @> '", encoded, "'::jsonb"]}
  end

  # `#>` finds object keys and array elements; JSON null is not SQL NULL, so a
  # path that holds it exists.
  @impl true
  def render_json_key_exists(%KeyExists{path: [_segment | _rest] = path} = fragment, _selecto) do
    column = qualified_column(fragment.column, fragment.table_alias)
    {:ok, [column, " #> ", json_segments(path), " IS NOT NULL"]}
  end

  def render_json_key_exists(%KeyExists{}, _selecto),
    do: {:error, Selecto.Error.validation_error("a JSON path needs at least one segment", %{})}

  @impl true
  def render_json_array_contains(%ArrayContains{} = fragment, selecto) do
    with {:ok, array} <- json_array_expression(fragment, selecto) do
      case fragment.value do
        value when is_binary(value) ->
          {:ok, [array, " ? '", escape_literal(value), "'"]}

        values when is_list(values) ->
          encoded = values |> Enum.map(&["'", escape_literal(&1), "'"]) |> Enum.intersperse(",")
          {:ok, [array, " ?| array[", encoded, "]"]}

        value ->
          {:error,
           Selecto.Error.validation_error(
             "PostgreSQL JSON array membership requires a string or list",
             %{value: value}
           )}
      end
    end
  end

  @impl true
  def render_json_array_contains_all(%ArrayContainsAll{} = fragment, selecto) do
    with {:ok, array} <- json_array_expression(fragment, selecto) do
      encoded =
        fragment.values |> Enum.map(&["'", escape_literal(&1), "'"]) |> Enum.intersperse(",")

      {:ok, [array, " ?& array[", encoded, "]"]}
    end
  end

  @impl true
  def render_json_operation(%Operation{} = operation, selecto) do
    json_operation(operation, selecto)
  end

  defp json_operation(%Operation{operation: :json_extract} = operation, selecto) do
    operation_extraction(operation, false, selecto)
  end

  defp json_operation(%Operation{operation: :json_extract_text} = operation, selecto) do
    operation_extraction(operation, true, selecto)
  end

  defp json_operation(%Operation{operation: :json_contains} = operation, selecto) do
    render_json_contains(operation_contains(operation), selecto)
  end

  defp json_operation(%Operation{operation: :json_contained} = operation, _selecto) do
    encoded = operation.value |> Jason.encode!() |> escape_literal()
    {:ok, [operation_column(operation), " <@ '", encoded, "'::jsonb"]}
  end

  defp json_operation(%Operation{operation: :json_path_exists} = operation, selecto) do
    render_json_key_exists(operation_key_exists(operation), selecto)
  end

  # An object key or a string array element, without the `?` operator, which
  # some drivers read as a placeholder.
  defp json_operation(%Operation{operation: :json_exists} = operation, selecto) do
    case Enum.split(parse_operation_path(operation.path), -1) do
      {_parent, []} ->
        {:error, Selecto.Error.validation_error("json_exists needs a key or an element", %{})}

      {parent, [key]} ->
        with {:ok, value} <- json_parent(operation, parent, selecto) do
          element = key |> Jason.encode!() |> escape_literal()
          found = json_at(value, [key], false)
          {:ok, ["(", value, " @> '", element, "'::jsonb OR ", found, " IS NOT NULL)"]}
        end
    end
  end

  defp json_operation(%Operation{operation: :json_agg} = operation, _selecto) do
    order_by = Map.get(operation.options, :order_by_sql, [])
    suffix = if order_by == [], do: [], else: [" ORDER BY ", order_by]
    {:ok, ["json_agg(", operation_column(operation), suffix, ")"]}
  end

  defp json_operation(%Operation{operation: :json_object_agg} = operation, _selecto) do
    {:ok,
     [
       "json_object_agg(",
       operation_field(operation, :key_sql, operation.key_field),
       ", ",
       operation_field(operation, :value_sql, operation.value_field),
       ")"
     ]}
  end

  defp json_operation(%Operation{operation: :json_build_object} = operation, _selecto) do
    {:ok, ["json_build_object(", operation_pairs(operation), ")"]}
  end

  defp json_operation(%Operation{operation: :json_build_array} = operation, _selecto) do
    {:ok, ["json_build_array(", json_values(operation.value), ")"]}
  end

  defp json_operation(%Operation{operation: :json_exact_decimal_value} = operation, _selecto) do
    {:ok, ["CAST(", operation_column(operation), " AS text)"]}
  end

  defp json_operation(%Operation{operation: :json_empty_array}, _selecto) do
    {:ok, "'[]'::json"}
  end

  defp json_operation(%Operation{operation: :json_set} = operation, _selecto) do
    {:ok,
     [
       "JSONB_SET(",
       operation_column(operation),
       ", ",
       postgres_path(operation.path),
       ", ",
       json_value(operation.value),
       ")"
     ]}
  end

  defp json_operation(%Operation{operation: :json_remove} = operation, _selecto) do
    {:ok, [operation_column(operation), " #- ", postgres_path(operation.path)]}
  end

  defp json_operation(%Operation{operation: :json_typeof} = operation, _selecto) do
    {:ok, ["JSONB_TYPEOF(", operation_column(operation), ")"]}
  end

  defp json_operation(%Operation{operation: :json_array_length} = operation, _selecto) do
    {:ok, ["JSONB_ARRAY_LENGTH(", operation_column(operation), ")"]}
  end

  defp json_operation(operation, _selecto) do
    raise CaseClauseError, term: operation.operation
  end

  @impl true
  def render_collection_operation(%CollectionOperation{} = operation, _selecto) do
    collection_operation(operation)
  end

  defp collection_operation(%CollectionOperation{operation: kind} = operation)
       when kind in [:array_agg, :array_agg_distinct] do
    distinct = if operation.distinct, do: "DISTINCT ", else: ""
    {:ok, ["ARRAY_AGG(", distinct, operation.column, order_by(operation.order_by), ")"]}
  end

  defp collection_operation(%CollectionOperation{operation: :string_agg} = operation) do
    delimiter = Map.get(operation.options, :delimiter, ",")
    distinct = if operation.distinct, do: "DISTINCT ", else: ""

    {:ok,
     {[
        "STRING_AGG(",
        distinct,
        operation.column,
        ", ",
        {:param, delimiter},
        order_by(operation.order_by),
        ")"
      ], [delimiter]}}
  end

  defp collection_operation(%CollectionOperation{operation: kind} = operation)
       when kind in [:array_contains, :array_contained, :array_overlap, :array_eq] do
    operator = collection_operator(kind)

    {:ok, {[operation.column, " ", operator, " ", {:param, operation.value}], [operation.value]}}
  end

  defp collection_operation(%CollectionOperation{operation: :array_length} = operation) do
    {:ok, ["ARRAY_LENGTH(", operation.column, ", ", Integer.to_string(operation.dimension), ")"]}
  end

  defp collection_operation(%CollectionOperation{operation: :cardinality} = operation) do
    {:ok, ["CARDINALITY(", operation.column, ")"]}
  end

  defp collection_operation(%CollectionOperation{operation: kind} = operation)
       when kind in [:array_ndims, :array_dims] do
    {:ok, [kind |> Atom.to_string() |> String.upcase(), "(", operation.column, ")"]}
  end

  defp collection_operation(%CollectionOperation{operation: :array} = operation) do
    elements = operation.value || []

    {:ok, {["ARRAY[", Enum.intersperse(Enum.map(elements, &{:param, &1}), ", "), "]"], elements}}
  end

  defp collection_operation(%CollectionOperation{operation: :array_constructor} = operation) do
    {:ok, ["ARRAY[", operation.value || [], "]"]}
  end

  defp collection_operation(%CollectionOperation{operation: :array_fill} = operation) do
    dimensions = Map.get(operation.options, :dimensions)

    {:ok,
     {["ARRAY_FILL(", {:param, operation.value}, ", ", {:param, dimensions}, ")"],
      [operation.value, dimensions]}}
  end

  defp collection_operation(%CollectionOperation{operation: :array_append} = operation) do
    one_param_function("ARRAY_APPEND", operation.column, operation.value)
  end

  defp collection_operation(%CollectionOperation{operation: :array_prepend} = operation) do
    {:ok,
     {["ARRAY_PREPEND(", {:param, operation.value}, ", ", operation.column, ")"],
      [operation.value]}}
  end

  defp collection_operation(%CollectionOperation{operation: :array_cat} = operation) do
    case Map.fetch(operation.options, :value_expression) do
      {:ok, value_expression} ->
        {:ok, ["ARRAY_CAT(", operation.column, ", ", value_expression, ")"]}

      :error ->
        one_param_function("ARRAY_CAT", operation.column, operation.value)
    end
  end

  defp collection_operation(%CollectionOperation{operation: :array_position} = operation) do
    case Map.fetch(operation.options, :start) do
      {:ok, start} ->
        {:ok,
         {[
            "ARRAY_POSITION(",
            operation.column,
            ", ",
            {:param, operation.value},
            ", ",
            {:param, start},
            ")"
          ], [operation.value, start]}}

      :error ->
        one_param_function("ARRAY_POSITION", operation.column, operation.value)
    end
  end

  defp collection_operation(%CollectionOperation{operation: :array_positions} = operation) do
    one_param_function("ARRAY_POSITIONS", operation.column, operation.value)
  end

  defp collection_operation(%CollectionOperation{operation: :array_remove} = operation) do
    one_param_function("ARRAY_REMOVE", operation.column, operation.value)
  end

  defp collection_operation(%CollectionOperation{operation: :array_replace} = operation) do
    new_value = Map.get(operation.options, :new_value)

    {:ok,
     {[
        "ARRAY_REPLACE(",
        operation.column,
        ", ",
        {:param, operation.value},
        ", ",
        {:param, new_value},
        ")"
      ], [operation.value, new_value]}}
  end

  defp collection_operation(%CollectionOperation{operation: :unnest} = operation) do
    suffix = if Map.get(operation.options, :with_ordinality), do: " WITH ORDINALITY", else: ""
    {:ok, ["UNNEST(", operation.column, ")", suffix]}
  end

  defp collection_operation(%CollectionOperation{operation: :array_to_string} = operation) do
    collection_transform("ARRAY_TO_STRING", operation)
  end

  defp collection_operation(%CollectionOperation{operation: :string_to_array} = operation) do
    collection_transform("STRING_TO_ARRAY", operation)
  end

  defp collection_operation(%CollectionOperation{operation: kind} = operation)
       when kind in [:array_union, :array_intersect, :array_except] do
    function = kind |> Atom.to_string() |> String.upcase()
    one_param_function(function, operation.column, operation.value)
  end

  defp collection_operation(%CollectionOperation{operation: operation_name}) do
    {:error,
     Selecto.Error.validation_error(
       "PostgreSQL does not support this collection operation",
       %{
         operation: operation_name,
         unsupported_feature: :collection_operation
       }
     )}
  end

  @impl true
  def render_hierarchy_adjacency(%Adjacency{} = hierarchy, _selecto) do
    id = hierarchy.id_field
    parent = hierarchy.parent_field
    filter = Enum.flat_map(hierarchy.filter, &[" AND ", &1])
    pairs = Enum.flat_map(hierarchy.pair_fields, &[" AND c.", &1, " = h.", &1])

    {:ok,
     [
       hierarchy.cte_name,
       " AS (",
       "SELECT c.*, 0 AS level, CAST(c.#{id} AS TEXT) AS path, ARRAY[c.#{id}] AS path_array ",
       "FROM ",
       hierarchy.source_table,
       " c WHERE c.#{parent} IS NULL",
       filter,
       " UNION ALL ",
       "SELECT c.*, h.level + 1, h.path || '/' || CAST(c.#{id} AS TEXT), h.path_array || c.#{id} ",
       "FROM ",
       hierarchy.source_table,
       " c JOIN #{hierarchy.cte_name} h ON c.#{parent} = h.#{id}",
       pairs,
       " WHERE h.level < ",
       {:param, hierarchy.depth_limit},
       filter,
       ")"
     ]}
  end

  @impl true
  def render_table_function_join(%TableFunctionJoin{} = join, _selecto) do
    alias_sql = portable_alias(join.alias)

    source =
      table_function_source(join, alias_sql)

    case {source, join.join_type} do
      {nil, _} ->
        {:error,
         Selecto.Error.validation_error(
           "Ordinality aliases require a single-value UNNEST source",
           %{
             unsupported_feature: :table_function_ordinality
           }
         )}

      {_, :cross} ->
        {:ok, ["CROSS JOIN LATERAL ", source]}

      {_, :inner} ->
        {:ok, ["INNER JOIN LATERAL ", source, " ON true"]}

      {_, :left} ->
        {:ok, ["LEFT JOIN LATERAL ", source, " ON true"]}

      {_, :right} ->
        {:ok, ["RIGHT JOIN LATERAL ", source, " ON true"]}

      {_, :full} ->
        {:ok, ["FULL JOIN LATERAL ", source, " ON true"]}
    end
  end

  # Match the adapter's structured collection renderer, rather than every
  # table function (jsonb_each has key/value; arbitrary UDFs have their own
  # signatures). Generic or multi-array UNNEST calls retain native names too.
  defp table_function_source(join, alias_sql) do
    case {join.ordinality_alias, unnest_value_source?(join)} do
      {nil, true} ->
        [join.source_sql, " AS ", alias_sql, "(", portable_alias("value"), ")"]

      {nil, false} ->
        [join.source_sql, " AS ", alias_sql]

      {ordinality_alias, true} ->
        [
          join.source_sql,
          " WITH ORDINALITY AS ",
          alias_sql,
          "(",
          portable_alias("value"),
          ", ",
          portable_alias(ordinality_alias),
          ")"
        ]

      {_ordinality_alias, false} ->
        # The public unnest path declares its one value column. Other
        # functions can return any number of named columns, so a partial
        # column list cannot safely rename their ordinality column.
        nil
    end
  end

  defp unnest_value_source?(%TableFunctionJoin{
         source_kind: :table_function,
         source_sql: ["UNNEST(", _column, ")", ""]
       }),
       do: true

  defp unnest_value_source?(_join), do: false

  @impl true
  def render_window_frame_boundary(%FrameBoundary{} = boundary, _selecto) do
    {:ok,
     [
       "INTERVAL '",
       boundary.amount,
       " ",
       Atom.to_string(boundary.unit),
       "' ",
       boundary.direction |> Atom.to_string() |> String.upcase()
     ]}
  end

  defp portable_alias(identifier) do
    identifier = to_string(identifier)

    SelectoDBPostgreSQL.Adapter.sql_name(identifier)
  end

  @impl true
  def render_view_definition(%Definition{} = definition, _context) do
    create =
      case definition.kind do
        :view -> "CREATE VIEW"
        :materialized_view -> "CREATE MATERIALIZED VIEW"
      end

    {:ok,
     [
       create,
       " ",
       QualifiedIdentifier.quote!(
         definition.database_name,
         SelectoDBPostgreSQL.Adapter
       ),
       " AS\n",
       definition.query_sql,
       ";"
     ]}
  end

  @impl true
  def render_view_refresh(%Refresh{} = refresh, _context) do
    concurrently = if refresh.concurrently, do: " CONCURRENTLY", else: ""

    {:ok,
     [
       "REFRESH MATERIALIZED VIEW",
       concurrently,
       " ",
       QualifiedIdentifier.quote!(refresh.database_name, SelectoDBPostgreSQL.Adapter),
       ";"
     ]}
  end

  @impl true
  def render_view_index(%Index{} = index, _context) do
    create = if index.unique, do: "CREATE UNIQUE INDEX", else: "CREATE INDEX"
    concurrently = if index.concurrently, do: " CONCURRENTLY", else: ""

    columns =
      index.columns
      |> Enum.map(&SelectoDBPostgreSQL.Adapter.quote_identifier/1)
      |> Enum.intersperse(", ")

    {:ok,
     [
       create,
       concurrently,
       " ",
       SelectoDBPostgreSQL.Adapter.quote_identifier(index.index_name),
       " ON ",
       QualifiedIdentifier.quote!(index.database_name, SelectoDBPostgreSQL.Adapter),
       " (",
       columns,
       ");"
     ]}
  end

  defp collection_operator(:array_contains), do: "@>"
  defp collection_operator(:array_contained), do: "<@"
  defp collection_operator(:array_overlap), do: "&&"
  defp collection_operator(:array_eq), do: "="

  defp order_by([]), do: []

  defp order_by(order_by) do
    parts =
      order_by
      |> Enum.map(fn {column, direction} -> [column, " ", direction_sql(direction)] end)
      |> Enum.intersperse(", ")

    [" ORDER BY ", parts]
  end

  defp direction_sql(:asc), do: "ASC"
  defp direction_sql(:desc), do: "DESC"

  defp one_param_function(function, column, value),
    do: {:ok, {[function, "(", column, ", ", {:param, value}, ")"], [value]}}

  defp collection_transform(function, operation) do
    delimiter = operation.value || ","

    case Map.get(operation.options, :null_string) do
      nil ->
        {:ok, {[function, "(", operation.column, ", ", {:param, delimiter}, ")"], [delimiter]}}

      null_string ->
        {:ok,
         {[
            function,
            "(",
            operation.column,
            ", ",
            {:param, delimiter},
            ", ",
            {:param, null_string},
            ")"
          ], [delimiter, null_string]}}
    end
  end

  defp operation_extraction(operation, as_text, selecto) do
    render_json_extraction(
      %Extraction{
        column: operation.column,
        path: parse_operation_path(operation.path),
        as_text: as_text,
        table_alias: operation.table_alias
      },
      selecto
    )
  end

  defp operation_contains(operation) do
    %Contains{
      column: operation.column,
      value: operation.value,
      table_alias: operation.table_alias
    }
  end

  defp json_parent(operation, [], _selecto), do: {:ok, operation_column(operation)}

  defp json_parent(operation, path, selecto) do
    render_json_extraction(
      %Extraction{
        column: operation.column,
        path: path,
        as_text: false,
        table_alias: operation.table_alias
      },
      selecto
    )
  end

  # A path names one place, counted from the start of an array.
  defp operation_key_exists(operation) do
    path = parse_operation_path(operation.path)
    from_end = Enum.find(path, &(&1 =~ ~r/\A-[0-9]+\z/))
    if from_end, do: invalid_path_segment!(from_end)

    %KeyExists{
      column: operation.column,
      path: path,
      table_alias: operation.table_alias
    }
  end

  defp operation_column(%{options: options} = operation) do
    Map.get(options || %{}, :column_sql) ||
      qualified_column(operation.column, operation.table_alias)
  end

  defp operation_field(operation, key, field) do
    Map.get(operation.options || %{}, key) || quote_field(field)
  end

  defp operation_pairs(operation),
    do: Map.get(operation.options || %{}, :pairs_sql) || object_pairs(operation.value)

  defp quote_field(field), do: SelectoDBPostgreSQL.Adapter.sql_name(field)

  defp object_pairs(pairs) when is_list(pairs) do
    pairs
    |> Enum.map(fn {key, value} -> [json_value(to_string(key)), ", ", json_value(value)] end)
    |> Enum.intersperse(", ")
  end

  defp json_values(values) when is_list(values),
    do: values |> Enum.map(&json_value/1) |> Enum.intersperse(", ")

  defp json_value(value) when is_binary(value), do: ["'", escape_literal(value), "'"]
  defp json_value(value) when is_integer(value), do: Integer.to_string(value)
  defp json_value(value) when is_float(value), do: Float.to_string(value)
  defp json_value(true), do: "true"
  defp json_value(false), do: "false"
  defp json_value(nil), do: "null"

  defp json_value(value) when is_map(value) or is_list(value),
    do: ["'", value |> Jason.encode!() |> escape_literal(), "'::jsonb"]

  defp json_value(value), do: ["'", value |> inspect() |> escape_literal(), "'"]

  defp postgres_path(path), do: path |> parse_operation_path() |> json_segments()

  defp parse_operation_path(nil), do: []

  # `$.a[0]`, `$[0]` and `a` alike.
  defp parse_operation_path(path) do
    segments =
      path
      |> String.replace(~r/\A\$(?=[.\[]|\z)/, "")
      |> String.split(~r/[\.\[\]]/, trim: true)

    # `#>` would look for a key of that name.
    if "*" in segments, do: invalid_path_segment!("*")
    segments
  end

  defp invalid_path_segment!(segment),
    do: raise(ArgumentError, "invalid JSON path segment: #{inspect(segment)}")

  defp json_array_expression(fragment, selecto) do
    render_json_extraction(
      %Extraction{
        column: fragment.column,
        path: fragment.path,
        as_text: false,
        table_alias: fragment.table_alias
      },
      selecto
    )
  end

  defp qualified_column(column, nil), do: SelectoDBPostgreSQL.Adapter.sql_name(column)

  defp qualified_column(column, table_alias) do
    [
      SelectoDBPostgreSQL.Adapter.sql_name(table_alias),
      ".",
      SelectoDBPostgreSQL.Adapter.sql_name(column)
    ]
  end

  defp cast_json(extraction, nil), do: extraction
  defp cast_json(extraction, :integer), do: ["(", extraction, ")::integer"]
  defp cast_json(extraction, :decimal), do: ["(", extraction, ")::numeric"]
  defp cast_json(extraction, :float), do: ["(", extraction, ")::double precision"]
  defp cast_json(extraction, :boolean), do: ["(", extraction, ")::boolean"]
  defp cast_json(extraction, :date), do: ["(", extraction, ")::date"]
  defp cast_json(extraction, :datetime), do: ["(", extraction, ")::timestamp"]
  defp cast_json(extraction, :utc_datetime), do: ["(", extraction, ")::timestamptz"]

  defp cast_json(_extraction, cast) do
    raise ArgumentError, "unsupported PostgreSQL JSON cast: #{inspect(cast)}"
  end

  defp escape_literal(value), do: value |> to_string() |> String.replace("'", "''")

  @impl true
  def render_text_search_predicate(%Predicate{configuration: configuration} = predicate, _selecto)
      when is_binary(configuration) do
    with :ok <- lookup_configuration(configuration),
         {:ok, function} <- query_function(predicate.mode) do
      document =
        predicate.selectors
        |> Enum.map(&["COALESCE(CAST(", &1, " AS TEXT), '')"])
        |> Enum.intersperse(" || ' ' || ")

      if predicate.selectors == [] do
        error("Text search requires at least one governed field")
      else
        {:ok,
         [
           "TO_TSVECTOR(",
           {:param, configuration},
           "::text::regconfig, ",
           document,
           ") @@ ",
           function,
           "(",
           {:param, configuration},
           "::text::regconfig, ",
           {:param, predicate.query},
           ")"
         ]}
      end
    end
  end

  def render_text_search_predicate(%Predicate{} = predicate, _selecto) do
    with :ok <- require_single_selector(predicate.selectors),
         {:ok, query_function} <- query_function(predicate.mode) do
      [selector] = predicate.selectors

      {:ok,
       [
         " ",
         selector,
         " @@ ",
         query_function,
         "(",
         {:param, predicate.query},
         ") "
       ]}
    end
  end

  @impl true
  def render_text_search_rank(%Rank{configuration: configuration} = rank, _selecto)
      when is_binary(configuration) do
    with :ok <- lookup_configuration(configuration),
         :ok <- require_rank_query(rank.query),
         :ok <- reject_rank_weights(rank.weights),
         {:ok, function} <- query_function(rank.mode) do
      document = {:func, :concat_ws, [{:literal, " "} | rank.fields]}
      vector = {:func, :to_tsvector, [{:literal, configuration}, document]}
      tsquery = {:func, function, [{:literal, configuration}, {:param, rank.query}]}
      {:ok, {:field, {:func, :ts_rank, [vector, tsquery]}, rank.alias}}
    end
  end

  def render_text_search_rank(%Rank{} = rank, selecto) do
    with :ok <- require_rank_query(rank.query),
         :ok <- reject_rank_weights(rank.weights),
         {:ok, field} <- require_single_field(rank.fields),
         {:ok, conf} <- text_search_field(selecto, field),
         {:ok, query_function} <- query_function(rank.mode) do
      field_ref = Map.get(conf, :field, field)

      {:ok,
       {:field,
        {:func, :ts_rank,
         [to_string(field_ref), {:func, query_function, [{:param, rank.query}]}]}, rank.alias}}
    end
  end

  defp query_function(mode) when mode in [nil, :websearch], do: {:ok, :websearch_to_tsquery}
  defp query_function(mode) when mode in [:plain, :natural], do: {:ok, :plainto_tsquery}
  defp query_function(:phrase), do: {:ok, :phraseto_tsquery}
  defp query_function(:boolean), do: {:ok, :to_tsquery}
  defp query_function(:prefix), do: {:ok, :to_tsquery}
  defp query_function(mode), do: error("Unsupported PostgreSQL text-search mode", mode: mode)

  defp lookup_configuration(configuration) do
    if configuration in ~w(simple english danish dutch finnish french german hungarian italian norwegian portuguese romanian russian spanish swedish turkish),
      do: :ok,
      else: error("Text search configuration is not available")
  end

  defp require_single_selector([_selector]), do: :ok

  defp require_single_selector(selectors) do
    error("PostgreSQL text search requires exactly one search-document selector",
      selector_count: length(selectors)
    )
  end

  defp require_single_field([field]), do: {:ok, field}

  defp require_single_field(fields) do
    error("PostgreSQL text_search_rank/3 requires exactly one search-document field",
      field_count: length(fields)
    )
  end

  defp require_rank_query(nil),
    do: error("PostgreSQL text_search_rank/3 requires a :query option")

  defp require_rank_query(_query), do: :ok

  defp reject_rank_weights([]), do: :ok

  defp reject_rank_weights(_weights),
    do: error("PostgreSQL text_search_rank/3 does not support :weights yet")

  defp text_search_field(selecto, field) do
    case root_column_conf(selecto, field) do
      nil ->
        error("PostgreSQL text_search_rank/3 field not found", field: field)

      conf ->
        native_type = Map.get(conf, :type)

        if Selecto.AdapterSupport.type_family(SelectoDBPostgreSQL.Adapter, native_type) ==
             :text_search or Map.get(conf, :text_search_backend) == :postgresql do
          {:ok, conf}
        else
          error("PostgreSQL text_search_rank/3 field is not a search document", field: field)
        end
    end
  end

  defp root_column_conf(selecto, field) do
    columns = selecto |> Map.get(:config, %{}) |> Map.get(:columns, %{})
    Map.get(columns, field) || Map.get(columns, safe_existing_atom(field))
  end

  defp safe_existing_atom(field) when is_binary(field) do
    String.to_existing_atom(field)
  rescue
    ArgumentError -> nil
  end

  defp safe_existing_atom(_field), do: nil

  defp error(message, details \\ []) do
    {:error,
     Selecto.Error.validation_error(
       message,
       Map.new([unsupported_feature: :text_search] ++ details)
     )}
  end
end
