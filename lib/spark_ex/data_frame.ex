defmodule SparkEx.DataFrame do
  @moduledoc """
  A lazy reference to a Spark DataFrame.

  DataFrame structs hold a session reference and an internal plan representation.
  Transforms build up the plan; actions (`collect/1`, `count/1`, etc.) execute it
  via the Spark Connect server.

  ## Transforms (lazy)

  - `select/2` — project columns
  - `filter/2` — filter rows by condition
  - `with_column/3` — add or replace a column
  - `drop/2` — drop columns
  - `order_by/2` — sort rows
  - `limit/2` — limit number of rows
  - `group_by/2` — group by columns (returns `SparkEx.GroupedData`)
  - `join/4` — join two DataFrames
  - `distinct/1` — deduplicate all rows
  - `union/2` — union two DataFrames

  ## Actions (execute)

  - `collect/2` — collect all rows
  - `take/3` — collect up to N rows
  - `count/1` — count rows
  - `schema/1` — get the schema
  - `explain/2` — get the query plan
  - `show/2` — get a formatted string representation
  """

  alias SparkEx.Column
  alias SparkEx.Internal.ColumnName
  alias SparkEx.Internal.PlanIds
  alias SparkEx.Internal.Random
  alias SparkEx.Internal.Tag

  defstruct [:session, :plan, tags: [], _schema: nil]

  @type plan :: term()

  @type t :: %__MODULE__{
          session: GenServer.server(),
          plan: plan(),
          tags: [String.t()],
          _schema: term() | nil
        }

  @doc """
  Constructs a DataFrame, stamping the plan with a stable plan_id so that
  column references (`col/2`, `col_regex/2`, `metadata_column/2`) capture
  the same id used by the encoder for `RelationCommon.plan_id`.
  """
  @spec new(GenServer.server(), plan()) :: t()
  def new(session, plan) do
    %__MODULE__{session: session, plan: PlanIds.wrap(session, plan)}
  end

  @doc """
  Replaces the internal plan and clears the cached schema. Wraps the tuple
  with a fresh stable plan_id (idempotent for already-wrapped plans).

  Public so sibling modules (`SparkEx.DataFrame.Stat`, `.Na`, etc.) preserve
  DataFrame metadata (session, tags) while updating the plan.
  """
  @spec update_plan(t(), plan()) :: t()
  def update_plan(%__MODULE__{session: session} = df, plan) do
    %__MODULE__{df | _schema: nil, plan: PlanIds.wrap(session, plan)}
  end

  # ── Transforms (lazy — return new DataFrame) ──

  @doc """
  Projects a set of columns or expressions.

  Accepts a list of:
  - `SparkEx.Column` structs
  - strings (interpreted as column names)
  - atoms (interpreted as column names)

  ## Examples

      import SparkEx.Functions, only: [col: 1, lit: 1]

      df |> SparkEx.DataFrame.select([col("name"), col("age")])
      df |> SparkEx.DataFrame.select(["name", "age"])
      df |> SparkEx.DataFrame.select([:name, :age])
  """
  @spec select(t(), Column.t() | String.t() | atom() | [Column.t() | String.t() | atom()]) :: t()
  def select(%__MODULE__{} = df, columns) when is_list(columns) do
    exprs = Enum.map(columns, &normalize_column_expr/1)
    update_plan(df, {:project, df.plan, exprs})
  end

  def select(%__MODULE__{} = df, column) do
    select(df, [column])
  end

  @doc """
  Returns a column reference bound to this DataFrame plan.

  Useful for disambiguating columns across joins/subqueries.
  """
  @spec col(t(), String.t() | atom()) :: Column.t()
  def col(%__MODULE__{plan: {:plan_id, _, _} = plan}, name) when is_binary(name) do
    # Mirror Functions.col/1 star handling so "*" / "x.*" become a plan-bound
    # UnresolvedStar instead of an UnresolvedAttribute the server rejects.
    case name_to_col_expr(name) do
      {:star} -> %Column{expr: {:star, nil, plan}}
      {:star, target} -> %Column{expr: {:star, target, plan}}
      {:col, ^name} -> %Column{expr: {:col, name, plan}}
    end
  end

  def col(%__MODULE__{} = df, name) when is_atom(name) do
    col(df, SparkEx.Internal.ColumnName.normalize!(name))
  end

  def col(%__MODULE__{plan: plan}, _name) do
    raise_unstamped_plan!(:col, plan)
  end

  @doc """
  Selects columns by regex.

  ## Examples

      df |> DataFrame.col_regex("^name_.*")
  """
  @spec col_regex(t(), String.t()) :: Column.t()
  def col_regex(%__MODULE__{plan: {:plan_id, _, _} = plan}, pattern) when is_binary(pattern) do
    %Column{expr: {:col_regex, pattern, plan}}
  end

  def col_regex(%__MODULE__{plan: plan}, _pattern) do
    raise_unstamped_plan!(:col_regex, plan)
  end

  @doc """
  Returns a metadata column expression by name.

  ## Examples

      df |> DataFrame.metadata_column("_metadata")
  """
  @spec metadata_column(t(), String.t()) :: Column.t()
  def metadata_column(%__MODULE__{plan: {:plan_id, _, _} = plan}, name) when is_binary(name) do
    %Column{expr: {:metadata_col, name, plan}}
  end

  def metadata_column(%__MODULE__{plan: plan}, _name) do
    raise_unstamped_plan!(:metadata_column, plan)
  end

  defp raise_unstamped_plan!(fun, plan) do
    raise ArgumentError,
          "DataFrame.#{fun}/2 requires a DataFrame whose plan is stamped with a stable " <>
            "plan_id. Construct DataFrames via SparkEx.DataFrame.new/2 (or the public " <>
            "session APIs that wrap it) instead of building %DataFrame{} struct " <>
            "literals directly. Got plan: #{inspect(plan)}"
  end

  @doc """
  Filters rows based on a boolean condition.

  ## Examples

      import SparkEx.Functions, only: [col: 1, lit: 1]

      df |> SparkEx.DataFrame.filter(col("age") |> SparkEx.Column.gt(lit(18)))
  """
  @spec filter(t(), Column.t() | String.t()) :: t()
  def filter(%__MODULE__{} = df, %Column{} = condition) do
    update_plan(df, {:filter, df.plan, condition.expr})
  end

  def filter(%__MODULE__{} = df, condition) when is_binary(condition) do
    update_plan(df, {:filter, df.plan, {:expr, condition}})
  end

  @doc """
  Adds or replaces a column with the given name and expression.

  ## Examples

      import SparkEx.Functions, only: [col: 1, lit: 1]

      df |> SparkEx.DataFrame.with_column("doubled", col("value") |> SparkEx.Column.multiply(lit(2)))
  """
  @spec with_column(t(), String.t() | atom(), Column.t()) :: t()
  def with_column(%__MODULE__{} = df, name, %Column{} = col) do
    update_plan(df, {:with_columns, df.plan, [{:alias, col.expr, ColumnName.normalize!(name)}]})
  end

  @doc """
  Drops the specified columns.

  Accepts a list of column names as strings or atoms.

  ## Examples

      df |> SparkEx.DataFrame.drop(["temp_col", "debug_col"])
      df |> SparkEx.DataFrame.drop([:temp_col])
  """
  @spec drop(t(), [Column.t() | String.t() | atom()] | Column.t() | String.t() | atom()) :: t()
  def drop(%__MODULE__{} = df, columns) when is_list(columns) do
    {names, col_exprs} =
      Enum.reduce(columns, {[], []}, fn
        # PySpark keeps Column arguments as expressions in Drop.columns
        # (connect/dataframe.py:545-559); drop-by-expression has different
        # ambiguity semantics than drop-by-name (after a self-join,
        # drop(col("id")) raises AMBIGUOUS_REFERENCE while drop("id") drops
        # all matching columns). Do not collapse Column{:col} into a name.
        %Column{} = col, {names, exprs} ->
          {names, [col.expr | exprs]}

        name, {names, exprs} when is_binary(name) ->
          {[name | names], exprs}

        name, {names, exprs} when is_atom(name) and not is_nil(name) and not is_boolean(name) ->
          {[Atom.to_string(name) | names], exprs}

        other, _acc ->
          raise ArgumentError,
                "drop expects column names (string/atom) or Column expressions, got: #{inspect(other)}"
      end)

    update_plan(df, {:drop, df.plan, Enum.reverse(names), Enum.reverse(col_exprs)})
  end

  def drop(%__MODULE__{} = df, column) do
    drop(df, [column])
  end

  @doc """
  Sorts the DataFrame by the given columns or sort orders.

  Accepts a list of:
  - `SparkEx.Column` structs (with optional `.asc()` / `.desc()`)
  - strings (ascending by default)
  - atoms (ascending by default)

  ## Examples

      import SparkEx.Functions, only: [col: 1]

      df |> SparkEx.DataFrame.order_by([col("age") |> SparkEx.Column.desc()])
      df |> SparkEx.DataFrame.order_by(["name"])
  """
  @spec order_by(
          t(),
          Column.t() | String.t() | atom() | [Column.t() | String.t() | atom()],
          keyword()
        ) :: t()
  def order_by(df, column_or_columns, opts \\ [])

  def order_by(%__MODULE__{} = df, column, opts)
      when is_binary(column) or is_atom(column) or is_struct(column, Column) do
    order_by(df, [column], opts)
  end

  def order_by(%__MODULE__{} = df, columns, opts) when is_list(columns) do
    if columns == [] do
      raise ArgumentError, "cols should not be empty for order_by"
    end

    ascending = Keyword.get(opts, :ascending)
    sort_exprs = build_sort_exprs(columns, ascending)

    update_plan(df, {:sort, df.plan, sort_exprs})
  end

  @doc """
  Limits the number of rows.

  ## Examples

      df |> SparkEx.DataFrame.limit(100)
  """
  @spec limit(t(), non_neg_integer()) :: t()
  def limit(%__MODULE__{} = df, n) when is_integer(n) and n >= 0 do
    update_plan(df, {:limit, df.plan, n})
  end

  @doc """
  Groups the DataFrame by the given columns, returning a `SparkEx.GroupedData`.

  Use `SparkEx.GroupedData.agg/2` to apply aggregate functions.

  Accepts column names (strings or atoms), `Column` structs, and positive integer
  ordinals. Ordinals resolve 1-based positions through the DataFrame schema; names
  and explicit columns remain lazy.

  ## Examples

      import SparkEx.Functions

      df
      |> DataFrame.group_by(["department"])
      |> SparkEx.GroupedData.agg([sum(col("salary"))])
  """
  @spec group_by(
          t(),
          Column.t()
          | String.t()
          | atom()
          | pos_integer()
          | [Column.t() | String.t() | atom() | pos_integer()]
        ) ::
          SparkEx.GroupedData.t()
  def group_by(%__MODULE__{} = df, columns) when is_list(columns) do
    grouping_exprs = normalize_grouping_columns(df, columns)

    %SparkEx.GroupedData{
      session: df.session,
      plan: df.plan,
      grouping_exprs: grouping_exprs,
      group_type: :groupby,
      grouping_sets: nil
    }
  end

  def group_by(%__MODULE__{} = df, column) do
    group_by(df, [column])
  end

  @doc """
  Groups by rollup of the specified columns.

  Positive integer ordinals resolve 1-based positions through the DataFrame schema.
  """
  @spec rollup(
          t(),
          Column.t()
          | String.t()
          | atom()
          | pos_integer()
          | [Column.t() | String.t() | atom() | pos_integer()]
        ) ::
          SparkEx.GroupedData.t()
  def rollup(%__MODULE__{} = df, columns) when is_list(columns) do
    grouping_exprs = normalize_grouping_columns(df, columns)

    %SparkEx.GroupedData{
      session: df.session,
      plan: df.plan,
      grouping_exprs: grouping_exprs,
      group_type: :rollup,
      grouping_sets: nil
    }
  end

  def rollup(%__MODULE__{} = df, column) do
    rollup(df, [column])
  end

  @doc """
  Groups by cube of the specified columns.

  Positive integer ordinals resolve 1-based positions through the DataFrame schema.
  """
  @spec cube(
          t(),
          Column.t()
          | String.t()
          | atom()
          | pos_integer()
          | [Column.t() | String.t() | atom() | pos_integer()]
        ) ::
          SparkEx.GroupedData.t()
  def cube(%__MODULE__{} = df, columns) when is_list(columns) do
    grouping_exprs = normalize_grouping_columns(df, columns)

    %SparkEx.GroupedData{
      session: df.session,
      plan: df.plan,
      grouping_exprs: grouping_exprs,
      group_type: :cube,
      grouping_sets: nil
    }
  end

  def cube(%__MODULE__{} = df, column) do
    cube(df, [column])
  end

  @doc """
  Groups by grouping sets.

  Accepts a list of column lists, and an optional list of explicit grouping columns.
  Positive integer ordinals resolve 1-based positions through the DataFrame schema.
  When grouping columns are provided, they are used as the grouping expressions
  instead of being derived from the sets.
  """
  @spec grouping_sets(
          t(),
          [[Column.t() | String.t() | atom() | pos_integer()]],
          [Column.t() | String.t() | atom() | pos_integer()]
        ) :: SparkEx.GroupedData.t()
  def grouping_sets(%__MODULE__{} = df, sets, cols \\ []) when is_list(sets) do
    df = prefetch_grouping_ordinals(df, List.flatten(sets) ++ cols)

    grouping_sets =
      Enum.map(sets, fn set ->
        normalize_grouping_columns(df, set)
      end)

    grouping_exprs =
      case cols do
        [] -> Enum.uniq(List.flatten(grouping_sets))
        cols when is_list(cols) -> normalize_grouping_columns(df, cols)
      end

    %SparkEx.GroupedData{
      session: df.session,
      plan: df.plan,
      grouping_exprs: grouping_exprs,
      group_type: :grouping_sets,
      grouping_sets: grouping_sets
    }
  end

  @doc """
  Joins this DataFrame with another on the given condition.

  ## Join types

  - `:inner` (default)
  - `:left` — left outer join
  - `:right` — right outer join
  - `:full` — full outer join
  - `:cross` — cross join (no condition needed)
  - `:left_semi` — left semi join
  - `:left_anti` — left anti join

  ## Join conditions

  The `on` parameter can be:
  - A `Column` struct representing the join condition expression
  - A list of column name strings for a `USING` join

  ## Examples

      import SparkEx.Functions, only: [col: 1]

      DataFrame.join(df1, df2, Column.eq(col("df1.id"), col("df2.id")), :inner)
      DataFrame.join(df1, df2, ["id"], :inner)
  """
  @spec join(
          t(),
          t(),
          Column.t() | String.t() | atom() | [Column.t() | String.t() | atom()],
          atom() | String.t()
        ) ::
          t()
  def join(%__MODULE__{} = left, %__MODULE__{} = right, on, join_type \\ :inner) do
    ensure_same_session!(left, right, :join)
    {condition, using_columns} = normalize_join_on(on)
    canonical_join_type = normalize_join_type(join_type)

    update_plan(
      left,
      {:join, left.plan, right.plan, condition, canonical_join_type, using_columns}
    )
  end

  @doc """
  Performs a top-K nearest-by join for every row of the left DataFrame.

  `ranking_expression` may reference columns from both inputs. `num_results`
  must be between 1 and 100,000. The `:mode` (`:approx` or `:exact`) and
  `:direction` (`:distance` or `:similarity`) options are required. `:join_type`
  defaults to `:inner`; `:left` and `:left_outer` produce a left outer join.

  Equal ranking values have unspecified order. Approximate mode permits the
  server to use an approximate strategy when one is available.

  ## Example

      ranking =
        users
        |> DataFrame.col("score")
        |> Column.minus(DataFrame.col(products, "score"))
        |> Functions.abs()

      DataFrame.nearest_by_join(users, products, ranking, 2,
        mode: :exact,
        direction: :distance,
        join_type: :left_outer
      )
  """
  @spec nearest_by_join(t(), t(), Column.t(), pos_integer(), keyword()) :: t()
  def nearest_by_join(
        %__MODULE__{} = left,
        %__MODULE__{} = right,
        %Column{expr: ranking_expression},
        num_results,
        opts
      )
      when is_list(opts) do
    ensure_same_session!(left, right, :nearest_by_join)

    unless Keyword.keyword?(opts) do
      raise ArgumentError, "nearest_by_join options must be a keyword list"
    end

    unknown = Keyword.keys(opts) -- [:join_type, :mode, :direction]

    if unknown != [] do
      raise ArgumentError, "unknown nearest_by_join options: #{inspect(unknown)}"
    end

    unless is_integer(num_results) and num_results in 1..100_000 do
      raise ArgumentError, "num_results must be an integer between 1 and 100000"
    end

    mode =
      opts
      |> fetch_nearest_by_option!(:mode)
      |> normalize_nearest_by_option!(:mode, ~w(approx exact))

    direction =
      opts
      |> fetch_nearest_by_option!(:direction)
      |> normalize_nearest_by_option!(:direction, ~w(distance similarity))

    join_type = opts |> Keyword.get(:join_type, :inner) |> normalize_nearest_by_join_type!()

    update_plan(
      left,
      {:nearest_by_join, left.plan, right.plan, ranking_expression, num_results, join_type, mode,
       direction}
    )
  end

  def nearest_by_join(
        %__MODULE__{},
        %__MODULE__{},
        %Column{},
        _num_results,
        opts
      ) do
    raise ArgumentError, "nearest_by_join options must be a keyword list, got: #{inspect(opts)}"
  end

  def nearest_by_join(%__MODULE__{}, %__MODULE__{}, ranking_expression, _num_results, _opts) do
    raise ArgumentError,
          "nearest_by_join ranking_expression must be a SparkEx.Column, got: #{inspect(ranking_expression)}"
  end

  @doc """
  Performs an as-of join between two DataFrames.

  ## Options

  - `:tolerance` — optional tolerance expression (e.g. `Functions.lit(10)`)
  - `:allow_exact_matches` — whether exact matches are allowed (default: true)
  - `:direction` — join direction string (default: "backward")

  ## Examples

      import SparkEx.Functions, only: [col: 1, lit: 1]

      DataFrame.as_of_join(df1, df2, col("t1"), col("t2"), on: col("id"), tolerance: lit(5))
  """
  @spec as_of_join(
          t(),
          t(),
          Column.t() | String.t(),
          Column.t() | String.t(),
          keyword()
        ) :: t()
  def as_of_join(
        %__MODULE__{} = left,
        %__MODULE__{} = right,
        left_as_of,
        right_as_of,
        opts \\ []
      ) do
    left_as_of = normalize_as_of_column(left_as_of, left)
    right_as_of = normalize_as_of_column(right_as_of, right)
    ensure_same_session!(left, right, :as_of_join)

    {join_expr, using_columns} = normalize_join_on(Keyword.get(opts, :on, []))
    join_type = opts |> Keyword.get(:join_type, "inner") |> normalize_as_of_join_type()
    tolerance = Keyword.get(opts, :tolerance, nil)
    allow_exact_matches = Keyword.get(opts, :allow_exact_matches, true)
    direction = opts |> Keyword.get(:direction, "backward") |> normalize_as_of_direction()

    unless is_boolean(allow_exact_matches) do
      raise ArgumentError,
            "expected :allow_exact_matches to be a boolean, got: #{inspect(allow_exact_matches)}"
    end

    join_expr =
      case join_expr do
        nil -> {:lit, nil}
        expr -> expr
      end

    tolerance_expr =
      case tolerance do
        nil -> {:lit, nil}
        %Column{expr: expr} -> expr
        {:lit, _} = expr -> expr
        other -> normalize_column_expr(other)
      end

    update_plan(
      left,
      {:as_of_join, left.plan, right.plan, left_as_of.expr, right_as_of.expr, join_expr,
       using_columns, join_type, tolerance_expr, allow_exact_matches, direction}
    )
  end

  @doc """
  Performs a lateral join between two DataFrames.

  The right plan is expected to reference columns from the left plan where supported.
  """
  @spec lateral_join(t(), t(), Column.t() | nil, atom() | String.t()) :: t()
  def lateral_join(
        %__MODULE__{} = left,
        %__MODULE__{} = right,
        condition \\ nil,
        join_type \\ :inner
      ) do
    ensure_same_session!(left, right, :lateral_join)
    canonical = normalize_join_type(join_type)

    if canonical not in [:inner, :left, :cross] do
      raise ArgumentError,
            "lateral_join only supports :inner, :left, and :cross join types, got: #{inspect(join_type)}"
    end

    cond_expr =
      case condition do
        nil -> nil
        %Column{expr: e} -> e
      end

    # Always encode a LateralJoin relation (PySpark parity) so outer column
    # references in the right side (e.g. tvf.explode(col("arr")) against the
    # left) resolve. Spark 3.5 servers lack the LateralJoin relation; the
    # empty-relation legacy fallback in Session downgrades TVF laterals to a
    # regular join there (which only supports correlation-free right sides).
    update_plan(left, {:lateral_join, left.plan, right.plan, cond_expr, canonical})
  end

  @doc """
  Returns a new DataFrame with duplicate rows removed.

  ## Examples

      df |> SparkEx.DataFrame.distinct()
  """
  @spec distinct(t()) :: t()
  def distinct(%__MODULE__{} = df) do
    update_plan(df, {:deduplicate, df.plan, [], true})
  end

  @doc """
  Returns a new DataFrame with the union of rows from both DataFrames.

  Both DataFrames must have the same schema. Duplicates are preserved
  (equivalent to SQL `UNION ALL`).

  ## Examples

      DataFrame.union(df1, df2)
  """
  @spec union(t(), t()) :: t()
  def union(%__MODULE__{} = left, %__MODULE__{} = right) do
    ensure_same_session!(left, right, :union)

    update_plan(left, {:set_operation, left.plan, right.plan, :union, true})
  end

  @doc """
  Returns a new DataFrame with the union of rows, removing duplicates
  (equivalent to SQL `UNION`).

  ## Examples

      DataFrame.union_distinct(df1, df2)
  """
  @spec union_distinct(t(), t()) :: t()
  def union_distinct(%__MODULE__{} = left, %__MODULE__{} = right) do
    ensure_same_session!(left, right, :union_distinct)

    update_plan(left, {:set_operation, left.plan, right.plan, :union, false})
  end

  @doc """
  Returns rows in this DataFrame that are also in the other DataFrame.

  ## Examples

      DataFrame.intersect(df1, df2)
  """
  @spec intersect(t(), t()) :: t()
  def intersect(%__MODULE__{} = left, %__MODULE__{} = right) do
    ensure_same_session!(left, right, :intersect)

    update_plan(left, {:set_operation, left.plan, right.plan, :intersect, false})
  end

  @doc """
  Returns rows in this DataFrame that are not in the other DataFrame.

  ## Examples

      DataFrame.except(df1, df2)
  """
  @spec except(t(), t()) :: t()
  def except(%__MODULE__{} = left, %__MODULE__{} = right) do
    ensure_same_session!(left, right, :except)

    update_plan(left, {:set_operation, left.plan, right.plan, :except, false})
  end

  # ── M10: Projection/Rename ──

  @doc """
  Projects columns using SQL expression strings.

  Each string is parsed as a SQL expression by Spark.

  ## Examples

      df |> DataFrame.select_expr(["name", "age + 1 AS age_plus"])
  """
  @spec select_expr(t(), String.t() | [String.t()]) :: t()
  def select_expr(%__MODULE__{} = df, exprs) when is_list(exprs) do
    unless Enum.all?(exprs, &is_binary/1) do
      raise ArgumentError, "exprs must all be strings"
    end

    expr_nodes = Enum.map(exprs, fn e -> {:expr, e} end)
    update_plan(df, {:project, df.plan, expr_nodes})
  end

  def select_expr(%__MODULE__{} = df, expr) when is_binary(expr) do
    select_expr(df, [expr])
  end

  @doc """
  Adds or replaces multiple columns at once.

  Accepts a list of `{name, column}` tuples or a list of aliased Column expressions.

  ## Examples

      import SparkEx.Functions, only: [col: 1, lit: 1]

      df |> DataFrame.with_columns([
        {"doubled", Column.multiply(col("x"), lit(2))},
        {"const", lit(42)}
      ])
  """
  @spec with_columns(t(), [{String.t(), Column.t()}] | map()) :: t()
  def with_columns(%__MODULE__{} = df, columns) when is_list(columns) do
    aliases =
      Enum.map(columns, fn
        {name, %Column{} = col} -> {:alias, col.expr, ColumnName.normalize!(name)}
        %Column{expr: {:alias, _, _} = expr} -> expr
        {name, value} -> {:alias, {:lit, value}, ColumnName.normalize!(name)}
      end)

    update_plan(df, {:with_columns, df.plan, aliases})
  end

  def with_columns(%__MODULE__{} = df, columns) when is_map(columns) do
    aliases =
      columns
      |> Enum.map(fn
        {name, %Column{} = col} -> {:alias, col.expr, ColumnName.normalize!(name)}
        {name, value} -> {:alias, {:lit, value}, ColumnName.normalize!(name)}
      end)

    update_plan(df, {:with_columns, df.plan, aliases})
  end

  @doc """
  Renames all columns in the DataFrame.

  ## Examples

      df |> DataFrame.to_df(["id", "full_name", "years"])
  """
  @spec to_df(t(), [String.t()]) :: t()
  def to_df(%__MODULE__{} = df, column_names) when is_list(column_names) do
    unless Enum.all?(column_names, &is_binary/1) do
      raise ArgumentError, "column_names must all be strings"
    end

    update_plan(df, {:to_df, df.plan, column_names})
  end

  @doc """
  Renames a single column.

  ## Examples

      df |> DataFrame.with_column_renamed("old_name", "new_name")
  """
  @spec with_column_renamed(t(), String.t(), String.t()) :: t()
  def with_column_renamed(%__MODULE__{} = df, existing, new_name)
      when is_binary(existing) and is_binary(new_name) do
    update_plan(df, {:with_columns_renamed, df.plan, [{existing, new_name}]})
  end

  @doc """
  Renames multiple columns using a map of old -> new names.

  When called with a function, makes an eager schema RPC to discover column
  names. The map variant is fully lazy.

  ## Examples

      df |> DataFrame.with_columns_renamed(%{"old1" => "new1", "old2" => "new2"})
      df |> DataFrame.with_columns_renamed(&String.upcase/1)
  """
  @spec with_columns_renamed(t(), %{String.t() => String.t()} | (String.t() -> String.t())) :: t()
  def with_columns_renamed(%__MODULE__{} = df, rename_map) when is_map(rename_map) do
    update_plan(df, {:with_columns_renamed, df.plan, Map.to_list(rename_map)})
  end

  def with_columns_renamed(%__MODULE__{} = df, rename_fun) when is_function(rename_fun, 1) do
    case columns(df) do
      {:ok, column_names} ->
        renames =
          Enum.map(column_names, fn existing ->
            new_name = rename_fun.(existing)

            if is_binary(new_name) do
              {existing, new_name}
            else
              raise ArgumentError,
                    "with_columns_renamed function must return a string, got: #{inspect(new_name)}"
            end
          end)

        update_plan(df, {:with_columns_renamed, df.plan, renames})

      {:error, reason} ->
        raise ArgumentError,
              "with_columns_renamed function requires schema round-trip, failed to fetch columns: #{inspect(reason)}"
    end
  end

  # ── M10: Extended Set Operations ──

  @doc """
  Union by column name rather than position.

  ## Options

  - `:allow_missing` — if true, missing columns are filled with nulls (default: false)

  ## Examples

      DataFrame.union_by_name(df1, df2)
      DataFrame.union_by_name(df1, df2, allow_missing: true)
  """
  @spec union_by_name(t(), t(), keyword()) :: t()
  def union_by_name(%__MODULE__{} = left, %__MODULE__{} = right, opts \\ []) do
    ensure_same_session!(left, right, :union_by_name)

    allow_missing =
      if Keyword.has_key?(opts, :allow_missing_columns) do
        Keyword.fetch!(opts, :allow_missing_columns)
      else
        Keyword.get(opts, :allow_missing, false)
      end

    unless is_boolean(allow_missing) do
      raise ArgumentError,
            "expected allow_missing/allow_missing_columns to be boolean, got: #{inspect(allow_missing)}"
    end

    update_plan(
      left,
      {:set_operation, left.plan, right.plan, :union, true,
       by_name: true, allow_missing_columns: allow_missing}
    )
  end

  @doc """
  Returns rows in this DataFrame that are not in the other, preserving duplicates
  (equivalent to SQL `EXCEPT ALL`).
  """
  @spec except_all(t(), t()) :: t()
  def except_all(%__MODULE__{} = left, %__MODULE__{} = right) do
    ensure_same_session!(left, right, :except_all)
    update_plan(left, {:set_operation, left.plan, right.plan, :except, true})
  end

  @doc """
  Returns rows common to both DataFrames, preserving duplicates
  (equivalent to SQL `INTERSECT ALL`).
  """
  @spec intersect_all(t(), t()) :: t()
  def intersect_all(%__MODULE__{} = left, %__MODULE__{} = right) do
    ensure_same_session!(left, right, :intersect_all)
    update_plan(left, {:set_operation, left.plan, right.plan, :intersect, true})
  end

  # ── M10: Partitioning ──

  @doc """
  Repartitions the DataFrame.

  When called with an integer, does a hash repartition to `num_partitions`.
  When called with an integer and columns, repartitions by those expressions.
  When called with only columns (list), repartitions by those expressions
  with default partition count.

  ## Examples

      df |> DataFrame.repartition(10)
      df |> DataFrame.repartition(10, [col("key")])
      df |> DataFrame.repartition([col("key")])
  """
  @spec repartition(t(), pos_integer() | [Column.t() | String.t() | atom()], [
          Column.t() | String.t() | atom()
        ]) :: t()
  def repartition(df, num_or_cols, cols \\ [])

  def repartition(%__MODULE__{} = df, cols, []) when is_list(cols) and cols != [] do
    exprs = Enum.map(cols, &normalize_column_expr/1)
    update_plan(df, {:repartition_by_expression, df.plan, exprs, nil})
  end

  def repartition(%__MODULE__{} = df, num_partitions, [])
      when is_integer(num_partitions) and num_partitions > 0 do
    update_plan(df, {:repartition, df.plan, num_partitions, true})
  end

  def repartition(%__MODULE__{} = df, num_partitions, cols)
      when is_integer(num_partitions) and num_partitions > 0 and is_list(cols) do
    exprs = Enum.map(cols, &normalize_column_expr/1)

    update_plan(df, {:repartition_by_expression, df.plan, exprs, num_partitions})
  end

  @doc """
  Repartitions the DataFrame by range using sort order expressions.

  This uses the `RepartitionByExpression` relation with sort-order expressions.
  """
  @spec repartition_by_range(t(), pos_integer(), [Column.t() | String.t() | atom()]) :: t()
  def repartition_by_range(%__MODULE__{} = df, num_partitions, cols)
      when is_integer(num_partitions) and is_list(cols) do
    if num_partitions <= 0 do
      raise ArgumentError,
            "num_partitions must be a positive integer for repartition_by_range, got: #{inspect(num_partitions)}"
    end

    if cols == [] do
      raise ArgumentError, "cols should not be empty for repartition_by_range"
    end

    sort_exprs = Enum.map(cols, &normalize_sort_expr/1)

    update_plan(df, {:repartition_by_expression, df.plan, sort_exprs, num_partitions})
  end

  @doc """
  Repartitions the DataFrame by range using sort order expressions without specifying partitions.
  """
  @spec repartition_by_range(t(), [Column.t() | String.t() | atom()]) :: t()
  def repartition_by_range(%__MODULE__{} = df, cols) when is_list(cols) do
    if cols == [] do
      raise ArgumentError, "cols should not be empty for repartition_by_range"
    end

    sort_exprs = Enum.map(cols, &normalize_sort_expr/1)
    update_plan(df, {:repartition_by_expression, df.plan, sort_exprs, nil})
  end

  @doc """
  Reduces the number of partitions without shuffling data.

  ## Examples

      df |> DataFrame.coalesce(1)
  """
  @spec coalesce(t(), pos_integer()) :: t()
  def coalesce(%__MODULE__{} = df, num_partitions)
      when is_integer(num_partitions) and num_partitions > 0 do
    update_plan(df, {:repartition, df.plan, num_partitions, false})
  end

  @doc """
  Sorts within each partition by the given columns.

  ## Examples

      df |> DataFrame.sort_within_partitions(["key"])
  """
  @spec sort_within_partitions(t(), [Column.t() | String.t() | atom()], keyword()) ::
          t()
  def sort_within_partitions(%__MODULE__{} = df, columns, opts \\ []) when is_list(columns) do
    if columns == [] do
      raise ArgumentError, "cols should not be empty for sort_within_partitions"
    end

    ascending = Keyword.get(opts, :ascending)
    sort_exprs = build_sort_exprs(columns, ascending)

    update_plan(df, {:sort, df.plan, sort_exprs, false})
  end

  # ── M10: Sampling ──

  @doc """
  Returns a random sample of rows.

  ## Options

  - `:with_replacement` — sample with replacement (default: false)
  - `:seed` — random seed (default: nil)

  ## Examples

      df |> DataFrame.sample(0.1)
      df |> DataFrame.sample(0.1, 42)
      df |> DataFrame.sample(0.5, with_replacement: true, seed: 42)
      df |> DataFrame.sample(true, 0.5, 42)
  """
  @spec sample(t(), boolean() | number(), number() | keyword(), integer() | keyword()) :: t()
  def sample(df, with_replacement_or_fraction, fraction_or_opts \\ [], seed_or_opts \\ [])

  def sample(%__MODULE__{} = df, with_replacement, fraction, seed)
      when is_boolean(with_replacement) and is_number(fraction) and is_integer(seed) do
    fraction = fraction * 1.0
    validate_sample_fraction!(fraction, with_replacement)

    update_plan(df, {:sample, df.plan, 0.0, fraction, with_replacement, seed, false})
  end

  def sample(%__MODULE__{} = df, with_replacement, fraction, opts)
      when is_boolean(with_replacement) and is_number(fraction) and is_list(opts) do
    unless Keyword.keyword?(opts) do
      raise ArgumentError,
            "expected sample options to be a keyword list, got: #{inspect(opts)}"
    end

    fraction = fraction * 1.0
    validate_sample_fraction!(fraction, with_replacement)
    seed = normalize_sample_seed!(Keyword.get(opts, :seed, nil))

    update_plan(df, {:sample, df.plan, 0.0, fraction, with_replacement, seed, false})
  end

  def sample(%__MODULE__{} = df, fraction, opts, _ignored)
      when is_number(fraction) and is_list(opts) do
    unless Keyword.keyword?(opts) do
      raise ArgumentError,
            "expected sample options to be a keyword list, got: #{inspect(opts)}"
    end

    fraction = fraction * 1.0
    with_replacement = normalize_with_replacement!(Keyword.get(opts, :with_replacement, false))
    validate_sample_fraction!(fraction, with_replacement)
    seed = normalize_sample_seed!(Keyword.get(opts, :seed, nil))

    update_plan(df, {:sample, df.plan, 0.0, fraction, with_replacement, seed, false})
  end

  # Positional `sample(fraction, seed)` form for parity with PySpark's
  # `DataFrame.sample(fraction, seed)`.
  def sample(%__MODULE__{} = df, fraction, seed, _ignored)
      when is_number(fraction) and is_integer(seed) do
    fraction = fraction * 1.0
    validate_sample_fraction!(fraction, false)

    update_plan(df, {:sample, df.plan, 0.0, fraction, false, seed, false})
  end

  @doc """
  Randomly splits the DataFrame into multiple DataFrames using normalized weights.

  Returns the list of DataFrames directly (matching PySpark
  `randomSplit`). The operation is purely client-side plan construction
  — no server round-trip — so an `{:ok, _}` wrapper is unnecessary.
  """
  @spec random_split(t(), [number()], integer() | nil | keyword()) :: [t()]
  def random_split(df, weights, seed_or_opts \\ nil)

  def random_split(%__MODULE__{} = df, weights, opts)
      when is_list(weights) and is_list(opts) do
    if Keyword.keyword?(opts) do
      random_split(df, weights, Keyword.get(opts, :seed, nil))
    else
      raise ArgumentError, "expected seed to be integer, nil, or keyword options"
    end
  end

  def random_split(%__MODULE__{} = df, weights, seed_or_opts) when is_list(weights) do
    Enum.each(weights, fn w ->
      if not is_number(w) or w < 0.0 do
        raise ArgumentError, "weights must be non-negative numbers"
      end
    end)

    total = Enum.sum(weights)

    if total <= 0.0 do
      raise ArgumentError, "sum(weights) must be > 0"
    end

    resolved_seed =
      case seed_or_opts do
        nil -> Random.long_seed()
        s when is_integer(s) -> s
        other -> raise ArgumentError, "expected seed to be integer or nil, got: #{inspect(other)}"
      end

    normalized = Enum.map(weights, &(&1 / total))

    {splits, _} =
      Enum.map_reduce(normalized, 0.0, fn w, lower ->
        upper = lower + w

        split = update_plan(df, {:sample, df.plan, lower, upper, false, resolved_seed, true})

        {split, upper}
      end)

    splits
  end

  # ── M10: Row Operations ──

  @doc """
  Skips the first `n` rows.

  ## Examples

      df |> DataFrame.offset(10)
  """
  @spec offset(t(), non_neg_integer()) :: t()
  def offset(%__MODULE__{} = df, n) when is_integer(n) and n >= 0 do
    update_plan(df, {:offset, df.plan, n})
  end

  @doc """
  Returns the last `n` rows as a list of maps.

  Mirrors PySpark `tail(n)` eager behavior.
  """
  @spec tail(t(), non_neg_integer()) :: {:ok, [map()]} | {:error, term()}
  def tail(%__MODULE__{} = df, n) when is_integer(n) and n >= 0 do
    df
    |> tail_df(n)
    |> collect()
  end

  @doc """
  Returns a lazy DataFrame relation for the last `n` rows.

  This preserves the previous lazy `tail` behavior when needed.
  """
  @spec tail_df(t(), non_neg_integer()) :: t()
  def tail_df(%__MODULE__{} = df, n) when is_integer(n) and n >= 0 do
    update_plan(df, {:tail, df.plan, n})
  end

  @doc """
  Observes metrics during query execution.

  Accepts an `SparkEx.Observation` or a name string and a list of Column
  expressions.

  When given an `SparkEx.Observation` struct, the metrics can be retrieved
  with `SparkEx.Observation.get/1` after an action has been executed.

  When given a raw name string, retrieval through `SparkEx.Observation.get/1`
  is **not** supported — read the metrics from `:observed_metrics` on the
  action's result map instead. The string overload exists for parity with
  Spark's API but does not associate the metrics with a retrievable handle;
  prefer `SparkEx.Observation.new/1` if you need to look the metrics up
  later.
  """
  @spec observe(t(), SparkEx.Observation.t() | String.t(), [Column.t()]) :: t()
  def observe(%__MODULE__{} = df, %SparkEx.Observation{name: name} = obs, exprs)
      when is_list(exprs) do
    if exprs == [] do
      raise ArgumentError, "exprs should not be empty"
    end

    ensure_observe_supported!(df)
    metric_exprs = Enum.map(exprs, &normalize_column_expr/1)
    SparkEx.Observation.register_observation(obs, metric_exprs, fetch_session_id(df.session))
    update_plan(df, {:collect_metrics, df.plan, name, metric_exprs})
  end

  def observe(%__MODULE__{} = df, name, exprs) when is_binary(name) and is_list(exprs) do
    if exprs == [] do
      raise ArgumentError, "exprs should not be empty"
    end

    ensure_observe_supported!(df)
    metric_exprs = Enum.map(exprs, &normalize_column_expr/1)

    SparkEx.Observation.register_metric_aliases(
      name,
      metric_exprs,
      fetch_session_id(df.session)
    )

    update_plan(df, {:collect_metrics, df.plan, name, metric_exprs})
  end

  defp fetch_session_id(session) do
    case fetch_session_state(session) do
      %SparkEx.Session{session_id: session_id} -> session_id
      _ -> nil
    end
  end

  @doc """
  Returns the first row as a map, or `nil` if empty.

  Equivalent to PySpark's `head()` behavior.
  """
  @spec head(t()) :: {:ok, map() | nil} | {:error, term()}
  def head(%__MODULE__{} = df) do
    head(df, [])
  end

  @spec head(t(), keyword()) :: {:ok, map() | nil} | {:error, term()}
  def head(%__MODULE__{} = df, opts) when is_list(opts) do
    first(df, opts)
  end

  @doc """
  Returns the first `n` rows as a list of maps.

  Equivalent to `take/3` but follows PySpark naming for `head(n)`.
  """
  @spec head(t(), non_neg_integer()) :: {:ok, [map()]} | {:error, term()}
  def head(%__MODULE__{} = df, n) when is_integer(n) and n >= 0 do
    take(df, n)
  end

  @spec head(t(), non_neg_integer(), keyword()) :: {:ok, [map()]} | {:error, term()}
  def head(%__MODULE__{} = df, n, opts) when is_integer(n) and n >= 0 do
    take(df, n, opts)
  end

  @doc """
  Returns the first row as a map, or `nil` if empty.
  """
  @spec first(t(), keyword()) :: {:ok, map() | nil} | {:error, term()}
  def first(%__MODULE__{} = df, opts \\ []) do
    case take(df, 1, opts) do
      {:ok, [row]} -> {:ok, row}
      {:ok, []} -> {:ok, nil}
      {:error, _} = err -> err
    end
  end

  @doc """
  Returns true if the DataFrame has no rows.
  """
  @spec is_empty(t()) :: {:ok, boolean()} | {:error, term()}
  def is_empty(%__MODULE__{} = df) do
    case take(df, 1) do
      {:ok, []} -> {:ok, true}
      {:ok, [_ | _]} -> {:ok, false}
      {:error, _} = err -> err
    end
  end

  @doc "Alias for `is_empty/1`."
  @spec is_empty?(t()) :: {:ok, boolean()} | {:error, term()}
  def is_empty?(%__MODULE__{} = df), do: is_empty(df)

  # ── M10: Query Shaping ──

  @doc """
  Adds a query optimization hint.

  Supports primitive values, `Column`s, and lists of primitive values/columns.
  """
  @spec hint(t(), String.t(), term()) :: t()
  def hint(%__MODULE__{} = df, name, parameters \\ []) when is_binary(name) do
    update_plan(df, {:hint, df.plan, name, normalize_hint_parameters(parameters)})
  end

  @doc """
  Applies a transformation function to the DataFrame.

  The function receives the DataFrame and must return a DataFrame.
  """
  @spec transform(t(), (t() -> t())) :: t()
  def transform(%__MODULE__{} = df, fun) when is_function(fun, 1) do
    case fun.(df) do
      %__MODULE__{} = result ->
        result

      other ->
        raise ArgumentError,
              "expected transform function to return DataFrame, got: #{inspect(other)}"
    end
  end

  @doc """
  Adds or replaces metadata for an existing column.
  """
  @spec with_metadata(t(), String.t(), map()) :: t()
  def with_metadata(%__MODULE__{} = df, column_name, metadata)
      when is_binary(column_name) and is_map(metadata) do
    metadata_json = Jason.encode!(metadata)

    update_plan(
      df,
      {:with_columns, df.plan, [{:alias, {:col, column_name}, column_name, metadata_json}]}
    )
  end

  @doc """
  Adds a watermark for streaming event-time processing.

  ## Examples

      df |> DataFrame.with_watermark("event_time", "10 minutes")
  """
  @spec with_watermark(t(), String.t(), String.t()) :: t()
  def with_watermark(%__MODULE__{} = df, event_time, delay_threshold)
      when is_binary(event_time) and is_binary(delay_threshold) do
    if String.trim(event_time) == "" do
      raise ArgumentError, "event_time should not be empty or blank"
    end

    if String.trim(delay_threshold) == "" do
      raise ArgumentError, "delay_threshold should not be empty or blank"
    end

    update_plan(df, {:with_watermark, df.plan, event_time, delay_threshold})
  end

  @doc """
  Drops duplicate rows based on a subset of columns.

  When `subset` is empty, deduplicates on all columns (like `distinct/1`).

  ## Examples

      df |> DataFrame.drop_duplicates(["id", "name"])
  """
  @spec drop_duplicates(t(), [Column.t() | String.t() | atom()] | nil) :: t()
  def drop_duplicates(df, subset \\ nil)

  def drop_duplicates(%__MODULE__{} = df, nil) do
    update_plan(df, {:deduplicate, df.plan, [], true})
  end

  def drop_duplicates(%__MODULE__{} = df, subset) when is_list(subset) do
    names = Enum.map(subset, &normalize_dedup_column/1)
    update_plan(df, {:deduplicate, df.plan, names, false})
  end

  @doc """
  Drops duplicate rows within the watermark window.
  """
  @spec drop_duplicates_within_watermark(t(), [Column.t() | String.t() | atom()]) :: t()
  def drop_duplicates_within_watermark(%__MODULE__{} = df, subset \\ []) when is_list(subset) do
    case subset do
      [] ->
        update_plan(df, {:deduplicate, df.plan, [], true, true})

      cols ->
        names = Enum.map(cols, &normalize_dedup_column/1)
        update_plan(df, {:deduplicate, df.plan, names, false, true})
    end
  end

  # ── M10: Reshaping ──

  @doc """
  Unpivots a DataFrame from wide to long format.

  ## Parameters

  - `ids` — columns to keep as identifier columns
  - `values` — columns to unpivot (nil for all non-id columns)
  - `variable_column_name` — name for the variable column
  - `value_column_name` — name for the value column

  ## Examples

      df |> DataFrame.unpivot(["id"], ["col1", "col2"], "variable", "value")
  """
  @spec unpivot(
          t(),
          [Column.t() | String.t() | atom()],
          [Column.t() | String.t() | atom() | {String.t() | atom(), String.t() | atom()}] | nil,
          String.t(),
          String.t()
        ) :: t()
  def unpivot(%__MODULE__{} = df, ids, values, variable_column_name, value_column_name) do
    unless is_binary(variable_column_name) do
      raise ArgumentError,
            "variable_column_name must be a string, got: #{inspect(variable_column_name)}"
    end

    unless is_binary(value_column_name) do
      raise ArgumentError,
            "value_column_name must be a string, got: #{inspect(value_column_name)}"
    end

    ids = if is_list(ids), do: ids, else: [ids]
    id_exprs = Enum.map(ids, &normalize_column_expr/1)

    value_exprs =
      case values do
        nil -> nil
        vals when is_list(vals) -> Enum.map(vals, &normalize_column_expr/1)
        val -> [normalize_column_expr(val)]
      end

    update_plan(
      df,
      {:unpivot, df.plan, id_exprs, value_exprs, variable_column_name, value_column_name}
    )
  end

  @doc "Alias for `unpivot/5`."
  @spec melt(
          t(),
          [Column.t() | String.t() | atom()],
          [Column.t() | String.t() | atom()] | nil,
          String.t(),
          String.t()
        ) :: t()
  def melt(df, ids, values, variable_column_name, value_column_name) do
    unpivot(df, ids, values, variable_column_name, value_column_name)
  end

  @doc """
  Transposes the DataFrame.

  ## Options

  - `:index_column` — column(s) to use as index (default: nil)
  """
  @spec transpose(t(), keyword() | Column.t() | String.t()) :: t()
  def transpose(df, opts \\ [])

  def transpose(%__MODULE__{} = df, %Column{} = col) do
    update_plan(df, {:transpose, df.plan, [col.expr]})
  end

  def transpose(%__MODULE__{} = df, index_col) when is_binary(index_col) do
    update_plan(df, {:transpose, df.plan, [{:col, index_col}]})
  end

  def transpose(%__MODULE__{} = df, opts) when is_list(opts) do
    index_columns =
      if Keyword.keyword?(opts) do
        normalize_transpose_index_columns(Keyword.get(opts, :index_column))
      else
        normalize_transpose_index_columns(opts)
      end

    update_plan(df, {:transpose, df.plan, index_columns})
  end

  @doc """
  Aliases this DataFrame for use in subqueries.

  ## Examples

      df |> DataFrame.alias_("t")
  """
  @spec alias_(t(), String.t()) :: t()
  def alias_(%__MODULE__{} = df, name) when is_binary(name) do
    update_plan(df, {:subquery_alias, df.plan, name})
  end

  # ── M10: Convenience Aliases ──

  @doc """
  Aggregate without grouping.

  Shortcut for `df |> group_by([]) |> GroupedData.agg(exprs)`.

  ## Examples

      df |> DataFrame.agg([Functions.count(Functions.col("id"))])
  """
  @spec agg(t() | SparkEx.GroupedData.t(), Column.t() | [Column.t()] | map()) :: t()
  def agg(%SparkEx.GroupedData{} = grouped, %Column{} = expr) do
    SparkEx.GroupedData.agg(grouped, [expr])
  end

  def agg(%SparkEx.GroupedData{} = grouped, exprs) when is_list(exprs) or is_map(exprs) do
    SparkEx.GroupedData.agg(grouped, exprs)
  end

  def agg(%__MODULE__{} = df, %Column{} = expr) do
    df |> group_by([]) |> SparkEx.GroupedData.agg([expr])
  end

  def agg(%__MODULE__{} = df, exprs) when is_list(exprs) do
    df |> group_by([]) |> SparkEx.GroupedData.agg(exprs)
  end

  def agg(%__MODULE__{} = df, exprs) when is_map(exprs) do
    df |> group_by([]) |> SparkEx.GroupedData.agg(exprs)
  end

  @doc """
  Convenience wrapper for `SparkEx.GroupedData.pivot/3` so grouped pipelines can stay under `DataFrame`.
  """
  @spec pivot(SparkEx.GroupedData.t(), Column.t() | String.t(), [term()] | nil) ::
          SparkEx.GroupedData.t()
  def pivot(%SparkEx.GroupedData{} = grouped, pivot_col, values \\ nil) do
    SparkEx.GroupedData.pivot(grouped, pivot_col, values)
  end

  @doc """
  Parses string columns in the DataFrame as CSV or JSON.

  ## Parameters

  - `format` — `:csv`, `:json`, or `:xml`
  - `schema` — DDL string or struct type for the output schema (optional). DDL
    strings make a schema-only analysis RPC; input rows remain unevaluated.
  - `options` — map of parse options (optional)

  ## Examples

      df |> DataFrame.parse(:csv, "a INT, b STRING")
      df |> DataFrame.parse(:json, "a INT, b STRING", %{"mode" => "FAILFAST"})
  """
  @spec parse(
          t(),
          :csv | :json | :xml,
          String.t() | SparkEx.Types.struct_type() | nil,
          map() | nil
        ) ::
          t()
  def parse(%__MODULE__{} = df, format, schema \\ nil, options \\ nil)
      when format in [:csv, :json, :xml] do
    schema = normalize_parse_schema(df.session, schema)
    update_plan(df, {:parse, df.plan, format, schema, options})
  end

  defp normalize_parse_schema(session, schema) when is_binary(schema) do
    case SparkEx.Session.analyze_ddl_parse(session, schema) do
      {:ok, parsed} -> parsed
      {:error, reason} -> raise ArgumentError, "failed to parse schema: #{inspect(reason)}"
    end
  end

  defp normalize_parse_schema(_session, schema), do: schema

  @doc """
  Appends consecutive zero-based long indices as the last column.

  Index assignments may change after repartitioning or recomputation. The column
  name defaults to `"index"`; duplicate names are permitted, as in Spark.
  """
  @spec zip_with_index(t(), String.t()) :: t()
  def zip_with_index(%__MODULE__{} = df, index_col_name \\ "index")
      when is_binary(index_col_name) do
    index = {:alias, {:fn, "distributed_sequence_id", [], false}, index_col_name}
    update_plan(df, {:project, df.plan, [{:star, nil, df.plan}, index]})
  end

  @doc """
  Combines the columns of two DataFrames side by side (PySpark `DataFrame.zip`).

  Both DataFrames must derive from the same underlying plan and differ only by
  their projections (for example two `select/2` calls over the same source);
  Spark rejects inputs that merely have the same row count. Requires Spark 4.3+.

  ## Examples

      base = SparkEx.range(session, 3)
      left = DataFrame.select(base, [Functions.col("id")])
      right = DataFrame.select(base, [Column.alias_(Column.multiply(Functions.col("id"), 2), "x2")])
      DataFrame.zip(left, right)
  """
  @spec zip(t(), t()) :: t()
  def zip(%__MODULE__{} = left, %__MODULE__{} = right) do
    ensure_same_session!(left, right, :zip)
    update_plan(left, {:zip, left.plan, right.plan})
  end

  @doc """
  Converts each row to a JSON string, returning a single-column DataFrame.

  Equivalent to PySpark's `DataFrame.toJSON()`.

  ## Examples

      df |> DataFrame.to_json_rows()
  """
  @spec to_json_rows(t()) :: t()
  def to_json_rows(%__MODULE__{} = df) do
    to_json_expr = {:fn, "to_json", [{:fn, "struct", [{:star, nil, df.plan}], false}], false}
    update_plan(df, {:project, df.plan, [{:alias, to_json_expr, "value"}]})
  end

  @doc """
  Repartitions by partition ID.

  Wraps the partition-id column in `DirectShufflePartitionID` so the values
  are used directly as physical partition indices (Spark 4.0+).

  ## Examples

      df |> DataFrame.repartition_by_id(4, col("partition_col"))
  """
  @spec repartition_by_id(t(), pos_integer(), Column.t() | String.t() | atom()) :: t()
  def repartition_by_id(%__MODULE__{} = df, num_partitions, col)
      when is_integer(num_partitions) and num_partitions > 0 do
    col_expr = {:direct_shuffle_partition_id, normalize_column_expr(col)}

    update_plan(df, {:repartition_by_expression, df.plan, [col_expr], num_partitions})
  end

  def repartition_by_id(%__MODULE__{}, num_partitions, _col) do
    raise ArgumentError,
          "repartition_by_id requires a positive integer num_partitions, got: #{inspect(num_partitions)}"
  end

  @doc "Alias for `filter/2`."
  @spec where(t(), Column.t()) :: t()
  def where(%__MODULE__{} = df, condition), do: filter(df, condition)

  @doc "Alias for `group_by/2` (PySpark `groupby`)."
  @spec groupby(t(), [Column.t() | String.t() | atom()]) :: SparkEx.GroupedData.t()
  def groupby(%__MODULE__{} = df, columns), do: group_by(df, columns)

  @doc "Alias for `order_by/2` (PySpark `sort`)."
  @spec sort(t(), [Column.t() | String.t() | atom()]) :: t()
  def sort(%__MODULE__{} = df, columns), do: order_by(df, columns)

  @doc "Alias for `order_by/3` (PySpark `sort`), accepting the same options."
  @spec sort(t(), [Column.t() | String.t() | atom()], keyword()) :: t()
  def sort(%__MODULE__{} = df, columns, opts), do: order_by(df, columns, opts)

  @doc "Alias for `union/2`."
  @spec union_all(t(), t()) :: t()
  def union_all(%__MODULE__{} = left, %__MODULE__{} = right), do: union(left, right)

  @doc "Alias for `union/2` (PySpark `unionAll`)."
  @spec unionAll(t(), t()) :: t()
  def unionAll(%__MODULE__{} = left, %__MODULE__{} = right), do: union(left, right)

  @doc "Alias for `except/2` (EXCEPT DISTINCT, matching PySpark `subtract`)."
  @spec subtract(t(), t()) :: t()
  def subtract(%__MODULE__{} = left, %__MODULE__{} = right), do: except(left, right)

  @doc "Alias for `persist/2` with default storage level (PySpark `cache`)."
  @spec cache(t()) :: t() | {:error, term()}
  def cache(%__MODULE__{} = df), do: persist(df)

  @doc "Alias for `create_or_replace_temp_view/3` (PySpark `registerTempTable`)."
  @spec register_temp_table(t(), String.t(), keyword()) :: :ok | {:error, term()}
  def register_temp_table(%__MODULE__{} = df, name, opts \\ []) when is_binary(name) do
    create_or_replace_temp_view(df, name, opts)
  end

  @doc "Alias for `create_or_replace_temp_view/3` (PySpark `registerTempTable`)."
  @spec registerTempTable(t(), String.t(), keyword()) :: :ok | {:error, term()}
  def registerTempTable(%__MODULE__{} = df, name, opts \\ []) when is_binary(name) do
    create_or_replace_temp_view(df, name, opts)
  end

  @doc "Returns the parent Spark session."
  @spec spark_session(t()) :: GenServer.server()
  def spark_session(%__MODULE__{} = df), do: df.session

  @doc "Alias for `spark_session/1` (PySpark `sparkSession`)."
  @spec sparkSession(t()) :: GenServer.server()
  def sparkSession(%__MODULE__{} = df), do: spark_session(df)

  @doc "Returns true if the DataFrame is cached (storage level is not NONE)."
  @spec is_cached(t()) :: {:ok, boolean()} | {:error, term()}
  def is_cached(%__MODULE__{} = df) do
    case storage_level(df) do
      {:ok, %Spark.Connect.StorageLevel{} = level} ->
        {:ok, storage_level_active?(level)}

      {:error, _} = error ->
        error
    end
  end

  @doc "Alias for `is_cached/1` (PySpark `is_cached`)."
  @spec is_cached?(t()) :: {:ok, boolean()} | {:error, term()}
  def is_cached?(%__MODULE__{} = df), do: is_cached(df)

  @doc "Cross join — shorthand for `join(df, other, [], :cross)`."
  @spec cross_join(t(), t()) :: t()
  def cross_join(%__MODULE__{} = left, %__MODULE__{} = right) do
    join(left, right, [], :cross)
  end

  # ── M10: Display ──

  @doc """
  Prints the schema tree, mirroring PySpark `printSchema`.

  ## Options

  - `:level` — tree depth level (optional)
  """
  @spec print_schema(t(), keyword()) :: :ok | {:error, term()}
  def print_schema(%__MODULE__{} = df, opts \\ []) do
    case tree_string(df, opts) do
      {:ok, str} ->
        IO.puts(str)
        :ok

      {:error, _} = err ->
        err
    end
  end

  @doc """
  Returns an HTML string representation of the DataFrame.

  ## Options

  - `:num_rows` — number of rows (default: 20)
  - `:truncate` — column width truncation (default: 20)
  - `:timeout` — gRPC call timeout in ms (default: 60_000)
  """
  @spec html_string(t(), keyword()) :: {:ok, String.t()} | {:error, term()}
  def html_string(%__MODULE__{} = df, opts \\ []) do
    with {:ok, num_rows} <- fetch_non_neg_integer_option(opts, :num_rows, 20),
         {:ok, truncate} <- fetch_non_neg_integer_option(opts, :truncate, 20) do
      html_plan = {:html_string, df.plan, num_rows, truncate}
      SparkEx.Session.execute_show(df.session, html_plan, show_request_opts(df, opts))
    end
  end

  # ── Writer entry points ──

  @doc """
  Returns a `SparkEx.Writer` builder for this DataFrame.

  ## Examples

      df
      |> DataFrame.write()
      |> SparkEx.Writer.format("parquet")
      |> SparkEx.Writer.mode(:overwrite)
      |> SparkEx.Writer.save("/data/output.parquet")
  """
  @spec write(t()) :: SparkEx.Writer.t()
  def write(%__MODULE__{} = df) do
    %SparkEx.Writer{df: df}
  end

  @doc """
  Returns a `SparkEx.StreamWriter` builder for this streaming DataFrame.

  ## Examples

      df
      |> DataFrame.write_stream()
      |> SparkEx.StreamWriter.format("console")
      |> SparkEx.StreamWriter.output_mode("append")
      |> SparkEx.StreamWriter.start()
  """
  @spec write_stream(t()) :: SparkEx.StreamWriter.t()
  def write_stream(%__MODULE__{} = df) do
    %SparkEx.StreamWriter{df: df}
  end

  @doc """
  Returns a `SparkEx.WriterV2` builder for this DataFrame targeting the given table.

  ## Examples

      df
      |> DataFrame.write_v2("catalog.db.my_table")
      |> SparkEx.WriterV2.using("parquet")
      |> SparkEx.WriterV2.create()
  """
  @spec write_v2(t(), String.t()) :: SparkEx.WriterV2.t()
  def write_v2(%__MODULE__{} = df, table_name) when is_binary(table_name) do
    %SparkEx.WriterV2{df: df, table_name: table_name}
  end

  # ── Temp View creation ──

  @doc """
  Creates a temporary view with the given name.

  Raises an error if a view with this name already exists.
  """
  @spec create_temp_view(t(), String.t(), keyword()) :: :ok | {:error, term()}
  def create_temp_view(%__MODULE__{} = df, name, opts \\ []) when is_binary(name) do
    SparkEx.Session.execute_command(
      df.session,
      {:create_dataframe_view, df.plan, name, false, false},
      opts
    )
  end

  @doc """
  Creates or replaces a temporary view with the given name.
  """
  @spec create_or_replace_temp_view(t(), String.t(), keyword()) :: :ok | {:error, term()}
  def create_or_replace_temp_view(%__MODULE__{} = df, name, opts \\ []) when is_binary(name) do
    SparkEx.Session.execute_command(
      df.session,
      {:create_dataframe_view, df.plan, name, false, true},
      opts
    )
  end

  @doc """
  Creates a global temporary view with the given name.

  Global temp views are accessible across sessions within the same Spark application
  and are available in the `global_temp` database.
  """
  @spec create_global_temp_view(t(), String.t(), keyword()) :: :ok | {:error, term()}
  def create_global_temp_view(%__MODULE__{} = df, name, opts \\ []) when is_binary(name) do
    SparkEx.Session.execute_command(
      df.session,
      {:create_dataframe_view, df.plan, name, true, false},
      opts
    )
  end

  @doc """
  Creates or replaces a global temporary view with the given name.
  """
  @spec create_or_replace_global_temp_view(t(), String.t(), keyword()) :: :ok | {:error, term()}
  def create_or_replace_global_temp_view(%__MODULE__{} = df, name, opts \\ [])
      when is_binary(name) do
    SparkEx.Session.execute_command(
      df.session,
      {:create_dataframe_view, df.plan, name, true, true},
      opts
    )
  end

  @doc """
  Drops a local temporary view by name.
  """
  @spec drop_temp_view(GenServer.server(), String.t()) :: {:ok, boolean()} | {:error, term()}
  def drop_temp_view(session, name) when is_binary(name) do
    SparkEx.Catalog.drop_temp_view(session, name)
  end

  @doc """
  Drops a global temporary view by name.
  """
  @spec drop_global_temp_view(GenServer.server(), String.t()) ::
          {:ok, boolean()} | {:error, term()}
  def drop_global_temp_view(session, name) when is_binary(name) do
    SparkEx.Catalog.drop_global_temp_view(session, name)
  end

  # ── Metadata ──

  @doc """
  Tags the DataFrame with an operation tag for interrupt targeting.

  Tags are propagated to the `ExecutePlanRequest` when the DataFrame is
  executed. Multiple tags can be added by calling `tag/2` multiple times.

  ## Examples

      df = SparkEx.sql(session, "SELECT * FROM big_table")
      |> DataFrame.tag("etl-job-42")

      # Later, from another process:
      SparkEx.interrupt_tag(session, "etl-job-42")
  """
  @spec tag(t(), String.t()) :: t()
  def tag(%__MODULE__{} = df, tag) when is_binary(tag) do
    Tag.validate!(tag)
    %{df | tags: df.tags ++ [tag]}
  end

  @doc "Returns execution metrics from the last action on the session."
  @spec execution_info(t()) :: {:ok, map()} | {:error, term()}
  def execution_info(%__MODULE__{} = df) do
    SparkEx.Session.last_execution_metrics(df.session)
  end

  @doc """
  Returns the operation ID of the last action on the session (`nil` when none
  ran yet). See `SparkEx.Session.last_operation_id/1` for the attribution
  caveats and the per-action `:on_operation_id` option.
  """
  @spec last_operation_id(t()) :: {:ok, String.t() | nil} | {:error, term()}
  def last_operation_id(%__MODULE__{} = df) do
    SparkEx.Session.last_operation_id(df.session)
  end

  @doc "Alias for `execution_info/1` (PySpark `executionInfo`)."
  @spec executionInfo(t()) :: {:ok, map()} | {:error, term()}
  def executionInfo(%__MODULE__{} = df), do: execution_info(df)

  # ── M10: Subquery/DataFrame Expression Helpers ──

  @doc """
  Returns this DataFrame as a table-argument wrapper.
  """
  @spec as_table(t()) :: SparkEx.TableArg.t()
  def as_table(%__MODULE__{} = df) do
    %SparkEx.TableArg{plan: df.plan}
  end

  @doc """
  Materializes this DataFrame as a cached relation.

  ## Options

  - `:eager` — whether to checkpoint eagerly (default: true)
  """
  @spec checkpoint(t(), keyword()) :: t() | {:error, term()}
  def checkpoint(%__MODULE__{} = df, opts) do
    with {:ok, eager} <- fetch_boolean_option(opts, :eager, true) do
      case SparkEx.Session.execute_command_with_result(
             df.session,
             {:checkpoint, df.plan, false, eager, nil},
             merge_tags(df, opts)
           ) do
        {:ok, {:checkpoint, %Spark.Connect.CheckpointCommandResult{relation: relation}}} ->
          case relation do
            %{relation_id: relation_id} when is_binary(relation_id) and relation_id != "" ->
              update_plan(df, {:cached_remote_relation, relation_id})

            _ ->
              {:error, {:unexpected_result, :missing_checkpoint_relation}}
          end

        {:ok, other} ->
          {:error, {:unexpected_result, other}}

        {:error, _} = error ->
          error
      end
    end
  end

  @doc "Alias for `checkpoint/2` (PySpark `checkpoint`)."
  @spec checkpoint(t()) :: t() | {:error, term()}
  def checkpoint(%__MODULE__{} = df), do: checkpoint(df, [])

  @doc """
  Materializes this DataFrame as a local (non-reliable) checkpoint.

  ## Options

  - `:eager` — whether to checkpoint eagerly (default: true)
  - `:storage_level` — optional storage level struct (see `t:SparkEx.Types.storage_level/0`)
  """
  @spec local_checkpoint(t(), keyword()) :: t() | {:error, term()}
  def local_checkpoint(%__MODULE__{} = df, opts) do
    with {:ok, eager} <- fetch_boolean_option(opts, :eager, true),
         {:ok, storage_level} <-
           normalize_storage_level_option(Keyword.get(opts, :storage_level, nil)) do
      case SparkEx.Session.execute_command_with_result(
             df.session,
             {:checkpoint, df.plan, true, eager, storage_level},
             merge_tags(df, opts)
           ) do
        {:ok, {:checkpoint, %Spark.Connect.CheckpointCommandResult{relation: relation}}} ->
          case relation do
            %{relation_id: relation_id} when is_binary(relation_id) and relation_id != "" ->
              update_plan(df, {:cached_remote_relation, relation_id})

            _ ->
              {:error, {:unexpected_result, :missing_checkpoint_relation}}
          end

        {:ok, other} ->
          {:error, {:unexpected_result, other}}

        {:error, _} = error ->
          error
      end
    end
  end

  @doc "Alias for `local_checkpoint/2` with default options."
  @spec local_checkpoint(t()) :: t() | {:error, term()}
  def local_checkpoint(%__MODULE__{} = df), do: local_checkpoint(df, [])

  @doc "Alias for `local_checkpoint/2` (PySpark `localCheckpoint`)."
  @spec localCheckpoint(t()) :: t() | {:error, term()}
  def localCheckpoint(%__MODULE__{} = df), do: local_checkpoint(df, [])

  @doc """
  Casts this DataFrame to the given schema.

  Accepts a Spark Connect `DataType`, a DDL string, or a `SparkEx.Types` struct type.
  """
  @spec to(t(), SparkEx.Types.data_type_proto() | String.t() | SparkEx.Types.struct_type()) :: t()
  def to(%__MODULE__{} = df, schema) do
    unless is_binary(schema) or is_map(schema) or
             (is_tuple(schema) and elem(schema, 0) == :struct) do
      raise ArgumentError,
            "expected schema to be a DDL string, Spark DataType, or SparkEx.Types struct, got: #{inspect(schema)}"
    end

    update_plan(df, {:to_schema, df.plan, schema})
  end

  @doc """
  Returns this DataFrame as a scalar subquery expression.
  """
  @spec scalar(t()) :: Column.t()
  def scalar(%__MODULE__{} = df) do
    %Column{expr: {:subquery, :scalar, df.plan, []}}
  end

  @doc """
  Returns this DataFrame as an EXISTS subquery expression.
  """
  @spec exists(t()) :: Column.t()
  def exists(%__MODULE__{} = df) do
    %Column{expr: {:subquery, :exists, df.plan, []}}
  end

  @doc """
  Returns this DataFrame as an IN subquery expression.

  Accepts a list of expressions to compare against the subquery values.
  """
  @spec in_subquery(t(), [Column.t()]) :: Column.t()
  @spec in_subquery(Column.t(), t()) :: Column.t()
  def in_subquery(%Column{} = value, %__MODULE__{} = subquery) do
    SparkEx.Column.isin(value, subquery)
  end

  def in_subquery(%__MODULE__{} = df, values) when is_list(values) do
    in_values = Enum.map(values, fn %Column{expr: expr} -> expr end)
    %Column{expr: {:subquery, :in, df.plan, [in_values: in_values]}}
  end

  # ── Actions (execute against Spark) ──

  @doc """
  Materializes the DataFrame as an `Explorer.DataFrame`.

  By default, injects a `LIMIT` of `max_rows` into the Spark plan to prevent
  unbounded collection. Pass `unsafe: true` to skip the limit injection.
  Local decoder limits still apply unless you explicitly set `max_rows: :infinity`
  and/or `max_bytes: :infinity`.

  ## Options

  - `:max_rows` — maximum number of rows (default: 10_000)
  - `:max_bytes` — maximum Arrow data bytes (default: 64 MB)
  - `:unsafe` — skip LIMIT injection only (default: false)
  - `:timeout` — gRPC timeout in ms (default: 60_000)

  ## Examples

      {:ok, explorer_df} = DataFrame.to_explorer(df)
      {:ok, explorer_df} = DataFrame.to_explorer(df, max_rows: 1_000)
      {:ok, explorer_df} = DataFrame.to_explorer(df, unsafe: true)
  """
  @spec to_explorer(t(), keyword()) :: {:ok, Explorer.DataFrame.t()} | {:error, term()}
  def to_explorer(%__MODULE__{} = df, opts \\ []) do
    SparkEx.Session.execute_explorer(df.session, df.plan, merge_tags(df, opts))
  end

  @doc """
  Materializes the DataFrame as raw Arrow IPC payloads from the server.

  Single-batch results return a binary. Multi-batch results return an ordered
  list of Arrow IPC batch binaries.

  Each binary is a standalone IPC stream; decode multi-batch results separately.
  """
  @spec to_arrow(t(), keyword()) :: {:ok, term()} | {:error, term()}
  def to_arrow(%__MODULE__{} = df, opts \\ []) do
    SparkEx.Session.execute_arrow(df.session, df.plan, merge_tags(df, opts))
  end

  @doc """
  Collects all rows from the DataFrame as a list of maps.

  ## Options

  - `:timeout` — gRPC call timeout in ms (default: 60_000)
  - `:map_format` — how MAP-typed column values are represented:
    - `:key_value_pairs` (default) — the wire representation, a list of
      `%{"key" => k, "value" => v}` entries. Preserves duplicate map keys
      and roundtrips symmetrically through writers.
    - `:map` — plain Elixir maps (recursively, including maps nested in
      arrays/structs), mirroring PySpark's dicts. Duplicate map keys
      collapse (last entry wins).
  """
  @spec collect(t(), keyword()) :: {:ok, [map()]} | {:error, term()}
  def collect(df_or_other, opts \\ [])

  def collect(%__MODULE__{} = df, opts) do
    with :ok <- validate_map_format_option(opts) do
      SparkEx.Session.execute_collect(df.session, df.plan, merge_tags(df, opts))
    end
  end

  def collect(other, _opts) do
    raise ArgumentError,
          "expected SparkEx.DataFrame, got: #{inspect(other)}. " <>
            "If you used DataFrame.col_regex/2, wrap it in DataFrame.select/2 first."
  end

  @doc """
  Collects rows into a map using the first column as key and second column as value.

  The DataFrame must have exactly two columns with distinct names (rows decode
  to maps keyed by column name, so duplicate names cannot be told apart).
  """
  @spec collect_as_map(t(), keyword()) :: {:ok, map()} | {:error, term()}
  def collect_as_map(%__MODULE__{} = df, opts \\ []) do
    with {:ok, columns} <- columns(df),
         {:ok, [key_col, value_col]} <- collect_as_map_columns(columns),
         {:ok, rows} <- collect(df, opts) do
      as_map =
        Enum.reduce(rows, %{}, fn row, acc ->
          Map.put(acc, Map.get(row, key_col), Map.get(row, value_col))
        end)

      {:ok, as_map}
    else
      {:error, _} = error -> error
    end
  end

  defp collect_as_map_columns([same_col, same_col]),
    do: {:error, :collect_as_map_requires_distinct_column_names}

  defp collect_as_map_columns([key_col, value_col]), do: {:ok, [key_col, value_col]}
  defp collect_as_map_columns(_), do: {:error, :collect_as_map_requires_two_columns}

  @doc """
  Applies a function to each row on the **driver**.

  Unlike PySpark's `DataFrame.foreach`, this does not run on Spark
  executors. SparkEx cannot ship arbitrary Elixir functions to the JVM,
  so the DataFrame is collected to the driver and the function is
  applied to each row locally. The `_local` suffix is intentional —
  callers should be aware of the memory and performance implications
  versus a true distributed `foreach`.

  For partition-shaped iteration use `foreach_partition_local/3`.
  """
  @spec foreach_local(t(), (map() -> term()), keyword()) :: :ok | {:error, term()}
  def foreach_local(%__MODULE__{} = df, fun, opts \\ []) when is_function(fun, 1) do
    case collect(df, opts) do
      {:ok, rows} ->
        Enum.each(rows, fun)
        :ok

      {:error, _} = error ->
        error
    end
  end

  @doc """
  Applies a function to all collected rows as a single partition on the
  **driver**.

  Like `foreach_local/3`, this is not a distributed operation: the
  DataFrame is collected to the driver and the user function receives
  the rows as a single enumerable. The Spark Connect proto only
  supports a `MapPartitions` relation when the mapper is a Java or
  Python UDF, which SparkEx cannot supply.
  """
  @spec foreach_partition_local(t(), (Enumerable.t() -> term()), keyword()) ::
          :ok | {:error, term()}
  def foreach_partition_local(%__MODULE__{} = df, fun, opts \\ []) when is_function(fun, 1) do
    case collect(df, opts) do
      {:ok, rows} ->
        fun.(rows)
        :ok

      {:error, _} = error ->
        error
    end
  end

  @doc """
  Returns a lazy enumerable over the DataFrame's rows.

  Backed by the underlying ExecutePlan stream — rows are decoded
  batch-by-batch as Arrow batches arrive, rather than collected on
  the driver up-front.

  The returned enumerable yields `{:ok, row}` for each successfully
  decoded row, or `{:error, reason}` if the stream fails partway
  through (gRPC error, integrity-check failure, or arrow-decode error).
  After an `{:error, _}` element no further elements are emitted, so
  consumers can pattern-match without `try/rescue`.

      with {:ok, stream} <- DataFrame.to_local_iterator(df) do
        Enum.reduce_while(stream, [], fn
          {:ok, row}, acc -> {:cont, [row | acc]}
          {:error, reason}, acc -> {:halt, {:error, reason, acc}}
        end)
      end

  ## Options

    * `:map_format` — `:key_value_pairs` (default) or `:map`; see `collect/2`.
      Applied per batch as rows stream in.
    * `:on_metrics` — 1-arity callback invoked once on stream finalize
      with the merged observed/execution metrics map
      `%{observed_metrics: ..., execution_metrics: ...}`. Mirrors the
      PySpark `to_local_iterator` Observation flow where metric frames
      arriving alongside the result are surfaced after iteration.
  """
  @spec to_local_iterator(t(), keyword()) :: {:ok, Enumerable.t()} | {:error, term()}
  def to_local_iterator(%__MODULE__{} = df, opts \\ []) do
    with :ok <- validate_map_format_option(opts),
         {:ok, stream, json_schema} <-
           SparkEx.Session.execute_plan_reattachable_stream_safe(
             df.session,
             df.plan,
             merge_tags(df, opts)
           ) do
      # Pass the underlying %Session{} struct so streaming gRPC errors flow
      # through Errors.from_grpc_error/2 the same way collected results do.
      # The decoder applies the same session-id integrity checks used by
      # the collected-result path, surfacing drift as `{:error, _}`
      # elements instead of merging foreign-session rows silently.
      session_state = fetch_session_state(df.session)
      on_metrics = Keyword.get(opts, :on_metrics)
      session_id = if is_struct(session_state, SparkEx.Session), do: session_state.session_id

      decoder_opts =
        opts
        |> Keyword.take([:map_format])
        |> Keyword.put(:on_metrics, fn metrics ->
          SparkEx.Observation.store_observed_metrics(metrics.observed_metrics, session_id)
          if is_function(on_metrics, 1), do: on_metrics.(metrics)
        end)

      rows =
        SparkEx.Connect.ResultDecoder.rows_stream(stream, session_state, decoder_opts)

      {:ok, decode_json_projection_stream(rows, json_schema, Keyword.get(opts, :map_format))}
    end
  end

  # When the Arrow preflight rewrote the plan to a JSON projection, complex
  # columns stream in as JSON strings: decode them lazily, per element, so the
  # iterator stays lazy (T-33).
  defp decode_json_projection_stream(rows, nil, _map_format), do: rows

  defp decode_json_projection_stream(rows, schema, map_format) do
    Stream.map(rows, fn
      {:ok, row} when is_map(row) ->
        case SparkEx.Session.__decode_json_projection_rows__([row], schema) do
          [decoded] -> {:ok, apply_iterator_map_format([decoded], schema, map_format) |> hd()}
          _ -> {:ok, row}
        end

      other ->
        other
    end)
  end

  # The wire schema of a JSON-projected plan types MAP columns as STRING, so
  # the decoder's map conversion is a no-op there; re-apply it against the
  # logical schema once the JSON has been decoded.
  defp apply_iterator_map_format(rows, schema, :map),
    do: SparkEx.Connect.ResultDecoder.convert_map_columns(rows, schema)

  defp apply_iterator_map_format(rows, _schema, _format), do: rows

  @map_formats [:key_value_pairs, :map]

  defp validate_map_format_option(opts) do
    case Keyword.fetch(opts, :map_format) do
      :error -> :ok
      {:ok, format} when format in @map_formats -> :ok
      {:ok, other} -> {:error, {:invalid_option, {:map_format, other}}}
    end
  end

  defp fetch_session_state(session) do
    SparkEx.Session.get_state(session)
  catch
    :exit, _ -> nil
  end

  @doc """
  Returns the row count of the DataFrame.

  ## Options

  - `:timeout` — gRPC call timeout in ms (default: 60_000)
  """
  @spec count(t(), keyword()) :: {:ok, non_neg_integer()} | {:error, term()}
  def count(%__MODULE__{} = df, opts \\ []) do
    SparkEx.Session.execute_count(df.session, df.plan, merge_tags(df, opts))
  end

  @doc """
  Approximate count of partitions in the underlying RDD.

  Spark Connect does not expose the planned partition count via
  AnalyzePlan, so this is computed by counting distinct values of
  `spark_partition_id()` over the data. **Empty partitions are not
  observed** by this query and therefore the result can undercount the
  true planned partition count.

  This is the closest portable approximation the Connect protocol
  affords; for exact counts use the classic Spark driver API.
  """
  @spec rdd_num_partitions_approx(t()) :: {:ok, non_neg_integer()} | {:error, term()}
  def rdd_num_partitions_approx(%__MODULE__{} = df) do
    partition_id = %Column{expr: {:fn, "spark_partition_id", [], false}}

    df
    |> select([partition_id])
    |> distinct()
    |> count()
  end

  @doc """
  Returns up to `n` rows from the DataFrame as a list of maps.
  """
  @spec take(t(), non_neg_integer(), keyword()) :: {:ok, [map()]} | {:error, term()}
  def take(%__MODULE__{} = df, n, opts \\ []) when is_integer(n) and n >= 0 do
    limit_plan = {:limit, df.plan, n}
    SparkEx.Session.execute_collect(df.session, limit_plan, merge_tags(df, opts))
  end

  @doc """
  Returns the schema of the DataFrame via AnalyzePlan.

  If a cached schema is present (see `prefetch_schema/1`), it is
  returned without a round-trip to the server.
  """
  @spec schema(t()) :: {:ok, term()} | {:error, term()}
  def schema(%__MODULE__{_schema: cached}) when not is_nil(cached) do
    {:ok, cached}
  end

  def schema(%__MODULE__{} = df) do
    SparkEx.Session.analyze_schema(df.session, df.plan)
  end

  @doc """
  Returns the DataFrame with its schema fetched and cached on the
  struct's `:_schema` slot.

  Subsequent calls to `schema/1`, `columns/1`, `dtypes/1`, etc. on the
  returned DataFrame skip the analyze round-trip. Any transform
  produces a new DataFrame whose cache is reset to `nil`.
  """
  @spec prefetch_schema(t()) :: {:ok, t()} | {:error, term()}
  def prefetch_schema(%__MODULE__{_schema: cached} = df) when not is_nil(cached) do
    {:ok, df}
  end

  def prefetch_schema(%__MODULE__{} = df) do
    case SparkEx.Session.analyze_schema(df.session, df.plan) do
      {:ok, schema} -> {:ok, %__MODULE__{df | _schema: schema}}
      {:error, _} = error -> error
    end
  end

  @doc """
  Returns a list of column names.
  """
  @spec columns(t()) :: {:ok, [String.t()]} | {:error, term()}
  def columns(%__MODULE__{} = df) do
    with {:ok, struct} <- unwrap_schema(df) do
      {:ok, Enum.map(struct.fields, & &1.name)}
    end
  end

  @doc """
  Returns list of `{column_name, type_string}` tuples.
  """
  @spec dtypes(t() | {:ok, t()} | {:error, term()}) ::
          {:ok, [{String.t(), String.t()}]} | {:error, term()}
  def dtypes(%__MODULE__{} = df) do
    with {:ok, struct} <- unwrap_schema(df) do
      dtypes =
        Enum.map(struct.fields, fn field ->
          {field.name, SparkEx.Connect.TypeMapper.simple_string(field.data_type)}
        end)

      {:ok, dtypes}
    end
  end

  def dtypes({:ok, %__MODULE__{} = df}), do: dtypes(df)
  def dtypes({:error, _} = error), do: error

  defp unwrap_schema(%__MODULE__{} = df) do
    case schema(df) do
      {:ok, %Spark.Connect.DataType{kind: {:struct, struct}}} -> {:ok, struct}
      {:ok, %Spark.Connect.DataType.Struct{} = struct} -> {:ok, struct}
      {:ok, other} -> {:error, {:unexpected_schema, other}}
      {:error, _} = error -> error
    end
  end

  defp ensure_observe_supported!(%__MODULE__{} = df) do
    case is_streaming(df) do
      {:ok, false} ->
        :ok

      {:ok, true} ->
        raise ArgumentError, "Streaming DataFrame with Observation is not supported"

      {:error, reason} ->
        raise ArgumentError,
              "failed to determine if DataFrame is streaming for observe/3: #{inspect(reason)}"
    end
  end

  @doc """
  Returns the explain string for the DataFrame's plan.

  Modes: `:simple`, `:extended`, `:codegen`, `:cost`, `:formatted`
  """
  @spec explain(t(), atom() | boolean() | String.t()) :: {:ok, String.t()} | {:error, term()}
  def explain(df, mode \\ :simple)
  def explain(%__MODULE__{} = df, true), do: explain(df, :extended)
  def explain(%__MODULE__{} = df, false), do: explain(df, :simple)

  def explain(%__MODULE__{} = df, mode) when is_binary(mode) do
    case mode do
      "simple" -> explain(df, :simple)
      "extended" -> explain(df, :extended)
      "codegen" -> explain(df, :codegen)
      "cost" -> explain(df, :cost)
      "formatted" -> explain(df, :formatted)
      _ -> {:error, {:invalid_explain_mode, mode}}
    end
  end

  def explain(%__MODULE__{} = df, mode) when is_atom(mode) do
    SparkEx.Session.analyze_explain(df.session, df.plan, mode)
  end

  @doc """
  Returns a formatted string representation of the DataFrame (like PySpark's `show()`).

  ## Options

  - `:num_rows` — number of rows to show (default: 20)
  - `:truncate` — column width truncation (default: 20, 0 for no truncation)
  - `:vertical` — vertical display format (default: false)
  - `:timeout` — gRPC call timeout in ms (default: 60_000)
  """
  @spec show(t(), keyword()) :: {:ok, String.t()} | {:error, term()}
  def show(%__MODULE__{} = df, opts \\ []) do
    with {:ok, num_rows} <- fetch_non_neg_integer_option(opts, :num_rows, 20),
         {:ok, truncate} <- normalize_show_truncate_option(opts),
         {:ok, vertical} <- fetch_boolean_option(opts, :vertical, false) do
      show_plan = {:show_string, df.plan, num_rows, truncate, vertical}
      SparkEx.Session.execute_show(df.session, show_plan, show_request_opts(df, opts))
    end
  end

  @doc """
  Returns the tree-string representation of the plan.

  ## Options

  - `:level` — tree depth level (optional)
  """
  @spec tree_string(t(), keyword()) :: {:ok, String.t()} | {:error, term()}
  def tree_string(%__MODULE__{} = df, opts \\ []) do
    with {:ok, level} <- fetch_optional_integer_option(opts, :level) do
      tree_opts =
        case level do
          nil -> opts
          _ -> Keyword.put(opts, :level, level)
        end

      SparkEx.Session.analyze_tree_string(df.session, df.plan, tree_opts)
    end
  end

  @doc """
  Checks if the plan is local (can be computed without Spark).
  """
  @spec is_local(t()) :: {:ok, boolean()} | {:error, term()}
  def is_local(%__MODULE__{} = df) do
    SparkEx.Session.analyze_is_local(df.session, df.plan)
  end

  @doc """
  Checks if the plan represents a streaming query.
  """
  @spec is_streaming(t()) :: {:ok, boolean()} | {:error, term()}
  def is_streaming(%__MODULE__{} = df) do
    SparkEx.Session.analyze_is_streaming(df.session, df.plan)
  end

  @doc "Alias for `is_streaming/1`."
  @spec is_streaming?(t()) :: {:ok, boolean()} | {:error, term()}
  def is_streaming?(%__MODULE__{} = df), do: is_streaming(df)

  @doc """
  Returns the input files for the plan.
  """
  @spec input_files(t()) :: {:ok, [String.t()]} | {:error, term()}
  def input_files(%__MODULE__{} = df) do
    SparkEx.Session.analyze_input_files(df.session, df.plan)
  end

  @doc """
  Checks if this DataFrame has the same semantics as another.
  """
  @spec same_semantics(t(), t()) :: {:ok, boolean()} | {:error, term()}
  def same_semantics(%__MODULE__{} = df1, %__MODULE__{} = df2) do
    ensure_same_session!(df1, df2, :same_semantics)
    SparkEx.Session.analyze_same_semantics(df1.session, df1.plan, df2.plan)
  end

  @doc """
  Returns the semantic hash of the plan.
  """
  @spec semantic_hash(t()) :: {:ok, integer()} | {:error, term()}
  def semantic_hash(%__MODULE__{} = df) do
    SparkEx.Session.analyze_semantic_hash(df.session, df.plan)
  end

  @doc """
  Persists the DataFrame with optional storage level.

  ## Options

  - `:storage_level` — a storage level struct (see `t:SparkEx.Types.storage_level/0`)
  """
  @spec persist(t(), keyword()) :: t() | {:error, term()}
  def persist(%__MODULE__{} = df, opts \\ []) do
    with {:ok, storage_level} <-
           normalize_storage_level_option(Keyword.get(opts, :storage_level, nil)) do
      opts =
        case storage_level do
          nil -> opts
          _ -> Keyword.put(opts, :storage_level, storage_level)
        end

      case SparkEx.Session.analyze_persist(df.session, df.plan, opts) do
        :ok -> df
        {:error, _} = error -> error
      end
    end
  end

  @doc """
  Unpersists the DataFrame.

  ## Options

  - `:blocking` — whether to block until unpersisted (default: false)
  """
  @spec unpersist(t(), keyword()) :: t() | {:error, term()}
  def unpersist(%__MODULE__{} = df, opts \\ []) do
    with {:ok, blocking} <- fetch_optional_boolean_option(opts, :blocking) do
      opts =
        case blocking do
          nil -> opts
          _ -> Keyword.put(opts, :blocking, blocking)
        end

      case SparkEx.Session.analyze_unpersist(df.session, df.plan, opts) do
        :ok -> df
        {:error, _} = error -> error
      end
    end
  end

  @doc """
  Returns the storage level of a persisted DataFrame.
  """
  @spec storage_level(t()) :: {:ok, SparkEx.Types.storage_level()} | {:error, term()}
  def storage_level(%__MODULE__{} = df) do
    SparkEx.Session.analyze_get_storage_level(df.session, df.plan)
  end

  defp storage_level_active?(%Spark.Connect.StorageLevel{} = level) do
    # Matches PySpark's `is_cached == storageLevel != StorageLevel.NONE`.
    # NONE has `replication = 1` by default, so replication alone never
    # signals cached status — only the use_* flags do.
    level.use_disk or level.use_memory or level.use_off_heap
  end

  # ── NA / Stat / Merge sub-APIs ──

  @doc """
  Returns the DataFrame for use with `SparkEx.DataFrame.NA` functions.
  """
  @spec na(t()) :: t()
  def na(%__MODULE__{} = df), do: df

  @doc """
  Returns the DataFrame for use with `SparkEx.DataFrame.Stat` functions.
  """
  @spec stat(t()) :: t()
  def stat(%__MODULE__{} = df), do: df

  @doc "Fills null values. Delegates to `SparkEx.DataFrame.NA.fill/3`."
  @spec fillna(t(), term(), keyword()) :: t()
  def fillna(%__MODULE__{} = df, value, opts \\ []),
    do: SparkEx.DataFrame.NA.fill(df, value, opts)

  @doc "Drops rows with null values. Delegates to `SparkEx.DataFrame.NA.drop/2`."
  @spec dropna(t(), keyword()) :: t()
  def dropna(%__MODULE__{} = df, opts \\ []),
    do: SparkEx.DataFrame.NA.drop(df, opts)

  @doc "Replaces values. Delegates to `SparkEx.DataFrame.NA.replace/4`."
  @spec replace(t(), map()) :: t()
  @spec replace(t(), term(), keyword() | term()) :: t()
  @spec replace(t(), term(), term(), keyword()) :: t()
  # No `value` default here: an omitted replacement must reach NA.replace as
  # "not given" (so it can raise unless `to_replace` is a map), not as an
  # explicit `nil`. NA.replace/2,3 handle the keyword-list-in-value position.
  def replace(%__MODULE__{} = df, to_replace),
    do: SparkEx.DataFrame.NA.replace(df, to_replace)

  def replace(%__MODULE__{} = df, to_replace, value_or_opts),
    do: SparkEx.DataFrame.NA.replace(df, to_replace, value_or_opts)

  def replace(%__MODULE__{} = df, to_replace, value, opts),
    do: SparkEx.DataFrame.NA.replace(df, to_replace, value, opts)

  @doc "Describes basic statistics. Delegates to `SparkEx.DataFrame.Stat.describe/2`."
  @spec describe(t(), String.t() | [String.t()]) :: t()
  def describe(%__MODULE__{} = df, cols \\ []),
    do: SparkEx.DataFrame.Stat.describe(df, cols)

  @doc "Computes summary statistics. Delegates to `SparkEx.DataFrame.Stat.summary/2`."
  @spec summary(t(), String.t() | [String.t()]) :: t()
  def summary(%__MODULE__{} = df, statistics \\ []),
    do: SparkEx.DataFrame.Stat.summary(df, statistics)

  @doc "Computes Pearson correlation. Delegates to `SparkEx.DataFrame.Stat.corr/4`."
  @spec corr(t(), String.t(), String.t(), String.t()) :: {:ok, float()} | {:error, term()}
  def corr(%__MODULE__{} = df, col1, col2, method \\ "pearson"),
    do: SparkEx.DataFrame.Stat.corr(df, col1, col2, method)

  @doc "Computes covariance. Delegates to `SparkEx.DataFrame.Stat.cov/3`."
  @spec cov(t(), String.t(), String.t()) :: {:ok, float()} | {:error, term()}
  def cov(%__MODULE__{} = df, col1, col2),
    do: SparkEx.DataFrame.Stat.cov(df, col1, col2)

  @doc "Computes crosstab. Delegates to `SparkEx.DataFrame.Stat.crosstab/3`."
  @spec crosstab(t(), String.t(), String.t()) :: t()
  def crosstab(%__MODULE__{} = df, col1, col2),
    do: SparkEx.DataFrame.Stat.crosstab(df, col1, col2)

  @doc "Finds frequent items. Delegates to `SparkEx.DataFrame.Stat.freq_items/3`."
  @spec freq_items(t(), [String.t()], float() | keyword()) :: t()
  def freq_items(%__MODULE__{} = df, cols, support \\ 0.01),
    do: SparkEx.DataFrame.Stat.freq_items(df, cols, support)

  @doc "Computes approximate quantiles. Delegates to `SparkEx.DataFrame.Stat.approx_quantile/4`."
  @spec approx_quantile(t(), String.t() | [String.t()] | tuple(), [float()], float()) ::
          {:ok, [float()] | [[float()]]} | {:error, term()}
  def approx_quantile(%__MODULE__{} = df, col, probabilities, relative_error),
    do: SparkEx.DataFrame.Stat.approx_quantile(df, col, probabilities, relative_error)

  @doc "Returns stratified sample. Delegates to `SparkEx.DataFrame.Stat.sample_by/4`."
  @spec sample_by(t(), Column.t() | String.t() | atom(), map(), integer() | keyword() | nil) ::
          t()
  def sample_by(%__MODULE__{} = df, col, fractions, seed \\ nil),
    do: SparkEx.DataFrame.Stat.sample_by(df, col, fractions, seed)

  @doc """
  Creates a `SparkEx.MergeIntoWriter` for MERGE INTO operations.

  The merge condition (ON clause) is required at construction time, mirroring
  PySpark's `DataFrame.mergeInto`. Calling `merge_into/2` without a condition
  raises `ArgumentError`.

  ## Examples

      df
      |> DataFrame.merge_into("target_table", col("source.id") |> Column.eq(col("target.id")))
      |> MergeIntoWriter.when_matched_update_all()
      |> MergeIntoWriter.when_not_matched_insert_all()
      |> MergeIntoWriter.merge()
  """
  @spec merge_into(t(), String.t()) :: no_return()
  def merge_into(%__MODULE__{}, table_name) when is_binary(table_name) do
    raise ArgumentError,
          "merge_into/2 requires a merge condition; use merge_into/3 with the ON-clause Column"
  end

  @spec merge_into(t(), String.t(), Column.t()) :: SparkEx.MergeIntoWriter.t()
  def merge_into(%__MODULE__{} = df, table_name, %Column{} = condition)
      when is_binary(table_name) do
    SparkEx.MergeIntoWriter.new(df, table_name) |> SparkEx.MergeIntoWriter.on(condition)
  end

  def merge_into(%__MODULE__{}, table_name, condition) when is_binary(table_name) do
    raise ArgumentError,
          "merge_into/3 requires a SparkEx.Column merge condition, got: #{inspect(condition)}"
  end

  @doc """
  Creates a DataFrame from a table-valued function (TVF) call.

  TVFs are built-in Spark functions that return tables (e.g. `range`, `explode`).
  Arguments can be `Column` structs or literal values.

  ## Examples

      DataFrame.table_function(session, "range", [lit(0), lit(10)])
  """
  @spec table_function(GenServer.server(), String.t(), [SparkEx.Column.t() | term()]) :: t()
  def table_function(session, function_name, args \\ [])
      when is_binary(function_name) and is_list(args) do
    arg_exprs =
      Enum.map(args, fn
        %SparkEx.Column{expr: e} ->
          e

        # Table arguments (PySpark: DataFrame.asTable()) encode as subquery
        # expressions carrying their partitioning/ordering spec.
        %SparkEx.TableArg{} = table_arg ->
          SparkEx.TableArg.to_subquery_expr(table_arg)

        # PySpark's tvf._fn applies _to_col(arg) (tvf.py:117-124), converting
        # bare strings to column references (via the same star handling as
        # col/1). Non-string scalars remain literals.
        name when is_binary(name) ->
          name_to_col_expr(name)

        value ->
          {:lit, value}
      end)

    new(session, {:table_valued_function, function_name, arg_exprs})
  end

  # ── Private helpers ──

  defp merge_tags(%__MODULE__{tags: []}, opts), do: opts
  defp merge_tags(%__MODULE__{tags: tags}, opts), do: Keyword.put(opts, :tags, tags)

  # show/html_string formatting options stay client-side; only the request
  # options (timeout + DataFrame tags) travel to the Session.
  defp show_request_opts(df, opts), do: merge_tags(df, Keyword.take(opts, [:timeout]))

  defp normalize_hint_parameters(parameters) do
    parameters
    |> List.wrap()
    |> unwrap_single_list_parameter()
    |> Enum.map(fn
      %Column{} = c ->
        c.expr

      v ->
        if primitive_hint?(v) do
          {:lit, v}
        else
          raise ArgumentError, "invalid hint parameter: #{inspect(v)}"
        end
    end)
  end

  # PySpark special case: when a single argument is a list, unwrap it once.
  defp unwrap_single_list_parameter([single]) when is_list(single), do: single
  defp unwrap_single_list_parameter(other), do: other

  defp primitive_hint?(%Decimal{}), do: true
  defp primitive_hint?(v) when is_binary(v) or is_integer(v) or is_float(v), do: true

  defp primitive_hint?(v) when is_list(v) do
    Enum.all?(v, fn
      %Column{} -> true
      elem -> primitive_hint?(elem)
    end)
  end

  defp primitive_hint?(_), do: false

  defp normalize_as_of_column(%Column{} = col, _df), do: col

  defp normalize_as_of_column(name, %__MODULE__{plan: {:plan_id, _, _} = plan})
       when is_binary(name) do
    %Column{expr: {:col, name, plan}}
  end

  defp normalize_as_of_column(name, %__MODULE__{plan: plan}) when is_binary(name) do
    raise_unstamped_plan!(:as_of_join, plan)
  end

  defp prefetch_grouping_ordinals(df, columns) do
    Enum.each(columns, fn
      ordinal when is_integer(ordinal) and ordinal < 1 ->
        raise ArgumentError,
              "grouping column ordinals must be positive (1-based), got: #{ordinal}"

      _ ->
        :ok
    end)

    if Enum.any?(columns, &is_integer/1) do
      case prefetch_schema(df) do
        {:ok, cached} -> cached
        {:error, reason} -> raise ArgumentError, "failed to fetch schema: #{inspect(reason)}"
      end
    else
      df
    end
  end

  defp normalize_grouping_columns(df, columns) do
    df = prefetch_grouping_ordinals(df, columns)

    Enum.map(columns, fn
      ordinal when is_integer(ordinal) ->
        {:ok, names} = columns(df)

        case Enum.fetch(names, ordinal - 1) do
          {:ok, name} ->
            col(df, SparkEx.Types.quote_identifier(name)).expr

          :error ->
            raise ArgumentError,
                  "grouping column ordinal #{ordinal} exceeds #{length(names)} columns"
        end

      column ->
        normalize_column_expr(column)
    end)
  end

  defp normalize_column_expr(%Column{} = col), do: col.expr
  # Route raw strings through the same star handling as SparkEx.Functions.col/1
  # so "*" / "x.*" become UnresolvedStar instead of UnresolvedAttribute (which
  # the server rejects with UNRESOLVED_COLUMN). Mirrors col/1 exactly.
  defp normalize_column_expr(name) when is_binary(name), do: name_to_col_expr(name)

  defp normalize_column_expr(name) when is_atom(name), do: name_to_col_expr(name)

  # {name, alias} tuple form (documented for unpivot/5 values): produce an
  # aliased expression instead of silently dropping the alias.
  defp normalize_column_expr({name, alias}) when is_binary(name) and is_binary(alias),
    do: {:alias, name_to_col_expr(name), alias}

  defp normalize_column_expr({name, alias}) when is_atom(name) and is_binary(alias),
    do: {:alias, name_to_col_expr(name), alias}

  # Grouping handles ordinals through normalize_grouping_columns/2. Other
  # expression APIs retain the existing rejection instead of treating integers
  # as literals or changing the separate sort-direction contract.
  defp normalize_column_expr(idx) when is_integer(idx) do
    raise ArgumentError,
          "integer column ordinals are not supported (PySpark resolves them as 1-based " <>
            "schema positions via an RPC); use a column name (string/atom) or Column " <>
            "expression, got: #{inspect(idx)}"
  end

  defp normalize_column_expr({:col, _, _} = expr), do: expr
  defp normalize_column_expr({:star, _, _} = expr), do: expr
  defp normalize_column_expr({:col_regex, _} = expr), do: expr
  defp normalize_column_expr({:col_regex, _, _} = expr), do: expr
  defp normalize_column_expr({:metadata_col, _} = expr), do: expr
  defp normalize_column_expr({:metadata_col, _, _} = expr), do: expr

  # Mirror of SparkEx.Functions.col/1 string handling.
  defp name_to_col_expr(name), do: ColumnName.to_col_expr(name)

  defp normalize_dedup_column(%Column{expr: {:col, name}}), do: name

  defp normalize_dedup_column(%Column{}) do
    raise ArgumentError, "expected column names for deduplicate subset"
  end

  defp normalize_dedup_column(name) when is_binary(name), do: name
  defp normalize_dedup_column(name) when is_atom(name), do: ColumnName.normalize!(name)

  defp normalize_sort_expr(%Column{expr: {:sort_order, _, _, _}} = col), do: col.expr

  defp normalize_sort_expr(%Column{} = col) do
    {:sort_order, col.expr, :asc, :nulls_first}
  end

  defp normalize_sort_expr(name) when is_binary(name) do
    {:sort_order, {:col, name}, :asc, :nulls_first}
  end

  defp normalize_sort_expr(name) when is_atom(name) do
    {:sort_order, {:col, ColumnName.normalize!(name)}, :asc, :nulls_first}
  end

  defp normalize_sort_expr(idx) when is_integer(idx) do
    raise ArgumentError,
          "integer sort keys are not supported; use a column name (string/atom) or Column expression, got: #{inspect(idx)}"
  end

  defp normalize_transpose_index_columns(nil), do: []
  defp normalize_transpose_index_columns(%Column{expr: e}), do: [e]
  defp normalize_transpose_index_columns(col) when is_binary(col), do: [{:col, col}]

  defp normalize_transpose_index_columns(cols) when is_list(cols) do
    Enum.map(cols, fn
      %Column{expr: e} ->
        e

      col when is_binary(col) ->
        {:col, col}

      other ->
        raise ArgumentError,
              "index_column list must contain only strings or Columns, got: #{inspect(other)}"
    end)
  end

  defp normalize_transpose_index_columns(other) do
    raise ArgumentError, "index_column must be a string, Column, or list, got: #{inspect(other)}"
  end

  defp normalize_ascending_flag!(value) when is_boolean(value), do: value

  defp normalize_ascending_flag!(value) do
    raise ArgumentError, "ascending list values must be booleans, got: #{inspect(value)}"
  end

  # Applies an ascending flag to one sort key, mirroring PySpark
  # (_preapare_cols_for_sort, sql/dataframe.py:3176-3181): a truthy ascending
  # entry leaves the column untouched (so an explicit .desc() stays descending),
  # while a falsy entry forces a descending sort order.
  defp apply_ascending(col, asc) do
    if asc do
      # Leave explicit sort orders intact; only plain columns default to asc.
      normalize_sort_expr(col)
    else
      {:sort_order, sort_inner_expr(col), :desc, :nulls_last}
    end
  end

  # Extracts the inner (non-sort-order) expression from a column/name.
  defp sort_inner_expr(%Column{expr: {:sort_order, inner, _, _}}), do: inner
  defp sort_inner_expr(%Column{expr: e}), do: e
  defp sort_inner_expr(name) when is_binary(name), do: name_to_col_expr(name)
  defp sort_inner_expr(name) when is_atom(name), do: name_to_col_expr(name)

  defp sort_inner_expr(idx) when is_integer(idx) do
    raise ArgumentError,
          "integer sort keys are not supported; use a column name (string/atom) or Column expression, got: #{inspect(idx)}"
  end

  defp build_sort_exprs(columns, nil) do
    Enum.map(columns, &normalize_sort_expr/1)
  end

  defp build_sort_exprs(columns, asc) when is_boolean(asc) do
    Enum.map(columns, fn col -> apply_ascending(col, asc) end)
  end

  defp build_sort_exprs(columns, asc_list) when is_list(asc_list) do
    if length(asc_list) != length(columns) do
      raise ArgumentError,
            "ascending list length (#{length(asc_list)}) must match columns length (#{length(columns)})"
    end

    Enum.zip(columns, asc_list)
    |> Enum.map(fn {col, asc} ->
      asc = normalize_ascending_flag!(asc)
      apply_ascending(col, asc)
    end)
  end

  defp build_sort_exprs(_columns, other) do
    raise ArgumentError,
          "ascending must be a boolean, a list of booleans, or nil, got: #{inspect(other)}"
  end

  defp normalize_sample_seed!(nil), do: Random.long_seed()
  defp normalize_sample_seed!(seed) when is_integer(seed), do: seed

  defp normalize_sample_seed!(seed) do
    raise ArgumentError, "expected :seed to be an integer, got: #{inspect(seed)}"
  end

  defp normalize_with_replacement!(value) when is_boolean(value), do: value

  defp normalize_with_replacement!(value) do
    raise ArgumentError,
          "expected :with_replacement to be a boolean, got: #{inspect(value)}"
  end

  # PySpark performs no client-side upper-bound check; Scala Dataset.sample only
  # requires fraction >= 0 (over-sampling caps at all rows). Reject only negatives.
  defp validate_sample_fraction!(fraction, _with_replacement) when fraction >= 0.0, do: :ok

  defp validate_sample_fraction!(fraction, _with_replacement) do
    raise ArgumentError,
          "sample fraction must be >= 0, got: #{inspect(fraction)}"
  end

  defp fetch_non_neg_integer_option(opts, key, default) do
    case Keyword.get(opts, key, default) do
      value when is_integer(value) and value >= 0 ->
        {:ok, value}

      other ->
        {:error, "#{key} must be a non-negative integer, got: #{inspect(other)}"}
    end
  end

  defp fetch_optional_integer_option(opts, key) do
    case Keyword.get(opts, key, nil) do
      nil -> {:ok, nil}
      value when is_integer(value) -> {:ok, value}
      other -> {:error, "#{key} must be an integer, got: #{inspect(other)}"}
    end
  end

  defp fetch_boolean_option(opts, key, default) do
    case Keyword.get(opts, key, default) do
      value when is_boolean(value) -> {:ok, value}
      other -> {:error, "#{key} must be a boolean, got: #{inspect(other)}"}
    end
  end

  defp fetch_optional_boolean_option(opts, key) do
    case Keyword.get(opts, key, nil) do
      nil -> {:ok, nil}
      value when is_boolean(value) -> {:ok, value}
      other -> {:error, "#{key} must be a boolean, got: #{inspect(other)}"}
    end
  end

  defp normalize_show_truncate_option(opts) do
    case Keyword.get(opts, :truncate, 20) do
      true ->
        {:ok, 20}

      false ->
        {:ok, 0}

      value when is_integer(value) and value >= 0 ->
        {:ok, value}

      other ->
        {:error, ":truncate must be a non-negative integer or boolean, got: #{inspect(other)}"}
    end
  end

  defp normalize_storage_level_option(nil), do: {:ok, nil}
  defp normalize_storage_level_option(%Spark.Connect.StorageLevel{} = level), do: {:ok, level}

  defp normalize_storage_level_option(level) when is_atom(level) do
    case level do
      :none ->
        {:ok, %Spark.Connect.StorageLevel{}}

      # Values mirror pyspark/storagelevel.py StorageLevel(disk, memory,
      # off_heap, deserialized, replication). Every flag is set explicitly
      # so the preset semantics don't drift if proto defaults change.
      :disk_only ->
        {:ok,
         %Spark.Connect.StorageLevel{
           use_disk: true,
           use_memory: false,
           use_off_heap: false,
           deserialized: false,
           replication: 1
         }}

      :disk_only_2 ->
        {:ok,
         %Spark.Connect.StorageLevel{
           use_disk: true,
           use_memory: false,
           use_off_heap: false,
           deserialized: false,
           replication: 2
         }}

      :disk_only_3 ->
        {:ok,
         %Spark.Connect.StorageLevel{
           use_disk: true,
           use_memory: false,
           use_off_heap: false,
           deserialized: false,
           replication: 3
         }}

      :memory_only ->
        {:ok,
         %Spark.Connect.StorageLevel{
           use_disk: false,
           use_memory: true,
           use_off_heap: false,
           deserialized: false,
           replication: 1
         }}

      :memory_only_2 ->
        {:ok,
         %Spark.Connect.StorageLevel{
           use_disk: false,
           use_memory: true,
           use_off_heap: false,
           deserialized: false,
           replication: 2
         }}

      :memory_and_disk ->
        {:ok,
         %Spark.Connect.StorageLevel{
           use_disk: true,
           use_memory: true,
           use_off_heap: false,
           deserialized: false,
           replication: 1
         }}

      :memory_and_disk_2 ->
        {:ok,
         %Spark.Connect.StorageLevel{
           use_disk: true,
           use_memory: true,
           use_off_heap: false,
           deserialized: false,
           replication: 2
         }}

      :off_heap ->
        {:ok,
         %Spark.Connect.StorageLevel{
           use_disk: true,
           use_memory: true,
           use_off_heap: true,
           deserialized: false,
           replication: 1
         }}

      :memory_and_disk_deser ->
        {:ok,
         %Spark.Connect.StorageLevel{
           use_disk: true,
           use_memory: true,
           use_off_heap: false,
           deserialized: true,
           replication: 1
         }}

      _ ->
        {:error,
         ":storage_level must be a StorageLevel struct or supported atom, got: #{inspect(level)}"}
    end
  end

  defp normalize_storage_level_option(other) do
    {:error,
     ":storage_level must be a StorageLevel struct or supported atom, got: #{inspect(other)}"}
  end

  defp ensure_same_session!(%__MODULE__{session: left}, %__MODULE__{session: right}, _op)
       when left == right,
       do: :ok

  defp ensure_same_session!(%__MODULE__{}, %__MODULE__{}, op) do
    raise ArgumentError, "cannot #{op} DataFrames from different sessions"
  end

  defp normalize_join_on(nil), do: {nil, []}

  defp normalize_join_on(%Column{} = col), do: {col.expr, []}

  defp normalize_join_on(name) when is_binary(name) or is_atom(name) do
    {nil, [to_string(name)]}
  end

  defp normalize_join_on(columns) when is_list(columns) do
    cond do
      columns == [] ->
        {nil, []}

      Enum.all?(columns, &(is_binary(&1) or is_atom(&1))) ->
        {nil, Enum.map(columns, &to_string/1)}

      Enum.all?(columns, &match?(%Column{}, &1)) ->
        {combine_join_conditions(columns), []}

      true ->
        raise ArgumentError,
              "expected join keys as a column name, list of names, Column, or list of Column conditions"
    end
  end

  defp normalize_join_on(_other) do
    raise ArgumentError,
          "expected join keys as a column name, list of names, Column, or list of Column conditions"
  end

  defp combine_join_conditions([%Column{expr: first_expr} | rest]) do
    Enum.reduce(rest, first_expr, fn %Column{expr: expr}, acc ->
      {:fn, "and", [acc, expr], false}
    end)
  end

  defp normalize_join_type(join_type) do
    normalized = join_type_to_normalized_string(join_type)
    join_type_string_to_atom(normalized, join_type)
  end

  defp join_type_to_normalized_string(join_type) when is_atom(join_type) do
    join_type |> Atom.to_string() |> String.downcase() |> String.replace("_", "")
  end

  defp join_type_to_normalized_string(join_type) when is_binary(join_type) do
    join_type |> String.downcase() |> String.replace("_", "")
  end

  defp join_type_to_normalized_string(join_type) do
    raise ArgumentError,
          "invalid join type: #{inspect(join_type)}. Expected one of: :inner, :outer, :full, :full_outer, :left, :left_outer, :right, :right_outer, :semi, :left_semi, :anti, :left_anti, :cross"
  end

  defp join_type_string_to_atom(normalized, _original) when normalized in ["inner"], do: :inner

  defp join_type_string_to_atom(normalized, _original)
       when normalized in ["outer", "full", "fullouter"],
       do: :full

  defp join_type_string_to_atom(normalized, _original)
       when normalized in ["left", "leftouter"],
       do: :left

  defp join_type_string_to_atom(normalized, _original)
       when normalized in ["right", "rightouter"],
       do: :right

  defp join_type_string_to_atom(normalized, _original)
       when normalized in ["semi", "leftsemi"],
       do: :left_semi

  defp join_type_string_to_atom(normalized, _original)
       when normalized in ["anti", "leftanti"],
       do: :left_anti

  defp join_type_string_to_atom("cross", _original), do: :cross

  defp join_type_string_to_atom(_normalized, original) do
    raise ArgumentError, "invalid join type: #{inspect(original)}"
  end

  defp normalize_as_of_join_type(join_type) do
    case normalize_join_type(join_type) do
      type when type in [:inner, :left, :right, :full] ->
        Atom.to_string(type)

      _other ->
        raise ArgumentError,
              "invalid as_of_join :join_type: #{inspect(join_type)}. Expected one of: \"inner\", \"left\", \"right\", \"full\""
    end
  end

  defp normalize_nearest_by_join_type!(join_type)
       when is_atom(join_type) or is_binary(join_type) do
    normalized =
      join_type
      |> to_string()
      |> String.downcase()
      |> String.replace("_", "")
      |> String.replace(" ", "")

    case normalized do
      "inner" ->
        "inner"

      type when type in ["left", "leftouter"] ->
        "leftouter"

      _ ->
        raise ArgumentError,
              "invalid nearest_by_join :join_type: #{inspect(join_type)}. Expected :inner, :left, or :left_outer"
    end
  end

  defp normalize_nearest_by_join_type!(join_type) do
    raise ArgumentError,
          "invalid nearest_by_join :join_type: #{inspect(join_type)}. Expected :inner, :left, or :left_outer"
  end

  defp fetch_nearest_by_option!(opts, key) do
    case Keyword.fetch(opts, key) do
      {:ok, value} -> value
      :error -> raise ArgumentError, "nearest_by_join requires the #{inspect(key)} option"
    end
  end

  defp normalize_nearest_by_option!(value, option, allowed)
       when is_atom(value) or is_binary(value) do
    normalized = value |> to_string() |> String.downcase()

    if normalized in allowed do
      normalized
    else
      raise ArgumentError,
            "invalid nearest_by_join #{inspect(option)}: #{inspect(value)}. Expected one of: #{Enum.join(allowed, ", ")}"
    end
  end

  defp normalize_nearest_by_option!(value, option, allowed) do
    raise ArgumentError,
          "invalid nearest_by_join #{inspect(option)}: #{inspect(value)}. Expected one of: #{Enum.join(allowed, ", ")}"
  end

  defp normalize_as_of_direction(direction) when is_atom(direction) do
    direction |> Atom.to_string() |> normalize_as_of_direction()
  end

  defp normalize_as_of_direction(direction) when is_binary(direction) do
    normalized = String.downcase(direction)

    if normalized in ["backward", "forward", "nearest"] do
      normalized
    else
      raise ArgumentError,
            "invalid as_of_join :direction: #{inspect(direction)}. Expected one of: \"backward\", \"forward\", \"nearest\""
    end
  end

  defp normalize_as_of_direction(other) do
    raise ArgumentError,
          "expected :direction to be a string or atom, got: #{inspect(other)}"
  end
end
