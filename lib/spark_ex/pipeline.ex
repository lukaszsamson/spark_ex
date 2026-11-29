defmodule SparkEx.Pipeline do
  @moduledoc """
  Programmatic Spark Declarative Pipelines (SDP).

  A pipeline is a *dataflow graph* held by the Spark Connect server for the
  lifetime of the session. You create a graph, register its outputs (streaming
  tables, materialized views, temporary views, sinks) and the flows that feed
  them, and then start a run. The server resolves the graph, orders the flows
  by their dependencies and reports progress as a stream of events.

  Requires Spark 4.1 or newer. Auto CDC flows need Spark 4.2, and SCD type 2
  with the `track_history_*` options needs Spark 4.3.

  ## Example

      import SparkEx.Functions, only: [expr: 1]
      alias SparkEx.{DataFrame, Pipeline, Reader}

      {:ok, pipeline} = Pipeline.create(session, storage: "file:///tmp/demo_pipeline")

      :ok = Pipeline.materialized_view(pipeline, "numbers", SparkEx.range(session, 100))

      evens = session |> Reader.table("numbers") |> DataFrame.filter(expr("id % 2 = 0"))
      :ok = Pipeline.materialized_view(pipeline, "evens", evens, comment: "even ids")

      :ok = Pipeline.sql(pipeline, "CREATE MATERIALIZED VIEW total AS SELECT count(*) AS n FROM evens")

      {:ok, _events} = Pipeline.run(pipeline, on_event: &IO.puts(&1.message))
      :ok = Pipeline.drop(pipeline)

  ## One run per graph

  The server lets a graph be started once: a second `run/2` or `stream_run/2`
  on the same graph, including after a dry run, fails. Create a new graph and
  define its elements again for each run. State lives in the catalog tables
  and the storage location, not in the graph.

  ## Definitions are eager

  Every definition function sends one command (two for a dataset defined
  together with its query) and returns `:ok` or `{:error, reason}`, so the
  server's validation errors surface where the element is defined. The graph
  itself is only resolved when a run starts, so elements may be registered in
  any order.

  DataFrames passed as queries are sent as unresolved plans. They may read
  other datasets of the same pipeline by name (`SparkEx.Reader.table/2`,
  `SparkEx.StreamReader.table/2`, `SparkEx.sql/2`). Do not call actions or
  `SparkEx.DataFrame.schema/1` on such a DataFrame before the run: the dataset
  it reads does not exist yet.

  ## Session side effects

  Creating a graph sets the session's current catalog and database to the
  graph defaults, exactly as the server does for PySpark.

  ## Not supported

  The `spark-pipelines` command line tool and its project spec files, one-time
  (`once`) flows, and the query-function execution signal stream are not part
  of this API. See the Declarative Pipelines guide for details.
  """

  alias SparkEx.{Column, DataFrame, Session}
  alias SparkEx.Pipeline.Event
  alias Spark.Connect.{ExecutePlanResponse, PipelineCommandResult}

  @enforce_keys [:session, :graph_id]
  defstruct [:session, :graph_id, :storage]

  @type t :: %__MODULE__{
          session: GenServer.server(),
          graph_id: String.t(),
          storage: String.t() | nil
        }

  @type conf :: %{optional(String.t() | atom()) => term()} | keyword()
  @type column_ref :: String.t() | Column.t()
  @type schema :: String.t() | SparkEx.Types.struct_type() | SparkEx.Types.data_type_proto()

  @create_opts [:default_catalog, :default_database, :sql_conf, :storage]
  @table_opts [
    :comment,
    :table_properties,
    :partition_cols,
    :cluster_by,
    :schema,
    :format,
    :spark_conf
  ]
  @auto_cdc_opts [
    :keys,
    :sequence_by,
    :apply_as_deletes,
    :column_list,
    :except_column_list,
    :stored_as_scd_type,
    :track_history_column_list,
    :track_history_except_column_list,
    :name,
    :spark_conf
  ]
  @run_opts [:dry, :full_refresh, :full_refresh_all, :refresh, :storage, :on_event, :timeout]

  # ── Graph lifecycle ──

  @doc """
  Creates a dataflow graph on the session.

  ## Options

    * `:default_catalog` - catalog for unqualified dataset names (default: the
      session's current catalog)
    * `:default_database` - database for unqualified dataset names (default:
      the session's current database)
    * `:sql_conf` - SQL configuration applied to every flow of the graph
    * `:storage` - default storage location for runs (see `run/2`)
  """
  @spec create(GenServer.server(), keyword()) :: {:ok, t()} | {:error, term()}
  def create(session, opts \\ []) do
    validate_opts!(opts, @create_opts, "create/2")
    storage = optional_string!(opts, :storage)

    command =
      {:create_dataflow_graph,
       [
         default_catalog: optional_string!(opts, :default_catalog),
         default_database: optional_string!(opts, :default_database),
         sql_conf: conf!(opts, :sql_conf)
       ]}

    case Session.execute_command_with_result(session, {:pipeline, command}) do
      {:ok,
       {:pipeline,
        %PipelineCommandResult{
          result_type: {:create_dataflow_graph_result, %{dataflow_graph_id: graph_id}}
        }}}
      when is_binary(graph_id) ->
        {:ok, %__MODULE__{session: session, graph_id: graph_id, storage: storage}}

      {:ok, other} ->
        {:error, {:unexpected_pipeline_result, other}}

      {:error, _} = error ->
        error
    end
  end

  @doc """
  Drops the dataflow graph and stops any flows still running for it.
  """
  @spec drop(t()) :: :ok | {:error, term()}
  def drop(%__MODULE__{} = pipeline) do
    execute(pipeline, {:drop_dataflow_graph, pipeline.graph_id})
  end

  # ── Outputs ──

  @doc """
  Defines a streaming table.

  Without `:query` the table has no flow of its own; feed it with
  `append_flow/4` or `auto_cdc_flow/4`. With `:query` (a streaming
  `SparkEx.DataFrame`) a flow named like the table is defined as well.

  ## Options

    * `:query` - streaming DataFrame that populates the table
    * `:comment` - table description
    * `:table_properties` - map of table properties
    * `:partition_cols` - partition column names
    * `:cluster_by` - clustering column names
    * `:schema` - DDL string, `SparkEx.Types` struct type or `DataType` proto;
      inferred from the flows when omitted
    * `:format` - table format, for example `"parquet"`
    * `:spark_conf` - SQL configuration for the `:query` flow
  """
  @spec streaming_table(t(), String.t(), keyword()) :: :ok | {:error, term()}
  def streaming_table(%__MODULE__{} = pipeline, name, opts \\ []) when is_binary(name) do
    validate_opts!(opts, [:query | @table_opts], "streaming_table/3")

    case Keyword.get(opts, :query) do
      nil ->
        if Keyword.has_key?(opts, :spark_conf) do
          raise ArgumentError, ":spark_conf applies to the :query flow; pass :query as well"
        end

        define_output(pipeline, name, :table, table_details!(opts))

      %DataFrame{} = df ->
        define_dataset(pipeline, name, :table, table_details!(opts), df, opts)

      other ->
        raise ArgumentError, ":query must be a SparkEx.DataFrame, got: #{inspect(other)}"
    end
  end

  @doc """
  Defines a materialized view computed from a batch DataFrame.

  Accepts the table options of `streaming_table/3` (except `:query`).
  """
  @spec materialized_view(t(), String.t(), DataFrame.t(), keyword()) :: :ok | {:error, term()}
  def materialized_view(%__MODULE__{} = pipeline, name, %DataFrame{} = df, opts \\ [])
      when is_binary(name) do
    validate_opts!(opts, @table_opts, "materialized_view/4")
    define_dataset(pipeline, name, :materialized_view, table_details!(opts), df, opts)
  end

  @doc """
  Defines a temporary view, visible only to other elements of the pipeline.

  The name must be a single-part identifier.

  ## Options

    * `:comment` - view description
    * `:spark_conf` - SQL configuration for the view's flow
  """
  @spec temporary_view(t(), String.t(), DataFrame.t(), keyword()) :: :ok | {:error, term()}
  def temporary_view(%__MODULE__{} = pipeline, name, %DataFrame{} = df, opts \\ [])
      when is_binary(name) do
    validate_opts!(opts, [:comment, :spark_conf], "temporary_view/4")
    details = [comment: optional_string!(opts, :comment)]
    define_dataset(pipeline, name, :temporary_view, details, df, opts)
  end

  @doc """
  Defines a sink: a streaming write target that is not published to the catalog.

  Feed it with `append_flow/4`.

  ## Options

    * `:options` - streaming write options for the sink format
  """
  @spec sink(t(), String.t(), String.t(), keyword()) :: :ok | {:error, term()}
  def sink(%__MODULE__{} = pipeline, name, format, opts \\ [])
      when is_binary(name) and is_binary(format) do
    validate_opts!(opts, [:options], "sink/4")
    define_output(pipeline, name, :sink, format: format, options: conf!(opts, :options))
  end

  # ── Flows ──

  @doc """
  Defines a flow that appends the DataFrame to an existing target (a streaming
  table or a sink).

  ## Options

    * `:name` - flow name, a single-part identifier (default: the target name)
    * `:spark_conf` - SQL configuration set while the flow runs
  """
  @spec append_flow(t(), String.t(), DataFrame.t(), keyword()) :: :ok | {:error, term()}
  def append_flow(%__MODULE__{} = pipeline, target, %DataFrame{} = df, opts \\ [])
      when is_binary(target) do
    validate_opts!(opts, [:name, :spark_conf], "append_flow/4")
    name = optional_string!(opts, :name) || target
    define_flow(pipeline, name, target, {:relation, df.plan}, opts)
  end

  @doc """
  Defines an Auto CDC flow that applies change events from `source` to the
  streaming table `target`.

  `target` must be defined with `streaming_table/3` (without `:query`), and
  `source` names a streaming dataset carrying the change events. Requires
  Spark 4.2.

  ## Options

    * `:keys` (required) - columns identifying a row, as names or
      `SparkEx.Column`s without qualifiers
    * `:sequence_by` (required) - ordering expression, as SQL text or a column
    * `:apply_as_deletes` - boolean expression marking delete events, as SQL
      text or a column
    * `:column_list` / `:except_column_list` - columns to include in, or
      exclude from, the target (mutually exclusive)
    * `:stored_as_scd_type` - `1` or `2` (server default: 1). Type 2 needs
      Spark 4.3 and a target table format with row-level operations.
    * `:track_history_column_list` / `:track_history_except_column_list` -
      SCD type 2 only: columns whose change opens a new history record, or
      columns excluded from history tracking (mutually exclusive)
    * `:name` - flow name (default: the target name)
    * `:spark_conf` - SQL configuration set while the flow runs
  """
  @spec auto_cdc_flow(t(), String.t(), String.t(), keyword()) :: :ok | {:error, term()}
  def auto_cdc_flow(%__MODULE__{} = pipeline, target, source, opts)
      when is_binary(target) and is_binary(source) and is_list(opts) do
    validate_opts!(opts, @auto_cdc_opts, "auto_cdc_flow/4")
    name = optional_string!(opts, :name) || target
    define_flow(pipeline, name, target, {:auto_cdc, source, auto_cdc_details!(opts)}, opts)
  end

  # ── SQL ──

  @doc """
  Registers the datasets and flows defined by SQL text, for example
  `CREATE MATERIALIZED VIEW ... AS SELECT ...` or
  `CREATE STREAMING TABLE ... AS SELECT ... FROM STREAM ...`.

  ## Options

    * `:file_path` - name reported in server errors for this text
      (default: `"<inline>.sql"`)
  """
  @spec sql(t(), String.t(), keyword()) :: :ok | {:error, term()}
  def sql(%__MODULE__{} = pipeline, sql_text, opts \\ []) when is_binary(sql_text) do
    validate_opts!(opts, [:file_path], "sql/3")
    file_path = optional_string!(opts, :file_path) || "<inline>.sql"
    execute(pipeline, {:define_sql_graph_elements, pipeline.graph_id, sql_text, file_path})
  end

  @doc """
  Reads a local SQL file and registers its datasets and flows.

  The file is read by the client; the server never opens the path.
  """
  @spec sql_file(t(), Path.t()) :: :ok | {:error, term()}
  def sql_file(%__MODULE__{} = pipeline, path) do
    path = IO.chardata_to_string(path)

    case File.read(path) do
      {:ok, sql_text} -> sql(pipeline, sql_text, file_path: path)
      {:error, reason} -> {:error, {:file_error, path, reason}}
    end
  end

  # ── Runs ──

  @doc """
  Runs the pipeline and blocks until the run ends.

  Returns `{:ok, events}` with every `SparkEx.Pipeline.Event` in arrival
  order, or `{:error, reason}` if the run could not start or failed.

  ## Options

    * `:dry` - only validate the graph, do not execute any flow (default: `false`)
    * `:full_refresh` - datasets to reset and recompute
    * `:full_refresh_all` - reset and recompute every dataset (default: `false`)
    * `:refresh` - datasets to update; when no selection is given every
      dataset is updated
    * `:storage` - location for checkpoints and run metadata, as a URI the
      server can write to (for example `"file:///var/pipelines/demo"`).
      Required by the server; defaults to the `:storage` given to `create/2`.
    * `:on_event` - 1-arity function called with each event as it arrives
    * `:timeout` - call timeout in milliseconds
  """
  @spec run(t(), keyword()) :: {:ok, [Event.t()]} | {:error, term()}
  def run(%__MODULE__{} = pipeline, opts \\ []) do
    on_event = Keyword.get(opts, :on_event, fn _event -> :ok end)

    unless is_function(on_event, 1) do
      raise ArgumentError, ":on_event must be a 1-arity function, got: #{inspect(on_event)}"
    end

    with {:ok, stream} <- stream_run(pipeline, Keyword.delete(opts, :on_event)) do
      stream
      |> Enum.reduce_while({:ok, []}, fn
        {:ok, event}, {:ok, events} ->
          on_event.(event)
          {:cont, {:ok, [event | events]}}

        {:error, _} = error, _acc ->
          {:halt, error}
      end)
      |> case do
        {:ok, events} -> {:ok, Enum.reverse(events)}
        {:error, _} = error -> error
      end
    end
  end

  @doc """
  Starts a run and returns its events as a lazy stream.

  The stream yields `{:ok, %SparkEx.Pipeline.Event{}}` for every event and a
  final `{:error, reason}` if the run fails. It ends when the run ends. The run
  starts as soon as this function returns; enumerate the stream from the
  process that called it, and halt the enumeration to release the execution.

  Accepts the options of `run/2` except `:on_event`.
  """
  @spec stream_run(t(), keyword()) :: {:ok, Enumerable.t()} | {:error, term()}
  def stream_run(%__MODULE__{} = pipeline, opts \\ []) do
    validate_opts!(opts, @run_opts -- [:on_event], "stream_run/2")
    command = {:start_run, pipeline.graph_id, run_details!(pipeline, opts)}
    call_opts = Keyword.take(opts, [:timeout])

    with {:ok, responses} <-
           Session.execute_command_stream(pipeline.session, {:pipeline, command}, call_opts) do
      {:ok, Stream.flat_map(responses, &decode_run_response/1)}
    end
  end

  # ── Command helpers ──

  defp define_dataset(pipeline, name, output_type, details, df, opts) do
    with :ok <- define_output(pipeline, name, output_type, details) do
      define_flow(pipeline, name, name, {:relation, df.plan}, opts)
    end
  end

  defp define_output(pipeline, name, output_type, details) do
    execute(pipeline, {:define_output, pipeline.graph_id, name, output_type, details})
  end

  defp define_flow(pipeline, name, target, details, opts) do
    flow_opts = [sql_conf: conf!(opts, :spark_conf)]
    execute(pipeline, {:define_flow, pipeline.graph_id, name, target, details, flow_opts})
  end

  defp execute(%__MODULE__{session: session}, command) do
    Session.execute_command(session, {:pipeline, command})
  end

  defp decode_run_response(
         {:ok, %ExecutePlanResponse{response_type: {:pipeline_event_result, %{event: event}}}}
       )
       when not is_nil(event),
       do: [{:ok, Event.from_proto(event)}]

  defp decode_run_response({:ok, _other}), do: []
  defp decode_run_response({:error, _} = error), do: [error]

  # ── Option validation ──

  defp table_details!(opts) do
    [
      comment: optional_string!(opts, :comment),
      table_properties: conf!(opts, :table_properties),
      partition_cols: string_list!(opts, :partition_cols),
      cluster_by: string_list!(opts, :cluster_by),
      schema: schema!(Keyword.get(opts, :schema)),
      format: optional_string!(opts, :format)
    ]
  end

  defp auto_cdc_details!(opts) do
    keys = column_list!(opts, :keys)
    if keys == [], do: raise(ArgumentError, ":keys must name at least one column")

    sequence_by =
      case Keyword.fetch(opts, :sequence_by) do
        {:ok, value} -> sql_expr!(:sequence_by, value)
        :error -> raise ArgumentError, ":sequence_by is required"
      end

    apply_as_deletes =
      case Keyword.get(opts, :apply_as_deletes) do
        nil -> nil
        value -> sql_expr!(:apply_as_deletes, value)
      end

    scd_type = scd_type!(Keyword.get(opts, :stored_as_scd_type))
    column_list = column_list!(opts, :column_list)
    except_column_list = column_list!(opts, :except_column_list)
    track = column_list!(opts, :track_history_column_list)
    track_except = column_list!(opts, :track_history_except_column_list)

    reject_both!(:column_list, column_list, :except_column_list, except_column_list)

    reject_both!(
      :track_history_column_list,
      track,
      :track_history_except_column_list,
      track_except
    )

    if scd_type != 2 and (track != [] or track_except != []) do
      raise ArgumentError,
            ":track_history_column_list and :track_history_except_column_list " <>
              "require stored_as_scd_type: 2"
    end

    [
      keys: keys,
      sequence_by: sequence_by,
      apply_as_deletes: apply_as_deletes,
      column_list: column_list,
      except_column_list: except_column_list,
      stored_as_scd_type: scd_type,
      track_history_column_list: track,
      track_history_except_column_list: track_except
    ]
  end

  defp run_details!(pipeline, opts) do
    full_refresh = string_list!(opts, :full_refresh)
    refresh = string_list!(opts, :refresh)
    full_refresh_all = boolean!(opts, :full_refresh_all)
    storage = optional_string!(opts, :storage) || pipeline.storage

    if storage in [nil, ""] do
      raise ArgumentError,
            "a pipeline run needs a storage location: pass :storage to run/2 or create/2"
    end

    if full_refresh_all and (full_refresh != [] or refresh != []) do
      raise ArgumentError, ":full_refresh_all cannot be combined with :full_refresh or :refresh"
    end

    case Enum.filter(full_refresh, &(&1 in refresh)) do
      [] ->
        :ok

      overlap ->
        raise ArgumentError,
              "datasets cannot be in both :refresh and :full_refresh: #{inspect(overlap)}"
    end

    [
      dry: boolean!(opts, :dry),
      full_refresh: full_refresh,
      full_refresh_all: full_refresh_all,
      refresh: refresh,
      storage: storage
    ]
  end

  defp validate_opts!(opts, allowed, function) do
    unless Keyword.keyword?(opts) do
      raise ArgumentError, "#{function} options must be a keyword list, got: #{inspect(opts)}"
    end

    case Keyword.keys(opts) -- allowed do
      [] -> :ok
      unknown -> raise ArgumentError, "unknown option(s) for #{function}: #{inspect(unknown)}"
    end
  end

  defp optional_string!(opts, key) do
    case Keyword.get(opts, key) do
      nil -> nil
      value when is_binary(value) -> value
      other -> raise ArgumentError, "#{inspect(key)} must be a string, got: #{inspect(other)}"
    end
  end

  defp boolean!(opts, key) do
    case Keyword.get(opts, key, false) do
      value when is_boolean(value) -> value
      other -> raise ArgumentError, "#{inspect(key)} must be a boolean, got: #{inspect(other)}"
    end
  end

  defp string_list!(opts, key) do
    value = Keyword.get(opts, key) || []

    if is_list(value) and Enum.all?(value, &is_binary/1) do
      value
    else
      raise ArgumentError, "#{inspect(key)} must be a list of strings, got: #{inspect(value)}"
    end
  end

  defp conf!(opts, key) do
    case Keyword.get(opts, key) do
      nil ->
        %{}

      conf when is_map(conf) and not is_struct(conf) ->
        conf

      conf when is_list(conf) ->
        if Enum.all?(conf, &match?({_key, _value}, &1)) do
          Map.new(conf)
        else
          raise ArgumentError, "#{inspect(key)} must be a map or keyword list"
        end

      other ->
        raise ArgumentError,
              "#{inspect(key)} must be a map or keyword list, got: #{inspect(other)}"
    end
  end

  defp schema!(nil), do: nil
  defp schema!(ddl) when is_binary(ddl), do: ddl
  defp schema!({:struct, _} = struct_type), do: struct_type
  defp schema!(%Spark.Connect.DataType{} = data_type), do: data_type

  defp schema!(other) do
    raise ArgumentError,
          ":schema must be a DDL string, a SparkEx.Types struct type or a DataType, " <>
            "got: #{inspect(other)}"
  end

  defp column_list!(opts, key) do
    case Keyword.get(opts, key) do
      nil ->
        []

      columns when is_list(columns) ->
        Enum.map(columns, &column!(key, &1))

      other ->
        raise ArgumentError,
              "#{inspect(key)} must be a list of column names or SparkEx.Column structs, " <>
                "got: #{inspect(other)}"
    end
  end

  defp column!(_key, name) when is_binary(name), do: {:col, name}
  defp column!(_key, %Column{expr: expr}), do: expr

  defp column!(key, other) do
    raise ArgumentError,
          "#{inspect(key)} entries must be column names or SparkEx.Column structs, " <>
            "got: #{inspect(other)}"
  end

  defp sql_expr!(_key, sql) when is_binary(sql), do: {:expr, sql}
  defp sql_expr!(_key, %Column{expr: expr}), do: expr

  defp sql_expr!(key, other) do
    raise ArgumentError,
          "#{inspect(key)} must be a SQL expression string or a SparkEx.Column, " <>
            "got: #{inspect(other)}"
  end

  defp scd_type!(nil), do: nil
  defp scd_type!(type) when type in [1, 2], do: type
  defp scd_type!("1"), do: 1
  defp scd_type!("2"), do: 2

  defp scd_type!(other) do
    raise ArgumentError, ":stored_as_scd_type must be 1 or 2, got: #{inspect(other)}"
  end

  defp reject_both!(_include_key, [], _except_key, _except), do: :ok
  defp reject_both!(_include_key, _include, _except_key, []), do: :ok

  defp reject_both!(include_key, _include, except_key, _except) do
    raise ArgumentError,
          "#{inspect(include_key)} and #{inspect(except_key)} cannot be set together"
  end
end
