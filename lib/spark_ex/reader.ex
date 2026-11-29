defmodule SparkEx.Reader do
  @moduledoc """
  Data source reader APIs for creating DataFrames from external sources.

  ## Examples

      df = SparkEx.Reader.table(session, "catalog.db.my_table")
      df = SparkEx.Reader.parquet(session, "/data/events.parquet")
      df = SparkEx.Reader.csv(session, "/data/users.csv", header: true, infer_schema: true)
      df = SparkEx.Reader.json(session, "/data/logs.json")
  """

  alias SparkEx.DataFrame

  defstruct [
    :session,
    :format,
    :schema,
    options: %{}
  ]

  @type t :: %__MODULE__{
          session: GenServer.server(),
          format: String.t() | nil,
          schema:
            String.t() | SparkEx.Types.struct_type() | SparkEx.Types.data_type_proto() | nil,
          options: %{String.t() => String.t()}
        }

  @doc """
  Creates a stateful reader builder.

  Mirrors PySpark's `spark.read` builder style.
  """
  @spec new(GenServer.server()) :: t()
  def new(session), do: %__MODULE__{session: session}

  @doc """
  Sets the source format for a reader builder.
  """
  @spec format(t(), String.t()) :: t()
  def format(%__MODULE__{} = reader, source) when is_binary(source) do
    %{reader | format: source}
  end

  @doc """
  Sets the schema for a reader builder.

  Accepts either a DDL string, a struct type from `SparkEx.Types`,
  or a Spark Connect DataType protobuf struct.

  ## Examples

      reader |> Reader.schema("id LONG, name STRING")
      reader |> Reader.schema(SparkEx.Types.struct_type([
        SparkEx.Types.struct_field("id", :long),
        SparkEx.Types.struct_field("name", :string)
      ]))
  """
  @spec schema(t(), String.t() | SparkEx.Types.struct_type() | SparkEx.Types.data_type_proto()) ::
          t()
  def schema(%__MODULE__{} = reader, schema_ddl) when is_binary(schema_ddl) do
    %{reader | schema: schema_ddl}
  end

  def schema(%__MODULE__{} = reader, {:struct, _} = struct_type) do
    %{reader | schema: struct_type}
  end

  def schema(%__MODULE__{} = reader, %Spark.Connect.DataType{} = schema) do
    %{reader | schema: schema}
  end

  @doc """
  Sets a single option on a reader builder. A `nil` value removes the key,
  so `nil` is never sent to the server (the option falls back to its default).
  """
  @spec option(t(), String.t(), term()) :: t()
  def option(%__MODULE__{} = reader, key, nil) when is_binary(key) or is_atom(key) do
    %{reader | options: Map.delete(reader.options, normalize_option_key(key))}
  end

  def option(%__MODULE__{} = reader, key, value) when is_binary(key) or is_atom(key) do
    %{
      reader
      | options: Map.put(reader.options, normalize_option_key(key), normalize_option_value(value))
    }
  end

  @doc """
  Merges options into a reader builder. Entries whose value is `nil`
  remove the key.
  """
  @spec options(t(), map() | keyword()) :: t()
  def options(%__MODULE__{} = reader, opts) when is_map(opts) or is_list(opts) do
    # Collapse to a map first so duplicate keys resolve via last-wins semantics.
    pairs = if is_map(opts), do: opts, else: Enum.into(opts, %{})

    {drops, sets} =
      Enum.reduce(pairs, {[], []}, fn {k, v}, {drops, sets} ->
        key = normalize_option_key(k)
        if is_nil(v), do: {[key | drops], sets}, else: {drops, [{key, v} | sets]}
      end)

    new_options =
      reader.options
      |> Map.drop(drops)
      |> Map.merge(normalize_options(Map.new(sets)))

    %{reader | options: new_options}
  end

  @doc """
  Loads data from the configured source using reader builder state.
  """
  @spec load(t()) :: DataFrame.t()
  @spec load(t(), String.t() | [String.t()] | nil | keyword()) :: DataFrame.t()
  @spec load(t(), String.t() | [String.t()] | nil | keyword(), keyword()) :: DataFrame.t()
  def load(%__MODULE__{} = reader), do: load(reader, [], [])
  def load(%__MODULE__{} = reader, paths_or_opts), do: load(reader, paths_or_opts, [])

  @spec load(GenServer.server(), String.t()) :: DataFrame.t()
  @spec load(GenServer.server(), String.t(), String.t() | [String.t()] | keyword()) ::
          DataFrame.t()
  @spec load(GenServer.server(), String.t(), String.t() | [String.t()], keyword()) ::
          DataFrame.t()
  def load(session, format) when not is_struct(session, __MODULE__) and is_binary(format),
    do: load(session, format, [], [])

  def load(%__MODULE__{} = reader, paths_or_opts, opts) when is_binary(paths_or_opts) do
    load_from_builder(reader, [paths_or_opts], opts)
  end

  def load(%__MODULE__{} = reader, nil, opts) do
    load_from_builder(reader, [], opts)
  end

  def load(%__MODULE__{} = reader, paths_or_opts, opts) when is_list(paths_or_opts) do
    if Keyword.keyword?(paths_or_opts) and paths_or_opts != [] do
      load_from_builder(reader, [], paths_or_opts)
    else
      load_from_builder(reader, paths_or_opts, opts)
    end
  end

  def load(session, format, paths_or_opts)
      when not is_struct(session, __MODULE__) and is_binary(format) do
    load(session, format, paths_or_opts, [])
  end

  def load(session, format, paths_or_opts, opts)
      when not is_struct(session, __MODULE__) and is_binary(format) and is_binary(paths_or_opts) do
    data_source(session, format, [paths_or_opts], opts)
  end

  def load(session, format, paths_or_opts, opts)
      when not is_struct(session, __MODULE__) and is_binary(format) and is_list(paths_or_opts) do
    if Keyword.keyword?(paths_or_opts) and paths_or_opts != [] do
      # Called as load(session, format, opts) — keyword list is opts, not paths
      data_source(session, format, [], paths_or_opts)
    else
      data_source(session, format, paths_or_opts, opts)
    end
  end

  @doc """
  Reads a table from the catalog using reader builder options.
  """
  @spec table(t(), String.t()) :: DataFrame.t()
  def table(%__MODULE__{} = reader, table_name) when is_binary(table_name) do
    DataFrame.new(reader.session, {:read_named_table, table_name, reader.options})
  end

  @spec table(GenServer.server(), String.t()) :: DataFrame.t()
  def table(session, table_name)
      when not is_struct(session, __MODULE__) and is_binary(table_name) do
    table(session, table_name, [])
  end

  @doc """
  Creates a DataFrame from a named table (catalog table).

  ## Options

  - `:options` — map of string options (default: `%{}`)

  ## Examples

      df = SparkEx.Reader.table(session, "my_database.my_table")
  """
  @spec table(GenServer.server(), String.t(), keyword()) :: DataFrame.t()
  def table(%__MODULE__{} = reader, table_name, []) when is_binary(table_name) do
    table(reader, table_name)
  end

  def table(%__MODULE__{}, table_name, opts) when is_binary(table_name) do
    raise ArgumentError,
          "Reader.table/3 with a %SparkEx.Reader{} builder does not accept call-time " <>
            "options; set them with Reader.options/2 and call Reader.table/2 instead. Got: " <>
            inspect(opts)
  end

  def table(session, table_name, opts)
      when not is_struct(session, __MODULE__) and is_binary(table_name) do
    options = merge_source_options(opts, [])
    DataFrame.new(session, {:read_named_table, table_name, options})
  end

  @doc """
  Reads a batch change feed from a Data Source V2 table.

  The table catalog must implement change-log loading (Spark 4.2+). Reader
  options select version or timestamp bounds and CDC behavior. User schemas are
  rejected because the provider defines the change-feed schema.
  """
  @spec changes(t(), String.t()) :: DataFrame.t()
  def changes(%__MODULE__{schema: schema}, _table_name) when not is_nil(schema) do
    raise ArgumentError, "user-specified schema is not supported with changes/2"
  end

  def changes(%__MODULE__{} = reader, table_name) when is_binary(table_name) do
    if String.trim(table_name) == "" do
      raise ArgumentError, "table name must not be empty or blank"
    end

    DataFrame.new(reader.session, {:relation_changes, table_name, reader.options, false})
  end

  @doc """
  Creates a DataFrame by reading Parquet file(s).

  ## Options

  - `:schema` — optional schema string (e.g. `"id INT, name STRING"`)
  - `:options` — map of Parquet reader options (default: `%{}`)

  ## Examples

      df = SparkEx.Reader.parquet(session, "/data/events.parquet")
      df = SparkEx.Reader.parquet(session, ["/data/part1.parquet", "/data/part2.parquet"])
  """
  @spec parquet(GenServer.server() | t(), String.t() | [String.t()], keyword()) :: DataFrame.t()
  def parquet(session, paths, opts \\ [])

  def parquet(%__MODULE__{} = reader, paths, opts) when not is_struct(paths, DataFrame) do
    load_from_builder_as(reader, "parquet", paths, opts)
  end

  def parquet(session, paths, opts) do
    data_source(session, "parquet", paths, opts)
  end

  @doc """
  Creates a DataFrame by reading CSV file(s).

  ## Options

  - `:schema` — optional schema string
  - `:header` — whether the CSV has a header row (maps to `"header"` option)
  - `:infer_schema` — whether to infer the schema (maps to `"inferSchema"` option)
  - `:separator` — field separator (maps to `"sep"` option)
  - `:options` — map of additional CSV reader options

  ## Examples

      df = SparkEx.Reader.csv(session, "/data/users.csv", header: true, infer_schema: true)
  """
  @spec csv(GenServer.server() | t(), String.t() | [String.t()] | DataFrame.t(), keyword()) ::
          DataFrame.t()
  def csv(session, paths, opts \\ []) do
    {csv_opts, rest} = Keyword.split(opts, [:header, :infer_schema, :separator, :sep])

    # :header/:infer_schema/:sep normalize to "header"/"inferSchema"/"sep" through
    # the shared key normalizer, so they can simply ride along as top-level
    # keywords and get the standard duplicate check against :options.
    opts = Keyword.merge(rest, reconcile_csv_separator(csv_opts))

    cond do
      match?(%DataFrame{}, paths) -> parse_data_frame(session, paths, :csv, opts)
      match?(%__MODULE__{}, session) -> load_from_builder_as(session, "csv", paths, opts)
      true -> data_source(session, "csv", paths, opts)
    end
  end

  # `:separator` is a SparkEx-only alias for PySpark's `sep`. Compare the
  # pre-normalization values so passing both with the same value is fine.
  defp reconcile_csv_separator(csv_opts) do
    # nil means "not given" everywhere else in the API, so drop nils first.
    csv_opts = Enum.reject(csv_opts, fn {_k, v} -> is_nil(v) end)
    sep = Keyword.get(csv_opts, :sep)
    separator = Keyword.get(csv_opts, :separator)

    cond do
      Keyword.has_key?(csv_opts, :sep) and Keyword.has_key?(csv_opts, :separator) and
          sep != separator ->
        raise ArgumentError,
              "csv reader received conflicting :sep and :separator options " <>
                "(#{inspect(sep)} vs #{inspect(separator)}); pass only :sep"

      Keyword.has_key?(csv_opts, :separator) ->
        csv_opts |> Keyword.delete(:separator) |> Keyword.put_new(:sep, separator)

      true ->
        csv_opts
    end
  end

  @doc """
  Creates a DataFrame by reading JSON file(s).

  ## Options

  - `:schema` — optional schema string
  - `:options` — map of JSON reader options

  ## Examples

      df = SparkEx.Reader.json(session, "/data/logs.json")
  """
  @spec json(GenServer.server() | t(), String.t() | [String.t()] | DataFrame.t(), keyword()) ::
          DataFrame.t()
  def json(session, paths, opts \\ []) do
    cond do
      match?(%DataFrame{}, paths) -> parse_data_frame(session, paths, :json, opts)
      match?(%__MODULE__{}, session) -> load_from_builder_as(session, "json", paths, opts)
      true -> data_source(session, "json", paths, opts)
    end
  end

  @doc """
  Creates a DataFrame by reading text file(s).

  Each line becomes a row with a single `value` column.

  ## Options

  - `:options` — map of text reader options

  ## Examples

      df = SparkEx.Reader.text(session, "/data/lines.txt")
  """
  @spec text(GenServer.server() | t(), String.t() | [String.t()], keyword()) :: DataFrame.t()
  def text(session, paths, opts \\ [])

  def text(%__MODULE__{} = reader, paths, opts) when not is_struct(paths, DataFrame) do
    load_from_builder_as(reader, "text", paths, opts)
  end

  def text(session, paths, opts) do
    data_source(session, "text", paths, opts)
  end

  @doc """
  Creates a DataFrame by reading ORC file(s).

  ## Options

  - `:schema` — optional schema string
  - `:options` — map of ORC reader options

  ## Examples

      df = SparkEx.Reader.orc(session, "/data/events.orc")
  """
  @spec orc(GenServer.server() | t(), String.t() | [String.t()], keyword()) :: DataFrame.t()
  def orc(session, paths, opts \\ [])

  def orc(%__MODULE__{} = reader, paths, opts) when not is_struct(paths, DataFrame) do
    load_from_builder_as(reader, "orc", paths, opts)
  end

  def orc(session, paths, opts) do
    data_source(session, "orc", paths, opts)
  end

  @doc """
  Creates a DataFrame by reading Avro file(s).

  ## Options

  - `:schema` — optional schema string
  - `:options` — map of Avro reader options
  """
  @spec avro(GenServer.server() | t(), String.t() | [String.t()], keyword()) :: DataFrame.t()
  def avro(session, paths, opts \\ [])

  def avro(%__MODULE__{} = reader, paths, opts) when not is_struct(paths, DataFrame) do
    load_from_builder_as(reader, "avro", paths, opts)
  end

  def avro(session, paths, opts) do
    data_source(session, "avro", paths, opts)
  end

  @doc """
  Creates a DataFrame by reading XML file(s).

  ## Options

  - `:schema` — optional schema string
  - `:options` — map of XML reader options
  """
  @spec xml(GenServer.server() | t(), String.t() | [String.t()] | DataFrame.t(), keyword()) ::
          DataFrame.t()
  def xml(session, paths, opts \\ []) do
    cond do
      match?(%DataFrame{}, paths) -> parse_data_frame(session, paths, :xml, opts)
      match?(%__MODULE__{}, session) -> load_from_builder_as(session, "xml", paths, opts)
      true -> data_source(session, "xml", paths, opts)
    end
  end

  @doc """
  Creates a DataFrame by reading binary files.

  ## Options

  - `:options` — map of BinaryFile reader options
  """
  @spec binary_file(GenServer.server(), String.t() | [String.t()], keyword()) :: DataFrame.t()
  def binary_file(session, paths, opts \\ []) do
    data_source(session, "binaryFile", paths, opts)
  end

  @doc """
  Creates a DataFrame by reading from JDBC.

  ## Options

  - `:options` — map of JDBC reader options (e.g. `url`, `dbtable`)
  - `:predicates` — list of SQL predicate strings for JDBC predicate pushdown
  """
  @spec jdbc(GenServer.server(), String.t(), String.t(), keyword()) :: DataFrame.t()
  def jdbc(session, url, table, opts \\ []) when is_binary(url) and is_binary(table) do
    {properties, opts} = Keyword.pop(opts, :properties)

    merged =
      opts
      |> Keyword.get(:options)
      |> normalize_options()
      |> Map.merge(normalize_jdbc_properties(properties))
      |> Map.put("url", url)
      |> Map.put("dbtable", table)

    data_source(
      session,
      "jdbc",
      [],
      Keyword.put(opts, :options, merged)
    )
  end

  @spec jdbc(GenServer.server(), keyword()) :: DataFrame.t()
  def jdbc(session, opts) when is_list(opts) do
    data_source(session, "jdbc", [], opts)
  end

  @doc """
  Reads from JDBC with partitioned parallel reads.

  Mirrors PySpark's `DataFrameReader.jdbc(url, table, column, lowerBound,
  upperBound, numPartitions, properties)` partitioned overload. The
  partitioning arguments are forwarded as JDBC data-source options
  (`partitionColumn`, `lowerBound`, `upperBound`, `numPartitions`).

  `properties` is a map merged into the JDBC options after the partition
  options, matching PySpark's precedence.
  """
  @spec jdbc(
          GenServer.server(),
          String.t(),
          String.t(),
          String.t(),
          integer(),
          integer(),
          pos_integer(),
          map() | keyword() | nil
        ) :: DataFrame.t()
  def jdbc(session, url, table, column_name, lower_bound, upper_bound, num_partitions, properties)
      when is_binary(url) and is_binary(table) and is_binary(column_name) and
             is_integer(lower_bound) and is_integer(upper_bound) and
             is_integer(num_partitions) and num_partitions > 0 do
    validate_jdbc_partition_args(column_name, lower_bound, upper_bound, properties)

    partition_options = %{
      "partitionColumn" => column_name,
      "lowerBound" => Integer.to_string(lower_bound),
      "upperBound" => Integer.to_string(upper_bound),
      "numPartitions" => Integer.to_string(num_partitions)
    }

    extra_options = normalize_jdbc_properties(properties)

    merged =
      partition_options
      |> Map.merge(extra_options)
      |> Map.put("url", url)
      |> Map.put("dbtable", table)

    data_source(session, "jdbc", [], options: merged)
  end

  # --- Private ---

  defp parse_data_frame(%__MODULE__{} = reader, %DataFrame{} = input, format, opts) do
    if reader.session != input.session do
      raise ArgumentError, "reader and input DataFrame must belong to the same session"
    end

    schema = (Keyword.get(opts, :schema) || reader.schema) |> normalize_parse_schema()
    options = Map.merge(reader.options, merge_source_options(opts, [:schema]))
    DataFrame.parse(input, format, schema, options)
  end

  defp parse_data_frame(session, %DataFrame{} = input, format, opts) do
    if session != input.session do
      raise ArgumentError, "reader and input DataFrame must belong to the same session"
    end

    schema = opts |> Keyword.get(:schema) |> normalize_parse_schema()
    options = merge_source_options(opts, [:schema])
    DataFrame.parse(input, format, schema, options)
  end

  defp validate_jdbc_partition_args(column_name, lower_bound, upper_bound, _properties) do
    if String.trim(column_name) == "" do
      raise ArgumentError, "column_name must be a non-empty string"
    end

    if lower_bound > upper_bound do
      raise ArgumentError,
            "lowerBound (#{lower_bound}) must not exceed upperBound (#{upper_bound})"
    end
  end

  defp normalize_jdbc_properties(nil), do: %{}

  # JDBC connection properties are forwarded verbatim to the driver
  # (JDBCOptions.asConnectionProperties), so their case and dots must survive.
  defp normalize_jdbc_properties(props) when is_map(props) or is_list(props) do
    SparkEx.Internal.OptionUtils.stringify_options(
      props,
      &SparkEx.Internal.OptionUtils.verbatim_option_key/1
    )
  end

  defp normalize_jdbc_properties(other) do
    raise ArgumentError,
          "properties must be nil, a map, or a keyword list, got: #{inspect(other)}"
  end

  # Format-specific entry points (csv/json/xml) accept a builder as their first
  # argument, exactly like load/3, with the format pinned by the caller.
  defp load_from_builder_as(%__MODULE__{} = reader, format, paths, opts) do
    load_from_builder(reader, List.wrap(paths), Keyword.put(opts, :format, format))
  end

  defp load_from_builder(reader, paths, opts) do
    # PySpark only overrides when the argument is non-None, so an explicit
    # `format: nil` / `schema: nil` must not wipe the builder state.
    format = Keyword.get(opts, :format) || reader.format
    schema = (Keyword.get(opts, :schema) || reader.schema) |> normalize_schema()

    call_time_options = merge_source_options(opts, [:format, :schema, :predicates])
    merged_options = Map.merge(reader.options, call_time_options)
    predicates = opts |> Keyword.get(:predicates) |> normalize_predicates()

    plan =
      case predicates do
        [] -> {:read_data_source, format, List.wrap(paths), schema, merged_options}
        _ -> {:read_data_source, format, List.wrap(paths), schema, merged_options, predicates}
      end

    DataFrame.new(reader.session, plan)
  end

  defp data_source(session, format, paths, opts) do
    paths = List.wrap(paths)
    schema = opts |> Keyword.get(:schema, nil) |> normalize_schema()
    options = merge_source_options(opts, [:schema, :predicates])
    predicates = opts |> Keyword.get(:predicates) |> normalize_predicates()

    plan =
      case predicates do
        [] -> {:read_data_source, format, paths, schema, options}
        _ -> {:read_data_source, format, paths, schema, options, predicates}
      end

    DataFrame.new(session, plan)
  end

  defp merge_source_options(opts, reserved_keys) do
    SparkEx.Internal.OptionUtils.merge_source_options(opts, reserved_keys)
  end

  defp normalize_schema(nil), do: nil
  defp normalize_schema(schema) when is_binary(schema), do: schema
  defp normalize_schema({:struct, _} = schema), do: SparkEx.Types.to_json(schema)

  defp normalize_schema(%Spark.Connect.DataType{} = schema),
    do: SparkEx.Types.data_type_to_json(schema)

  defp normalize_schema(schema) do
    raise ArgumentError,
          "schema must be a string, {:struct, fields} tuple, or Spark.Connect.DataType, got: #{inspect(schema)}"
  end

  defp normalize_parse_schema(nil), do: nil
  defp normalize_parse_schema(schema) when is_binary(schema), do: schema
  defp normalize_parse_schema({:struct, _} = schema), do: schema
  defp normalize_parse_schema(%Spark.Connect.DataType{} = schema), do: schema

  defp normalize_parse_schema(schema) do
    raise ArgumentError,
          "parse schema must be a DDL string, {:struct, fields} tuple, or Spark.Connect.DataType, got: " <>
            inspect(schema)
  end

  defp normalize_options(opts) do
    SparkEx.Internal.OptionUtils.stringify_options(opts)
  end

  defp normalize_option_key(key) do
    SparkEx.Internal.OptionUtils.normalize_option_key(key)
  end

  defp normalize_option_value(value) do
    SparkEx.Internal.OptionUtils.normalize_option_value(value)
  end

  defp normalize_predicates(nil), do: []

  defp normalize_predicates(predicates) when is_list(predicates) do
    if Enum.all?(predicates, &is_binary/1) do
      predicates
    else
      raise ArgumentError,
            "reader predicates must be a list of strings, got: #{inspect(predicates)}"
    end
  end

  defp normalize_predicates(predicates) do
    raise ArgumentError,
          "reader predicates must be a list of strings, got: #{inspect(predicates)}"
  end
end
