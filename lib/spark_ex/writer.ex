defmodule SparkEx.Writer do
  @moduledoc """
  Builder API for writing DataFrames to external storage.

  Mirrors PySpark's `DataFrameWriter` with a builder pattern.

  ## Examples

      import SparkEx.Writer

      # Write to Parquet
      df
      |> SparkEx.DataFrame.write()
      |> format("parquet")
      |> mode(:overwrite)
      |> option("compression", "snappy")
      |> save("/data/output.parquet")

      # Save as table
      df
      |> SparkEx.DataFrame.write()
      |> format("parquet")
      |> mode(:append)
      |> save_as_table("my_database.my_table")

      # Insert into existing table
      df
      |> SparkEx.DataFrame.write()
      |> mode(:append)
      |> insert_into("my_table")

      # Shorthand: write Parquet
      SparkEx.Writer.parquet(df, "/data/output.parquet", mode: :overwrite)
  """

  defstruct [
    :df,
    :source,
    mode: nil,
    options: %{},
    sort_by: [],
    partition_by: [],
    bucket_by: nil,
    cluster_by: [],
    with_schema_evolution: false
  ]

  @type t :: %__MODULE__{
          df: SparkEx.DataFrame.t(),
          source: String.t() | nil,
          mode: atom() | nil,
          options: %{String.t() => String.t()},
          sort_by: [String.t()],
          partition_by: [String.t()],
          bucket_by: {pos_integer(), [String.t()]} | nil,
          cluster_by: [String.t()],
          with_schema_evolution: boolean()
        }

  @exec_opt_keys [
    :timeout,
    :tags,
    :reattachable,
    :allow_arrow_batch_chunking,
    :preferred_arrow_chunk_size,
    :reattach_retries,
    :execute_stream_fun,
    :reattach_stream_fun,
    :release_execute_fun
  ]

  @doc """
  Sets the output data source format (e.g. `"parquet"`, `"csv"`, `"json"`, `"orc"`).
  """
  @spec format(t(), String.t()) :: t()
  def format(%__MODULE__{} = writer, fmt) when is_binary(fmt) do
    %{writer | source: fmt}
  end

  @doc """
  Sets the save mode.

  - `:append` — append to existing data
  - `:overwrite` — overwrite existing data
  - `:error_if_exists` — error if data already exists
  - `:ignore` — silently ignore if data already exists
  - `nil` — no-op, keeps the current mode (default is `nil`, which resolves to
    `SAVE_MODE_UNSPECIFIED` in the Spark Connect protocol)
  """
  @spec mode(t(), atom() | String.t() | nil) :: t()
  def mode(%__MODULE__{} = writer, nil), do: writer

  def mode(%__MODULE__{} = writer, save_mode) when is_binary(save_mode) do
    atom_mode =
      case String.downcase(save_mode) do
        "append" -> :append
        "overwrite" -> :overwrite
        "error" -> :error_if_exists
        "errorifexists" -> :error_if_exists
        "ignore" -> :ignore
        other -> raise ArgumentError, "unknown save mode: #{inspect(other)}"
      end

    %{writer | mode: atom_mode}
  end

  def mode(%__MODULE__{} = writer, save_mode)
      when save_mode in [:append, :overwrite, :error_if_exists, :ignore] do
    %{writer | mode: save_mode}
  end

  def mode(%__MODULE__{}, save_mode) do
    raise ArgumentError,
          "unknown save mode: #{inspect(save_mode)}, expected :append, :overwrite, :error_if_exists, or :ignore"
  end

  @doc """
  Sets a single writer option. A `nil` value removes the key, so `nil` is
  never sent to the server.

  PySpark 4.3 ignores a `None` value instead (an earlier value for the key is
  kept); in SparkEx `nil` consistently clears the option on every reader and
  writer builder.
  """
  @spec option(t(), String.t(), term()) :: t()
  def option(%__MODULE__{} = writer, key, nil) when is_binary(key) or is_atom(key) do
    %{writer | options: Map.delete(writer.options, normalize_option_key(key))}
  end

  def option(%__MODULE__{} = writer, key, value)
      when is_binary(key) or is_atom(key) do
    %{
      writer
      | options: Map.put(writer.options, normalize_option_key(key), normalize_option_value(value))
    }
  end

  @doc """
  Merges a map of options into the writer. Entries whose value is `nil`
  remove the key (mirroring PySpark's `option(k, None)` behaviour).
  """
  @spec options(t(), map() | keyword()) :: t()
  def options(%__MODULE__{} = writer, opts) when is_map(opts) do
    merge_options(writer, opts)
  end

  def options(%__MODULE__{} = writer, opts) when is_list(opts) do
    opts
    |> Enum.into(%{})
    |> then(&options(writer, &1))
  end

  defp merge_options(writer, opts) do
    {drop_keys, set_pairs} =
      Enum.reduce(opts, {[], []}, fn {k, v}, {drops, sets} ->
        key = normalize_option_key(k)
        if is_nil(v), do: {[key | drops], sets}, else: {drops, [{key, v} | sets]}
      end)

    new_options =
      writer.options
      |> Map.drop(drop_keys)
      |> Map.merge(stringify_options(Map.new(set_pairs)))

    %{writer | options: new_options}
  end

  @doc """
  Sets the partitioning columns for the write.

  Accepts a single column name or a list of column names (matching PySpark's
  `partitionBy(*cols)` which wraps a lone string).
  """
  @spec partition_by(t(), String.t() | [String.t()]) :: t()
  def partition_by(%__MODULE__{} = writer, column) when is_binary(column) do
    partition_by(writer, [column])
  end

  def partition_by(%__MODULE__{} = writer, columns) when is_list(columns) do
    %{writer | partition_by: Enum.map(columns, &to_string/1)}
  end

  def partition_by(%__MODULE__{}, columns) do
    raise ArgumentError,
          "partition_by expects a column name or a list of column names, got: #{inspect(columns)}"
  end

  @doc """
  Sets the sort columns for the write.
  """
  @spec sort_by(t(), [String.t()]) :: t()
  def sort_by(%__MODULE__{} = writer, columns) when is_list(columns) do
    %{writer | sort_by: Enum.map(columns, &to_string/1)}
  end

  def sort_by(%__MODULE__{}, columns) do
    raise ArgumentError,
          "sort_by expects a list of column names, got: #{inspect(columns)}"
  end

  @doc """
  Sets bucketing for the write.
  """
  @spec bucket_by(t(), pos_integer(), [String.t()]) :: t()
  def bucket_by(%__MODULE__{} = writer, num_buckets, columns)
      when is_integer(num_buckets) and num_buckets > 0 and is_list(columns) do
    # An empty column list clears bucketing, mirroring the repeated-field reset
    # semantics of the other builder collections.
    case columns do
      [] -> %{writer | bucket_by: nil}
      _ -> %{writer | bucket_by: {num_buckets, Enum.map(columns, &to_string/1)}}
    end
  end

  def bucket_by(%__MODULE__{}, num_buckets, columns) when is_list(columns) do
    raise ArgumentError,
          "bucket_by expects a positive number of buckets, got: #{inspect(num_buckets)}"
  end

  def bucket_by(%__MODULE__{}, _num_buckets, columns) do
    raise ArgumentError,
          "bucket_by expects a list of column names, got: #{inspect(columns)}"
  end

  @doc """
  Sets clustering columns for the write.
  """
  @spec cluster_by(t(), [String.t()]) :: t()
  def cluster_by(%__MODULE__{} = writer, columns) when is_list(columns) do
    %{writer | cluster_by: Enum.map(columns, &to_string/1)}
  end

  def cluster_by(%__MODULE__{}, columns) do
    raise ArgumentError,
          "cluster_by expects a list of column names, got: #{inspect(columns)}"
  end

  @doc """
  Enables or disables schema evolution for this write.

  This Spark 4.2 additive flag can be silently ignored by older servers.
  Enabling it is an explicit assertion by the caller that the server and data
  source provider support schema evolution. Unsupported operations, including
  V1 writes, are rejected by a compatible server.
  """
  @spec with_schema_evolution(t(), boolean()) :: t()
  def with_schema_evolution(writer, enabled \\ true)

  def with_schema_evolution(%__MODULE__{} = writer, enabled) when is_boolean(enabled) do
    %{writer | with_schema_evolution: enabled}
  end

  def with_schema_evolution(%__MODULE__{}, enabled) do
    raise ArgumentError, "with_schema_evolution expects a boolean, got: #{inspect(enabled)}"
  end

  @doc """
  Saves the DataFrame to the given path.

  Executes the write operation on the Spark server. Mirrors PySpark's
  `save(path=None, format=None, mode=None, partitionBy=None, **options)`:
  any of those parameters passed at call time override the corresponding
  builder state.
  """
  @spec save(t(), String.t() | nil, keyword()) :: :ok | {:error, term()}
  def save(writer, path \\ nil, opts \\ [])

  def save(%__MODULE__{} = writer, nil, opts) do
    {effective_writer, exec_opts} = apply_call_time_writer_opts(writer, opts)
    write_opts = build_write_opts(effective_writer, [])
    execute_write(effective_writer.df, write_opts, exec_opts)
  end

  def save(%__MODULE__{} = writer, path, opts) when is_binary(path) do
    {effective_writer, exec_opts} = apply_call_time_writer_opts(writer, opts)
    write_opts = build_write_opts(effective_writer, path: path)
    execute_write(effective_writer.df, write_opts, exec_opts)
  end

  @doc """
  Saves the DataFrame as a named table. Like `save/3`, accepts call-time
  `:format`, `:mode`, `:partition_by`, and a top-level option map.
  """
  @spec save_as_table(t(), String.t(), keyword()) :: :ok | {:error, term()}
  def save_as_table(%__MODULE__{} = writer, table_name, opts \\ []) when is_binary(table_name) do
    {effective_writer, exec_opts} = apply_call_time_writer_opts(writer, opts)
    write_opts = build_write_opts(effective_writer, table: table_name)
    execute_write(effective_writer.df, write_opts, exec_opts)
  end

  @doc """
  Inserts the DataFrame into an existing table.

  When `overwrite: true` is passed, mode is set to `:overwrite`.
  When `overwrite: false` is passed, mode is set to `:append`.
  When no `:overwrite` option is given, the writer's current mode is used unchanged
  (matching PySpark's `insertInto` behavior where mode defaults to server-side handling).
  """
  @spec insert_into(t(), String.t(), boolean() | keyword()) :: :ok | {:error, term()}
  def insert_into(%__MODULE__{} = writer, table_name, overwrite_or_opts \\ [])
      when is_binary(table_name) do
    {effective_writer, exec_opts} = resolve_insert_into_opts(writer, overwrite_or_opts)
    write_opts = build_write_opts(effective_writer, insert_into: table_name)
    execute_write(effective_writer.df, write_opts, exec_opts)
  end

  # --- Format-specific convenience functions ---

  # Format shortcuts accept either a bare DataFrame or a Writer builder
  # (PySpark: `df.write.mode("overwrite").parquet(path)`), so builder state
  # like mode/partitioning composes with the shortcut.
  defp seed_writer(%__MODULE__{} = writer, source), do: %{writer | source: source}
  defp seed_writer(%SparkEx.DataFrame{} = df, source), do: %__MODULE__{df: df, source: source}

  @doc """
  Writes the DataFrame as Parquet.

  ## Options

  - `:mode` — save mode (default: `:error_if_exists`)
  - `:options` — map of Parquet writer options
  - `:partition_by` — partitioning columns
  """
  @spec parquet(t() | SparkEx.DataFrame.t(), String.t(), keyword()) :: :ok | {:error, term()}
  def parquet(df, path, opts \\ []) do
    {write_opts, option_overrides, exec_opts} =
      split_convenience_opts(opts, [:mode, :partition_by])

    writer =
      seed_writer(df, "parquet")
      |> maybe_set_mode(write_opts)
      |> maybe_set_partition_by(write_opts)

    writer = %{writer | options: Map.merge(writer.options, option_overrides)}
    save(writer, path, exec_opts)
  end

  @doc """
  Writes the DataFrame as CSV.

  ## Options

  - `:mode` — save mode (default: `:error_if_exists`)
  - `:header` — whether to include a header row
  - `:sep` — field separator (mirrors PySpark's `sep`)
  - `:options` — map of CSV writer options

  A `:separator` alias is still accepted for backwards compatibility, but if
  both `:sep` and `:separator` are present and disagree an `ArgumentError`
  is raised.
  """
  @spec csv(t() | SparkEx.DataFrame.t(), String.t(), keyword()) :: :ok | {:error, term()}
  def csv(df, path, opts \\ []) do
    {csv_opts, rest} = Keyword.split(opts, [:header, :separator, :sep])

    {write_opts, option_overrides, exec_opts} =
      split_convenience_opts(rest, [:mode, :partition_by])

    extra_options = csv_opts |> reconcile_csv_separator() |> stringify_options()

    SparkEx.Internal.OptionUtils.merge_exclusive!(extra_options, option_overrides)

    writer =
      seed_writer(df, "csv")
      |> maybe_set_mode(write_opts)
      |> maybe_set_partition_by(write_opts)

    writer = %{
      writer
      | options: writer.options |> Map.merge(extra_options) |> Map.merge(option_overrides)
    }

    save(writer, path, exec_opts)
  end

  @doc """
  Writes the DataFrame as JSON.

  ## Options

  - `:mode` — save mode (default: `:error_if_exists`)
  - `:options` — map of JSON writer options
  """
  @spec json(t() | SparkEx.DataFrame.t(), String.t(), keyword()) :: :ok | {:error, term()}
  def json(df, path, opts \\ []) do
    {write_opts, option_overrides, exec_opts} =
      split_convenience_opts(opts, [:mode, :partition_by])

    writer =
      seed_writer(df, "json")
      |> maybe_set_mode(write_opts)
      |> maybe_set_partition_by(write_opts)

    writer = %{writer | options: Map.merge(writer.options, option_overrides)}
    save(writer, path, exec_opts)
  end

  @doc """
  Writes the DataFrame as ORC.

  ## Options

  - `:mode` — save mode (default: `:error_if_exists`)
  - `:options` — map of ORC writer options
  """
  @spec orc(t() | SparkEx.DataFrame.t(), String.t(), keyword()) :: :ok | {:error, term()}
  def orc(df, path, opts \\ []) do
    {write_opts, option_overrides, exec_opts} =
      split_convenience_opts(opts, [:mode, :partition_by])

    writer =
      seed_writer(df, "orc")
      |> maybe_set_mode(write_opts)
      |> maybe_set_partition_by(write_opts)

    writer = %{writer | options: Map.merge(writer.options, option_overrides)}
    save(writer, path, exec_opts)
  end

  @doc """
  Writes the DataFrame as Avro.

  ## Options

  - `:mode` — save mode (default: `:error_if_exists`)
  - `:options` — map of Avro writer options
  - `:partition_by` — partitioning columns
  """
  @spec avro(t() | SparkEx.DataFrame.t(), String.t(), keyword()) :: :ok | {:error, term()}
  def avro(df, path, opts \\ []) do
    {write_opts, option_overrides, exec_opts} =
      split_convenience_opts(opts, [:mode, :partition_by])

    writer =
      seed_writer(df, "avro")
      |> maybe_set_mode(write_opts)
      |> maybe_set_partition_by(write_opts)

    writer = %{writer | options: Map.merge(writer.options, option_overrides)}
    save(writer, path, exec_opts)
  end

  @doc """
  Writes the DataFrame as XML.

  ## Options

  - `:mode` — save mode (default: `:error_if_exists`)
  - `:options` — map of XML writer options
  - `:partition_by` — partitioning columns
  """
  @spec xml(t() | SparkEx.DataFrame.t(), String.t(), keyword()) :: :ok | {:error, term()}
  def xml(df, path, opts \\ []) do
    {write_opts, option_overrides, exec_opts} =
      split_convenience_opts(opts, [:mode, :partition_by])

    writer =
      seed_writer(df, "xml")
      |> maybe_set_mode(write_opts)
      |> maybe_set_partition_by(write_opts)

    writer = %{writer | options: Map.merge(writer.options, option_overrides)}
    save(writer, path, exec_opts)
  end

  @doc """
  Writes the DataFrame via JDBC.

  Accepts either a bare `DataFrame` or an existing `Writer` builder (in which
  case builder state such as mode/options/partitioning is preserved).

  ## Options

  - `:mode` — save mode (default: `:error_if_exists`)
  - `:options` — map of JDBC writer options (e.g. `url`, `dbtable`)
  """
  @spec jdbc(t() | SparkEx.DataFrame.t(), String.t(), String.t(), keyword()) ::
          :ok | {:error, term()}
  def jdbc(df, url, table, opts \\ []) when is_binary(url) and is_binary(table) do
    {properties, opts} = Keyword.pop(opts, :properties)
    {write_opts, option_overrides, exec_opts} = split_convenience_opts(opts, [:mode])

    writer =
      seed_writer(df, "jdbc")
      |> maybe_set_mode(write_opts)

    # Spark's DataFrameWriter.jdbc asserts the writer is not partitioned,
    # bucketed, or clustered.
    if writer.partition_by != [] or writer.sort_by != [] or writer.bucket_by != nil or
         writer.cluster_by != [] do
      raise ArgumentError,
            "jdbc writes do not support partition_by/bucket_by/sort_by/cluster_by " <>
              "(Spark rejects them); remove them from the writer before calling jdbc/4"
    end

    merged =
      writer.options
      |> Map.merge(option_overrides)
      |> Map.merge(normalize_jdbc_properties(properties))
      |> Map.put("url", url)
      |> Map.put("dbtable", table)

    writer = %{writer | options: merged}

    execute_write(writer.df, build_write_opts(writer, []), exec_opts)
  end

  @spec jdbc(t() | SparkEx.DataFrame.t(), keyword()) :: :ok | {:error, term()}
  def jdbc(df, opts) when is_list(opts) do
    {write_opts, option_overrides, exec_opts} = split_convenience_opts(opts, [:mode])

    writer =
      seed_writer(df, "jdbc")
      |> maybe_set_mode(write_opts)

    writer = %{writer | options: Map.merge(writer.options, option_overrides)}

    execute_write(writer.df, build_write_opts(writer, []), exec_opts)
  end

  @doc """
  Writes the DataFrame as text (single column).

  ## Options

  - `:mode` — save mode (default: `:error_if_exists`)
  - `:options` — map of text writer options
  """
  @spec text(t() | SparkEx.DataFrame.t(), String.t(), keyword()) :: :ok | {:error, term()}
  def text(df, path, opts \\ []) do
    {write_opts, option_overrides, exec_opts} = split_convenience_opts(opts, [:mode])

    writer =
      seed_writer(df, "text")
      |> maybe_set_mode(write_opts)

    writer = %{writer | options: Map.merge(writer.options, option_overrides)}
    save(writer, path, exec_opts)
  end

  # --- Private ---

  defp build_write_opts(writer, extra) do
    base = [
      format: writer.source,
      mode: writer.mode,
      options: writer.options,
      sort_by: writer.sort_by,
      partition_by: writer.partition_by,
      bucket_by: writer.bucket_by,
      cluster_by: writer.cluster_by,
      with_schema_evolution: writer.with_schema_evolution
    ]

    Keyword.merge(base, extra)
  end

  defp execute_write(df, write_opts, exec_opts) do
    SparkEx.Session.execute_command(
      df.session,
      {:write_operation, df.plan, write_opts},
      exec_opts
    )
  end

  defp maybe_set_mode(writer, opts) do
    case Keyword.get(opts, :mode) do
      nil -> writer
      m -> mode(writer, m)
    end
  end

  defp maybe_set_partition_by(writer, opts) do
    case Keyword.get(opts, :partition_by) do
      nil -> writer
      cols -> partition_by(writer, cols)
    end
  end

  defp apply_call_time_writer_opts(writer, opts) when is_list(opts) do
    {writer_opts, options_overrides, exec_opts} =
      split_convenience_opts(opts, [:mode, :format, :partition_by])

    writer =
      writer
      |> maybe_set_mode(writer_opts)
      |> maybe_set_format(writer_opts)
      |> maybe_set_partition_by(writer_opts)

    writer =
      if options_overrides == %{} do
        writer
      else
        options(writer, options_overrides)
      end

    {writer, exec_opts}
  end

  defp maybe_set_format(writer, opts) do
    case Keyword.get(opts, :format) do
      nil -> writer
      f -> format(writer, f)
    end
  end

  defp split_convenience_opts(opts, writer_keys) do
    write_opts = Keyword.take(opts, writer_keys)
    exec_opts = Keyword.take(opts, @exec_opt_keys)
    option_overrides = extract_option_overrides(opts, writer_keys)
    {write_opts, option_overrides, exec_opts}
  end

  defp extract_option_overrides(opts, reserved_keys) do
    nested_options = opts |> Keyword.get(:options, %{}) |> stringify_options()

    top_level_options =
      opts
      |> Keyword.drop([:options | reserved_keys ++ @exec_opt_keys])
      |> stringify_options()

    SparkEx.Internal.OptionUtils.merge_exclusive!(top_level_options, nested_options)
  end

  defp stringify_options(opts) do
    SparkEx.Internal.OptionUtils.stringify_options(opts)
  end

  # JDBC connection properties reach the driver verbatim, so no camelization.
  defp normalize_jdbc_properties(nil), do: %{}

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

  defp normalize_option_key(key) do
    SparkEx.Internal.OptionUtils.normalize_option_key(key)
  end

  defp normalize_option_value(value) do
    SparkEx.Internal.OptionUtils.normalize_option_value(value)
  end

  defp reconcile_csv_separator(csv_opts) do
    # nil means "not given" everywhere else in the API, so drop nils first.
    csv_opts = Enum.reject(csv_opts, fn {_k, v} -> is_nil(v) end)
    sep = Keyword.get(csv_opts, :sep)
    separator = Keyword.get(csv_opts, :separator)

    cond do
      Keyword.has_key?(csv_opts, :sep) and Keyword.has_key?(csv_opts, :separator) and
          sep != separator ->
        raise ArgumentError,
              "csv writer received conflicting :sep and :separator options " <>
                "(#{inspect(sep)} vs #{inspect(separator)}); pass only :sep"

      Keyword.has_key?(csv_opts, :separator) ->
        csv_opts
        |> Keyword.delete(:separator)
        |> Keyword.put_new(:sep, separator)

      true ->
        csv_opts
    end
  end

  defp resolve_insert_into_opts(writer, overwrite) when is_boolean(overwrite) do
    mode = if overwrite, do: :overwrite, else: :append
    {mode(writer, mode), []}
  end

  defp resolve_insert_into_opts(writer, opts) when is_list(opts) do
    overwrite = Keyword.get(opts, :overwrite)
    exec_opts = Keyword.delete(opts, :overwrite)

    unknown =
      exec_opts
      |> Keyword.keys()
      |> Enum.uniq()
      |> Enum.reject(&(&1 in @exec_opt_keys))

    if unknown != [] do
      raise ArgumentError,
            "insert_into received unknown option(s): " <>
              Enum.map_join(unknown, ", ", &inspect/1) <>
              ". Allowed options: :overwrite plus execution opts " <>
              inspect(@exec_opt_keys)
    end

    normalized_writer =
      case overwrite do
        nil ->
          writer

        v when is_boolean(v) ->
          mode(writer, if(v, do: :overwrite, else: :append))

        other ->
          raise ArgumentError,
                "expected :overwrite to be a boolean, got: #{inspect(other)}"
      end

    {normalized_writer, exec_opts}
  end
end
