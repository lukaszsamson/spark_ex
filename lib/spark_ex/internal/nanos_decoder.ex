defmodule SparkEx.Internal.NanosDecoder do
  @moduledoc false

  # Restores the sub-microsecond digits that `Explorer.DataFrame.to_rows/1`
  # drops when it materializes Elixir `Time` / `NaiveDateTime` / `DateTime`
  # structs.
  #
  # Spark Connect ships TIME as Arrow Time64(NANOSECOND) and the Spark 4.3
  # nanosecond timestamps as Arrow Timestamp(NANOSECOND[, tz]); Explorer keeps
  # the full precision in the series, so affected columns are re-read as
  # integer nanoseconds and wrapped in `%SparkEx.Nanos{}`. A column qualifies
  # when the wire schema declares precision 7..9 (anywhere inside arrays,
  # structs or maps), or — without a wire schema — when its Explorer dtype is a
  # nanosecond timestamp.

  alias Spark.Connect.DataType

  require Logger

  @spec restore([map()], Explorer.DataFrame.t(), DataType.t() | nil) :: [map()]
  def restore(rows, df, wire_schema) do
    case column_plans(df, wire_schema) do
      [] -> rows
      plans -> Enum.reduce(plans, rows, &restore_column(&2, df, &1))
    end
  end

  defp restore_column(rows, df, {name, plan}) do
    series = Explorer.DataFrame.pull(df, name)

    with {:ok, mirror} <- mirror_dtype(Explorer.Series.dtype(series), plan),
         {:ok, values} <- integer_values(series, mirror) do
      rows
      |> Enum.zip(values)
      |> Enum.map(fn {row, value} -> Map.put(row, name, convert(value, plan)) end)
    else
      :error ->
        Logger.warning(
          "could not decode column #{inspect(name)} at nanosecond precision; " <>
            "values are truncated to microseconds"
        )

        rows
    end
  end

  defp integer_values(series, mirror) do
    {:ok, series |> Explorer.Series.cast(mirror) |> Explorer.Series.to_list()}
  rescue
    _ -> :error
  end

  # --- which columns carry nanosecond leaves ---

  defp column_plans(df, %DataType{kind: {:struct, %DataType.Struct{fields: fields}}}) do
    names = Explorer.DataFrame.names(df)

    # A duplicated column name cannot be addressed unambiguously (and the row
    # maps hold a single value for it anyway), so leave those untouched.
    fields
    |> Enum.filter(&(&1.name in names))
    |> Enum.reject(fn field -> Enum.count(fields, &(&1.name == field.name)) > 1 end)
    |> Enum.flat_map(fn %DataType.StructField{name: name, data_type: dt} ->
      case type_plan(dt) do
        nil -> []
        plan -> [{name, plan}]
      end
    end)
  end

  defp column_plans(df, _no_wire_schema) do
    df
    |> Explorer.DataFrame.dtypes()
    |> Enum.flat_map(fn {name, dtype} ->
      case dtype_plan(dtype) do
        nil -> []
        plan -> [{name, plan}]
      end
    end)
  end

  defp type_plan(%DataType{kind: {:time, %DataType.Time{precision: p}}}) when p in 7..9,
    do: {:leaf, :time, p}

  defp type_plan(%DataType{kind: {:timestamp_ntz_nanos, %{precision: p}}}),
    do: {:leaf, :timestamp_ntz, p || 9}

  defp type_plan(%DataType{kind: {:timestamp_ltz_nanos, %{precision: p}}}),
    do: {:leaf, :timestamp_ltz, p || 9}

  defp type_plan(%DataType{kind: {:array, %DataType.Array{element_type: %DataType{} = et}}}) do
    case type_plan(et) do
      nil -> nil
      plan -> {:list, plan}
    end
  end

  defp type_plan(%DataType{kind: {:struct, %DataType.Struct{fields: fields}}}) do
    plans = Enum.map(fields, fn field -> {field.name, type_plan(field.data_type)} end)
    names = Enum.map(plans, &elem(&1, 0))

    cond do
      Enum.all?(plans, fn {_name, plan} -> is_nil(plan) end) -> nil
      length(Enum.uniq(names)) != length(names) -> nil
      true -> {:struct, plans}
    end
  end

  # Arrow maps reach Explorer as a list of `key` / `value` structs.
  defp type_plan(%DataType{
         kind: {:map, %DataType.Map{key_type: %DataType{} = kt, value_type: %DataType{} = vt}}
       }) do
    case {type_plan(kt), type_plan(vt)} do
      {nil, nil} -> nil
      {key_plan, value_plan} -> {:list, {:struct, [{"key", key_plan}, {"value", value_plan}]}}
    end
  end

  defp type_plan(_other), do: nil

  defp dtype_plan({:naive_datetime, :nanosecond}), do: {:leaf, :timestamp_ntz, 9}
  defp dtype_plan({:datetime, :nanosecond, _tz}), do: {:leaf, :timestamp_ltz, 9}
  defp dtype_plan(_other), do: nil

  # --- Explorer dtype with every nanosecond leaf replaced by s64 ---

  defp mirror_dtype(_dtype, nil), do: :error

  defp mirror_dtype(:time, {:leaf, :time, _p}), do: {:ok, {:s, 64}}
  defp mirror_dtype({:naive_datetime, _unit}, {:leaf, :timestamp_ntz, _p}), do: {:ok, {:s, 64}}
  defp mirror_dtype({:datetime, _unit, _tz}, {:leaf, :timestamp_ltz, _p}), do: {:ok, {:s, 64}}

  defp mirror_dtype({:list, inner}, {:list, plan}) do
    with {:ok, mirrored} <- mirror_dtype(inner, plan), do: {:ok, {:list, mirrored}}
  end

  defp mirror_dtype({:struct, fields}, {:struct, plans}) when is_list(fields) do
    plan_by_name = Map.new(plans)

    fields
    |> Enum.reduce_while([], fn {name, dtype}, acc ->
      case Map.get(plan_by_name, name) do
        nil ->
          {:cont, [{name, dtype} | acc]}

        plan ->
          case mirror_dtype(dtype, plan) do
            {:ok, mirrored} -> {:cont, [{name, mirrored} | acc]}
            :error -> {:halt, :error}
          end
      end
    end)
    |> case do
      :error -> :error
      mirrored -> {:ok, {:struct, Enum.reverse(mirrored)}}
    end
  end

  defp mirror_dtype(_dtype, _plan), do: :error

  # --- integer nanoseconds -> %SparkEx.Nanos{} ---

  defp convert(nil, _plan), do: nil
  defp convert(value, nil), do: value

  defp convert(value, {:leaf, kind, precision}) when is_integer(value),
    do: SparkEx.Nanos.from_integer(value, kind, precision)

  defp convert(values, {:list, plan}) when is_list(values),
    do: Enum.map(values, &convert(&1, plan))

  defp convert(%{} = value, {:struct, plans}) do
    Enum.reduce(plans, value, fn
      {_name, nil}, acc -> acc
      {name, plan}, acc when is_map_key(acc, name) -> Map.update!(acc, name, &convert(&1, plan))
      _other, acc -> acc
    end)
  end

  defp convert(value, _plan), do: value
end
