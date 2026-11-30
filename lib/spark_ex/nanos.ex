defmodule SparkEx.Nanos do
  @moduledoc """
  A temporal value with nanosecond precision.

  Elixir's `Time`, `NaiveDateTime` and `DateTime` stop at microseconds, while
  Spark 4.3 adds `TIME(7..9)` and the nanosecond-capable timestamps
  `TIMESTAMP_NTZ(7..9)` / `TIMESTAMP_LTZ(7..9)` (the latter two are a preview
  behind `spark.sql.timestampNanosTypes.enabled`). `SparkEx.Nanos` carries such
  values without loss:

    * `:value` — the value truncated to microseconds. Its struct selects the
      Spark type: `Time` (TIME), `NaiveDateTime` (TIMESTAMP_NTZ) or `DateTime`
      (TIMESTAMP_LTZ; always UTC).
    * `:nanosecond` — the extra nanoseconds within that microsecond, `0..999`.
    * `:precision` — the declared fractional-second digits, `7..9`.

  Row-oriented results (`DataFrame.collect/2` and friends) return a
  `%SparkEx.Nanos{}` for every value of a column declared with precision 7..9,
  so the type of a column's values does not depend on the data. Columns with
  precision 0..6 keep returning the plain Elixir structs. `DataFrame.to_explorer/2`
  keeps the native nanosecond Explorer dtypes instead.

  Passing a `%SparkEx.Nanos{}` to `SparkEx.Functions.lit/1` produces a literal of
  the matching nanosecond type.

  ## Examples

      iex> n = SparkEx.Nanos.new(~N[2024-01-02 03:04:05.123456], 789)
      iex> to_string(n)
      "2024-01-02T03:04:05.123456789"
      iex> SparkEx.Nanos.to_integer(n)
      1704164645123456789
      iex> SparkEx.Nanos.from_integer(1704164645123456789, :timestamp_ntz) == n
      true
  """

  @enforce_keys [:value]
  defstruct [:value, nanosecond: 0, precision: 9]

  @type kind :: :time | :timestamp_ntz | :timestamp_ltz
  @type t :: %__MODULE__{
          value: Time.t() | NaiveDateTime.t() | DateTime.t(),
          nanosecond: 0..999,
          precision: 7..9
        }

  @nanos_per_day 86_400 * 1_000_000_000

  @doc """
  Builds a nanosecond value from a microsecond-precision `value` plus the
  `nanosecond` remainder within that microsecond.

  `DateTime` values are shifted to UTC. `nanosecond` must fit the declared
  `precision` (a multiple of 100 for precision 7, of 10 for precision 8).
  """
  @spec new(Time.t() | NaiveDateTime.t() | DateTime.t(), 0..999, 7..9) :: t()
  def new(value, nanosecond \\ 0, precision \\ 9)

  def new(%mod{} = value, nanosecond, precision)
      when mod in [Time, NaiveDateTime, DateTime] and is_integer(nanosecond) and
             nanosecond in 0..999 and precision in 7..9 do
    if rem(nanosecond, step(precision)) != 0 do
      raise ArgumentError,
            "nanosecond #{nanosecond} does not fit precision #{precision} " <>
              "(expected a multiple of #{step(precision)})"
    end

    %__MODULE__{value: normalize(value), nanosecond: nanosecond, precision: precision}
  end

  def new(value, nanosecond, precision) do
    raise ArgumentError,
          "expected a Time, NaiveDateTime or DateTime, a nanosecond in 0..999 and a precision " <>
            "in 7..9, got: #{inspect(value)}, #{inspect(nanosecond)}, #{inspect(precision)}"
  end

  @doc """
  Builds a value from an integer nanosecond count: nanoseconds since midnight
  for `:time`, nanoseconds since the Unix epoch for the timestamp kinds.

  Digits beyond `precision` are truncated.
  """
  @spec from_integer(integer(), kind(), 7..9) :: t()
  def from_integer(nanos, kind, precision \\ 9)

  def from_integer(nanos, :time, precision)
      when is_integer(nanos) and nanos >= 0 and nanos < @nanos_per_day and precision in 7..9 do
    {micros, nanosecond} = split(nanos, precision)

    time =
      micros
      |> div(1_000_000)
      |> Time.from_seconds_after_midnight()
      |> Map.put(:microsecond, {rem(micros, 1_000_000), 6})

    %__MODULE__{value: time, nanosecond: nanosecond, precision: precision}
  end

  def from_integer(nanos, :timestamp_ntz, precision)
      when is_integer(nanos) and precision in 7..9 do
    {micros, nanosecond} = split(nanos, precision)
    value = NaiveDateTime.add(~N[1970-01-01 00:00:00.000000], micros, :microsecond)
    %__MODULE__{value: value, nanosecond: nanosecond, precision: precision}
  end

  def from_integer(nanos, :timestamp_ltz, precision)
      when is_integer(nanos) and precision in 7..9 do
    {micros, nanosecond} = split(nanos, precision)
    value = DateTime.add(~U[1970-01-01 00:00:00.000000Z], micros, :microsecond)
    %__MODULE__{value: value, nanosecond: nanosecond, precision: precision}
  end

  def from_integer(nanos, kind, precision) do
    raise ArgumentError,
          "cannot build a #{inspect(kind)} nanosecond value with precision " <>
            "#{inspect(precision)} from #{inspect(nanos)}"
  end

  @doc "Returns `:time`, `:timestamp_ntz` or `:timestamp_ltz`."
  @spec kind(t()) :: kind()
  def kind(%__MODULE__{value: %Time{}}), do: :time
  def kind(%__MODULE__{value: %NaiveDateTime{}}), do: :timestamp_ntz
  def kind(%__MODULE__{value: %DateTime{}}), do: :timestamp_ltz

  @doc """
  Returns the value as an integer nanosecond count: nanoseconds since midnight
  for a time, nanoseconds since the Unix epoch for a timestamp.
  """
  @spec to_integer(t()) :: integer()
  def to_integer(%__MODULE__{nanosecond: nanosecond} = nanos) do
    epoch_micros(nanos) * 1000 + nanosecond
  end

  @doc """
  Microseconds since midnight (time) or since the Unix epoch (timestamps),
  without the sub-microsecond remainder.
  """
  @spec epoch_micros(t()) :: integer()
  def epoch_micros(%__MODULE__{value: %Time{microsecond: {usec, _}} = time}) do
    {seconds, _} = Time.to_seconds_after_midnight(time)
    seconds * 1_000_000 + usec
  end

  def epoch_micros(%__MODULE__{value: %NaiveDateTime{} = value}),
    do: NaiveDateTime.diff(value, ~N[1970-01-01 00:00:00], :microsecond)

  def epoch_micros(%__MODULE__{value: %DateTime{} = value}),
    do: DateTime.to_unix(value, :microsecond)

  @doc "ISO 8601 rendering with exactly `precision` fractional digits."
  @spec to_iso8601(t()) :: String.t()
  def to_iso8601(%__MODULE__{value: %mod{} = value, nanosecond: nanosecond, precision: precision}) do
    {usec, _} = value.microsecond
    fraction = usec |> Kernel.*(1000) |> Kernel.+(nanosecond) |> Integer.to_string()
    fraction = fraction |> String.pad_leading(9, "0") |> binary_part(0, precision)
    whole = mod.to_iso8601(%{value | microsecond: {0, 0}})

    case mod do
      DateTime -> String.replace_suffix(whole, "Z", "") <> "." <> fraction <> "Z"
      _ -> whole <> "." <> fraction
    end
  end

  defp normalize(%DateTime{} = value) do
    value |> DateTime.shift_zone!("Etc/UTC") |> widen()
  end

  defp normalize(value), do: widen(value)

  defp widen(%{microsecond: {usec, _}} = value), do: %{value | microsecond: {usec, 6}}

  defp split(nanos, precision) do
    nanos = nanos - Integer.mod(nanos, step(precision))
    {Integer.floor_div(nanos, 1000), Integer.mod(nanos, 1000)}
  end

  defp step(7), do: 100
  defp step(8), do: 10
  defp step(9), do: 1

  defimpl String.Chars do
    def to_string(nanos), do: SparkEx.Nanos.to_iso8601(nanos)
  end
end
