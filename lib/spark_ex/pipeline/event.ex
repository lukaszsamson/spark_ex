defmodule SparkEx.Pipeline.Event do
  @moduledoc """
  An event emitted by the server during a pipeline run.

  Events are progress messages meant for display: run and flow state changes
  such as a flow being planned, started or completed.
  """

  defstruct [:timestamp, :message]

  @type t :: %__MODULE__{
          timestamp: DateTime.t() | nil,
          message: String.t() | nil
        }

  @doc false
  @spec from_proto(Spark.Connect.PipelineEvent.t()) :: t()
  def from_proto(%Spark.Connect.PipelineEvent{timestamp: timestamp, message: message}) do
    %__MODULE__{timestamp: to_datetime(timestamp), message: message}
  end

  defp to_datetime(%Google.Protobuf.Timestamp{seconds: seconds, nanos: nanos}) do
    case DateTime.from_unix(seconds * 1_000_000 + div(nanos, 1_000), :microsecond) do
      {:ok, datetime} -> datetime
      {:error, _} -> nil
    end
  end

  defp to_datetime(nil), do: nil
end
