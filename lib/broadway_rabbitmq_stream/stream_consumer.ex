defmodule BroadwayRabbitMQStream.StreamConsumer do
  @moduledoc """
  A `RabbitMQStream.Consumer` that bridges messages to a Broadway producer.

  This module is started dynamically by the producer. It receives messages
  via the `handle_message/3` callback and forwards them to the producer
  process as `{:stream_message, data, offset, chunk_id, timestamp}` tuples.

  This is not intended to be used directly — the producer manages its lifecycle.
  """

  use RabbitMQStream.Consumer

  require Logger

  @impl true
  def handle_message(data, chunk, state) do
    producer_pid = state.private[:producer_pid]

    offset = chunk.chunk_id
    chunk_id = chunk.chunk_id
    timestamp = chunk.timestamp

    if producer_pid && Process.alive?(producer_pid) do
      send(producer_pid, {:stream_message, data, offset, chunk_id, timestamp})
    else
      Logger.warning(
        "StreamConsumer: producer pid unavailable, dropping message at offset #{offset}"
      )
    end

    :ok
  end
end
