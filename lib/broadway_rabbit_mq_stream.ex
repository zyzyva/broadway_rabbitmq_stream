defmodule BroadwayRabbitMQStream do
  @moduledoc """
  A Broadway producer for RabbitMQ Streams using the native stream protocol.

  This library provides a Broadway producer that consumes from RabbitMQ Streams
  via the native stream protocol (port 5552), using the `rabbitmq_stream` Elixir
  library. This avoids the `amqp`/`rabbit_common` Erlang dependency chain that
  `broadway_rabbitmq` requires.

  ## Key differences from `broadway_rabbitmq`

    * Uses native stream protocol instead of AMQP 0-9-1
    * Streams are append-only logs — messages can't be rejected/requeued
    * Multiple consumers can read the same stream independently
    * Consumers can replay from any offset
    * Offset tracking replaces traditional ack/nack

  ## Quick start

      # 1. Define a connection module
      defmodule MyApp.StreamConnection do
        use RabbitMQStream.Connection
      end

      # 2. Define your Broadway pipeline
      defmodule MyApp.StreamPipeline do
        use Broadway

        def start_link(_opts) do
          Broadway.start_link(__MODULE__,
            name: __MODULE__,
            producer: [
              module: {BroadwayRabbitMQStream.Producer, [
                connection: MyApp.StreamConnection,
                stream_name: "my_stream",
                initial_offset: :first,
                connection_options: [
                  host: "localhost",
                  port: 5552,
                  username: "guest",
                  password: "guest",
                  vhost: "/"
                ]
              ]},
              concurrency: 1
            ],
            processors: [
              default: [concurrency: 10]
            ]
          )
        end

        @impl true
        def handle_message(_, message, _) do
          # message.data contains the raw binary from the stream
          # message.metadata has :offset, :chunk_id, :timestamp, :stream_name
          IO.inspect(message.data, label: "received")
          message
        end
      end
  """
end
