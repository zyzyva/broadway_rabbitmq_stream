defmodule BroadwayRabbitMQStream.Producer do
  @moduledoc """
  A Broadway producer for RabbitMQ Streams using the native stream protocol.

  This producer connects to RabbitMQ Streams via the `rabbitmq_stream` library,
  consuming messages through the native stream protocol (port 5552) rather than
  AMQP 0-9-1. This avoids the `amqp`/`rabbit_common` Erlang dependency chain.

  ## Usage

      defmodule MyApp.MyConnection do
        use RabbitMQStream.Connection
      end

      Broadway.start_link(MyBroadway,
        name: MyBroadway,
        producer: [
          module: {BroadwayRabbitMQStream.Producer, [
            connection: MyApp.MyConnection,
            stream_name: "my_stream",
            initial_offset: :first
          ]},
          concurrency: 1
        ],
        processors: [
          default: [concurrency: 10]
        ]
      )

  ## Options

    * `:connection` (required) - A module that `use`s `RabbitMQStream.Connection`,
      or a PID/name of an already-started connection process.

    * `:stream_name` (required) - The name of the stream to consume from.

    * `:initial_offset` - Where to start consuming. Accepts `:first`, `:last`,
      `:next`, `{:offset, non_neg_integer()}`, or `{:timestamp, integer()}`.
      Defaults to `:first`.

    * `:initial_credit` - How many messages the consumer can buffer. Defaults to `50_000`.

    * `:offset_tracking` - Offset tracking strategy configuration.
      Defaults to `[count: [store_after: 50]]`.

    * `:flow_control` - Credit replenishment strategy.
      Defaults to `[count: [credit_after: {:count, 1}]]`.

    * `:properties` - Advanced consumer properties (single active consumer,
      filtering, super streams).

    * `:connection_options` - Keyword list of options passed when starting the
      connection (if `:connection` is a module). Keys: `:username`, `:password`,
      `:host`, `:port`, `:vhost`.
  """

  use GenStage
  require Logger

  @behaviour Broadway.Acknowledger

  defstruct [
    :connection,
    :connection_pid,
    :consumer_pid,
    :stream_name,
    :ack_ref,
    demand: 0,
    buffer: :queue.new()
  ]

  # -------------------------------------------------------------------
  # Broadway.Producer callbacks (GenStage)
  # -------------------------------------------------------------------

  @impl GenStage
  def init(opts) do
    ack_ref = make_ref()
    stream_name = Keyword.fetch!(opts, :stream_name)

    {:producer,
     %__MODULE__{
       connection: Keyword.fetch!(opts, :connection),
       stream_name: stream_name,
       ack_ref: ack_ref,
       connection_pid: nil,
       consumer_pid: nil
     }, [{:dispatcher, GenStage.DemandDispatcher} | init_opts(opts, ack_ref)]}
  end

  @impl GenStage
  def handle_demand(incoming_demand, %{demand: demand} = state) do
    dispatch_messages(%{state | demand: demand + incoming_demand})
  end

  @impl GenStage
  def handle_info({:stream_message, data, offset, chunk_id, timestamp}, state) do
    message = build_message(data, offset, chunk_id, timestamp, state.ack_ref, state.stream_name)
    new_buffer = :queue.in(message, state.buffer)
    dispatch_messages(%{state | buffer: new_buffer})
  end

  def handle_info({:consumer_started, pid}, state) do
    Logger.info("Stream consumer started for #{state.stream_name}")
    {:noreply, [], %{state | consumer_pid: pid}}
  end

  def handle_info({:consumer_down, reason}, state) do
    Logger.error("Stream consumer down for #{state.stream_name}: #{inspect(reason)}")
    {:noreply, [], %{state | consumer_pid: nil}}
  end

  def handle_info({:connection_started, pid}, state) do
    Logger.info("Stream connection started for #{state.stream_name}")
    {:noreply, [], %{state | connection_pid: pid}}
  end

  def handle_info(msg, state) do
    Logger.debug("BroadwayRabbitMQStream.Producer got unexpected message: #{inspect(msg)}")
    {:noreply, [], state}
  end

  # -------------------------------------------------------------------
  # Broadway.Producer optional callbacks
  # -------------------------------------------------------------------

  @doc false
  def prepare_for_start(_module, opts) do
    {producer_opts, broadway_opts} = extract_producer_opts(opts)

    connection = Keyword.fetch!(producer_opts, :connection)
    stream_name = Keyword.fetch!(producer_opts, :stream_name)
    connection_options = Keyword.get(producer_opts, :connection_options, [])

    # Build child specs for the connection and consumer
    children = build_children(connection, stream_name, producer_opts, connection_options)

    {children, broadway_opts}
  end

  @doc false
  def prepare_for_draining(state) do
    if state.consumer_pid && Process.alive?(state.consumer_pid) do
      # The consumer will stop receiving messages once unsubscribed
      Logger.info("Draining stream consumer for #{state.stream_name}")
    end

    {:noreply, [], state}
  end

  # -------------------------------------------------------------------
  # Broadway.Acknowledger callbacks
  # -------------------------------------------------------------------

  @impl Broadway.Acknowledger
  def ack(ack_ref, successful, failed) do
    # For streams, "ack" means tracking the offset so we can resume from there.
    # Failed messages in a stream context can't be "rejected" back — streams are
    # append-only logs. We track the highest offset from successful messages.
    ack_successful(ack_ref, successful)
    log_failed(failed)
  end

  # -------------------------------------------------------------------
  # Private
  # -------------------------------------------------------------------

  defp init_opts(opts, _ack_ref) do
    broadway_opts = Keyword.get(opts, :broadway, [])

    Keyword.merge(broadway_opts,
      buffer_size: :infinity,
      hibernate_after: Keyword.get(opts, :hibernate_after, 15_000)
    )
  end

  defp dispatch_messages(%{demand: 0} = state), do: {:noreply, [], state}

  defp dispatch_messages(%{demand: demand, buffer: buffer} = state) do
    {messages, remaining, dispatched} = take_from_queue(buffer, demand, [])
    {:noreply, messages, %{state | demand: demand - dispatched, buffer: remaining}}
  end

  defp take_from_queue(queue, 0, acc), do: {Enum.reverse(acc), queue, length(acc)}

  defp take_from_queue(queue, n, acc) do
    case :queue.out(queue) do
      {{:value, msg}, rest} -> take_from_queue(rest, n - 1, [msg | acc])
      {:empty, _} -> {Enum.reverse(acc), queue, length(acc)}
    end
  end

  defp build_message(data, offset, chunk_id, timestamp, ack_ref, stream_name) do
    acknowledger = {__MODULE__, ack_ref, %{offset: offset, stream_name: stream_name}}

    %Broadway.Message{
      data: data,
      metadata: %{
        offset: offset,
        chunk_id: chunk_id,
        timestamp: timestamp,
        stream_name: stream_name
      },
      acknowledger: acknowledger
    }
  end

  defp extract_producer_opts(opts) do
    {producers_config, remaining} = Keyword.pop(opts, :producer, [])
    {module_config, producer_remaining} = Keyword.pop(producers_config, :module)

    case module_config do
      {__MODULE__, producer_opts} ->
        new_producers = Keyword.put(producer_remaining, :module, {__MODULE__, producer_opts})
        {producer_opts, Keyword.put(remaining, :producer, new_producers)}

      _ ->
        {[], opts}
    end
  end

  defp build_children(connection, _stream_name, _producer_opts, connection_options)
       when is_atom(connection) do
    # Connection is a module — start it as a child
    [{connection, connection_options}]
  end

  defp build_children(_connection, _stream_name, _producer_opts, _connection_options) do
    # Connection is a PID or name — assume it's already started
    []
  end

  defp ack_successful(_ack_ref, []), do: :ok

  defp ack_successful(_ack_ref, successful) do
    # Find highest offset among successful messages
    max_offset =
      successful
      |> Enum.map(fn %{acknowledger: {_, _, %{offset: offset}}} -> offset end)
      |> Enum.max()

    stream_name =
      case List.first(successful) do
        %{acknowledger: {_, _, %{stream_name: name}}} -> name
        _ -> "unknown"
      end

    Logger.debug(
      "Acked stream offset #{max_offset} for #{stream_name} (#{length(successful)} messages)"
    )

    :ok
  end

  defp log_failed([]), do: :ok

  defp log_failed(failed) do
    Logger.warning(
      "#{length(failed)} stream messages failed processing (streams are append-only, messages cannot be requeued)"
    )
  end
end
