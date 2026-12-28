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

    * `:start_connection` - Whether to start the connection process as a child
      of the Broadway supervisor. Set to `false` if the connection is already
      started in your application's supervision tree. Defaults to `true`.

    * `:buffer_size` - `GenStage` producer buffer size. Defaults to `:infinity`.

    * `:buffer_keep` - `GenStage` producer buffer retention policy (`:first` or `:last`).
      Uses the `GenStage` default when omitted.

    * `:demand` - `GenStage` producer demand mode (`:forward` or `:accumulate`).
      Uses the `GenStage` default when omitted.

    * `:dispatcher` - Custom `GenStage` dispatcher for standalone `GenStage` usage only.
      Do not set this option when running under Broadway, as Broadway configures the
      producer's dispatcher itself (for example, when using `:partition_by`).

  ## Architecture

  Each Broadway producer instance starts its own `BroadwayRabbitMQStream.StreamConsumer`
  process. The consumer receives messages via `handle_message/3` and forwards them to
  the producer as `{:stream_message, data, offset, chunk_id, timestamp}` tuples.
  The producer buffers these and dispatches them according to GenStage demand.

  Offset tracking is handled by the `RabbitMQStream.Consumer` itself using the
  configured `:offset_tracking` strategy. The Broadway acknowledger logs completions
  but does not need to manually store offsets — the stream consumer handles that.
  """

  use GenStage
  require Logger

  @behaviour Broadway.Acknowledger
  @behaviour Broadway.Producer

  defstruct [
    :connection,
    :consumer_pid,
    :stream_name,
    :ack_ref,
    :opts,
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
    connection = Keyword.fetch!(opts, :connection)

    state = %__MODULE__{
      connection: connection,
      stream_name: stream_name,
      ack_ref: ack_ref,
      opts: opts,
      consumer_pid: nil
    }

    # Start the consumer asynchronously to avoid blocking init
    send(self(), :start_consumer)

    {:producer, state, producer_opts(opts)}
  end

  @impl GenStage
  def handle_demand(incoming_demand, %{demand: demand} = state) do
    dispatch_messages(%{state | demand: demand + incoming_demand})
  end

  @impl GenStage
  def handle_info(:start_consumer, state) do
    case start_consumer(state) do
      {:ok, pid} ->
        Process.monitor(pid)
        Logger.info("Stream consumer started for #{state.stream_name}")
        {:noreply, [], %{state | consumer_pid: pid}}

      {:error, reason} ->
        Logger.error(
          "Failed to start stream consumer for #{state.stream_name}: #{inspect(reason)}"
        )

        Process.send_after(self(), :start_consumer, 5_000)
        {:noreply, [], state}
    end
  end

  def handle_info({:stream_message, data, offset, chunk_id, timestamp}, state) do
    message = build_message(data, offset, chunk_id, timestamp, state.ack_ref, state.stream_name)
    new_buffer = :queue.in(message, state.buffer)
    dispatch_messages(%{state | buffer: new_buffer})
  end

  def handle_info({:DOWN, _ref, :process, pid, reason}, %{consumer_pid: pid} = state) do
    Logger.error("Stream consumer down for #{state.stream_name}: #{inspect(reason)}")
    Process.send_after(self(), :start_consumer, 5_000)
    {:noreply, [], %{state | consumer_pid: nil}}
  end

  def handle_info(msg, state) do
    Logger.debug("BroadwayRabbitMQStream.Producer got unexpected message: #{inspect(msg)}")
    {:noreply, [], state}
  end

  # -------------------------------------------------------------------
  # Broadway.Producer optional callbacks
  # -------------------------------------------------------------------

  @doc false
  @impl Broadway.Producer
  def prepare_for_start(_module, opts) do
    {producer_opts, broadway_opts} = extract_producer_opts(opts)

    connection = Keyword.get(producer_opts, :connection)
    connection_options = Keyword.get(producer_opts, :connection_options, [])

    start_connection = Keyword.get(producer_opts, :start_connection, true)

    children =
      if start_connection && is_atom(connection) && connection != nil do
        [{connection, connection_options}]
      else
        []
      end

    {children, broadway_opts}
  end

  @doc false
  @impl Broadway.Producer
  def prepare_for_draining(state) do
    if state.consumer_pid && Process.alive?(state.consumer_pid) do
      Logger.info("Draining stream consumer for #{state.stream_name}")
      GenServer.stop(state.consumer_pid, :normal, 5_000)
    end

    {:noreply, [], %{state | consumer_pid: nil}}
  end

  # -------------------------------------------------------------------
  # Broadway.Acknowledger callbacks
  # -------------------------------------------------------------------

  @impl Broadway.Acknowledger
  def ack(ack_ref, successful, failed) do
    ack_successful(ack_ref, successful)
    log_failed(failed)
  end

  # -------------------------------------------------------------------
  # Private — consumer lifecycle
  # -------------------------------------------------------------------

  defp start_consumer(state) do
    consumer_opts = [
      connection: state.connection,
      stream_name: state.stream_name,
      initial_offset: Keyword.get(state.opts, :initial_offset, :first),
      private: %{producer_pid: self()}
    ]

    consumer_opts =
      consumer_opts
      |> maybe_put(:initial_credit, Keyword.get(state.opts, :initial_credit))
      |> maybe_put(:offset_tracking, Keyword.get(state.opts, :offset_tracking))
      |> maybe_put(:flow_control, Keyword.get(state.opts, :flow_control))
      |> maybe_put(:properties, Keyword.get(state.opts, :properties))

    BroadwayRabbitMQStream.StreamConsumer.start_link(consumer_opts)
  end

  defp maybe_put(opts, _key, nil), do: opts
  defp maybe_put(opts, key, value), do: Keyword.put(opts, key, value)

  # -------------------------------------------------------------------
  # Private — message dispatch
  # -------------------------------------------------------------------

  @gen_stage_producer_opts [:buffer_size, :buffer_keep, :demand, :dispatcher]

  defp producer_opts(opts) do
    @gen_stage_producer_opts
    |> Enum.reduce([], fn key, acc ->
      case Keyword.get(opts, key) do
        nil -> acc
        value -> [{key, value} | acc]
      end
    end)
    |> Keyword.put_new(:buffer_size, :infinity)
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

  defp ack_successful(_ack_ref, []), do: :ok

  defp ack_successful(_ack_ref, successful) do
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
