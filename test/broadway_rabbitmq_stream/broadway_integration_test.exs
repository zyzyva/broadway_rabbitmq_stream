defmodule BroadwayRabbitMQStream.BroadwayIntegrationTest do
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias BroadwayRabbitMQStream.Producer
  alias RabbitMQStream.Message.Types.DeliverData
  alias RabbitMQStream.OsirisChunk

  defmodule FakeStreamConnection do
    use GenServer

    def start_link(test_pid) do
      GenServer.start_link(__MODULE__, test_pid)
    end

    def deliver(conn, messages, chunk_id \\ 0, timestamp \\ 1_700_000_000)
        when is_list(messages) do
      GenServer.call(conn, {:deliver, messages, chunk_id, timestamp})
    end

    @impl true
    def init(test_pid) do
      {:ok, %{test_pid: test_pid, subscriber_pid: nil}}
    end

    @impl true
    def handle_call({:query_offset, _opts}, _from, state) do
      {:reply, {:error, :offset_not_found}, state}
    end

    def handle_call({:subscribe, opts}, _from, state) do
      subscriber_pid = Keyword.fetch!(opts, :pid)
      stream_name = Keyword.fetch!(opts, :stream_name)
      send(state.test_pid, {:subscribed, subscriber_pid, stream_name})
      {:reply, {:ok, 1}, %{state | subscriber_pid: subscriber_pid}}
    end

    def handle_call({:unsubscribe, opts}, _from, state) do
      send(state.test_pid, {:unsubscribed, Keyword.fetch!(opts, :subscription_id)})
      {:reply, :ok, %{state | subscriber_pid: nil}}
    end

    def handle_call(
          {:deliver, messages, chunk_id, timestamp},
          _from,
          %{subscriber_pid: pid} = state
        )
        when is_pid(pid) do
      count = length(messages)

      chunk = %OsirisChunk{
        chunk_type: :chunk_user,
        num_entries: count,
        num_records: count,
        timestamp: timestamp,
        epoch: 1,
        chunk_id: chunk_id,
        chunk_crc: 0,
        data_length: Enum.reduce(messages, 0, &(byte_size(&1) + &2)),
        trailer_length: 0,
        data_entries: messages
      }

      send(pid, {:deliver, %DeliverData{subscription_id: 1, osiris_chunk: chunk}})
      {:reply, :ok, state}
    end

    @impl true
    def handle_cast({:store_offset, _opts}, state), do: {:noreply, state}
    def handle_cast({:credit, _opts}, state), do: {:noreply, state}
  end

  defmodule FakeNamedConnection do
    use GenServer

    def start_link(opts) do
      GenServer.start_link(__MODULE__, opts, name: __MODULE__)
    end

    def deliver(messages, chunk_id \\ 0, timestamp \\ 1_700_000_000) when is_list(messages) do
      FakeStreamConnection.deliver(__MODULE__, messages, chunk_id, timestamp)
    end

    @impl true
    def init(opts) do
      test_pid = Keyword.fetch!(opts, :test_pid)
      send(test_pid, {:connection_started, self(), opts})
      FakeStreamConnection.init(test_pid)
    end

    @impl true
    def handle_call(msg, from, state), do: FakeStreamConnection.handle_call(msg, from, state)

    @impl true
    def handle_cast(msg, state), do: FakeStreamConnection.handle_cast(msg, state)
  end

  defmodule TestPipeline do
    use Broadway

    def start_link(opts) do
      Broadway.start_link(__MODULE__, opts)
    end

    @impl true
    def handle_message(_processor, message, %{test_pid: test_pid}) do
      send(test_pid, {:handled, self(), message})
      message
    end

    @impl true
    def handle_batch(batcher, messages, _batch_info, %{test_pid: test_pid}) do
      send(test_pid, {:handled_batch, batcher, messages})
      messages
    end
  end

  defmodule TestConsumer do
    use GenStage

    def start_link(opts) do
      GenStage.start_link(__MODULE__, opts)
    end

    @impl true
    def init(opts) do
      {:consumer, %{test_pid: Keyword.fetch!(opts, :test_pid)}}
    end

    @impl true
    def handle_events(events, _from, state) do
      send(state.test_pid, {:consumed, self(), events})
      {:noreply, [], state}
    end
  end

  describe "Broadway integration" do
    test "starts and processes messages without processor :partition_by" do
      conn = start_supervised!({FakeStreamConnection, self()})
      pipeline_name = :"TestPipelineDefault_#{System.unique_integer([:positive])}"

      capture_log(fn ->
        _broadway =
          start_supervised!(
            {TestPipeline,
             name: pipeline_name,
             context: %{test_pid: self()},
             producer: [
               module:
                 {Producer,
                  [
                    connection: conn,
                    stream_name: "default_stream",
                    start_connection: false
                  ]},
               concurrency: 1
             ],
             processors: [
               default: [concurrency: 2]
             ]}
          )

        assert_receive {:subscribed, consumer_pid, "default_stream"}, 2_000
        consumer_ref = Process.monitor(consumer_pid)

        :ok = FakeStreamConnection.deliver(conn, ["hello", "world"], 0, 12_345)

        assert_receive {:handled, _proc1, %Broadway.Message{data: "hello"} = msg1}, 2_000
        assert_receive {:handled, _proc2, %Broadway.Message{data: "world"} = msg2}, 2_000

        assert msg1.metadata.stream_name == "default_stream"
        assert msg1.metadata.timestamp == 12_345
        assert msg2.metadata.stream_name == "default_stream"

        :ok = stop_supervised!(TestPipeline)
        assert_receive {:DOWN, ^consumer_ref, :process, ^consumer_pid, _reason}, 2_000
      end)
    end

    test "starts and routes messages with processor :partition_by" do
      conn = start_supervised!({FakeStreamConnection, self()})
      pipeline_name = :"TestPipelinePartitioned_#{System.unique_integer([:positive])}"

      capture_log(fn ->
        _broadway =
          start_supervised!(
            {TestPipeline,
             name: pipeline_name,
             context: %{test_pid: self()},
             producer: [
               module:
                 {Producer,
                  [
                    connection: conn,
                    stream_name: "partitioned_stream",
                    start_connection: false
                  ]},
               concurrency: 1
             ],
             processors: [
               default: [
                 concurrency: 3,
                 partition_by: fn msg -> String.to_integer(msg.data) end
               ]
             ]}
          )

        assert_receive {:subscribed, consumer_pid, "partitioned_stream"}, 2_000
        consumer_ref = Process.monitor(consumer_pid)

        :ok = FakeStreamConnection.deliver(conn, ["0", "1", "2", "0", "1", "2"], 0)

        assert_receive {:handled, proc_0a, %Broadway.Message{data: "0"}}, 2_000
        assert_receive {:handled, proc_0b, %Broadway.Message{data: "0"}}, 2_000
        assert_receive {:handled, proc_1a, %Broadway.Message{data: "1"}}, 2_000
        assert_receive {:handled, proc_1b, %Broadway.Message{data: "1"}}, 2_000
        assert_receive {:handled, proc_2a, %Broadway.Message{data: "2"}}, 2_000
        assert_receive {:handled, proc_2b, %Broadway.Message{data: "2"}}, 2_000

        assert proc_0a == proc_0b
        assert proc_1a == proc_1b
        assert proc_2a == proc_2b
        assert MapSet.size(MapSet.new([proc_0a, proc_1a, proc_2a])) == 3

        :ok = stop_supervised!(TestPipeline)
        assert_receive {:DOWN, ^consumer_ref, :process, ^consumer_pid, _reason}, 2_000
      end)
    end

    test "starts with default start_connection: true, connection_options, rate_limiting, and spawn_opt" do
      pipeline_name = :"TestPipelineDefaultWiring_#{System.unique_integer([:positive])}"

      capture_log(fn ->
        _broadway =
          start_supervised!(
            {TestPipeline,
             name: pipeline_name,
             context: %{test_pid: self()},
             producer: [
               module:
                 {Producer,
                  [
                    connection: FakeNamedConnection,
                    stream_name: "default_wired_stream",
                    connection_options: [test_pid: self(), host: "fake-host"]
                  ]},
               concurrency: 1,
               rate_limiting: [allowed_messages: 100, interval: 1_000],
               spawn_opt: [min_heap_size: 1024]
             ],
             processors: [
               default: [concurrency: 2]
             ]}
          )

        assert_receive {:connection_started, conn_pid, conn_opts}, 2_000
        assert conn_opts[:host] == "fake-host"
        conn_ref = Process.monitor(conn_pid)

        assert_receive {:subscribed, consumer_pid, "default_wired_stream"}, 2_000
        consumer_ref = Process.monitor(consumer_pid)

        :ok = FakeNamedConnection.deliver(["wired_msg"], 0)

        assert_receive {:handled, _proc, %Broadway.Message{data: "wired_msg"} = msg}, 2_000
        assert msg.metadata.stream_name == "default_wired_stream"

        :ok = stop_supervised!(TestPipeline)
        assert_receive {:DOWN, ^consumer_ref, :process, ^consumer_pid, _reason}, 2_000
        assert_receive {:DOWN, ^conn_ref, :process, ^conn_pid, _reason}, 2_000
      end)
    end

    test "starts with top-level :partition_by, :hibernate_after, and batchers" do
      conn = start_supervised!({FakeStreamConnection, self()})
      pipeline_name = :"TestPipelineBatched_#{System.unique_integer([:positive])}"

      capture_log(fn ->
        _broadway =
          start_supervised!(
            {TestPipeline,
             name: pipeline_name,
             context: %{test_pid: self()},
             hibernate_after: 5_000,
             partition_by: fn msg -> :erlang.phash2(msg.data) end,
             producer: [
               module:
                 {Producer,
                  [
                    connection: conn,
                    stream_name: "batched_stream",
                    start_connection: false
                  ]},
               concurrency: 1
             ],
             processors: [
               default: [concurrency: 2]
             ],
             batchers: [
               default: [concurrency: 1, batch_size: 2, batch_timeout: 100]
             ]}
          )

        assert_receive {:subscribed, consumer_pid, "batched_stream"}, 2_000
        consumer_ref = Process.monitor(consumer_pid)

        :ok = FakeStreamConnection.deliver(conn, ["one", "two"], 0)

        assert_receive {:handled_batch, :default, messages}, 2_000
        assert Enum.sort(Enum.map(messages, & &1.data)) == ["one", "two"]

        :ok = stop_supervised!(TestPipeline)
        assert_receive {:DOWN, ^consumer_ref, :process, ^consumer_pid, _reason}, 2_000
      end)
    end

    test "prepare_for_draining/1 stops a live stream consumer and unsubscribes" do
      conn = start_supervised!({FakeStreamConnection, self()})

      capture_log(fn ->
        {:producer, state, _opts} =
          Producer.init(connection: conn, stream_name: "drain_stream")

        assert_received :start_consumer

        {:noreply, [], %Producer{consumer_pid: consumer_pid} = state} =
          Producer.handle_info(:start_consumer, state)

        assert is_pid(consumer_pid)
        consumer_ref = Process.monitor(consumer_pid)

        assert_receive {:subscribed, ^consumer_pid, "drain_stream"}, 2_000

        {:noreply, [], drained_state} = Producer.prepare_for_draining(state)
        assert drained_state.consumer_pid == nil

        assert_receive {:unsubscribed, 1}, 2_000
        assert_receive {:DOWN, ^consumer_ref, :process, ^consumer_pid, :normal}, 2_000
        refute Process.alive?(consumer_pid)
      end)
    end
  end

  describe "standalone GenStage usage" do
    test "starts as a standalone GenStage producer with default DemandDispatcher" do
      conn = start_supervised!({FakeStreamConnection, self()})

      capture_log(fn ->
        producer =
          start_supervised!(%{
            id: :standalone_producer,
            start:
              {GenStage, :start_link,
               [Producer, [connection: conn, stream_name: "standalone_stream"]]}
          })

        consumer = start_supervised!({TestConsumer, test_pid: self()})
        {:ok, _ref} = GenStage.sync_subscribe(consumer, to: producer)

        assert_receive {:subscribed, consumer_pid, "standalone_stream"}, 2_000
        consumer_ref = Process.monitor(consumer_pid)

        :ok = FakeStreamConnection.deliver(conn, ["standalone_msg"], 0)

        assert_receive {:consumed, ^consumer, [%Broadway.Message{data: "standalone_msg"} = msg]},
                       2_000

        assert msg.metadata.stream_name == "standalone_stream"

        stop_supervised!(TestConsumer)
        stop_supervised!(:standalone_producer)
        assert_receive {:DOWN, ^consumer_ref, :process, ^consumer_pid, _reason}, 2_000
      end)
    end

    test "supports explicit custom :dispatcher in standalone mode" do
      conn = start_supervised!({FakeStreamConnection, self()})

      capture_log(fn ->
        producer =
          start_supervised!(%{
            id: :broadcast_producer,
            start:
              {GenStage, :start_link,
               [
                 Producer,
                 [
                   connection: conn,
                   stream_name: "broadcast_stream",
                   dispatcher: GenStage.BroadcastDispatcher
                 ]
               ]}
          })

        consumer1 =
          start_supervised!(Supervisor.child_spec({TestConsumer, test_pid: self()}, id: :c1))

        consumer2 =
          start_supervised!(Supervisor.child_spec({TestConsumer, test_pid: self()}, id: :c2))

        {:ok, _ref1} = GenStage.sync_subscribe(consumer1, to: producer)
        {:ok, _ref2} = GenStage.sync_subscribe(consumer2, to: producer)

        assert_receive {:subscribed, consumer_pid, "broadcast_stream"}, 2_000
        consumer_ref = Process.monitor(consumer_pid)

        :ok = FakeStreamConnection.deliver(conn, ["broadcast_msg"], 0)

        assert_receive {:consumed, ^consumer1, [%Broadway.Message{data: "broadcast_msg"}]}, 2_000
        assert_receive {:consumed, ^consumer2, [%Broadway.Message{data: "broadcast_msg"}]}, 2_000

        stop_supervised!(:c2)
        stop_supervised!(:c1)
        stop_supervised!(:broadcast_producer)
        assert_receive {:DOWN, ^consumer_ref, :process, ^consumer_pid, _reason}, 2_000
      end)
    end
  end
end
