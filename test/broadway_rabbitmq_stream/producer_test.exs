defmodule BroadwayRabbitMQStream.ProducerTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias BroadwayRabbitMQStream.Producer

  describe "init/1" do
    test "requires :connection option" do
      assert_raise KeyError, ~r/key :connection not found/, fn ->
        Producer.init(stream_name: "test")
      end
    end

    test "requires :stream_name option" do
      assert_raise KeyError, ~r/key :stream_name not found/, fn ->
        Producer.init(connection: FakeConnection)
      end
    end

    test "initializes with valid options" do
      {:producer, state, opts} =
        Producer.init(connection: FakeConnection, stream_name: "test_stream")

      assert state.connection == FakeConnection
      assert state.stream_name == "test_stream"
      assert state.demand == 0
      assert :queue.is_empty(state.buffer)
      # Should not override Broadway's expected dispatcher
      refute Keyword.has_key?(opts, :dispatcher)
      assert opts == [buffer_size: :infinity]
      # Should have sent :start_consumer to self
      assert_received :start_consumer
    end

    test "does not leak :broadway or :hibernate_after options into GenStage producer options" do
      {:producer, _state, opts} =
        Producer.init(
          connection: FakeConnection,
          stream_name: "test_stream",
          hibernate_after: 5_000,
          broadway: [
            name: TestBroadway,
            index: 0,
            producer: [module: {Producer, []}, concurrency: 1],
            processors: [default: [concurrency: 2]]
          ]
        )

      refute Keyword.has_key?(opts, :dispatcher)
      refute Keyword.has_key?(opts, :hibernate_after)
      refute Keyword.has_key?(opts, :name)
      refute Keyword.has_key?(opts, :index)
      refute Keyword.has_key?(opts, :producer)
      refute Keyword.has_key?(opts, :processors)
      assert opts == [buffer_size: :infinity]
    end

    test "preserves explicit valid GenStage producer options" do
      {:producer, _state, opts} =
        Producer.init(
          connection: FakeConnection,
          stream_name: "test_stream",
          buffer_size: 500,
          buffer_keep: :first,
          demand: :accumulate,
          dispatcher: GenStage.BroadcastDispatcher
        )

      assert opts[:buffer_size] == 500
      assert opts[:buffer_keep] == :first
      assert opts[:demand] == :accumulate
      assert opts[:dispatcher] == GenStage.BroadcastDispatcher
    end

    test "ignores nil GenStage producer option values and deduplicates repeated keys" do
      {:producer, _state, opts} =
        Producer.init(
          connection: FakeConnection,
          stream_name: "test_stream",
          dispatcher: nil,
          dispatcher: GenStage.BroadcastDispatcher,
          buffer_size: 250,
          buffer_size: 500
        )

      refute Keyword.has_key?(opts, :dispatcher)
      assert opts == [buffer_size: 250]
    end
  end

  describe "handle_demand/2" do
    test "accumulates demand when buffer is empty" do
      state = build_state()

      {:noreply, [], state} = Producer.handle_demand(5, state)
      assert state.demand == 5

      {:noreply, [], state} = Producer.handle_demand(3, state)
      assert state.demand == 8
    end

    test "dispatches buffered messages when demand arrives" do
      state = build_state()
      state = enqueue_messages(state, 3)

      {:noreply, messages, state} = Producer.handle_demand(2, state)
      assert length(messages) == 2
      assert state.demand == 0
      assert :queue.len(state.buffer) == 1
    end

    test "dispatches all buffered messages when demand exceeds buffer" do
      state = build_state()
      state = enqueue_messages(state, 2)

      {:noreply, messages, state} = Producer.handle_demand(5, state)
      assert length(messages) == 2
      assert state.demand == 3
      assert :queue.is_empty(state.buffer)
    end
  end

  describe "handle_info/2 with :stream_message" do
    test "dispatches immediately when there is pending demand" do
      state = %{build_state() | demand: 5}

      {:noreply, messages, state} =
        Producer.handle_info({:stream_message, "hello", 1, 1, 1000}, state)

      assert length(messages) == 1
      assert state.demand == 4

      [msg] = messages
      assert msg.data == "hello"
      assert msg.metadata.offset == 1
      assert msg.metadata.chunk_id == 1
      assert msg.metadata.timestamp == 1000
    end

    test "buffers when there is no demand" do
      state = build_state()

      {:noreply, [], state} =
        Producer.handle_info({:stream_message, "hello", 1, 1, 1000}, state)

      assert :queue.len(state.buffer) == 1
    end

    test "message has correct acknowledger" do
      state = %{build_state() | demand: 1}

      {:noreply, [msg], _state} =
        Producer.handle_info({:stream_message, "data", 42, 10, 2000}, state)

      {module, _ref, ack_data} = msg.acknowledger
      assert module == Producer
      assert ack_data.offset == 42
      assert ack_data.stream_name == "test_stream"
    end
  end

  describe "handle_info/2 with :DOWN (consumer crash)" do
    test "clears consumer_pid and schedules restart" do
      state = %{build_state() | consumer_pid: self()}
      ref = make_ref()

      capture_log(fn ->
        {:noreply, [], new_state} =
          Producer.handle_info({:DOWN, ref, :process, self(), :normal}, state)

        assert new_state.consumer_pid == nil
      end)

      # Should schedule a restart after 5s
      assert_receive :start_consumer, 6_000
    end
  end

  describe "handle_info/2 with unexpected messages" do
    test "handles gracefully" do
      state = build_state()

      capture_log(fn ->
        {:noreply, [], ^state} = Producer.handle_info(:unexpected, state)
      end)
    end
  end

  describe "ack/3" do
    test "handles empty successful and failed lists" do
      assert :ok == Producer.ack(make_ref(), [], [])
    end

    test "handles successful messages" do
      ref = make_ref()

      successful = [
        build_ack_message(ref, 1, "test"),
        build_ack_message(ref, 5, "test"),
        build_ack_message(ref, 3, "test")
      ]

      capture_log(fn ->
        assert :ok == Producer.ack(ref, successful, [])
      end)
    end

    test "handles failed messages" do
      ref = make_ref()
      failed = [build_ack_message(ref, 2, "test")]

      capture_log(fn ->
        assert :ok == Producer.ack(ref, [], failed)
      end)
    end
  end

  describe "message ordering" do
    test "messages are dispatched in FIFO order" do
      state = build_state()
      state = enqueue_messages(state, 5)

      {:noreply, messages, _state} = Producer.handle_demand(5, state)

      offsets = Enum.map(messages, & &1.metadata.offset)
      assert offsets == [0, 1, 2, 3, 4]
    end

    test "interleaved demand and messages maintain order" do
      state = %{build_state() | demand: 0}

      {:noreply, [], state} =
        Producer.handle_info({:stream_message, "a", 0, 0, 100}, state)

      {:noreply, [], state} =
        Producer.handle_info({:stream_message, "b", 1, 1, 200}, state)

      {:noreply, [msg1], state} = Producer.handle_demand(1, state)
      assert msg1.data == "a"

      {:noreply, [], state} =
        Producer.handle_info({:stream_message, "c", 2, 2, 300}, state)

      assert :queue.len(state.buffer) == 2

      {:noreply, [msg2, msg3], _state} = Producer.handle_demand(2, state)
      assert msg2.data == "b"
      assert msg3.data == "c"
    end

    test "FIFO order preserved across demand cycles" do
      state = build_state()

      {:noreply, [], state} =
        Producer.handle_info({:stream_message, "first", 0, 0, 100}, state)

      {:noreply, [], state} =
        Producer.handle_info({:stream_message, "second", 1, 1, 200}, state)

      {:noreply, [], state} =
        Producer.handle_info({:stream_message, "third", 2, 2, 300}, state)

      {:noreply, [msg1, msg2], state} = Producer.handle_demand(2, state)
      assert msg1.data == "first"
      assert msg2.data == "second"

      {:noreply, [msg3], _state} = Producer.handle_demand(1, state)
      assert msg3.data == "third"
    end
  end

  describe "prepare_for_start/2" do
    test "returns connection child spec when connection is a module" do
      opts = [
        producer: [
          module:
            {Producer,
             [
               connection: FakeConnection,
               stream_name: "test",
               connection_options: [host: "localhost"]
             ]}
        ]
      ]

      {children, _broadway_opts} = Producer.prepare_for_start(nil, opts)
      assert [{FakeConnection, [host: "localhost"]}] = children
    end

    test "returns empty children when start_connection is false" do
      opts = [
        producer: [
          module:
            {Producer,
             [
               connection: FakeConnection,
               stream_name: "test",
               start_connection: false
             ]}
        ]
      ]

      {children, _broadway_opts} = Producer.prepare_for_start(nil, opts)
      assert children == []
    end

    test "returns empty children when connection is not a module" do
      opts = [
        producer: [
          module:
            {Producer,
             [
               connection: self(),
               stream_name: "test"
             ]}
        ]
      ]

      {children, _broadway_opts} = Producer.prepare_for_start(nil, opts)
      assert children == []
    end
  end

  # -------------------------------------------------------------------
  # Helpers
  # -------------------------------------------------------------------

  defp build_state do
    ack_ref = make_ref()

    %Producer{
      connection: FakeConnection,
      stream_name: "test_stream",
      ack_ref: ack_ref,
      opts: [stream_name: "test_stream", connection: FakeConnection],
      demand: 0,
      buffer: :queue.new()
    }
  end

  defp enqueue_messages(state, count) do
    Enum.reduce(0..(count - 1), state, fn i, acc ->
      msg = %Broadway.Message{
        data: "message_#{i}",
        metadata: %{
          offset: i,
          chunk_id: i,
          timestamp: 1000 + i,
          stream_name: acc.stream_name
        },
        acknowledger: {Producer, acc.ack_ref, %{offset: i, stream_name: acc.stream_name}}
      }

      %{acc | buffer: :queue.in(msg, acc.buffer)}
    end)
  end

  defp build_ack_message(ref, offset, stream_name) do
    %Broadway.Message{
      data: "data",
      metadata: %{offset: offset},
      acknowledger: {Producer, ref, %{offset: offset, stream_name: stream_name}}
    }
  end
end
