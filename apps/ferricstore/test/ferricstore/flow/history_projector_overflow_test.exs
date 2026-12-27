defmodule Ferricstore.Flow.HistoryProjectorOverflowTest do
  use ExUnit.Case, async: false

  alias Ferricstore.Flow.{HistoryProjector, Keys, NativeOrderedIndex, OrderedIndex}
  alias Ferricstore.Flow.HistoryProjector.Pending

  @queue_full [:ferricstore, :flow, :history_projector, :queue_full]

  setup context do
    unique = System.unique_integer([:positive, :monotonic])
    name = :"history_overflow_#{unique}"

    dir =
      Path.join(System.tmp_dir!(), "ferricstore_history_overflow_#{System.pid()}_#{unique}")

    keydir = :ets.new(:history_overflow_keydir, [:set, :public])
    {index, lookup} = OrderedIndex.table_names(name, 0)
    NativeOrderedIndex.reset(index, lookup)

    settings = [
      flow_history_projector_max_pending_entries: Map.get(context, :max_pending, 1),
      flow_history_projector_flush_interval_ms: Map.get(context, :flush_interval_ms, 10)
    ]

    previous =
      Map.new(settings, fn {key, _} -> {key, Application.fetch_env(:ferricstore, key)} end)

    for {key, value} <- settings, do: Application.put_env(:ferricstore, key, value)

    ctx = %{
      name: name,
      keydir_refs: {keydir},
      checkpoint_flags: :atomics.new(1, signed: false),
      disk_pressure: :atomics.new(1, signed: false),
      write_version: :counters.new(1, [:write_concurrency]),
      keydir_binary_bytes: :atomics.new(1, signed: true),
      flow_history_projected_index: :atomics.new(1, signed: false),
      flow_history_requested_index: :atomics.new(1, signed: false),
      flow_history_projector_flush_failures: :atomics.new(1, signed: false)
    }

    pid =
      start_supervised!(
        {HistoryProjector,
         shard_index: 0, shard_data_path: dir, instance_ctx: ctx, recover_on_init: false}
      )

    on_exit(fn ->
      :telemetry.detach(name)
      Pending.discard(HistoryProjector.name(ctx, 0))
      Ferricstore.Test.LMDBFixture.cleanup_data_dir!(dir)

      for {key, saved} <- previous do
        case saved do
          {:ok, value} -> Application.put_env(:ferricstore, key, value)
          :error -> Application.delete_env(:ferricstore, key)
        end
      end
    end)

    %{ctx: ctx, dir: dir, pid: pid}
  end

  # Looking for overflow used to reserve the whole of a queue no larger than a
  # batch, so what was enqueued in that moment found it full.
  @tag max_pending: 10_000, flush_interval_ms: 60_000
  test "a queue with room is never full while the projector looks for overflow", %{
    ctx: ctx,
    pid: pid
  } do
    test_pid = self()
    on_queue_full(ctx, fn measurements -> send(test_pid, {:queue_full, measurements}) end)

    for index <- 1..2_000 do
      GenServer.cast(pid, :drain_overflow)
      assert :ok = HistoryProjector.enqueue_async(ctx, 0, [entry(index)], index)
    end

    assert {:ok, 2_000} = HistoryProjector.pending_count(ctx, 0, 10_000)
    refute_received {:queue_full, _measurements}
  end

  # The queue is full when the entry comes and written out before the entry is
  # in overflow. The projector then has nothing left that would make it look.
  test "history that reaches overflow after the last flush is written without another write", %{
    ctx: ctx,
    dir: dir
  } do
    settle_startup_drain()

    on_queue_full(ctx, fn _measurements ->
      true =
        Ferricstore.Test.Eventually.eventually(
          fn -> HistoryProjector.pending_count(ctx, 0) == {:ok, 0} end,
          interval: 1
        )
    end)

    assert :ok = HistoryProjector.enqueue_async(ctx, 0, [entry(1)], 1)
    assert :ok = HistoryProjector.enqueue_async(ctx, 0, [entry(2)], 2)
    assert eventually_logged?(dir, [entry(1).key, entry(2).key])
  end

  test "history staged in overflow while the projector looks is written once it is committed", %{
    ctx: ctx,
    dir: dir,
    pid: pid
  } do
    settle_startup_drain()
    projector = HistoryProjector.name(ctx, 0)
    {:ok, sequence} = Pending.append_overflow(projector, [entry(1)])
    :ok = Pending.reserve_replay_range(projector, [entry(1)])
    GenServer.cast(pid, :drain_overflow)
    assert {:ok, 0} = HistoryProjector.pending_count(ctx, 0)

    :ok = Pending.commit_overflow(projector, sequence)
    assert eventually_logged?(dir, [entry(1).key])
  end

  # A projector that writes for a while must not come back to a drain request
  # for every batch applied meanwhile. One entry fits the queue, two do not.
  @tag max_pending: 2, flush_interval_ms: 60_000
  test "overflow written while the projector is busy asks for one drain", %{ctx: ctx, pid: pid} do
    settle_startup_drain()
    assert :ok = HistoryProjector.enqueue_async(ctx, 0, [entry(1)], 1)
    assert {:ok, 1} = HistoryProjector.pending_count(ctx, 0)
    :ok = :sys.suspend(pid)

    for index <- 1..5 do
      batch = [entry(2 * index), entry(2 * index + 1)]
      assert :ok = HistoryProjector.enqueue_async(ctx, 0, batch, 2 * index + 1)
    end

    assert {:messages, [{:"$gen_cast", :drain_overflow}]} = Process.info(pid, :messages)

    :ok = :sys.resume(pid)
    assert :ok = HistoryProjector.flush(ctx, 0)
    assert {:ok, false} = HistoryProjector.history_pending?(ctx, 0)
  end

  # A projector looks for overflow once right after it starts, which would hide
  # that nothing else makes it look.
  defp settle_startup_drain, do: Process.sleep(20)

  # The handler runs in the process that enqueues, between the refused
  # reservation and the write to overflow.
  defp on_queue_full(ctx, fun) do
    :ok =
      :telemetry.attach(
        ctx.name,
        @queue_full,
        fn _event, measurements, %{instance: instance}, _config ->
          if instance == ctx.name, do: fun.(measurements)
        end,
        nil
      )
  end

  defp eventually_logged?(dir, keys) do
    Ferricstore.Test.Eventually.eventually(fn -> logged_keys(dir) == keys end)
  end

  defp logged_keys(dir) do
    {:ok, file_ids} = HistoryProjector.Files.list(dir)

    Enum.flat_map(file_ids, fn file_id ->
      {:ok, keys} =
        HistoryProjector.Log.reduce_metadata_pages_buffered(
          HistoryProjector.history_file_path(dir, file_id),
          0,
          [],
          fn {key, _offset, _size, _expire_at_ms, _tombstone?}, acc -> [key | acc] end
        )

      Enum.reverse(keys)
    end)
  end

  defp entry(index) do
    id = "overflow-#{index}"
    event_ms = 1_000 + index
    event_id = "#{event_ms}-1"

    %{
      key: Keys.stream_entry_key(id, event_id, nil),
      expire_at_ms: 0,
      history_key: Keys.history_key(id),
      event_id: event_id,
      event_ms: event_ms,
      version: 1,
      value: "history-#{index}",
      ra_index: index
    }
  end
end
