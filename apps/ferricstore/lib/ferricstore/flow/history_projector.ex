defmodule Ferricstore.Flow.HistoryProjector do
  @moduledoc false

  use GenServer
  require Logger
  alias Ferricstore.Bitcask.NIF
  alias Ferricstore.Flow.HistoryProjector.Config
  alias Ferricstore.Flow.HistoryProjector.Keydir
  alias Ferricstore.Flow.HistoryProjector.Merge
  alias Ferricstore.Flow.HistoryProjector.Pending
  alias Ferricstore.Flow.HistoryProjector.Recovery
  alias Ferricstore.Flow.HistoryProjector.Storage
  alias Ferricstore.Flow.HistoryProjector.Telemetry
  alias Ferricstore.Flow.HistoryProjector.Trim
  alias Ferricstore.Flow.HistoryProjector.ValueProjection
  alias Ferricstore.Flow.HistoryProjectedIndex
  alias Ferricstore.Flow.HistoryRecoveryCheckpoint
  alias Ferricstore.Store.{DiskPressure, WriteVersion}

  @retry_interval_ms 50
  @flush_drain_limit 16
  @stop_enqueue_wait_ms 250

  @type entry :: %{
          required(:key) => binary(),
          required(:expire_at_ms) => non_neg_integer(),
          required(:history_key) => binary(),
          required(:event_id) => binary(),
          required(:event_ms) => non_neg_integer(),
          required(:version) => non_neg_integer(),
          optional(:value) => binary(),
          optional(:record) => map(),
          optional(:event) => binary(),
          optional(:now_ms) => non_neg_integer(),
          optional(:meta) => map(),
          optional(:terminal?) => boolean(),
          optional(:history_max_events) => pos_integer(),
          optional(:ra_index) => non_neg_integer() | nil
        }

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    shard_index = Keyword.fetch!(opts, :shard_index)
    instance_ctx = Keyword.get(opts, :instance_ctx)
    GenServer.start_link(__MODULE__, opts, name: name(instance_ctx, shard_index))
  end

  @spec recover(map() | nil, non_neg_integer(), binary(), :ets.tid() | atom() | nil) ::
          :ok | {:error, term()}
  def recover(instance_ctx, shard_index, shard_data_path, keydir_override \\ nil) do
    case ensure_history_file(shard_data_path) do
      :ok ->
        projected = HistoryProjectedIndex.read(shard_data_path)
        publish_projected_index(instance_ctx, shard_index, shard_data_path, projected)

        keydir = keydir_override || keydir(instance_ctx, shard_index)

        case HistoryRecoveryCheckpoint.recovery_offset(shard_data_path, keydir, projected) do
          {:ok, {file_id, offset} = start} ->
            :telemetry.execute(
              [:ferricstore, :flow, :history_recovery_checkpoint],
              %{prefix_bytes: offset},
              %{shard_index: shard_index, status: :reused, file_id: file_id}
            )

            recover_history_log(instance_ctx, shard_index, shard_data_path, keydir, start)

          :full_scan ->
            recover_full_history_log(
              instance_ctx,
              shard_index,
              shard_data_path,
              keydir,
              projected
            )

          {:error, reason} = error ->
            emit_recover_error(instance_ctx, shard_index, reason)
            error
        end

      {:error, reason} = error ->
        emit_recover_error(instance_ctx, shard_index, {:ensure_history_file_failed, reason})
        error

      other ->
        reason = {:ensure_history_file_failed, other}
        emit_recover_error(instance_ctx, shard_index, reason)
        {:error, reason}
    end
  rescue
    error ->
      reason = {:history_projector_recover_failed, error}
      emit_recover_error(instance_ctx, shard_index, reason)
      {:error, reason}
  end

  defp recover_full_history_log(instance_ctx, shard_index, shard_data_path, keydir, projected) do
    if Recovery.skip_history_log_recover?(shard_data_path, projected) do
      :ok
    else
      with :ok <- recover_history_log(instance_ctx, shard_index, shard_data_path, keydir, 0) do
        case HistoryRecoveryCheckpoint.publish(shard_data_path, keydir) do
          :ok ->
            :ok

          {:error, {kind, reason}}
          when kind in [:checkpoint_write_failed, :checkpoint_validation_failed] ->
            Logger.warning("Flow history recovery checkpoint unavailable: #{inspect(reason)}")
            :ok

          {:error, reason} ->
            emit_recover_error(instance_ctx, shard_index, reason)
            {:error, reason}
        end
      end
    end
  end

  defp recover_history_log(instance_ctx, shard_index, shard_data_path, keydir, start_offset) do
    case Recovery.recover_history_log(
           instance_ctx,
           shard_index,
           shard_data_path,
           keydir,
           start_offset
         ) do
      :ok ->
        :ok

      {:error, reason} = error ->
        emit_recover_error(instance_ctx, shard_index, reason)
        error
    end
  end

  @spec name(map() | nil, non_neg_integer()) :: atom()
  def name(nil, shard_index), do: :"ferricstore_flow_history_projector_#{shard_index}"
  def name(%{name: :default}, shard_index), do: name(nil, shard_index)
  def name(%{name: name}, shard_index), do: :"#{name}_flow_history_projector_#{shard_index}"
  def name(%{}, shard_index), do: name(nil, shard_index)

  @spec enqueue(map() | nil, non_neg_integer(), [entry()], non_neg_integer() | nil) ::
          :ok | {:error, :not_started}
  def enqueue(_instance_ctx, _shard_index, [], _ra_index), do: :ok

  def enqueue(instance_ctx, shard_index, entries, ra_index) when is_list(entries) do
    projector = name(instance_ctx, shard_index)

    case Process.whereis(projector) do
      nil ->
        {:error, :not_started}

      _pid ->
        GenServer.call(projector, {:enqueue, stamp_ra_index(entries, ra_index)}, 5_000)
    end
  catch
    :exit, _reason -> {:error, :not_started}
  end

  @spec enqueue_async(map() | nil, non_neg_integer(), [entry()], non_neg_integer() | nil) ::
          :ok | {:error, :not_started}
  def enqueue_async(_instance_ctx, _shard_index, [], _ra_index), do: :ok

  def enqueue_async(instance_ctx, shard_index, entries, ra_index) when is_list(entries) do
    projector = name(instance_ctx, shard_index)
    entries = stamp_ra_index(entries, ra_index)

    case Process.whereis(projector) do
      nil ->
        enqueue_overflow(instance_ctx, shard_index, projector, entries)

      pid when is_pid(pid) ->
        case Pending.reserve_pending(projector, pid, length(entries)) do
          :ok ->
            case Pending.reserve_replay_range(projector, entries) do
              :ok ->
                # This is used from Raft apply. It must never wait behind cold history
                # projection or LMDB work; release-cursor gating handles durability.
                GenServer.cast(pid, {:enqueue_reserved, entries})
                :ok

              {:error, reason} ->
                _ = Pending.release_pending(projector, length(entries))
                {:error, {:replay_reservation_failed, reason}}
            end

          {:error, :queue_full, pending_entries, max_pending_entries} ->
            mark_queue_full(instance_ctx, shard_index)

            emit_queue_full(
              instance_ctx,
              shard_index,
              pending_entries,
              length(entries),
              max_pending_entries
            )

            enqueue_overflow(instance_ctx, shard_index, projector, entries)

          {:error, :not_registered} ->
            enqueue_overflow(instance_ctx, shard_index, projector, entries)
        end
    end
  catch
    :exit, _reason -> {:error, :not_started}
  end

  defp enqueue_overflow(instance_ctx, shard_index, projector, entries) do
    case Pending.append_overflow(projector, entries) do
      {:ok, sequence} ->
        case Pending.reserve_replay_range(projector, entries) do
          :ok ->
            case Pending.commit_overflow(projector, sequence) do
              :ok ->
                request_overflow_drain(projector)

              {:error, reason} ->
                mark_queue_full(instance_ctx, shard_index)
                {:error, {:overflow_commit_failed, reason}}
            end

          {:error, reason} ->
            _ = Pending.delete_overflow(projector, sequence)
            mark_queue_full(instance_ctx, shard_index)
            {:error, {:replay_reservation_failed, reason}}
        end

      {:error, reason} ->
        mark_queue_full(instance_ctx, shard_index)
        {:error, {:overflow_failed, reason}}
    end
  end

  # A full queue is written out, and overflow drained after it. One with room
  # by now, because it was written out before our row was there or because the
  # projector has only just started, may have no reason left to look for it.
  defp request_overflow_drain(projector) do
    case Pending.owner_with_room(projector) do
      {:ok, pid} -> GenServer.cast(pid, :drain_overflow)
      :none -> :ok
    end
  end

  @spec flush(map() | nil, non_neg_integer(), timeout()) :: :ok | {:error, term()}
  def flush(instance_ctx, shard_index, timeout \\ 10_000) do
    projector = name(instance_ctx, shard_index)

    case Process.whereis(projector) do
      nil -> :ok
      _pid -> GenServer.call(projector, :flush, timeout)
    end
  catch
    :exit, reason -> {:error, {:flush_exit, reason}}
  end

  @spec discard(map() | nil, non_neg_integer(), timeout()) :: :ok | {:error, term()}
  def discard(instance_ctx, shard_index, timeout \\ 5_000) do
    projector = name(instance_ctx, shard_index)

    case Process.whereis(projector) do
      nil -> :ok
      _pid -> GenServer.call(projector, :discard, timeout)
    end
  catch
    :exit, reason -> {:error, {:discard_exit, reason}}
  end

  @spec reset_after_flush(map() | nil, non_neg_integer(), non_neg_integer(), timeout()) ::
          :ok | {:error, term()}
  def reset_after_flush(instance_ctx, shard_index, index, timeout \\ 5_000)
      when is_integer(shard_index) and shard_index >= 0 and is_integer(index) and index >= 0 do
    projector = name(instance_ctx, shard_index)

    case Process.whereis(projector) do
      nil -> Pending.discard(projector)
      _pid -> GenServer.call(projector, {:reset_after_flush, index}, timeout)
    end
  catch
    :exit, reason -> {:error, {:reset_after_flush_exit, reason}}
  end

  @spec reset_projected_index(map() | nil, non_neg_integer(), binary(), non_neg_integer()) ::
          :ok | {:error, term()}
  def reset_projected_index(instance_ctx, shard_index, shard_data_path, index)
      when is_integer(shard_index) and shard_index >= 0 and is_binary(shard_data_path) and
             is_integer(index) and index >= 0 do
    with :ok <- HistoryProjectedIndex.reset(shard_data_path, index) do
      case instance_ctx do
        %{flow_history_projected_index: ref} when is_reference(ref) ->
          size = :atomics.info(ref).size
          if shard_index < size, do: :atomics.put(ref, shard_index + 1, index)

        _ ->
          :ok
      end
    end
  rescue
    error -> {:error, {:history_projected_index_reset_failed, error}}
  end

  @spec pending_count(map() | nil, non_neg_integer(), timeout()) ::
          {:ok, non_neg_integer()} | {:error, term()}
  def pending_count(instance_ctx, shard_index, timeout \\ 1_000),
    do: call_pending(instance_ctx, shard_index, :pending_count, timeout)

  @doc """
  Whether history a reader of the indexes cannot see yet waits to be written:
  in the queue, or in the overflow queue, where it waits while the queue is
  full or the projector restarts. Tombstones of entries already removed do
  not count.
  """
  @spec history_pending?(map() | nil, non_neg_integer(), timeout()) ::
          {:ok, boolean()} | {:error, term()}
  def history_pending?(instance_ctx, shard_index, timeout \\ 1_000) do
    # Overflow first: the projector drains it into the queue, so in the other
    # order an entry could move from the overflow queue between the two reads.
    with {:ok, false} <- Pending.overflow_history_pending?(name(instance_ctx, shard_index)) do
      case call_pending(instance_ctx, shard_index, :history_pending?, timeout) do
        {:error, :not_started} -> {:ok, false}
        result -> result
      end
    end
  end

  defp call_pending(instance_ctx, shard_index, request, timeout) do
    projector = name(instance_ctx, shard_index)

    case Process.whereis(projector) do
      nil -> {:error, :not_started}
      _pid -> GenServer.call(projector, request, timeout)
    end
  catch
    :exit, reason -> {:error, {:pending_count_exit, reason}}
  end

  @spec request(map() | nil, non_neg_integer(), binary(), non_neg_integer()) ::
          :durable | :requested
  def request(instance_ctx, shard_index, shard_data_path, index) do
    publish_requested_index(instance_ctx, shard_index, index)

    if durable?(instance_ctx, shard_index, shard_data_path, index) do
      :durable
    else
      projector = name(instance_ctx, shard_index)

      case Process.whereis(projector) do
        nil ->
          :requested

        _pid ->
          GenServer.cast(projector, {:project_to, index})
          :requested
      end
    end
  end

  @spec durable?(map() | nil, non_neg_integer(), binary(), non_neg_integer()) :: boolean()
  def durable?(_instance_ctx, _shard_index, _shard_data_path, index)
      when not is_integer(index) or index <= 0,
      do: true

  def durable?(instance_ctx, shard_index, shard_data_path, index) do
    projected_index(instance_ctx, shard_index, shard_data_path) >= index
  end

  @doc false
  def __trim_cap_requirements_for_test__(entries, load_cap_fun)
      when is_list(entries) and is_function(load_cap_fun, 1) do
    Trim.history_cap_requirements(entries, load_cap_fun)
  end

  @doc false
  def __direct_hot_history_evict_items_for_test__(entries) when is_list(entries) do
    Trim.direct_hot_history_evict_items(entries)
  end

  @doc false
  def __history_hot_rank_entries_for_test__(entries) when is_list(entries) do
    Trim.history_hot_rank_entries(entries)
  end

  @doc false
  def __skip_history_log_recover_for_test__(shard_data_path, projected) do
    Recovery.skip_history_log_recover?(shard_data_path, projected)
  end

  @spec write_entries_sync(
          map() | nil,
          non_neg_integer(),
          binary(),
          [entry()],
          non_neg_integer() | nil,
          keyword()
        ) :: :ok | {:error, term()}
  def write_entries_sync(
        instance_ctx,
        shard_index,
        shard_data_path,
        entries,
        requested_index \\ nil,
        opts \\ []
      ) do
    do_project(
      instance_ctx,
      shard_index,
      shard_data_path,
      entries,
      requested_index,
      Keyword.get(opts, :keydir)
    )
  end

  @impl true
  def init(opts) do
    Process.flag(:priority, :low)
    # terminate/2 hands unflushed history on when the supervisor stops us.
    Process.flag(:trap_exit, true)

    shard_index = Keyword.fetch!(opts, :shard_index)
    shard_data_path = Keyword.fetch!(opts, :shard_data_path)
    instance_ctx = Keyword.get(opts, :instance_ctx)
    projector_name = name(instance_ctx, shard_index)
    # Enqueuers reserve only on the counter of the projector they cast to, and
    # until we register ours they use the overflow queue; so the counter a
    # killed predecessor left counts only what went with it.
    predecessor = Pending.predecessor_held(projector_name)

    recover_on_init? =
      Keyword.get(opts, :recover_on_init, true) or
        Pending.replay_recovery_required?(projector_name)

    :ok =
      if recover_on_init? do
        recover(instance_ctx, shard_index, shard_data_path)
      else
        Recovery.prepare_recovered_history_projector(instance_ctx, shard_index, shard_data_path)
      end

    max_pending_entries =
      Ferricstore.MemoryBudget.limit(
        :flow_history_projector_max_pending_entries,
        Config.default_max_pending_entries()
      )

    _ = Pending.take_hand_over(projector_name, shard_data_path)
    pending_counter = :atomics.new(1, signed: true)
    Pending.register_pending_counter(projector_name, pending_counter, max_pending_entries)
    projected_index = projected_index(instance_ctx, shard_index, shard_data_path)

    # Recovery published what the log holds, so what a projector killed while
    # publishing had synced counts as flushed (see do_project/6).
    logged_index =
      if recover_on_init?,
        do: Pending.replay_logged_index(projector_name, shard_data_path),
        else: 0

    flushed_index =
      Enum.max([
        projected_index,
        Pending.replay_reservation_flushed_index(projector_name),
        logged_index
      ])

    note_lost_history(projector_name, shard_index, shard_data_path, predecessor, flushed_index)

    state =
      Config.initial_state(
        projector_name,
        shard_index,
        shard_data_path,
        instance_ctx,
        pending_counter,
        max_pending_entries,
        flushed_index
      )

    Process.send_after(self(), :drain_overflow, 0)
    {:ok, schedule_merge(state)}
  end

  @impl true
  def handle_cast(:drain_overflow, state) do
    {:noreply, drain_overflow(state)}
  end

  def handle_cast({:enqueue_reserved, entries}, state) do
    {:noreply, enqueue_entries(state, entries)}
  end

  def handle_cast({:enqueue, entries}, state) do
    case Pending.reserve_pending(state, length(entries)) do
      :ok ->
        {:noreply, enqueue_entries(state, entries)}

      {:error, :queue_full, pending_entries, max_pending_entries} ->
        mark_queue_full(state.instance_ctx, state.shard_index)

        emit_queue_full(
          state.instance_ctx,
          state.shard_index,
          pending_entries,
          length(entries),
          max_pending_entries
        )

        {:noreply, state}
    end
  end

  def handle_cast({:project_to, index}, state) do
    requested_index = max_index(state.requested_index, index)
    next_state = %{state | requested_index: requested_index}

    # The cast has no synchronous durability reply. Let already queued history
    # entries/requests accumulate behind one prompt timer instead of syncing a
    # new replay marker for each request. Only handled casts contribute to this
    # target; the requested-index atomics may describe unseen history messages.
    next_state =
      if state.requested_index == nil or state.flush_timer == nil,
        do: schedule_flush_soon(next_state),
        else: next_state

    {:noreply, next_state}
  end

  @impl true
  def handle_call(:flush, _from, state) do
    state = flush_until_idle(state)

    result =
      if state.pending_count == 0 and state.requested_index == nil,
        do: :ok,
        else: {:error, :flush_failed}

    {:reply, result, state}
  end

  def handle_call(:discard, _from, state) do
    state = cancel_flush(state)

    case Pending.discard(state.projector_name) do
      :ok ->
        :ok = Pending.release_pending(state, state.pending_count)

        state =
          state
          |> Map.merge(%{
            pending: [],
            pending_count: 0,
            first_pending_at: nil,
            requested_index: nil
          })
          |> publish_backlog_state()

        {:reply, :ok, state}

      {:error, _reason} = error ->
        {:reply, error, state}
    end
  end

  def handle_call({:reset_after_flush, index}, _from, state)
      when is_integer(index) and index >= 0 do
    state = cancel_flush(state)

    case Pending.discard(state.projector_name) do
      :ok ->
        :ok = Pending.release_pending(state, state.pending_count)

        state =
          state
          |> Map.merge(%{
            pending: [],
            pending_count: 0,
            first_pending_at: nil,
            requested_index: nil,
            flushed_index: index
          })
          |> publish_backlog_state()

        {:reply, :ok, state}

      {:error, _reason} = error ->
        {:reply, error, state}
    end
  end

  def handle_call(:pending_count, _from, state) do
    {:reply, {:ok, state.pending_count}, state}
  end

  def handle_call(:history_pending?, _from, state) do
    {:reply, {:ok, Enum.any?(state.pending, &(not history_tombstone?(&1)))}, state}
  end

  def handle_call({:enqueue, entries}, _from, state) do
    case Pending.reserve_pending(state, length(entries)) do
      :ok ->
        {:reply, :ok, enqueue_entries(state, entries)}

      {:error, :queue_full, pending_entries, max_pending_entries} ->
        mark_queue_full(state.instance_ctx, state.shard_index)

        emit_queue_full(
          state.instance_ctx,
          state.shard_index,
          pending_entries,
          length(entries),
          max_pending_entries
        )

        {:reply, {:error, :queue_full}, state}
    end
  end

  @impl true
  def terminate(_reason, %{projector_name: projector} = state) do
    hand_over_unflushed(state)
    Pending.unregister_pending_counter(projector)
    :ok
  end

  def terminate(_reason, _state), do: :ok

  # A predecessor killed outright ran no terminate/2, so the history it held
  # and had not written is gone from here. Raft replay writes it again on the
  # node's next start, from where the history projected index stands, so that
  # index must not pass it meanwhile: newer history is written, but counts as
  # durable only after the restart.
  defp note_lost_history(projector, shard_index, shard_data_path, {:ok, held}, flushed_index)
       when held > 0 do
    case Pending.replay_reservation_max_index(projector) do
      reserved when is_integer(reserved) and reserved > flushed_index ->
        floor = flushed_index + 1
        :ok = Pending.mark_history_lost(projector, shard_data_path, floor)

        :telemetry.execute(
          [:ferricstore, :flow, :history_projector, :history_lost],
          %{entries: held},
          %{shard_index: shard_index, from_index: floor}
        )

        Logger.error(
          "Flow history projector shard_#{shard_index} restarted after being killed with " <>
            "history it had not written (#{held} entries, from Raft index #{floor}). Raft " <>
            "writes it again when the node restarts; until then history on this shard is " <>
            "not durable from that index, consistent history reads on it fail, and its " <>
            "Raft log is not trimmed."
        )

      _written ->
        :ok
    end
  end

  defp note_lost_history(_projector, _shard_index, _shard_data_path, _none, _flushed_index),
    do: :ok

  # Unflushed history lives only in this process: its pending entries and the
  # enqueue casts still in its mailbox. Raft replay does not bring them back,
  # since applying a command again over the state it left writes no history,
  # so they go to the overflow queue for the next projector of this shard to
  # drain. Their row is taken before the counter is unregistered, so it drains
  # ahead of anything enqueued from then on. (A node that stops closes WARaft
  # first, which flushes us before we get here.)
  defp hand_over_unflushed(state) do
    projector = state.projector_name

    with {:ok, sequence} <- Pending.append_overflow(projector, []) do
      Pending.unregister_pending_counter(projector)
      entries = Enum.reverse(state.pending, receive_enqueued(state))
      Pending.hand_over(projector, state.shard_data_path, sequence, entries)
    end
  rescue
    error ->
      Logger.error(
        "Flow history projector shard_#{state.shard_index}: unflushed history hand-over failed: #{inspect(error)}"
      )
  end

  # Enqueuers reserve on the pending counter before they cast, so the counter
  # tells how many entries are still on their way here.
  defp receive_enqueued(state) do
    deadline = System.monotonic_time(:millisecond) + @stop_enqueue_wait_ms
    receive_enqueued(state, deadline, 0, [])
  end

  defp receive_enqueued(state, deadline, received, acc) do
    expected = max(:atomics.get(state.pending_counter, 1) - state.pending_count, 0)

    timeout =
      if received < expected,
        do: max(deadline - System.monotonic_time(:millisecond), 0),
        else: 0

    receive do
      {:"$gen_cast", {:enqueue_reserved, entries}} ->
        receive_enqueued(state, deadline, received + length(entries), [entries | acc])
    after
      timeout -> acc |> Enum.reverse() |> Enum.concat()
    end
  end

  @impl true
  def handle_info(:flush_timer, state) do
    {:noreply, flush_pending(%{state | flush_timer: nil}, :chunk)}
  end

  def handle_info(:drain_overflow, state) do
    {:noreply, drain_overflow(state)}
  end

  def handle_info(:history_merge_tick, %{merge_ref: nil} = state) do
    {:noreply, start_merge(state)}
  end

  def handle_info(:history_merge_tick, state), do: {:noreply, state}

  def handle_info({:DOWN, ref, :process, _pid, reason}, %{merge_ref: ref} = state) do
    {:noreply, state |> finish_merge(reason) |> Map.put(:merge_ref, nil) |> schedule_merge()}
  end

  def handle_info(_msg, state), do: {:noreply, state}

  # Closed history files are merged in a separate process, so projection never
  # waits on it; see HistoryProjector.Merge.
  defp schedule_merge(%{merge_interval_ms: interval_ms} = state) when interval_ms > 0 do
    Process.send_after(self(), :history_merge_tick, interval_ms)
    state
  end

  defp schedule_merge(state), do: state

  defp start_merge(%{instance_ctx: %{keydir_refs: _refs, data_dir: _dir} = ctx} = state) do
    shard_index = state.shard_index
    dead_since = state.merge_dead_since

    {_pid, ref} =
      spawn_monitor(fn ->
        result =
          try do
            Merge.run(ctx, shard_index, dead_since: dead_since)
          rescue
            error -> {:error, {:history_merge_exception, error}}
          end

        exit({:shutdown, {:history_merge_result, result}})
      end)

    %{state | merge_ref: ref}
  end

  defp start_merge(state), do: schedule_merge(state)

  defp finish_merge(state, {:shutdown, {:history_merge_result, {:ok, result}}}) do
    now_ms = System.monotonic_time(:millisecond)

    :telemetry.execute(
      [:ferricstore, :flow, :history_merge],
      %{
        merged: length(result.merged),
        deleted: length(result.deleted),
        pending_delete: length(result.pending_delete)
      },
      %{shard_index: state.shard_index}
    )

    dead_since =
      Map.new(result.pending_delete, fn file_id ->
        {file_id, Map.get(state.merge_dead_since, file_id, now_ms)}
      end)

    %{state | merge_dead_since: dead_since}
  end

  defp finish_merge(state, {:shutdown, {:history_merge_result, {:error, reason}}}) do
    Logger.warning("Flow history merge for shard #{state.shard_index} failed: #{inspect(reason)}")

    state
  end

  defp finish_merge(state, reason) do
    Logger.warning("Flow history merge for shard #{state.shard_index} exited: #{inspect(reason)}")

    state
  end

  defp flush_until_idle(state, attempts \\ @flush_drain_limit)

  defp flush_until_idle(state, attempts) when attempts <= 0, do: state

  defp flush_until_idle(state, attempts) do
    drained_state = drain_overflow(state)
    next_state = flush_pending(drained_state)

    cond do
      not flush_progress?(drained_state, next_state) ->
        next_state

      next_state.pending_count == 0 and next_state.requested_index == nil ->
        case drain_overflow(next_state) do
          %{pending_count: 0, requested_index: nil} = idle_state -> idle_state
          active_state -> flush_until_idle(active_state, attempts - 1)
        end

      true ->
        flush_until_idle(next_state, attempts - 1)
    end
  end

  defp flush_progress?(before, after_state) do
    after_state.pending_count < before.pending_count or
      after_state.requested_index != before.requested_index or
      after_state.flushed_index != before.flushed_index
  end

  # Draining reserves room before it takes rows, which can be all the room of a
  # small queue; with nothing to take, enqueuers would find it full for that.
  defp drain_overflow(state) do
    if Pending.overflow_empty?(state.projector_name) do
      state
    else
      case overflow_drain_limit(state) do
        0 -> schedule_overflow_drain(state)
        limit -> drain_overflow_batch(state, limit)
      end
    end
  end

  defp drain_overflow_batch(state, limit) do
    case Pending.reserve_pending(state, limit) do
      :ok ->
        case Pending.take_overflow(state.projector_name, limit) do
          # The oldest row is still being staged. Its writer may have found the
          # queue full with our reservation, and then does not ask for a drain.
          {:ok, []} ->
            :ok = Pending.release_pending(state, limit)
            schedule_overflow_drain(state)

          {:ok, entries} ->
            :ok = Pending.release_pending(state, limit - length(entries))
            enqueue_entries(state, entries)

          {:error, reason} ->
            :ok = Pending.release_pending(state, limit)
            Logger.error("Flow history projector overflow drain failed: #{inspect(reason)}")
            schedule_overflow_drain(state)
        end

      {:error, :queue_full, pending_entries, max_pending_entries} ->
        mark_queue_full(state.instance_ctx, state.shard_index)

        emit_queue_full(
          state.instance_ctx,
          state.shard_index,
          pending_entries,
          limit,
          max_pending_entries
        )

        schedule_overflow_drain(state)
    end
  end

  defp overflow_drain_limit(%{max_pending_entries: :infinity, batch_size: batch_size}),
    do: batch_size

  defp overflow_drain_limit(%{
         pending_counter: counter,
         max_pending_entries: max_pending_entries,
         batch_size: batch_size
       }) do
    current = max(:atomics.get(counter, 1), 0)
    min(max(max_pending_entries - current, 0), batch_size)
  rescue
    _ -> 0
  end

  defp schedule_overflow_drain(state) do
    Process.send_after(self(), :drain_overflow, @retry_interval_ms)
    state
  end

  defp enqueue_entries(state, entries) do
    pending = Enum.reverse(entries, state.pending)
    count = state.pending_count + length(entries)
    first_pending_at = state.first_pending_at || System.monotonic_time(:microsecond)

    state =
      %{state | pending: pending, pending_count: count, first_pending_at: first_pending_at}
      |> publish_backlog_state()

    if count >= state.batch_size do
      schedule_flush_soon(state)
    else
      schedule_flush(state)
    end
  end

  defp flush_pending(state, mode \\ :all)

  defp flush_pending(%{pending_count: 0, requested_index: nil} = state, _mode),
    do: cancel_flush(state)

  defp flush_pending(%{requested_index: nil} = state, :chunk) do
    state = cancel_flush(state)
    entries = Enum.reverse(state.pending)
    {chunk, rest} = Enum.split(entries, state.batch_size)

    case do_project(
           state.instance_ctx,
           state.shard_index,
           state.shard_data_path,
           chunk,
           nil,
           nil
         ) do
      :ok ->
        Pending.release_pending(state, length(chunk))
        flushed_index = max_index(state.flushed_index, max_projected_index(chunk, nil))
        Pending.mark_replay_range_flushed(state.projector_name, flushed_index)

        first_pending_at = if rest == [], do: nil, else: state.first_pending_at

        next_state =
          state
          |> Map.merge(%{
            pending: Enum.reverse(rest),
            pending_count: length(rest),
            first_pending_at: first_pending_at,
            flushed_index: flushed_index
          })
          |> reset_retry_backoff()
          |> publish_backlog_state()

        next_state
        |> maybe_schedule_next_chunk()
        |> drain_overflow()

      {:error, reason} ->
        mark_flush_failure(state.instance_ctx, state.shard_index)

        Logger.error(
          "Flow history projector shard_#{state.shard_index}: flush failed: #{inspect(reason)}"
        )

        schedule_retry(state)
    end
  end

  defp flush_pending(%{pending_count: 0, requested_index: requested_index} = state, _mode)
       when is_integer(requested_index) and requested_index >= 0 do
    state = cancel_flush(state)

    if state.flushed_index >= requested_index do
      case publish_projected_index(
             state.instance_ctx,
             state.shard_index,
             state.shard_data_path,
             requested_index
           ) do
        :ok ->
          Pending.trim_replay_reservation(state.projector_name, requested_index)

          %{
            state
            | requested_index: outstanding_request(state),
              flushed_index: max(state.flushed_index, requested_index)
          }
          |> reset_retry_backoff()
          |> publish_backlog_state()
          |> drain_overflow()
          |> flush_outstanding_request()

        {:error, reason} ->
          mark_flush_failure(state.instance_ctx, state.shard_index)

          Logger.error(
            "Flow history projector shard_#{state.shard_index}: projected index publish failed: #{inspect(reason)}"
          )

          schedule_retry(state)
      end
    else
      state
      |> drain_overflow()
      |> flush_outstanding_request()
    end
  end

  defp flush_pending(state, _mode) do
    state = cancel_flush(state)
    entries = Enum.reverse(state.pending)
    projected_index = max_projected_index(entries, state.requested_index)

    case do_project(
           state.instance_ctx,
           state.shard_index,
           state.shard_data_path,
           entries,
           state.requested_index,
           nil
         ) do
      :ok ->
        Pending.release_pending(state, length(entries))
        Pending.mark_replay_range_flushed(state.projector_name, projected_index)
        Pending.trim_replay_reservation(state.projector_name, projected_index)

        %{
          state
          | pending: [],
            pending_count: 0,
            first_pending_at: nil,
            requested_index: outstanding_request(state),
            flushed_index: max_index(state.flushed_index, projected_index)
        }
        |> reset_retry_backoff()
        |> publish_backlog_state()
        |> drain_overflow()
        |> flush_outstanding_request()

      {:error, reason} ->
        mark_flush_failure(state.instance_ctx, state.shard_index)

        Logger.error(
          "Flow history projector shard_#{state.shard_index}: flush failed: #{inspect(reason)}"
        )

        schedule_retry(state)
    end
  end

  # A request the publish could not reach (older history still waits in
  # overflow) stays open, so the drained entries are projected next.
  defp outstanding_request(%{requested_index: nil}), do: nil

  defp outstanding_request(state) do
    published = projected_index(state.instance_ctx, state.shard_index, state.shard_data_path)
    if published >= state.requested_index, do: nil, else: state.requested_index
  end

  defp flush_outstanding_request(%{requested_index: index, pending_count: count} = state)
       when is_integer(index) and count > 0,
       do: schedule_flush_soon(state)

  defp flush_outstanding_request(state), do: state

  # Crash tests fail the write here, before anything reaches the log, to keep
  # history in the projector's memory: WARaft asks it to write at any time.
  defp do_project(
         instance_ctx,
         shard_index,
         shard_data_path,
         entries,
         requested_index,
         keydir_override
       ) do
    with :ok <-
           Ferricstore.FaultInjection.maybe_pause(:before_flow_history_write, %{
             shard_index: shard_index,
             entries: entries
           }) do
      project_runs(
        instance_ctx,
        shard_index,
        shard_data_path,
        entries,
        requested_index,
        keydir_override
      )
    end
  end

  # Tombstone entries (`%{key: key, tombstone: true}`) delete a history entry
  # from the log, so recovery, which reads the log again, leaves it deleted.
  # Runs of them and of new entries are written in the order they came.
  #
  # Once the batch's last run is synced, the log holds the batch, and that is
  # marked before publishing. A projector killed while publishing runs no
  # terminate/2; its successor's recovery publishes what the log holds, and
  # the mark tells it that this covers the batch's Raft index. Without it the
  # successor could not reach that index until newer history came, and every
  # flush failed meanwhile. An earlier run's sync does not count: the runs
  # after it can hold more of the same index.
  defp project_runs(
         instance_ctx,
         shard_index,
         shard_data_path,
         entries,
         requested_index,
         keydir_override
       ) do
    logged =
      {name(instance_ctx, shard_index), shard_data_path,
       max_projected_index(entries, requested_index)}

    if Enum.any?(entries, &history_tombstone?/1) do
      runs = Enum.chunk_by(entries, &history_tombstone?/1)
      last = length(runs) - 1

      runs
      |> Enum.with_index()
      |> Enum.reduce_while(:ok, fn {[first | _] = run, position}, :ok ->
        run_logged = if position == last, do: logged

        result =
          if history_tombstone?(first) do
            keydir = keydir_override || keydir(instance_ctx, shard_index)

            append_history_tombstones(
              instance_ctx,
              shard_index,
              shard_data_path,
              keydir,
              run,
              run_logged
            )
          else
            project_entries(
              instance_ctx,
              shard_index,
              shard_data_path,
              run,
              nil,
              keydir_override,
              run_logged
            )
          end

        if result == :ok, do: {:cont, :ok}, else: {:halt, result}
      end)
      |> case do
        :ok ->
          project_entries(
            instance_ctx,
            shard_index,
            shard_data_path,
            [],
            requested_index,
            keydir_override,
            nil
          )

        error ->
          error
      end
    else
      project_entries(
        instance_ctx,
        shard_index,
        shard_data_path,
        entries,
        requested_index,
        keydir_override,
        logged
      )
    end
  end

  defp mark_logged(nil), do: :ok
  defp mark_logged({_projector, _shard_data_path, nil}), do: :ok

  defp mark_logged({projector, shard_data_path, index}) do
    case Pending.mark_replay_range_logged(projector, shard_data_path, index) do
      :ok ->
        :ok

      {:error, reason} ->
        Logger.warning("Flow history log mark not recorded: #{inspect(reason)}")
        :ok
    end
  end

  defp history_tombstone?(%{tombstone: true}), do: true
  defp history_tombstone?(_entry), do: false

  defp append_history_tombstones(
         instance_ctx,
         shard_index,
         shard_data_path,
         keydir,
         tombstones,
         logged
       ) do
    with {:ok, _file_id, file_path} <- history_append_file(shard_data_path, keydir),
         :ok <-
           Trim.append_tombstones(file_path, Enum.map(tombstones, & &1.key), %{
             sync_history_log_before_publish:
               &Storage.sync_history_log_before_publish(&1, fn -> mark_logged(logged) end)
           }) do
      clear_disk_pressure(instance_ctx, shard_index)
      :ok
    else
      error ->
        set_disk_pressure(instance_ctx, shard_index)
        if match?({:error, _reason}, error), do: error, else: {:error, error}
    end
  rescue
    error ->
      set_disk_pressure(instance_ctx, shard_index)
      {:error, {:history_projection_exception, error}}
  end

  defp project_entries(
         instance_ctx,
         shard_index,
         shard_data_path,
         [],
         requested_index,
         _keydir_override,
         _logged
       ) do
    case requested_index do
      index when is_integer(index) and index >= 0 ->
        with {:ok, _file_id, file_path} <- Storage.history_active_file(shard_data_path),
             :ok <- NIF.v2_fsync(file_path) do
          publish_projected_index(instance_ctx, shard_index, shard_data_path, index)
        end

      _ ->
        :ok
    end
  rescue
    error ->
      set_disk_pressure(instance_ctx, shard_index)
      {:error, {:history_projection_exception, error}}
  end

  defp project_entries(
         instance_ctx,
         shard_index,
         shard_data_path,
         entries,
         requested_index,
         keydir_override,
         logged
       ) do
    keydir = keydir_override || keydir(instance_ctx, shard_index)

    with {:ok, file_id, file_path} <- history_append_file(shard_data_path, keydir),
         expanded_entries <- Storage.expand_entries(entries),
         encoded_entries <- Enum.map(expanded_entries, &Storage.encode_entry/1),
         :ok <- Storage.validate_entries(encoded_entries),
         batch <- Enum.map(encoded_entries, &{&1.key, &1.value, &1.expire_at_ms}),
         {:ok, locations} <- Storage.append_batch(file_path, batch),
         :ok <- Storage.validate_locations(encoded_entries, locations),
         :ok <- Storage.sync_history_log_before_publish(file_path, fn -> mark_logged(logged) end) do
      clear_disk_pressure(instance_ctx, shard_index)

      with :ok <-
             Storage.publish_lmdb_history_locations(
               shard_data_path,
               file_id,
               encoded_entries,
               locations
             ),
           :ok <-
             Storage.publish_keydir_entries(
               instance_ctx,
               shard_index,
               keydir,
               file_id,
               encoded_entries,
               locations
             ),
           :ok <- Storage.publish_history_index(instance_ctx, shard_index, encoded_entries),
           :ok <-
             compact_projected_flow_values(
               instance_ctx,
               shard_index,
               shard_data_path,
               keydir,
               file_path,
               file_id,
               encoded_entries
             ),
           :ok <-
             trim_history_caps(
               instance_ctx,
               shard_index,
               shard_data_path,
               keydir,
               file_path,
               encoded_entries
             ),
           :ok <- trim_history_hot_cache(instance_ctx, shard_index, keydir, encoded_entries) do
        bump_write_version(instance_ctx, shard_index)

        Storage.maybe_persist_projected_index(
          instance_ctx,
          shard_index,
          shard_data_path,
          file_path,
          max_projected_index(entries, requested_index),
          requested_index
        )
      end
    else
      {:error, _reason} = error ->
        set_disk_pressure(instance_ctx, shard_index)
        error

      other ->
        set_disk_pressure(instance_ctx, shard_index)
        {:error, other}
    end
  rescue
    error ->
      set_disk_pressure(instance_ctx, shard_index)
      {:error, {:history_projection_exception, error}}
  end

  # The file a batch goes to. When the active file is full a new one starts,
  # and the recovery checkpoint moves to its start: every record before it is
  # already published, since batches are projected one at a time.
  defp history_append_file(shard_data_path, keydir) do
    case Storage.history_append_file(shard_data_path) do
      {:ok, file_id, file_path} ->
        {:ok, file_id, file_path}

      {:rotated, file_id, file_path, _previous_file_id} ->
        case HistoryRecoveryCheckpoint.publish(shard_data_path, keydir) do
          :ok ->
            :ok

          {:error, reason} ->
            Logger.warning("Flow history recovery checkpoint not moved: #{inspect(reason)}")
        end

        {:ok, file_id, file_path}

      {:error, _reason} = error ->
        error
    end
  end

  defdelegate history_dir(shard_data_path), to: Storage
  defdelegate history_file_path(shard_data_path, file_id), to: Storage

  defdelegate read_value(shard_data_path, file_id, offset),
    to: Ferricstore.Flow.HistoryProjector.Log

  defdelegate read_values(shard_data_path, file_id, offsets),
    to: Ferricstore.Flow.HistoryProjector.Log

  defdelegate scan_event_value(shard_data_path, target_key),
    to: Ferricstore.Flow.HistoryProjector.Log

  def ensure_history_file(shard_data_path), do: Storage.ensure_history_file(shard_data_path)
  def append_batch(file_path, batch), do: Storage.append_batch(file_path, batch)

  def sync_history_log_before_publish(file_path),
    do: Storage.sync_history_log_before_publish(file_path)

  def write_lmdb_ops(shard_data_path, ops), do: Storage.write_lmdb_ops(shard_data_path, ops)
  def flow_call(function, args), do: Storage.flow_call(function, args)

  def publish_keydir_entries(instance_ctx, shard_index, keydir, file_id, entries, locations) do
    Storage.publish_keydir_entries(instance_ctx, shard_index, keydir, file_id, entries, locations)
  end

  def publish_history_index(instance_ctx, shard_index, entries),
    do: Storage.publish_history_index(instance_ctx, shard_index, entries)

  def publish_lmdb_history_locations(shard_data_path, file_id, entries, locations) do
    Storage.publish_lmdb_history_locations(shard_data_path, file_id, entries, locations)
  end

  @doc false
  def __history_index_entries_for_test__(entries), do: Storage.history_index_entries(entries)

  defp compact_projected_flow_values(
         instance_ctx,
         shard_index,
         shard_data_path,
         keydir,
         file_path,
         file_id,
         entries
       ) do
    ValueProjection.compact_projected_flow_values(
      instance_ctx,
      shard_index,
      shard_data_path,
      keydir,
      file_path,
      file_id,
      entries
    )
  end

  @doc false
  def __projected_flow_value_keydir_refs_for_test__(keydir, refs) do
    ValueProjection.projected_flow_value_keydir_refs(keydir, refs)
  end

  @doc false
  def __projected_flow_value_refs_for_test__(entries) do
    ValueProjection.projected_flow_value_refs(entries)
  end

  defp trim_history_caps(instance_ctx, shard_index, shard_data_path, keydir, file_path, entries) do
    Trim.trim_history_caps(
      instance_ctx,
      shard_index,
      shard_data_path,
      keydir,
      file_path,
      entries,
      history_trim_callbacks()
    )
  end

  def trim_history_hot_cache(instance_ctx, shard_index, keydir, entries) do
    Trim.trim_history_hot_cache(
      instance_ctx,
      shard_index,
      keydir,
      entries,
      history_trim_callbacks()
    )
  end

  defp history_trim_callbacks do
    %{
      delete_keydir_row: &delete_keydir_row/4,
      load_history_max_cap: &load_history_max_cap/3,
      sync_history_log_before_publish: &Storage.sync_history_log_before_publish/1
    }
  end

  defp load_history_max_cap(history_key, keydir, shard_data_path) do
    with {:ok, state_key} <- Recovery.history_state_key(history_key),
         {:ok, %{history_max_events: max_events}} <-
           Recovery.load_history_state_record(state_key, keydir, shard_data_path),
         true <- is_integer(max_events) and max_events > 0 do
      max_events
    else
      _ -> nil
    end
  end

  defp emit_recover_error(instance_ctx, shard_index, reason) do
    Telemetry.emit_recover_error(instance_ctx, shard_index, reason)
  end

  defp emit_queue_full(
         instance_ctx,
         shard_index,
         pending_entries,
         incoming_entries,
         max_pending_entries
       ) do
    Telemetry.emit_queue_full(
      instance_ctx,
      shard_index,
      pending_entries,
      incoming_entries,
      max_pending_entries
    )
  end

  defp publish_requested_index(instance_ctx, shard_index, index)
       when is_integer(index) and index >= 0 do
    Telemetry.publish_requested_index(instance_ctx, shard_index, index)
  end

  defp publish_requested_index(_instance_ctx, _shard_index, _index), do: :ok

  defp publish_backlog_state(%{pending_count: pending_count} = state) do
    publish_atomic(
      state.instance_ctx,
      :flow_history_projector_pending_entries,
      state.shard_index,
      max(pending_count, 0)
    )

    publish_atomic(
      state.instance_ctx,
      :flow_history_projector_oldest_pending_age_us,
      state.shard_index,
      history_pending_age_us(state)
    )

    state
  end

  defp history_pending_age_us(%{pending_count: count}) when count <= 0, do: 0

  defp history_pending_age_us(%{first_pending_at: first_pending_at})
       when is_integer(first_pending_at) do
    max(System.monotonic_time(:microsecond) - first_pending_at, 0)
  end

  defp history_pending_age_us(_state), do: 0

  defp mark_queue_full(instance_ctx, shard_index) do
    Telemetry.mark_queue_full(instance_ctx, shard_index)
  end

  defp publish_atomic(instance_ctx, field, shard_index, value)
       when is_integer(shard_index) and shard_index >= 0 and is_integer(value) and value >= 0 do
    case Map.get(instance_ctx || %{}, field) do
      ref when is_reference(ref) ->
        size = :atomics.info(ref).size
        if shard_index < size, do: :atomics.put(ref, shard_index + 1, value)

      _ ->
        :ok
    end

    :ok
  rescue
    _ -> :ok
  end

  defp projected_index(%{flow_history_projected_index: ref}, shard_index, _shard_data_path)
       when is_reference(ref) do
    size = :atomics.info(ref).size
    if shard_index < size, do: :atomics.get(ref, shard_index + 1), else: 0
  rescue
    _ -> 0
  end

  defp projected_index(_instance_ctx, _shard_index, shard_data_path) do
    HistoryProjectedIndex.read(shard_data_path)
  end

  def publish_projected_index(_instance_ctx, _shard_index, _shard_data_path, nil), do: :ok

  def publish_projected_index(instance_ctx, shard_index, shard_data_path, index)
      when is_integer(index) and index >= 0 do
    projector = name(instance_ctx, shard_index)

    index =
      index
      |> min(Pending.overflow_publish_limit(projector))
      |> min(Pending.lost_history_publish_limit(projector, shard_data_path))
      |> max(projected_index(instance_ctx, shard_index, shard_data_path))

    with :ok <- HistoryProjectedIndex.persist(shard_data_path, index) do
      case instance_ctx do
        %{flow_history_projected_index: ref} when is_reference(ref) ->
          size = :atomics.info(ref).size
          if shard_index < size, do: :atomics.put(ref, shard_index + 1, index)

        _ ->
          :ok
      end
    end
  end

  defp max_projected_index(entries, requested_index) do
    Enum.reduce(entries, requested_index, fn entry, acc ->
      max_index(acc, Map.get(entry, :ra_index))
    end)
  end

  defp max_index(nil, nil), do: nil
  defp max_index(nil, idx) when is_integer(idx), do: idx
  defp max_index(idx, nil) when is_integer(idx), do: idx
  defp max_index(a, b) when is_integer(a) and is_integer(b), do: max(a, b)
  defp max_index(a, _b), do: a
  def keydir(%{keydir_refs: refs}, shard_index) when is_tuple(refs), do: elem(refs, shard_index)
  def keydir(_instance_ctx, shard_index), do: :"keydir_#{shard_index}"

  def instance_name(%{name: name}), do: name
  def instance_name(_instance_ctx), do: :default

  defp set_disk_pressure(nil, shard_index), do: DiskPressure.set(shard_index)

  defp set_disk_pressure(instance_ctx, shard_index),
    do: DiskPressure.set(instance_ctx, shard_index)

  defp clear_disk_pressure(nil, shard_index), do: DiskPressure.clear(shard_index)

  defp clear_disk_pressure(instance_ctx, shard_index),
    do: DiskPressure.clear(instance_ctx, shard_index)

  defp bump_write_version(nil, shard_index), do: WriteVersion.increment(shard_index)

  defp bump_write_version(instance_ctx, shard_index),
    do: WriteVersion.increment(instance_ctx, shard_index)

  defp mark_flush_failure(%{flow_history_projector_flush_failures: ref}, shard_index)
       when is_reference(ref) do
    size = :atomics.info(ref).size
    if shard_index < size, do: :atomics.add(ref, shard_index + 1, 1)
    :ok
  rescue
    _ -> :ok
  end

  defp mark_flush_failure(_instance_ctx, _shard_index), do: :ok

  def track_keydir_binary_delta(instance_ctx, keydir, shard_index, key, new_value),
    do: Keydir.track_keydir_binary_delta(instance_ctx, keydir, shard_index, key, new_value)

  def track_keydir_binary_remove_row(instance_ctx, shard_index, row),
    do: Keydir.track_keydir_binary_remove_row(instance_ctx, shard_index, row)

  defp delete_keydir_row(instance_ctx, keydir, shard_index, key),
    do: Keydir.delete_keydir_row(instance_ctx, keydir, shard_index, key)

  def delete_apply_projection_cache_for_row(instance_ctx, shard_index, row),
    do: Keydir.delete_apply_projection_cache_for_row(instance_ctx, shard_index, row)

  def keydir_row_binary_bytes(row), do: Keydir.keydir_row_binary_bytes(row)
  def binary_bytes(value), do: Keydir.binary_bytes(value)
  def safe_ets_lookup(table, key), do: Keydir.safe_ets_lookup(table, key)
  def safe_ets_insert(table, row), do: Keydir.safe_ets_insert(table, row)
  def safe_ets_delete(table, key), do: Keydir.safe_ets_delete(table, key)

  defp stamp_ra_index(entries, nil), do: entries

  defp stamp_ra_index(entries, ra_index) when is_integer(ra_index) do
    Enum.map(entries, &Map.put_new(&1, :ra_index, ra_index))
  end

  defp schedule_flush(%{flush_timer: nil} = state) do
    %{state | flush_timer: Process.send_after(self(), :flush_timer, state.flush_interval_ms)}
  end

  defp schedule_flush(state), do: state

  defp schedule_flush_soon(state) do
    state = cancel_flush(state)
    %{state | flush_timer: Process.send_after(self(), :flush_timer, 0)}
  end

  defp maybe_schedule_next_chunk(%{pending_count: count} = state) when count > 0 do
    state = cancel_flush(state)
    %{state | flush_timer: Process.send_after(self(), :flush_timer, state.chunk_interval_ms)}
  end

  defp maybe_schedule_next_chunk(state), do: state

  defp schedule_retry(state) do
    state = cancel_flush(state)
    delay = Map.get(state, :retry_interval_ms, @retry_interval_ms)
    max_delay = Map.get(state, :retry_max_interval_ms, delay)

    %{
      state
      | flush_timer: Process.send_after(self(), :flush_timer, delay),
        retry_interval_ms: min(delay * 2, max_delay)
    }
  end

  defp reset_retry_backoff(state), do: %{state | retry_interval_ms: @retry_interval_ms}

  defp cancel_flush(%{flush_timer: nil} = state), do: state

  defp cancel_flush(%{flush_timer: timer} = state) do
    Process.cancel_timer(timer)

    receive do
      :flush_timer -> :ok
    after
      0 -> :ok
    end

    %{state | flush_timer: nil}
  end
end
