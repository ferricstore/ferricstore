defmodule Ferricstore.Store.BitcaskCheckpointer do
  @moduledoc """
  Per-shard background fsync for Bitcask data files.

  Replaces the per-apply `v2_fsync` in `StateMachine.flush_pending_writes` and
  the old shard-level `fsync_needed` deferred fsync timer. One shared
  mechanism, one shared flag (atomics on the Instance), covering all write
  paths (WARaft state machine + direct test-instance Bitcask writes).

  ## Correctness

  The WARaft segment log is the source of truth for client-visible durability. Writes hit
  Bitcask data files via `v2_append_batch_nosync` (page cache only). On a
  crash, the WARaft log replays any post-checkpoint entries and rebuilds the
  Bitcask state exactly — no acknowledged data is lost.

  The checkpointer's job is to move data from page cache to disk on a
  predictable cadence, bounding replay time after kernel panic.

  ## Algorithm

      every checkpoint_interval_ms:
        if :atomics.get(checkpoint_flags, idx+1) == 1:
          {_fid, active_path, _sp} = ActiveFile.get(idx)
          :atomics.put(checkpoint_in_flight, idx+1, 1)
          :atomics.put(checkpoint_flags, idx+1, 0)
          NIF.v2_fsync_async(self(), corr_id, active_path)
        else: skip (idle shard — no syscalls)

  The in-flight marker is set before clearing the dirty flag. That avoids
  a false-clean window where Raft could release log entries while Bitcask
  bytes are still only in page cache. A writer that arrives during fsync
  re-sets the dirty flag, so the next tick picks it up. The current fsync
  may miss bytes from that concurrent write, which is fine because the WARaft
  segment log is authoritative.

  On fsync error (disk full, I/O error), we re-set the flag so the next
  tick retries, and raise DiskPressure to shed writes.

  ## Ending disk pressure

  A failed write raises the shard's DiskPressure, which refuses every write that
  stores data, and a write that succeeds ends it. A shard that gets no other
  writes would stay blocked long after the disk is well again. So when the
  pressure has been up for a whole interval and nothing is left to fsync, a tick
  writes a small file next to the data, syncs and deletes it, and ends the
  pressure if that works.

  ## Configuration

    * `:checkpoint_interval_ms` (default 10_000 = 10s) — how often to
      check the flag. The WARaft segment log is fdatasync'd per batch and is the source
      of truth for acknowledged writes, so a large interval is safe:
      on kernel panic we replay up to one interval's worth of WARaft log
      entries and rebuild Bitcask exactly. Short intervals mean more
      fsync syscalls per shard for no durability gain.
    * `:checkpoint_idle_ms` (default 250ms) — if writes are still moving
      when a tick fires, defer the active-file fsync until the shard has
      been idle for this long.
    * `:checkpoint_max_delay_ms` (default 180_000ms) — force fsync after
      this much dirty time even under continuous writes, bounding replay.
  """
  use GenServer

  alias Ferricstore.Bitcask.NIF
  alias Ferricstore.Store.ActiveFile
  alias Ferricstore.Store.DiskPressure

  require Logger

  @default_interval_ms 10_000
  @default_idle_ms 250
  @default_max_delay_ms 180_000

  @probe_file ".disk-probe"
  @probe_bytes 1_048_576

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    index = Keyword.fetch!(opts, :index)
    name = Keyword.get(opts, :name, process_name(index, Keyword.get(opts, :instance_ctx)))
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  @doc "Canonical process name for the checkpointer of a given shard."
  @spec process_name(non_neg_integer(), map() | nil) :: atom()
  def process_name(index, nil), do: :"ferricstore_checkpointer_#{index}"
  def process_name(index, %{name: inst}), do: :"ferricstore_checkpointer_#{inst}_#{index}"

  @doc """
  Forces a synchronous fsync of the shard's active file right now.
  Used by graceful shutdown (see design doc §shutdown ordering) and by
  tests. Bypasses the async path and clears the dirty flag on success.
  """
  @spec sync_now(pid() | atom()) :: :ok | {:error, term()}
  def sync_now(server) do
    GenServer.call(server, :sync_now, 30_000)
  end

  @impl true
  def init(opts) do
    index = Keyword.fetch!(opts, :index)
    ctx = Keyword.get(opts, :instance_ctx)

    interval_ms =
      Keyword.get(opts, :checkpoint_interval_ms) ||
        Application.get_env(:ferricstore, :checkpoint_interval_ms, @default_interval_ms)

    idle_ms =
      Keyword.get(opts, :checkpoint_idle_ms) ||
        Application.get_env(:ferricstore, :checkpoint_idle_ms, @default_idle_ms)

    max_delay_ms =
      Keyword.get(opts, :checkpoint_max_delay_ms) ||
        Application.get_env(:ferricstore, :checkpoint_max_delay_ms, @default_max_delay_ms)

    # Trap exits so `terminate/2` runs on graceful shutdown and we can
    # synchronously fsync the active file before the supervisor returns.
    Process.flag(:trap_exit, true)

    state = %{
      index: index,
      instance_ctx: ctx,
      interval_ms: interval_ms,
      idle_ms: idle_ms,
      max_delay_ms: max_delay_ms,
      in_flight?: false,
      next_corr_id: 1,
      current_corr_id: nil,
      current_started_at: nil,
      dirty_since_ms: nil,
      write_failed?: false,
      last_write_seen_ms: monotonic_ms(),
      last_write_version: write_version(ctx, index)
    }

    schedule_tick(state)
    {:ok, state}
  end

  @impl true
  def terminate(_reason, state) do
    # Graceful shutdown: if the shard is dirty, synchronously fsync the
    # active file so no post-checkpoint writes are lost from page cache.
    # Emits a `:shutdown_sync` telemetry event so tests (and operators)
    # can observe that the shutdown barrier actually fired.
    ctx = state.instance_ctx
    flag_idx = state.index + 1

    dirty? = ctx && :atomics.get(ctx.checkpoint_flags, flag_idx) == 1
    in_flight? = state.in_flight? or checkpoint_in_flight?(ctx, flag_idx)
    checkpoint_needed? = dirty? or in_flight?

    result =
      cond do
        in_flight? ->
          if ctx do
            :atomics.put(ctx.checkpoint_flags, flag_idx, 1)
          end

          result =
            case ActiveFile.get(ctx, state.index) do
              {_fid, active_path, _sp} -> NIF.v2_fsync(active_path)
            end

          if ctx && result == :ok do
            :atomics.put(ctx.checkpoint_flags, flag_idx, 0)
          end

          mark_checkpoint_in_flight(ctx, state.index, 0)
          result

        dirty? ->
          case ActiveFile.get(ctx, state.index) do
            {_fid, active_path, _sp} ->
              r = NIF.v2_fsync(active_path)
              if r == :ok, do: :atomics.put(ctx.checkpoint_flags, flag_idx, 0)
              r
          end

        true ->
          :clean
      end

    :telemetry.execute(
      [:ferricstore, :bitcask, :checkpoint_shutdown],
      %{shard_index: state.index},
      %{
        dirty?: checkpoint_needed?,
        dirty_flag?: dirty?,
        in_flight?: in_flight?,
        result: result
      }
    )

    :ok
  rescue
    # ActiveFile entry may be missing if the shard is gone. Not fatal: WARaft
    # log replay covers us. Emit telemetry so observers see the skip.
    exception ->
      :telemetry.execute(
        [:ferricstore, :bitcask, :checkpoint_shutdown],
        %{shard_index: state.index},
        %{dirty?: false, result: {:error, Exception.message(exception)}}
      )

      :ok
  end

  @impl true
  def handle_info(:tick, state) do
    state =
      if state.in_flight? do
        # Previous fsync still pending — skip this tick. The flag remains
        # set (or may have been re-set by a writer). Next tick re-checks
        # after the in-flight completes.
        state
      else
        maybe_fire_fsync(state)
      end

    schedule_tick(state)
    {:noreply, state}
  end

  # Tokio async-fsync completion.
  def handle_info({:tokio_complete, corr_id, :ok, _}, %{current_corr_id: corr_id} = state) do
    mark_checkpoint_in_flight(state.instance_ctx, state.index, 0)

    :telemetry.execute(
      [:ferricstore, :bitcask, :checkpoint],
      %{shard_index: state.index, duration_us: checkpoint_duration_us(state)},
      %{status: :ok}
    )

    {:noreply, %{state | in_flight?: false, current_corr_id: nil, current_started_at: nil}}
  end

  def handle_info({:tokio_complete, corr_id, :error, reason}, %{current_corr_id: corr_id} = state) do
    mark_checkpoint_in_flight(state.instance_ctx, state.index, 0)

    # "No such file or directory" = the active file was wiped (test
    # cleanup, shard shutdown, rotation race). Don't raise disk pressure
    # — the next tick will see the new ActiveFile entry. Just drop the
    # tick silently.
    enoent? =
      is_binary(reason) and String.contains?(reason, "No such file or directory")

    unless enoent? do
      if state.instance_ctx do
        :atomics.put(state.instance_ctx.checkpoint_flags, state.index + 1, 1)
        DiskPressure.set(state.instance_ctx, state.index)
      end

      :telemetry.execute(
        [:ferricstore, :bitcask, :checkpoint],
        %{shard_index: state.index, duration_us: checkpoint_duration_us(state)},
        %{status: :error, reason: reason}
      )

      Logger.error("BitcaskCheckpointer shard=#{state.index}: fsync failed: #{inspect(reason)}")
    end

    {:noreply, %{state | in_flight?: false, current_corr_id: nil, current_started_at: nil}}
  end

  # Ignore tokio_complete messages for stale correlation ids (e.g. from a
  # previous run or a sync_now). The state machine branch above keys on
  # `current_corr_id`; anything else falls through here.
  def handle_info({:tokio_complete, _corr, _status, _}, state), do: {:noreply, state}

  # We trap_exit so terminate/2 runs the shutdown fsync on graceful stop.
  # As a side effect we must explicitly shut down when a linker process
  # dies — otherwise the checkpointer lingers after the test process
  # that called `start_link` exits.
  def handle_info({:EXIT, _from, reason}, state) do
    {:stop, reason, state}
  end

  @impl true
  def handle_call(:sync_now, _from, state) do
    ctx = state.instance_ctx
    flag_idx = state.index + 1

    reply =
      case ActiveFile.get(ctx, state.index) do
        {_fid, active_path, _sp} ->
          mark_checkpoint_in_flight(ctx, state.index, 1)
          if ctx, do: :atomics.put(ctx.checkpoint_flags, flag_idx, 0)

          try do
            case NIF.v2_fsync(active_path) do
              :ok ->
                :ok

              {:error, reason} = err ->
                if ctx, do: :atomics.put(ctx.checkpoint_flags, flag_idx, 1)

                Logger.error(
                  "BitcaskCheckpointer shard=#{state.index}: sync_now failed: #{inspect(reason)}"
                )

                err
            end
          after
            mark_checkpoint_in_flight(ctx, state.index, 0)
          end
      end

    {:reply, reply, state}
  rescue
    _ -> {:reply, {:error, :not_initialized}, state}
  end

  # -------------------------------------------------------------------
  # Internals
  # -------------------------------------------------------------------

  defp schedule_tick(%{interval_ms: ms}) do
    Process.send_after(self(), :tick, ms)
  end

  defp maybe_fire_fsync(%{instance_ctx: nil} = state), do: state

  defp maybe_fire_fsync(state) do
    flag_idx = state.index + 1

    if :atomics.get(state.instance_ctx.checkpoint_flags, flag_idx) == 1 do
      case checkpoint_decision(state) do
        {:defer, state, reason, measurements} ->
          emit_checkpoint_deferred(state, reason, measurements)
          state

        {:fire, state} ->
          case ActiveFile.get(state.instance_ctx, state.index) do
            {_fid, active_path, _sp} ->
              corr_id = state.next_corr_id
              mark_checkpoint_in_flight(state.instance_ctx, state.index, 1)
              :atomics.put(state.instance_ctx.checkpoint_flags, flag_idx, 0)

              case fsync_async(state.instance_ctx, self(), corr_id, active_path) do
                :ok ->
                  %{
                    state
                    | in_flight?: true,
                      next_corr_id: corr_id + 1,
                      current_corr_id: corr_id,
                      current_started_at: System.monotonic_time(),
                      dirty_since_ms: nil
                  }

                {:error, reason} ->
                  checkpoint_submit_failed(state, reason)
              end
          end
      end
    else
      maybe_end_disk_pressure(%{
        state
        | dirty_since_ms: nil,
          last_write_version: write_version(state.instance_ctx, state.index)
      })
    end
  rescue
    exception ->
      :atomics.put(state.instance_ctx.checkpoint_flags, state.index + 1, 1)
      mark_checkpoint_in_flight(state.instance_ctx, state.index, 0)

      :telemetry.execute(
        [:ferricstore, :bitcask, :checkpoint],
        %{shard_index: state.index},
        %{status: :error, reason: Exception.message(exception)}
      )

      state
  end

  defp maybe_end_disk_pressure(state) do
    failed? = DiskPressure.write_failed?(state.instance_ctx, state.index)

    # The first tick that sees it leaves an interval to the writes that go on.
    if failed? and state.write_failed? and disk_takes_writes?(state) do
      DiskPressure.clear(state.instance_ctx, state.index)
      Logger.info("BitcaskCheckpointer shard=#{state.index}: the disk takes writes again")
      %{state | write_failed?: false}
    else
      %{state | write_failed?: failed?}
    end
  end

  defp disk_takes_writes?(state) do
    {_fid, _active_path, shard_path} = ActiveFile.get(state.instance_ctx, state.index)
    path = Path.join(shard_path, @probe_file)

    try do
      # Random bytes, so a file system that compresses needs the space too.
      File.write(path, :crypto.strong_rand_bytes(@probe_bytes), [:raw, :sync]) == :ok
    after
      Ferricstore.FS.rm(path)
    end
  end

  defp checkpoint_decision(state) do
    now = monotonic_ms()
    current_version = write_version(state.instance_ctx, state.index)
    first_dirty_observation? = state.dirty_since_ms == nil
    dirty_since = state.dirty_since_ms || now
    write_moved? = current_version != state.last_write_version

    last_write_seen =
      cond do
        write_moved? -> now
        # The dirty flag can be observed before the router bumps write_version.
        # Treat first observation as a fresh write so fsync does not race a hot append.
        first_dirty_observation? -> now
        true -> state.last_write_seen_ms
      end

    dirty_age_ms = now - dirty_since
    idle_age_ms = now - last_write_seen

    state = %{
      state
      | dirty_since_ms: dirty_since,
        last_write_seen_ms: last_write_seen,
        last_write_version: current_version
    }

    cond do
      dirty_age_ms >= state.max_delay_ms ->
        {:fire, state}

      write_moved? ->
        {:defer, state, :active_writes,
         %{dirty_age_ms: dirty_age_ms, idle_ms: idle_age_ms, write_version: current_version}}

      idle_age_ms < state.idle_ms ->
        {:defer, state, :idle_gap,
         %{dirty_age_ms: dirty_age_ms, idle_ms: idle_age_ms, write_version: current_version}}

      true ->
        {:fire, state}
    end
  end

  defp write_version(%{write_version: ref}, index) do
    size = :counters.info(ref).size
    if index < size, do: :counters.get(ref, index + 1), else: 0
  rescue
    _ -> 0
  end

  defp write_version(_ctx, _index), do: 0

  defp monotonic_ms do
    System.monotonic_time(:millisecond)
  end

  defp checkpoint_duration_us(%{current_started_at: started_at}) when is_integer(started_at) do
    System.convert_time_unit(System.monotonic_time() - started_at, :native, :microsecond)
  end

  defp checkpoint_duration_us(_state), do: 0

  defp emit_checkpoint_deferred(state, reason, measurements) do
    :telemetry.execute(
      [:ferricstore, :bitcask, :checkpoint],
      Map.put(measurements, :shard_index, state.index),
      %{status: :deferred, reason: reason}
    )
  end

  defp fsync_async(ctx, caller, corr_id, active_path) do
    case Map.get(ctx, :fsync_async) do
      fun when is_function(fun, 3) -> fun.(caller, corr_id, active_path)
      _ -> NIF.v2_fsync_async(caller, corr_id, active_path)
    end
  end

  defp checkpoint_submit_failed(state, reason) do
    :atomics.put(state.instance_ctx.checkpoint_flags, state.index + 1, 1)
    mark_checkpoint_in_flight(state.instance_ctx, state.index, 0)
    DiskPressure.set(state.instance_ctx, state.index)

    :telemetry.execute(
      [:ferricstore, :bitcask, :checkpoint],
      %{shard_index: state.index},
      %{status: :error, reason: reason}
    )

    Logger.error(
      "BitcaskCheckpointer shard=#{state.index}: fsync submit failed: #{inspect(reason)}"
    )

    state
  end

  defp mark_checkpoint_in_flight(nil, _index, _value), do: :ok

  defp mark_checkpoint_in_flight(ctx, index, value) do
    case Map.get(ctx, :checkpoint_in_flight) do
      nil -> :ok
      checkpoint_in_flight -> :atomics.put(checkpoint_in_flight, index + 1, value)
    end
  end

  defp checkpoint_in_flight?(nil, _flag_idx), do: false

  defp checkpoint_in_flight?(ctx, flag_idx) do
    case Map.get(ctx, :checkpoint_in_flight) do
      nil ->
        false

      checkpoint_in_flight ->
        flag_idx <= :atomics.info(checkpoint_in_flight).size and
          :atomics.get(checkpoint_in_flight, flag_idx) == 1
    end
  rescue
    _ -> false
  end
end
