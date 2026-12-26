defmodule Ferricstore.OperationalGuardTest do
  use ExUnit.Case, async: false
  @moduletag :global_state

  alias Ferricstore.Flow.Admission
  alias Ferricstore.OperationalGuard
  alias Ferricstore.Test.Eventually
  alias Ferricstore.Test.SegmentRuntimeFixture
  alias Ferricstore.Test.Utils
  import ExUnit.CaptureLog

  setup do
    original_env =
      Map.new(
        [
          :operational_guard_enabled,
          :flow_create_pause_rss_ratio,
          :flow_create_resume_rss_ratio,
          :flow_create_resume_on_drained_active_memory,
          :flow_create_sticky_rss_resume_max_ratio,
          :flow_create_resume_active_memory_ratio,
          :flow_create_resume_keydir_ratio,
          :flow_create_resume_keydir_bytes,
          :flow_lmdb_mmap_reclaim_interval_ms,
          :flow_lmdb_mmap_reclaim_rss_ratio,
          :flow_lmdb_mmap_reclaim_enabled,
          :operational_disk_total_bytes,
          :operational_disk_available_bytes,
          :operational_disk_ratio_max_bytes
        ],
        fn key -> {key, Application.get_env(:ferricstore, key)} end
      )

    Application.put_env(:ferricstore, :operational_guard_enabled, true)
    OperationalGuard.reset_for_test()

    on_exit(fn ->
      Enum.each(original_env, fn
        {key, nil} -> Application.delete_env(:ferricstore, key)
        {key, value} -> Application.put_env(:ferricstore, key, value)
      end)

      OperationalGuard.reset_for_test()
    end)
  end

  test "sets pressure and reject flags from the capacity snapshot" do
    parent = self()
    name = :"operational_guard_#{System.unique_integer([:positive])}"

    snapshot = %{
      data_dir: "/data",
      shard_count: 2,
      memory: %{
        level: :pressure,
        rss_bytes: 80,
        limit_bytes: 100,
        rss_ratio: 0.80
      },
      disk: %{
        level: :reject,
        used_bytes: 91,
        total_bytes: 100,
        used_ratio: 0.91
      }
    }

    # The default memory_stats_fun asks the live MemoryGuard, which can be busy
    # for longer than the test waits.
    start_supervised!(
      {OperationalGuard,
       name: name,
       shard_count: 2,
       data_dir: "/data",
       interval_ms: 60_000,
       limits_fun: fn opts ->
         send(parent, {:limits_opts, opts})
         snapshot
       end,
       memory_stats_fun: fn -> %{} end,
       apply_disk_pressure_fun: fn ctx, shard_count, level ->
         send(parent, {:disk_pressure, ctx, shard_count, level})
       end,
       apply_memory_pressure_fun: fn level ->
         send(parent, {:memory_pressure, level})
       end,
       telemetry_fun: fn event, measurements, metadata ->
         send(parent, {:telemetry, event, measurements, metadata})
       end}
    )

    # One check runs these in turn, with Flow admission and logging between
    # them: the default 100 ms is short on a loaded runner.
    assert_receive {:limits_opts, [data_dir: "/data", shard_count: 2]}, 1_000
    assert_receive {:disk_pressure, nil, 2, :reject}, 1_000
    assert_receive {:memory_pressure, :pressure}, 1_000

    assert_receive {:telemetry, [:ferricstore, :operational, :guard], measurements, metadata},
                   1_000

    assert measurements.disk_used_bytes == 91
    assert measurements.disk_total_bytes == 100
    assert metadata.disk_level == :reject
    assert metadata.rss_level == :pressure

    assert OperationalGuard.pressure?()
    assert OperationalGuard.reject_writes?()
  end

  test "startup maintenance reclaims abandoned rewrite indexes without deleting data" do
    suffix = Base.url_encode64(:crypto.strong_rand_bytes(8), padding: false)
    root = Path.join(System.tmp_dir!(), "guard-rewrite-reclaim-#{System.pid()}-#{suffix}")
    dir = Path.join(root, "segment_log")
    abandoned = dir <> ".rewrite.staging.123"
    provider = :ferricstore_waraft_spike_segment_log

    assert :ok =
             provider.write_projection_batches_sync(to_charlist(root), [
               {{:raft_log_pos, 1, 0}, [{"k", "v", 0}]}
             ])

    table = :ferricstore_waraft_segment_offset_registry
    live = :ets.match_object(table, {{dir, :_}, :_, :_, :_})

    :ets.insert(
      table,
      Enum.map(live, fn {{_, index}, ordinal, offset, size} ->
        {{abandoned, index}, ordinal, offset, size}
      end)
    )

    bytes = File.read!(Path.join(dir, "0.idx"))
    parent = self()
    on_exit(fn -> SegmentRuntimeFixture.cleanup(root) end)

    snapshot = %{
      data_dir: root,
      shard_count: 1,
      memory: %{level: :ok, rss_bytes: 10, limit_bytes: 100, rss_ratio: 0.1},
      disk: %{level: :ok, used_bytes: 10, total_bytes: 100, used_ratio: 0.1}
    }

    start_supervised!(
      {OperationalGuard,
       name: :"guard_rewrite_reclaim_#{suffix}",
       shard_count: 1,
       data_dir: root,
       interval_ms: 60_000,
       limits_fun: fn _ -> snapshot end,
       apply_disk_pressure_fun: fn _, _, _ -> :ok end,
       apply_memory_pressure_fun: fn _ -> :ok end,
       telemetry_fun: fn event, measurements, _ -> send(parent, {event, measurements}) end}
    )

    assert_receive {[:ferricstore, :waraft, :segment_log, :rewrite_index_reclaim],
                    %{directories: dirs, offset_entries: removed}},
                   5_000

    assert dirs >= 1
    assert removed >= length(live)
    assert :ets.match_object(table, {{abandoned, :_}, :_, :_, :_}) == []
    assert :ets.match_object(table, {{dir, :_}, :_, :_, :_}) == live
    assert File.read!(Path.join(dir, "0.idx")) == bytes
  end

  test "logs an RSS admission transition with its memory budget and index footprint only once" do
    name = :"operational_guard_#{System.unique_integer([:positive])}"

    pressure = %{
      data_dir: "/data",
      shard_count: 1,
      memory: %{level: :panic, rss_bytes: 96, limit_bytes: 100, rss_ratio: 0.96},
      disk: %{level: :ok, used_bytes: 10, total_bytes: 100, used_ratio: 0.1}
    }

    {:ok, snapshots} = Agent.start_link(fn -> pressure end)
    on_exit(fn -> if Process.alive?(snapshots), do: Agent.stop(snapshots) end)

    logs =
      capture_log(fn ->
        start_supervised!(
          {OperationalGuard,
           name: name,
           shard_count: 1,
           data_dir: "/data",
           interval_ms: 60_000,
           limits_fun: fn _opts -> Agent.get(snapshots, & &1) end,
           memory_stats_fun: fn ->
             %{total_bytes: 30, ratio: 0.3, keydir_bytes: 20, keydir_ratio: 0.2}
           end,
           apply_disk_pressure_fun: fn _ctx, _count, _level -> :ok end,
           apply_memory_pressure_fun: fn _level -> :ok end,
           lmdb_reclaim_fun: fn -> {:ok, 0} end,
           telemetry_fun: fn _event, _measurements, _metadata -> :ok end}
        )

        Eventually.assert_eventually(fn -> assert Admission.reject_new_creates?() end)
        send(Process.whereis(name), :check)
        assert %{running: true} = GenServer.call(name, :info)
      end)

    assert length(Regex.scan(~r/operational RSS pressure/, logs)) == 1
    assert logs =~ "rss_bytes=96"
    assert logs =~ "limit_bytes=100"
    assert logs =~ "offset_registry_bytes="

    Agent.update(snapshots, fn snapshot ->
      put_in(snapshot, [:memory], %{level: :ok, rss_bytes: 40, limit_bytes: 100, rss_ratio: 0.4})
    end)

    send(Process.whereis(name), :check)
    Eventually.assert_eventually(fn -> refute Admission.reject_new_creates?() end)
    assert %{running: true} = GenServer.call(name, :info)
  end

  test "logs disk rejection with the filesystem budget only on transition" do
    name = :"operational_guard_#{System.unique_integer([:positive])}"

    snapshot = %{
      data_dir: "/data",
      shard_count: 1,
      memory: %{level: :ok, rss_bytes: 40, limit_bytes: 100, rss_ratio: 0.4},
      disk: %{level: :reject, used_bytes: 91, total_bytes: 100, used_ratio: 0.91}
    }

    logs =
      capture_log(fn ->
        start_supervised!(
          {OperationalGuard,
           name: name,
           shard_count: 1,
           data_dir: "/data",
           interval_ms: 60_000,
           limits_fun: fn _opts -> snapshot end,
           apply_disk_pressure_fun: fn _ctx, _count, _level -> :ok end,
           apply_memory_pressure_fun: fn _level -> :ok end,
           lmdb_reclaim_fun: fn -> {:ok, 0} end,
           telemetry_fun: fn _event, _measurements, _metadata -> :ok end}
        )

        Eventually.assert_eventually(fn -> assert OperationalGuard.reject_writes?() end)
        send(Process.whereis(name), :check)
        assert %{running: true} = GenServer.call(name, :info)
      end)

    assert length(Regex.scan(~r/operational disk pressure/, logs)) == 1
    assert logs =~ "used_bytes=91"
    assert logs =~ "total_bytes=100"
    assert logs =~ "writes_rejected=true"
  end

  describe "a large disk that other programs fill" do
    @gib 1024 * 1024 * 1024

    setup do
      dir = Path.join(System.tmp_dir!(), "guard-disk-#{System.unique_integer([:positive])}")
      File.mkdir_p!(dir)
      File.write!(Path.join(dir, "data"), "small")
      on_exit(fn -> File.rm_rf!(dir) end)
      {:ok, dir: dir}
    end

    test "takes Flows and writes while there is room for its own data", %{dir: dir} do
      disk(1_800, 90)
      start_guard(dir)

      assert %{level: :ok} = checked_disk()
      refute Admission.reject_new_creates?()
      refute OperationalGuard.reject_writes?()
    end

    test "pauses new Flows, then writes, when little space is free at all", %{dir: dir} do
      disk(1_800, 11)
      start_guard(dir)

      assert %{level: :pressure} = checked_disk()
      assert %{reject_new_creates?: true, reason: :disk_pressure} = Admission.status()
      refute OperationalGuard.reject_writes?()

      disk(1_800, 6)
      assert %{level: :reject} = checked_disk()
      assert OperationalGuard.reject_writes?()

      disk(1_800, 90)
      assert %{level: :ok} = checked_disk()
      refute Admission.reject_new_creates?()
      refute OperationalGuard.reject_writes?()
    end

    test "goes by the whole disk when the data on it is FerricStore's", %{dir: dir} do
      disk(1_800, 90)
      start_guard(dir, store_bytes_fun: fn ^dir -> 1_700 * @gib end)

      assert %{level: :reject, store_bytes: store_bytes} = checked_disk()
      assert store_bytes == 1_700 * @gib
      assert Admission.reject_new_creates?()
      assert OperationalGuard.reject_writes?()
    end

    test "goes by the whole disk until the data is measured", %{dir: dir} do
      parent = self()
      disk(1_800, 90)

      start_guard(dir,
        store_bytes_fun: fn ^dir ->
          send(parent, {:measuring, self()})
          receive do: ({:bytes, bytes} -> bytes)
        end
      )

      assert_receive {:measuring, worker}, 1_000
      # The guard answers while the measurement still runs.
      assert %{level: :panic} = checked_disk()
      assert Admission.reject_new_creates?()

      # Two checks went by, and one measurement runs.
      refute_received {:measuring, _second}

      ref = Process.monitor(worker)
      send(worker, {:bytes, @gib})
      assert_receive {:DOWN, ^ref, :process, ^worker, _reason}, 1_000
      assert %{level: :ok} = checked_disk()
      refute Admission.reject_new_creates?()
    end

    test "keeps going by the whole disk when the measurement fails", %{dir: dir} do
      disk(1_800, 90)
      start_guard(dir, store_bytes_fun: fn _dir -> exit(:unreadable) end)

      assert %{level: :panic} = checked_disk()
      assert OperationalGuard.reject_writes?()
    end

    test "does not measure a small disk, or one with room", %{dir: dir} do
      parent = self()
      disk(64, 6)

      start_guard(dir,
        store_bytes_fun: fn _dir ->
          send(parent, :measured)
          0
        end
      )

      assert %{level: :reject} = checked_disk()

      disk(1_800, 900)
      assert %{level: :ok} = checked_disk()
      refute Admission.reject_new_creates?()
      refute_received :measured
    end
  end

  defp disk(total_gib, available_gib) do
    Application.put_env(:ferricstore, :operational_disk_total_bytes, total_gib * @gib)
    Application.put_env(:ferricstore, :operational_disk_available_bytes, available_gib * @gib)
  end

  # The guard as it runs in a node, with only the disk's size told to it.
  defp start_guard(dir, opts \\ []) do
    start_supervised!(
      {OperationalGuard,
       [
         name: :operational_guard_disk,
         shard_count: 1,
         data_dir: dir,
         interval_ms: 60_000,
         memory_stats_fun: fn -> %{} end,
         apply_disk_pressure_fun: fn _ctx, _count, _level -> :ok end,
         apply_memory_pressure_fun: fn _level -> :ok end,
         lmdb_reclaim_fun: fn -> {:ok, 0} end,
         telemetry_fun: fn _event, _measurements, _metadata -> :ok end
       ] ++ opts}
    )
  end

  # What the next check finds.
  defp checked_disk do
    send(:operational_guard_disk, :check)
    GenServer.call(:operational_guard_disk, :info).last_snapshot.disk
  end

  test "rss reject alone does not keep Flow creates paused below the hard create threshold" do
    parent = self()
    name = :"operational_guard_#{System.unique_integer([:positive])}"

    Application.put_env(:ferricstore, :flow_create_pause_rss_ratio, 0.92)
    Application.put_env(:ferricstore, :flow_create_resume_rss_ratio, 0.88)
    Admission.pause_creates(:rss_pressure, 2_000)

    snapshot = %{
      data_dir: "/data",
      shard_count: 1,
      memory: %{
        level: :reject,
        rss_bytes: 87,
        limit_bytes: 100,
        rss_ratio: 0.87
      },
      disk: %{
        level: :ok,
        used_bytes: 10,
        total_bytes: 100,
        used_ratio: 0.10
      }
    }

    start_supervised!(
      {OperationalGuard,
       name: name,
       shard_count: 1,
       data_dir: "/data",
       interval_ms: 60_000,
       limits_fun: fn _opts -> snapshot end,
       apply_disk_pressure_fun: fn _ctx, _shard_count, _level -> :ok end,
       apply_memory_pressure_fun: fn level -> send(parent, {:memory_pressure, level}) end,
       lmdb_reclaim_fun: fn -> {:ok, 0} end,
       telemetry_fun: fn _event, _measurements, _metadata -> :ok end}
    )

    assert_receive {:memory_pressure, :reject}
    Utils.eventually(fn -> refute Admission.reject_new_creates?() end, 1_000, 10)
    assert OperationalGuard.reject_writes?()
    refute OperationalGuard.reject_flow_creates?()
  end

  test "default rss pause clears once RSS is back below the practical resume threshold" do
    parent = self()
    name = :"operational_guard_#{System.unique_integer([:positive])}"

    Application.delete_env(:ferricstore, :flow_create_pause_rss_ratio)
    Application.delete_env(:ferricstore, :flow_create_resume_rss_ratio)
    Admission.pause_creates(:rss_pressure, 2_000)

    snapshot = %{
      data_dir: "/data",
      shard_count: 1,
      memory: %{
        level: :pressure,
        rss_bytes: 75,
        limit_bytes: 100,
        rss_ratio: 0.75
      },
      disk: %{
        level: :ok,
        used_bytes: 10,
        total_bytes: 100,
        used_ratio: 0.10
      }
    }

    start_supervised!(
      {OperationalGuard,
       name: name,
       shard_count: 1,
       data_dir: "/data",
       interval_ms: 60_000,
       limits_fun: fn _opts -> snapshot end,
       apply_disk_pressure_fun: fn _ctx, _shard_count, _level -> :ok end,
       apply_memory_pressure_fun: fn level -> send(parent, {:memory_pressure, level}) end,
       lmdb_reclaim_fun: fn -> {:ok, 0} end,
       telemetry_fun: fn _event, _measurements, _metadata -> :ok end}
    )

    assert_receive {:memory_pressure, :pressure}
    Utils.eventually(fn -> refute Admission.reject_new_creates?() end, 1_000, 10)
  end

  test "default rss threshold pauses Flow creates before hard RSS stop" do
    parent = self()
    name = :"operational_guard_#{System.unique_integer([:positive])}"

    Application.delete_env(:ferricstore, :flow_create_pause_rss_ratio)
    Application.delete_env(:ferricstore, :flow_create_resume_rss_ratio)

    snapshot = %{
      data_dir: "/data",
      shard_count: 1,
      memory: %{
        level: :pressure,
        rss_bytes: 89,
        limit_bytes: 100,
        rss_ratio: 0.89
      },
      disk: %{
        level: :ok,
        used_bytes: 10,
        total_bytes: 100,
        used_ratio: 0.10
      }
    }

    start_supervised!(
      {OperationalGuard,
       name: name,
       shard_count: 1,
       data_dir: "/data",
       interval_ms: 60_000,
       limits_fun: fn _opts -> snapshot end,
       apply_disk_pressure_fun: fn _ctx, _shard_count, _level -> :ok end,
       apply_memory_pressure_fun: fn level -> send(parent, {:memory_pressure, level}) end,
       memory_stats_fun: fn ->
         %{total_bytes: 60, ratio: 0.60, keydir_bytes: 60, keydir_ratio: 0.60}
       end,
       lmdb_reclaim_fun: fn -> {:ok, 0} end,
       telemetry_fun: fn _event, _measurements, _metadata -> :ok end}
    )

    assert_receive {:memory_pressure, :pressure}

    Utils.eventually(
      fn ->
        assert Admission.reject_new_creates?()
        assert Admission.status().reason == :rss_pressure
      end,
      1_000,
      10
    )

    refute OperationalGuard.reject_flow_creates?()
  end

  test "sticky RSS pause clears after active Flow memory is drained" do
    name = :"operational_guard_#{System.unique_integer([:positive])}"

    Application.delete_env(:ferricstore, :flow_create_pause_rss_ratio)
    Application.delete_env(:ferricstore, :flow_create_resume_rss_ratio)
    Admission.pause_creates(:rss_pressure, 5_000)

    snapshot = %{
      data_dir: "/data",
      shard_count: 1,
      memory: %{
        level: :panic,
        rss_bytes: 98,
        limit_bytes: 100,
        rss_ratio: 0.98
      },
      disk: %{
        level: :ok,
        used_bytes: 10,
        total_bytes: 100,
        used_ratio: 0.10
      }
    }

    start_supervised!(
      {OperationalGuard,
       name: name,
       shard_count: 1,
       data_dir: "/data",
       interval_ms: 60_000,
       limits_fun: fn _opts -> snapshot end,
       apply_disk_pressure_fun: fn _ctx, _shard_count, _level -> :ok end,
       apply_memory_pressure_fun: fn _level -> :ok end,
       memory_stats_fun: fn ->
         %{total_bytes: 0, ratio: 0.0, keydir_bytes: 0, keydir_ratio: 0.0}
       end,
       lmdb_reclaim_fun: fn -> {:ok, 0} end,
       telemetry_fun: fn _event, _measurements, _metadata -> :ok end}
    )

    Utils.eventually(
      fn ->
        refute Admission.reject_new_creates?()
        refute OperationalGuard.reject_flow_creates?()
      end,
      1_000,
      10
    )
  end

  test "sticky RSS pause stays closed while active Flow memory is still high" do
    name = :"operational_guard_#{System.unique_integer([:positive])}"

    Application.delete_env(:ferricstore, :flow_create_pause_rss_ratio)
    Application.delete_env(:ferricstore, :flow_create_resume_rss_ratio)
    Admission.pause_creates(:rss_pressure, 5_000)

    snapshot = %{
      data_dir: "/data",
      shard_count: 1,
      memory: %{
        level: :panic,
        rss_bytes: 98,
        limit_bytes: 100,
        rss_ratio: 0.98
      },
      disk: %{
        level: :ok,
        used_bytes: 10,
        total_bytes: 100,
        used_ratio: 0.10
      }
    }

    start_supervised!(
      {OperationalGuard,
       name: name,
       shard_count: 1,
       data_dir: "/data",
       interval_ms: 60_000,
       limits_fun: fn _opts -> snapshot end,
       apply_disk_pressure_fun: fn _ctx, _shard_count, _level -> :ok end,
       apply_memory_pressure_fun: fn _level -> :ok end,
       memory_stats_fun: fn ->
         %{total_bytes: 60, ratio: 0.60, keydir_bytes: 60, keydir_ratio: 0.60}
       end,
       lmdb_reclaim_fun: fn -> {:ok, 0} end,
       telemetry_fun: fn _event, _measurements, _metadata -> :ok end}
    )

    # init only queues the first check; wait for it so the assertions see its
    # result rather than the state before the guard looked at memory.
    _ = :sys.get_state(name)

    assert Admission.reject_new_creates?()
    assert Admission.status().reason == :rss_pressure
    assert OperationalGuard.reject_flow_creates?()
  end

  test "rss panic still pauses Flow creates" do
    parent = self()
    name = :"operational_guard_#{System.unique_integer([:positive])}"

    snapshot = %{
      data_dir: "/data",
      shard_count: 1,
      memory: %{
        level: :panic,
        rss_bytes: 95,
        limit_bytes: 100,
        rss_ratio: 0.95
      },
      disk: %{
        level: :ok,
        used_bytes: 10,
        total_bytes: 100,
        used_ratio: 0.10
      }
    }

    start_supervised!(
      {OperationalGuard,
       name: name,
       shard_count: 1,
       data_dir: "/data",
       interval_ms: 60_000,
       limits_fun: fn _opts -> snapshot end,
       apply_disk_pressure_fun: fn _ctx, _shard_count, _level -> :ok end,
       apply_memory_pressure_fun: fn level -> send(parent, {:memory_pressure, level}) end,
       memory_stats_fun: fn ->
         %{total_bytes: 60, ratio: 0.60, keydir_bytes: 60, keydir_ratio: 0.60}
       end,
       lmdb_reclaim_fun: fn -> {:ok, 0} end,
       telemetry_fun: fn _event, _measurements, _metadata -> :ok end}
    )

    assert_receive {:memory_pressure, :panic}

    Eventually.assert_eventually(fn ->
      assert Admission.reject_new_creates?()
      assert Admission.status().reason == :rss_pressure
      assert OperationalGuard.reject_flow_creates?()
    end)
  end

  test "rss pressure reclaims idle LMDB mmap cache" do
    parent = self()
    name = :"operational_guard_#{System.unique_integer([:positive])}"

    Application.put_env(:ferricstore, :flow_lmdb_mmap_reclaim_interval_ms, 1)
    Application.put_env(:ferricstore, :flow_lmdb_mmap_reclaim_rss_ratio, 0.80)

    ctx = %{
      flow_lmdb_writer_pending_ops: :atomics.new(1, signed: false),
      flow_lmdb_replay_safe_requested_index: :atomics.new(1, signed: false),
      flow_lmdb_replay_safe_index: :atomics.new(1, signed: false)
    }

    snapshot = %{
      data_dir: "/data",
      shard_count: 1,
      memory: %{
        level: :pressure,
        rss_bytes: 81,
        limit_bytes: 100,
        rss_ratio: 0.81
      },
      disk: %{
        level: :ok,
        used_bytes: 10,
        total_bytes: 100,
        used_ratio: 0.10
      }
    }

    start_supervised!(
      {OperationalGuard,
       name: name,
       instance_ctx: ctx,
       shard_count: 1,
       data_dir: "/data",
       interval_ms: 60_000,
       limits_fun: fn _opts -> snapshot end,
       apply_disk_pressure_fun: fn _ctx, _shard_count, _level -> :ok end,
       apply_memory_pressure_fun: fn _level -> :ok end,
       lmdb_reclaim_fun: fn ->
         send(parent, :lmdb_reclaimed)
         {:ok, 2}
       end,
       telemetry_fun: fn event, measurements, metadata ->
         send(parent, {:telemetry, event, measurements, metadata})
       end}
    )

    # The first check runs asynchronously after start, and gathers memory and
    # admission state before reclaiming; a loaded runner can take over 100 ms.
    assert_receive :lmdb_reclaimed, 5_000

    assert_receive {:telemetry, [:ferricstore, :flow, :lmdb, :mmap_reclaim],
                    %{released: 2, busy: 0}, %{status: :ok}},
                   5_000
  end

  test "default rss pressure reclaims idle LMDB mmap before Flow create pause zone" do
    parent = self()
    name = :"operational_guard_#{System.unique_integer([:positive])}"

    Application.delete_env(:ferricstore, :flow_lmdb_mmap_reclaim_interval_ms)
    Application.delete_env(:ferricstore, :flow_lmdb_mmap_reclaim_rss_ratio)
    Application.delete_env(:ferricstore, :flow_lmdb_mmap_reclaim_enabled)

    ctx = %{
      flow_lmdb_writer_pending_ops: :atomics.new(1, signed: false),
      flow_lmdb_replay_safe_requested_index: :atomics.new(1, signed: false),
      flow_lmdb_replay_safe_index: :atomics.new(1, signed: false)
    }

    snapshot = %{
      data_dir: "/data",
      shard_count: 1,
      memory: %{
        level: :pressure,
        rss_bytes: 71,
        limit_bytes: 100,
        rss_ratio: 0.71
      },
      disk: %{
        level: :ok,
        used_bytes: 10,
        total_bytes: 100,
        used_ratio: 0.10
      }
    }

    start_supervised!(
      {OperationalGuard,
       name: name,
       instance_ctx: ctx,
       shard_count: 1,
       data_dir: "/data",
       interval_ms: 60_000,
       limits_fun: fn _opts -> snapshot end,
       apply_disk_pressure_fun: fn _ctx, _shard_count, _level -> :ok end,
       apply_memory_pressure_fun: fn _level -> :ok end,
       lmdb_reclaim_fun: fn ->
         send(parent, :lmdb_reclaimed)
         {:ok, 1}
       end,
       telemetry_fun: fn _event, _measurements, _metadata -> :ok end}
    )

    assert_receive :lmdb_reclaimed
  end
end
