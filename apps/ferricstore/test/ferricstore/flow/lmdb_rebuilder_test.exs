defmodule Ferricstore.Flow.LMDBRebuilderTest do
  use ExUnit.Case, async: false

  alias Ferricstore.Flow.Keys
  alias Ferricstore.Flow.LMDBFlushCoordinator
  alias Ferricstore.Flow.LMDBRebuilder
  alias Ferricstore.Flow.LMDBWriter
  alias Ferricstore.Flow.Locator

  alias Ferricstore.Flow.Query.{
    CompositeCounter,
    CompositeIndex,
    IndexDefinition,
    QueryRowCodec,
    RegisteredIndex,
    RegistrySnapshot,
    SourceCatalog
  }

  defmodule ActiveCompositeProvider do
    @behaviour FerricStore.Flow.QueryIndexProvider

    def definition do
      IndexDefinition.new!(%{
        id: "rebuild_state_updated",
        version: 1,
        count_prefixes: [1, 2],
        fields: [
          {:partition_key, :asc},
          {:state, :asc},
          {:updated_at_ms, :desc}
        ]
      })
    end

    @impl true
    def snapshot(_ctx, _shard_index) do
      {:ok,
       RegistrySnapshot.new!(%{
         epoch: 7,
         catalog_version: 1,
         indexes: [
           RegisteredIndex.new!(definition(), :active, build_id: "rebuild-generation")
         ]
       })}
    end
  end

  setup do
    previous = Application.get_env(:ferricstore, :flow_lmdb_history_rebuild_page_size)

    on_exit(fn ->
      case previous do
        nil -> Application.delete_env(:ferricstore, :flow_lmdb_history_rebuild_page_size)
        value -> Application.put_env(:ferricstore, :flow_lmdb_history_rebuild_page_size, value)
      end
    end)
  end

  test "state entry scans distinguish an empty shard from a missing keydir" do
    keydir = :ets.new(:lmdb_rebuilder_keydir, [:set])

    assert {:ok, []} = LMDBRebuilder.__select_state_entries_for_test__(keydir)

    :ets.delete(keydir)

    assert {:error, :source_keydir_unavailable} =
             LMDBRebuilder.__select_state_entries_for_test__(keydir)
  end

  test "history projection page sizes remain positive and bounded" do
    Application.put_env(:ferricstore, :flow_lmdb_history_rebuild_page_size, 0)
    assert LMDBRebuilder.__history_projection_scan_limit_for_test__() == 4_096

    Application.put_env(:ferricstore, :flow_lmdb_history_rebuild_page_size, "all")
    assert LMDBRebuilder.__history_projection_scan_limit_for_test__() == 4_096

    Application.put_env(:ferricstore, :flow_lmdb_history_rebuild_page_size, 2_000_000)
    assert LMDBRebuilder.__history_projection_scan_limit_for_test__() == 65_536

    Application.put_env(:ferricstore, :flow_lmdb_history_rebuild_page_size, 5_000)
    assert LMDBRebuilder.__history_projection_scan_limit_for_test__() == 5_000
  end

  test "state entry rebuilds reduce bounded pages without materializing the full keydir" do
    keydir = :ets.new(:lmdb_rebuilder_paged_keydir, [:set])

    rows =
      for index <- 1..1_200 do
        {Keys.state_key("flow-#{index}"), "value", 0, 0, 0, index, 5}
      end

    true = :ets.insert(keydir, rows)

    ordinary_rows =
      for index <- 1..100 do
        {"ordinary-#{index}", "value", 0, 0, 0, index, 5}
      end

    true = :ets.insert(keydir, ordinary_rows)

    assert {:ok, {1_200, page_sizes}} =
             LMDBRebuilder.__reduce_state_entries_for_test__(
               keydir,
               {0, []},
               fn entries, {count, page_sizes} ->
                 {count + length(entries), [length(entries) | page_sizes]}
               end
             )

    assert Enum.all?(page_sizes, &(&1 > 0 and &1 <= 512))
    assert length(page_sizes) > 1
  end

  test "state entry rebuilds fill each page with state rows across other keydir rows" do
    keydir = :ets.new(:lmdb_rebuilder_sparse_state_keydir, [:set])
    page_records = Ferricstore.Flow.Query.Limits.max_projection_page_records()

    # A Flow owns several keydir rows besides its state row.
    rows =
      for index <- 1..1_000, row <- 0..5 do
        key =
          if row == 0,
            do: Keys.state_key("flow-#{index}"),
            else: "flow-#{index}-companion-#{row}"

        {key, "value", 0, 0, 0, index, 5}
      end

    true = :ets.insert(keydir, rows)

    assert {:ok, {1_000, page_sizes}} =
             LMDBRebuilder.__reduce_state_entries_for_test__(
               keydir,
               {0, []},
               fn entries, {count, page_sizes} ->
                 assert Enum.all?(entries, fn {key, _, _, _, _, _, _} -> Keys.state_key?(key) end)
                 {count + length(entries), [length(entries) | page_sizes]}
               end
             )

    {full_pages, [last_page]} = page_sizes |> Enum.reverse() |> Enum.split(-1)
    assert Enum.all?(full_pages, &(&1 == page_records))
    assert last_page in 1..page_records
  end

  test "state entry rebuilds hand over pages ordered by source location" do
    keydir = :ets.new(:lmdb_rebuilder_located_state_keydir, [:set])

    # Many Flows share one raft frame; a page checks every frame it reads from.
    rows =
      for index <- 1..2_000 do
        frame = rem(index * 7, 40) + 1

        {Keys.state_key("flow-#{index}"), "value", 0, 0, {:waraft_apply_projection, frame}, index,
         5}
      end

    true = :ets.insert(keydir, rows)

    assert {:ok, pages} = LMDBRebuilder.__select_state_entries_for_test__(keydir)

    locations = pages |> Enum.concat() |> Enum.map(&{elem(&1, 4), elem(&1, 5)})
    assert length(locations) == 2_000
    assert locations == Enum.sort(locations)

    assert pages
           |> Enum.map(&(&1 |> Enum.map(fn row -> elem(row, 4) end) |> Enum.uniq()))
           |> Enum.all?(&(length(&1) <= 3))
  end

  test "state entry scans do not misclassify reducer failures as a missing keydir" do
    keydir = :ets.new(:lmdb_rebuilder_reducer_failure_keydir, [:set])
    state_key = Keys.state_key("flow-reducer-failure")
    true = :ets.insert(keydir, {state_key, "value", 0, 0, 0, 1, 5})

    assert_raise ArgumentError, "projection reducer failed", fn ->
      LMDBRebuilder.__reduce_state_entries_for_test__(keydir, :acc, fn _entries, _acc ->
        raise ArgumentError, "projection reducer failed"
      end)
    end
  end

  test "online reconciliation takes an exclusive LMDB flush permit" do
    instance_name =
      String.to_atom("lmdb_rebuilder_exclusive_#{System.unique_integer([:positive, :monotonic])}")

    start_supervised!({LMDBFlushCoordinator, instance_name: instance_name, max_concurrent: 2})

    data_dir =
      Path.join(
        System.tmp_dir!(),
        "ferricstore_lmdb_reconcile_exclusive_#{System.unique_integer([:positive])}"
      )

    shard_path = Ferricstore.DataDir.shard_data_path(data_dir, 0)
    keydir = :ets.new(:lmdb_rebuilder_exclusive_keydir, [:set])
    parent = self()

    on_exit(fn -> File.rm_rf!(data_dir) end)

    holder =
      Task.async(fn ->
        LMDBFlushCoordinator.with_shard_permit(instance_name, 0, fn ->
          send(parent, :reconcile_holder_acquired)

          receive do
            :release_reconcile_holder -> :ok
          end
        end)
      end)

    assert_receive :reconcile_holder_acquired

    reconcile =
      Task.async(fn ->
        LMDBRebuilder.reconcile_shard(
          shard_path,
          keydir,
          0,
          %{name: instance_name},
          nil,
          nil,
          nil,
          nil
        )
      end)

    assert Task.yield(reconcile, 100) == nil
    send(holder.pid, :release_reconcile_holder)
    assert :ok = Task.await(holder)
    assert :ok = Task.await(reconcile)
  end

  test "default startup keeps its shard permit through shared-ref backfill" do
    data_dir =
      Path.join(
        System.tmp_dir!(),
        "ferricstore_lmdb_startup_backfill_permit_#{System.unique_integer([:positive])}"
      )

    Ferricstore.DataDir.ensure_layout!(data_dir, 1)
    shard_path = Ferricstore.DataDir.shard_data_path(data_dir, 0)
    lmdb_path = Ferricstore.Flow.LMDB.path(shard_path)
    active_file_path = Ferricstore.Store.Shard.ETS.file_path(shard_path, 0)
    File.touch!(active_file_path)
    assert :ok = Ferricstore.Flow.LMDB.write_batch(lmdb_path, [{:put, "seed", <<1>>}])
    assert :ok = Ferricstore.Flow.LMDB.release(lmdb_path)
    assert Ferricstore.Flow.LMDB.env_present?(lmdb_path)

    keydir = :ets.new(:lmdb_startup_backfill_permit_keydir, [:set, :public])
    parent = self()
    blocked = :atomics.new(1, [])
    previous_hook = Application.get_env(:ferricstore, :flow_shared_ref_backfill_lmdb_hook)

    Application.put_env(:ferricstore, :flow_shared_ref_backfill_lmdb_hook, fn
      :write_batch, [path, ops] ->
        if :atomics.exchange(blocked, 1, 1) == 0 do
          send(parent, :startup_backfill_blocked)

          receive do
            :release_startup_backfill -> :ok
          end
        end

        Ferricstore.Flow.LMDB.write_batch(path, ops)

      _operation, _args ->
        :passthrough
    end)

    on_exit(fn ->
      case previous_hook do
        nil -> Application.delete_env(:ferricstore, :flow_shared_ref_backfill_lmdb_hook)
        hook -> Application.put_env(:ferricstore, :flow_shared_ref_backfill_lmdb_hook, hook)
      end

      Ferricstore.Flow.LMDB.release(lmdb_path)
      File.rm_rf!(data_dir)
    end)

    startup =
      Task.async(fn ->
        LMDBRebuilder.reconcile_startup_shard(
          shard_path,
          keydir,
          0,
          %{name: :default, data_dir: data_dir},
          nil,
          nil,
          nil,
          nil,
          active_file_id: 0,
          active_file_path: active_file_path
        )
      end)

    assert_receive :startup_backfill_blocked, 5_000

    contender =
      Task.async(fn ->
        LMDBFlushCoordinator.with_shard_permit(:default, 0, fn ->
          send(parent, :startup_contender_acquired)
          :ok
        end)
      end)

    contender_blocked? = Task.yield(contender, 100) == nil
    send(startup.pid, :release_startup_backfill)

    assert :ok = Task.await(startup, 5_000)
    assert :ok = Task.await(contender, 5_000)
    assert_receive :startup_contender_acquired
    assert contender_blocked?
  end

  test "named-instance startup completes shared-ref backfill" do
    unique = System.unique_integer([:positive, :monotonic])
    instance_name = String.to_atom("lmdb_named_startup_#{unique}")
    data_dir = Path.join(System.tmp_dir!(), "ferricstore_lmdb_named_startup_#{unique}")

    start_supervised!({LMDBFlushCoordinator, instance_name: instance_name})
    Ferricstore.DataDir.ensure_layout!(data_dir, 1)

    shard_path = Ferricstore.DataDir.shard_data_path(data_dir, 0)
    lmdb_path = Ferricstore.Flow.LMDB.path(shard_path)
    active_file_path = Ferricstore.Store.Shard.ETS.file_path(shard_path, 0)
    File.touch!(active_file_path)
    keydir = :ets.new(:lmdb_named_startup_keydir, [:set, :public])
    parent = self()
    previous_hook = Application.get_env(:ferricstore, :flow_shared_ref_backfill_lmdb_hook)

    Application.put_env(:ferricstore, :flow_shared_ref_backfill_lmdb_hook, fn
      :write_batch, [path, ops] ->
        send(parent, :named_startup_backfill)
        Ferricstore.Flow.LMDB.write_batch(path, ops)

      _operation, _args ->
        :passthrough
    end)

    on_exit(fn ->
      case previous_hook do
        nil -> Application.delete_env(:ferricstore, :flow_shared_ref_backfill_lmdb_hook)
        hook -> Application.put_env(:ferricstore, :flow_shared_ref_backfill_lmdb_hook, hook)
      end

      Ferricstore.Flow.LMDB.release(lmdb_path)
      File.rm_rf!(data_dir)
    end)

    assert :ok =
             LMDBRebuilder.reconcile_startup_shard(
               shard_path,
               keydir,
               0,
               %{name: instance_name, data_dir: data_dir, keydir_refs: {keydir}},
               nil,
               nil,
               nil,
               nil,
               active_file_id: 0,
               active_file_path: active_file_path
             )

    assert_receive :named_startup_backfill
  end

  test "snapshot startup accepts the writer's flushed suspended barrier" do
    unique = System.unique_integer([:positive, :monotonic])
    instance_name = String.to_atom("lmdb_snapshot_startup_#{unique}")
    data_dir = Path.join(System.tmp_dir!(), "ferricstore_lmdb_snapshot_startup_#{unique}")
    instance_ctx = %{name: instance_name, data_dir: data_dir, shard_count: 1}

    start_supervised!({LMDBFlushCoordinator, instance_name: instance_name})

    start_supervised!(
      {LMDBWriter, shard_index: 0, data_dir: data_dir, instance_ctx: instance_ctx}
    )

    Ferricstore.DataDir.ensure_layout!(data_dir, 1)
    shard_path = Ferricstore.DataDir.shard_data_path(data_dir, 0)
    lmdb_path = Ferricstore.Flow.LMDB.path(shard_path)
    active_file_path = Ferricstore.Store.Shard.ETS.file_path(shard_path, 0)
    File.touch!(active_file_path)
    keydir = :ets.new(:lmdb_snapshot_startup_keydir, [:set, :public])

    on_exit(fn ->
      _ = LMDBWriter.resume_after_snapshot_install(instance_name, 0)
      Ferricstore.Flow.LMDB.release(lmdb_path)
      File.rm_rf!(data_dir)
    end)

    assert :ok = LMDBWriter.prepare_snapshot_install(instance_name, 0)

    assert :ok =
             LMDBRebuilder.reconcile_startup_shard(
               shard_path,
               keydir,
               0,
               instance_ctx,
               nil,
               nil,
               nil,
               nil,
               active_file_id: 0,
               active_file_path: active_file_path,
               shared_ref_backfill?: false
             )
  end

  test "online reconciliation preserves active metadata for keydir-evicted cold flows" do
    data_dir =
      Path.join(
        System.tmp_dir!(),
        "ferricstore_lmdb_reconcile_cold_#{System.unique_integer([:positive])}"
      )

    shard_path = Ferricstore.DataDir.shard_data_path(data_dir, 0)
    lmdb_path = Ferricstore.Flow.LMDB.path(shard_path)
    keydir = :ets.new(:lmdb_rebuilder_cold_preservation_keydir, [:set])

    on_exit(fn -> File.rm_rf!(data_dir) end)

    cold = active_record("cold-flow", "tenant-cold", 1)
    cold_state_key = Keys.state_key(cold.id, cold.partition_key)
    cold_reverse_key = Ferricstore.Flow.LMDB.active_by_state_key_key(cold_state_key)
    cold_locator = locator(cold, 1)
    assert {:ok, cold_query_row} = QueryRowCodec.encode(cold_state_key, cold, cold_locator, 0)

    cold_ops =
      [
        {:put, cold_state_key, cold_query_row}
        | Ferricstore.Flow.LMDB.active_timeout_index_put_ops(cold_state_key, cold, 0)
      ]

    assert :ok = Ferricstore.Flow.LMDB.write_batch(lmdb_path, cold_ops)
    assert {:ok, cold_reverse} = Ferricstore.Flow.LMDB.get(lmdb_path, cold_reverse_key)

    hot = active_record("hot-flow", "tenant-hot", 2)
    hot_state_key = Keys.state_key(hot.id, hot.partition_key)
    hot_encoded = Ferricstore.Flow.encode_record(hot)

    true =
      :ets.insert(
        keydir,
        {hot_state_key, hot_encoded, 0, 0, 2, 0, byte_size(hot_encoded)}
      )

    assert :ok =
             LMDBRebuilder.reconcile_shard(
               shard_path,
               keydir,
               0,
               nil,
               nil,
               nil,
               nil,
               nil
             )

    assert {:ok, ^cold_reverse} = Ferricstore.Flow.LMDB.get(lmdb_path, cold_reverse_key)
    assert {:ok, hot_query_row} = Ferricstore.Flow.LMDB.get(lmdb_path, hot_state_key)

    assert {:ok, %{record: %{id: "hot-flow"}, locator: %{file_id: 2}}} =
             QueryRowCodec.decode(hot_query_row, hot_state_key)

    assert {:ok, %{state_keys: [^hot_state_key], done?: true}} =
             SourceCatalog.page(lmdb_path, "", 16, 1_024 * 1_024)
  end

  test "reconciliation restores active composite generations after derived LMDB loss" do
    data_dir =
      Path.join(
        System.tmp_dir!(),
        "ferricstore_lmdb_reconcile_composite_#{System.unique_integer([:positive])}"
      )

    shard_path = Ferricstore.DataDir.shard_data_path(data_dir, 0)
    lmdb_path = Ferricstore.Flow.LMDB.path(shard_path)
    keydir = :ets.new(:lmdb_rebuilder_composite_keydir, [:set])
    record = active_record("composite-flow", "tenant-composite", 17)
    state_key = Keys.state_key(record.id, record.partition_key)
    encoded = Ferricstore.Flow.encode_record(record)

    ctx = %{
      name: :lmdb_rebuilder_composite,
      query_index_provider: ActiveCompositeProvider
    }

    on_exit(fn -> File.rm_rf!(data_dir) end)

    true =
      :ets.insert(
        keydir,
        {state_key, encoded, 0, 0, 7, 0, byte_size(encoded)}
      )

    refute Ferricstore.Flow.LMDB.env_present?(lmdb_path)

    assert :ok =
             LMDBRebuilder.reconcile_shard(
               shard_path,
               keydir,
               0,
               ctx,
               nil,
               nil,
               nil,
               nil
             )

    definition = ActiveCompositeProvider.definition()

    assert {:ok, [%{key: entry_key, value: entry_value}]} =
             CompositeIndex.entries(definition, record, state_key, 0)

    assert {:ok, ^entry_value} = Ferricstore.Flow.LMDB.get(lmdb_path, entry_key)

    reverse_key = CompositeIndex.reverse_key(state_key)
    assert {:ok, reverse_value} = Ferricstore.Flow.LMDB.get(lmdb_path, reverse_key)
    assert {:ok, [^entry_key]} = CompositeIndex.decode_reverse_value(reverse_value, state_key)

    assert {:ok, 1} =
             CompositeCounter.read(
               lmdb_path,
               definition,
               nil,
               [record.partition_key, record.state]
             )
  end

  for {deleted_count, added_count} <- [
        {1, 1},
        {2, 0},
        {2, 2},
        {0, 2},
        {1, 0},
        {0, 0},
        {3, 0},
        {3, 1}
      ] do
    @tag :resume_counter_case
    test "one batch shares composite state for #{deleted_count} deletes and #{added_count} additions" do
      deleted_count = unquote(deleted_count)
      added_count = unquote(added_count)
      instance = :resume_deleted_live_counter_probe
      start_supervised!({LMDBFlushCoordinator, instance_name: instance, max_concurrent: 1})

      data_dir =
        Path.join(
          System.tmp_dir!(),
          "reconcile_deleted_live_#{System.unique_integer([:positive])}"
        )

      shard_path = Ferricstore.DataDir.shard_data_path(data_dir, 0)
      lmdb_path = Ferricstore.Flow.LMDB.path(shard_path)
      keydir = :ets.new(:reconcile_deleted_live_keydir, [:set])
      ctx = %{name: instance, query_index_provider: ActiveCompositeProvider}

      originals =
        for index <- 1..3, do: active_record("original-#{index}", "shared-partition", index)

      additions =
        for index <- 1..added_count//1,
            do: active_record("added-#{index}", "shared-partition", index + 10)

      untouched = active_record("untouched", "another-partition", 20)

      entry = fn record ->
        encoded = Ferricstore.Flow.encode_record(record)
        {Keys.state_key(record.id, record.partition_key), encoded, 0, 0, 7, 0, byte_size(encoded)}
      end

      on_exit(fn ->
        Ferricstore.Flow.LMDB.release(lmdb_path)
        File.rm_rf!(data_dir)
      end)

      true = :ets.insert(keydir, Enum.map([untouched | originals], entry))
      assert :ok = LMDBRebuilder.reconcile_shard(shard_path, keydir, 0, ctx, nil, nil, nil, nil)
      deleted = Enum.take(originals, deleted_count)

      for record <- deleted do
        key = Keys.state_key(record.id, record.partition_key)
        true = :ets.insert(keydir, {key, nil, 0, :flow_state_deleted, :deleted, 0, 0})
      end

      true = :ets.insert(keydir, Enum.map(additions, entry))
      expected = 3 - deleted_count + added_count

      for _pass <- 1..2 do
        assert :ok = LMDBRebuilder.reconcile_shard(shard_path, keydir, 0, ctx, nil, nil, nil, nil)

        for record <- deleted do
          assert :not_found =
                   Ferricstore.Flow.LMDB.get(
                     lmdb_path,
                     Keys.state_key(record.id, record.partition_key)
                   )
        end

        assert {:ok, ^expected} =
                 CompositeCounter.read(lmdb_path, ActiveCompositeProvider.definition(), nil, [
                   "shared-partition"
                 ])

        assert {:ok, 1} =
                 CompositeCounter.read(lmdb_path, ActiveCompositeProvider.definition(), nil, [
                   "another-partition"
                 ])

        for record <- Enum.drop(originals, deleted_count) ++ additions ++ [untouched] do
          assert {:ok, _} =
                   Ferricstore.Flow.LMDB.get(
                     lmdb_path,
                     Keys.state_key(record.id, record.partition_key)
                   )
        end
      end
    end
  end

  test "reconciliation deletes two states sharing one composite counter in one batch" do
    data_dir =
      Path.join(
        System.tmp_dir!(),
        "ferricstore_lmdb_reconcile_shared_counter_deletes_#{System.unique_integer([:positive])}"
      )

    shard_path = Ferricstore.DataDir.shard_data_path(data_dir, 0)
    lmdb_path = Ferricstore.Flow.LMDB.path(shard_path)
    keydir = :ets.new(:lmdb_rebuilder_shared_counter_deletes_keydir, [:set])
    definition = ActiveCompositeProvider.definition()
    partition = "tenant-shared-counter-deletes"

    ctx = %{
      name: :lmdb_rebuilder_shared_counter_deletes,
      query_index_provider: ActiveCompositeProvider
    }

    [first, second, kept] =
      records =
      for {id, sequence} <- [{"deleted-a", 1}, {"deleted-b", 2}, {"kept", 3}],
          do: active_record(id, partition, sequence)

    deleted_keys = for record <- [first, second], do: Keys.state_key(record.id, partition)

    on_exit(fn -> Ferricstore.Test.LMDBFixture.cleanup_data_dir!(data_dir) end)

    true = :ets.insert(keydir, Enum.map(records, &hot_state_entry(&1, 0)))
    assert :ok = LMDBRebuilder.reconcile_shard(shard_path, keydir, 0, ctx, nil, nil, nil, nil)

    for prefix <- [[partition], [partition, "queued"]] do
      assert {:ok, 3} = CompositeCounter.read(lmdb_path, definition, nil, prefix)
    end

    true = :ets.insert(keydir, Enum.map(deleted_keys, &deleted_state_entry/1))

    # Both deletes decrement the same counters inside one atomic write.
    assert {:ok, pages} = LMDBRebuilder.__select_state_entries_for_test__(keydir)

    assert Enum.any?(pages, fn page ->
             Enum.all?(deleted_keys, &List.keymember?(page, &1, 0))
           end)

    for _pass <- 1..2 do
      assert :ok = LMDBRebuilder.reconcile_shard(shard_path, keydir, 0, ctx, nil, nil, nil, nil)

      for state_key <- deleted_keys do
        assert :not_found = Ferricstore.Flow.LMDB.get(lmdb_path, state_key)

        assert :not_found =
                 Ferricstore.Flow.LMDB.get(lmdb_path, CompositeIndex.reverse_key(state_key))
      end

      assert {:ok, _row} =
               Ferricstore.Flow.LMDB.get(lmdb_path, Keys.state_key(kept.id, partition))

      for prefix <- [[partition], [partition, "queued"]] do
        assert {:ok, 1} = CompositeCounter.read(lmdb_path, definition, nil, prefix)
      end
    end
  end

  test "reconciliation deletes a state and adds a live row on one composite counter in one batch" do
    data_dir =
      Path.join(
        System.tmp_dir!(),
        "ferricstore_lmdb_reconcile_delete_and_live_#{System.unique_integer([:positive])}"
      )

    shard_path = Ferricstore.DataDir.shard_data_path(data_dir, 0)
    lmdb_path = Ferricstore.Flow.LMDB.path(shard_path)
    keydir = :ets.new(:lmdb_rebuilder_delete_and_live_keydir, [:set])
    definition = ActiveCompositeProvider.definition()
    partition = "tenant-delete-and-live"

    ctx = %{
      name: :lmdb_rebuilder_delete_and_live,
      query_index_provider: ActiveCompositeProvider
    }

    deleted = active_record("deleted", partition, 1)
    kept = active_record("kept", partition, 2)
    live = active_record("live", partition, 3)
    deleted_key = Keys.state_key(deleted.id, partition)
    live_key = Keys.state_key(live.id, partition)

    on_exit(fn -> Ferricstore.Test.LMDBFixture.cleanup_data_dir!(data_dir) end)

    true = :ets.insert(keydir, [hot_state_entry(deleted, 0), hot_state_entry(kept, 0)])
    assert :ok = LMDBRebuilder.reconcile_shard(shard_path, keydir, 0, ctx, nil, nil, nil, nil)
    assert {:ok, 2} = CompositeCounter.read(lmdb_path, definition, nil, [partition])

    true = :ets.insert(keydir, [deleted_state_entry(deleted_key), hot_state_entry(live, 0)])

    # The delete's projection ops and the live row's projection ops change the
    # same counters inside one atomic write.
    assert {:ok, pages} = LMDBRebuilder.__select_state_entries_for_test__(keydir)

    assert Enum.any?(pages, fn page ->
             List.keymember?(page, deleted_key, 0) and List.keymember?(page, live_key, 0)
           end)

    for _pass <- 1..2 do
      assert :ok = LMDBRebuilder.reconcile_shard(shard_path, keydir, 0, ctx, nil, nil, nil, nil)

      assert :not_found = Ferricstore.Flow.LMDB.get(lmdb_path, deleted_key)

      assert :not_found =
               Ferricstore.Flow.LMDB.get(lmdb_path, CompositeIndex.reverse_key(deleted_key))

      assert {:ok, _row} = Ferricstore.Flow.LMDB.get(lmdb_path, live_key)

      assert {:ok, _reverse} =
               Ferricstore.Flow.LMDB.get(lmdb_path, CompositeIndex.reverse_key(live_key))

      for prefix <- [[partition], [partition, "queued"]] do
        assert {:ok, 2} = CompositeCounter.read(lmdb_path, definition, nil, prefix)
      end
    end
  end

  test "reconciliation keeps one composite counter exact when a delete and a live row land in separate batches" do
    data_dir =
      Path.join(
        System.tmp_dir!(),
        "ferricstore_lmdb_reconcile_split_counter_#{System.unique_integer([:positive])}"
      )

    shard_path = Ferricstore.DataDir.shard_data_path(data_dir, 0)
    lmdb_path = Ferricstore.Flow.LMDB.path(shard_path)
    keydir = :ets.new(:lmdb_rebuilder_split_counter_keydir, [:set])
    definition = ActiveCompositeProvider.definition()
    page_records = Ferricstore.Flow.Query.Limits.max_projection_page_records()
    partition = "tenant-split-counter"
    filler_partition = "tenant-split-filler"

    ctx = %{
      name: :lmdb_rebuilder_split_counter,
      query_index_provider: ActiveCompositeProvider
    }

    deleted = active_record("deleted", partition, 1)
    live = active_record("live", partition, 2)
    deleted_key = Keys.state_key(deleted.id, partition)
    live_key = Keys.state_key(live.id, partition)

    # The live row and the filler fill the first batch exactly. Delete markers
    # sort after every file location, so the delete lands in the next batch.
    fillers =
      for index <- 1..(page_records - 1),
          do: active_record("filler-#{index}", filler_partition, index + 10)

    on_exit(fn -> Ferricstore.Test.LMDBFixture.cleanup_data_dir!(data_dir) end)

    true = :ets.insert(keydir, hot_state_entry(deleted, 0))
    assert :ok = LMDBRebuilder.reconcile_shard(shard_path, keydir, 0, ctx, nil, nil, nil, nil)
    assert {:ok, 1} = CompositeCounter.read(lmdb_path, definition, nil, [partition])

    true = :ets.insert(keydir, deleted_state_entry(deleted_key))

    true =
      :ets.insert(
        keydir,
        [live | fillers]
        |> Enum.with_index(1)
        |> Enum.map(fn {record, offset} -> hot_state_entry(record, offset) end)
      )

    assert {:ok, pages} = LMDBRebuilder.__select_state_entries_for_test__(keydir)
    page_of = fn key -> Enum.find_index(pages, &List.keymember?(&1, key, 0)) end
    assert page_of.(live_key) < page_of.(deleted_key)

    for _pass <- 1..2 do
      assert :ok = LMDBRebuilder.reconcile_shard(shard_path, keydir, 0, ctx, nil, nil, nil, nil)

      assert :not_found = Ferricstore.Flow.LMDB.get(lmdb_path, deleted_key)
      assert {:ok, _row} = Ferricstore.Flow.LMDB.get(lmdb_path, live_key)

      for prefix <- [[partition], [partition, "queued"]] do
        assert {:ok, 1} = CompositeCounter.read(lmdb_path, definition, nil, prefix)
      end

      filler_count = length(fillers)

      assert {:ok, ^filler_count} =
               CompositeCounter.read(lmdb_path, definition, nil, [filler_partition])
    end
  end

  test "large composite reconciliation preserves every row and count across bounded pages" do
    unique = System.unique_integer([:positive])

    data_dir =
      Path.join(System.tmp_dir!(), "ferricstore_lmdb_composite_pages_#{System.pid()}_#{unique}")

    Ferricstore.DataDir.ensure_layout!(data_dir, 1)
    shard_path = Ferricstore.DataDir.shard_data_path(data_dir, 0)
    lmdb_path = Ferricstore.Flow.LMDB.path(shard_path)
    file_path = Ferricstore.Store.Shard.ETS.file_path(shard_path, 0)
    File.touch!(file_path)
    keydir = :ets.new(:lmdb_rebuilder_large_composite_keydir, [:set])
    limit = Ferricstore.Flow.Query.Limits.max_projection_page_records()

    records =
      for index <- 1..(limit * 2 + 17) do
        if rem(index, 2) == 0,
          do: terminal_record("paged-#{index}", "tenant-paged", index),
          else: active_record("paged-#{index}", "tenant-paged", index)
      end

    batch =
      Enum.map(records, fn record ->
        {Keys.state_key(record.id, record.partition_key), Ferricstore.Flow.encode_record(record),
         0}
      end)

    assert {:ok, locations} = Ferricstore.Bitcask.NIF.v2_append_batch(file_path, batch)

    rows =
      Enum.zip(batch, locations)
      |> Enum.map(fn {{key, value, expiry}, {offset, size}} ->
        {key, value, expiry, 0, 0, offset, size}
      end)

    true = :ets.insert(keydir, rows)

    ctx = %{
      name: :lmdb_rebuilder_large_composite,
      query_index_provider: ActiveCompositeProvider,
      flow_lmdb_mirror_degraded: :atomics.new(1, [])
    }

    on_exit(fn -> Ferricstore.Test.LMDBFixture.cleanup_data_dir!(data_dir) end)
    definition = ActiveCompositeProvider.definition()

    for _pass <- 1..2 do
      :atomics.put(ctx.flow_lmdb_mirror_degraded, 1, 1)

      assert :ok =
               LMDBRebuilder.reconcile_shard(shard_path, keydir, 0, ctx, nil, nil, nil, nil)

      assert :atomics.get(ctx.flow_lmdb_mirror_degraded, 1) == 0
      refute Ferricstore.Flow.LMDB.flush_in_progress?(lmdb_path)

      for record <- records do
        state_key = Keys.state_key(record.id, record.partition_key)
        assert {:ok, row} = Ferricstore.Flow.LMDB.get(lmdb_path, state_key)
        assert {:ok, %{record: rebuilt}} = QueryRowCodec.decode(row, state_key)

        assert {rebuilt.id, rebuilt.version, rebuilt.state} ==
                 {record.id, record.version, record.state}

        assert {:ok, [%{key: entry_key, value: entry_value}]} =
                 CompositeIndex.entries(definition, record, state_key, 0)

        assert {:ok, ^entry_value} = Ferricstore.Flow.LMDB.get(lmdb_path, entry_key)

        assert {:ok, reverse} =
                 Ferricstore.Flow.LMDB.get(lmdb_path, CompositeIndex.reverse_key(state_key))

        assert {:ok, [^entry_key]} = CompositeIndex.decode_reverse_value(reverse, state_key)
      end

      for state <- ["queued", "completed"] do
        expected = Enum.count(records, &(&1.state == state))

        assert {:ok, ^expected} =
                 CompositeCounter.read(lmdb_path, definition, nil, ["tenant-paged", state])
      end
    end
  end

  test "online reconciliation preserves a hot-pruned terminal projection and repairs its count" do
    data_dir =
      Path.join(
        System.tmp_dir!(),
        "ferricstore_lmdb_reconcile_terminal_#{System.unique_integer([:positive])}"
      )

    shard_path = Ferricstore.DataDir.shard_data_path(data_dir, 0)
    lmdb_path = Ferricstore.Flow.LMDB.path(shard_path)
    keydir = :ets.new(:lmdb_rebuilder_terminal_preservation_keydir, [:set])
    record = terminal_record("terminal-flow", "partition-terminal", 10)
    state_key = Keys.state_key(record.id, record.partition_key)
    registry_key = Keys.registry_key(record.id, record.partition_key)
    state_index_key = Keys.state_index_key(record.type, record.state, record.partition_key)
    count_key = Ferricstore.Flow.LMDB.terminal_count_key(state_index_key)

    terminal_key =
      Ferricstore.Flow.LMDB.terminal_index_key(
        state_index_key,
        record.id,
        record.updated_at_ms
      )

    terminal_value =
      Ferricstore.Flow.LMDB.encode_terminal_index_value(
        record.id,
        record.updated_at_ms,
        0,
        state_key,
        count_key
      )

    reverse_key = Ferricstore.Flow.LMDB.terminal_by_state_key_key(state_key)
    assert {:ok, query_row} = QueryRowCodec.encode(state_key, record, locator(record, 3), 0)

    on_exit(fn -> File.rm_rf!(data_dir) end)

    true = :ets.insert(keydir, {registry_key, <<1>>, 0, 0, :hot, 0, 1})

    assert :ok =
             Ferricstore.Flow.LMDB.write_batch(lmdb_path, [
               {:put, state_key, query_row},
               {:put, terminal_key, terminal_value},
               {:put, reverse_key, terminal_key}
             ])

    assert :not_found = Ferricstore.Flow.LMDB.get(lmdb_path, count_key)

    assert :ok =
             LMDBRebuilder.reconcile_shard(
               shard_path,
               keydir,
               0,
               nil,
               nil,
               nil,
               nil,
               nil,
               prune_terminal_keydir?: true
             )

    assert {:ok, ^terminal_value} = Ferricstore.Flow.LMDB.get(lmdb_path, terminal_key)
    assert {:ok, ^terminal_key} = Ferricstore.Flow.LMDB.get(lmdb_path, reverse_key)
    assert {:ok, 1} = Ferricstore.Flow.LMDB.terminal_count(lmdb_path, state_index_key)
  end

  test "online reconciliation durably pins a terminal source before pruning its keydir row" do
    data_dir =
      Path.join(
        System.tmp_dir!(),
        "ferricstore_lmdb_reconcile_terminal_pin_#{System.unique_integer([:positive])}"
      )

    shard_path = Ferricstore.DataDir.shard_data_path(data_dir, 0)
    lmdb_path = Ferricstore.Flow.LMDB.path(shard_path)
    keydir = :ets.new(:lmdb_rebuilder_terminal_pin_keydir, [:set])
    record = terminal_record("terminal-pin-flow", "partition-terminal-pin", 12)
    state_key = Keys.state_key(record.id, record.partition_key)
    encoded = Ferricstore.Flow.encode_record(record)
    index = 31

    on_exit(fn ->
      Ferricstore.Raft.WARaftSegmentReader.clear_apply_projection_cache(data_dir, 0)
      File.rm_rf!(data_dir)
    end)

    assert :ok =
             Ferricstore.Raft.WARaftSegmentReader.put_apply_projection(data_dir, 0, index, [
               {state_key, encoded, 0}
             ])

    true =
      :ets.insert(
        keydir,
        {state_key, nil, 0, 0, {:waraft_apply_projection, index}, 0, byte_size(encoded)}
      )

    assert :ok =
             LMDBRebuilder.reconcile_shard(
               shard_path,
               keydir,
               0,
               %{data_dir: data_dir},
               nil,
               nil,
               nil,
               nil,
               prune_terminal_keydir?: true
             )

    assert [] = :ets.lookup(keydir, state_key)
    assert {:ok, query_row} = Ferricstore.Flow.LMDB.get(lmdb_path, state_key)

    assert {:ok, %{locator: locator, record: %{id: "terminal-pin-flow"}}} =
             QueryRowCodec.decode(query_row, state_key)

    assert {:ok, ^encoded} =
             Ferricstore.Raft.WARaftSegmentReader.read_value_from_location_including_expired(
               %{data_dir: data_dir},
               0,
               locator.file_id,
               state_key
             )
  end

  test "online reconciliation reads a cold terminal source in the apply projection" do
    data_dir =
      Path.join(
        System.tmp_dir!(),
        "ferricstore_lmdb_reconcile_cold_terminal_#{System.unique_integer([:positive])}"
      )

    shard_path = Ferricstore.DataDir.shard_data_path(data_dir, 0)
    lmdb_path = Ferricstore.Flow.LMDB.path(shard_path)
    keydir = :ets.new(:lmdb_rebuilder_cold_terminal_keydir, [:set])
    record = terminal_record("cold-terminal-flow", "partition-cold-terminal", 14)
    projection = terminal_projection(record)
    encoded = Ferricstore.Flow.encode_record(record)
    index = 37

    on_exit(fn ->
      Ferricstore.Raft.WARaftSegmentReader.clear_apply_projection_cache(data_dir, 0)
      File.rm_rf!(data_dir)
    end)

    assert :ok =
             Ferricstore.Raft.WARaftSegmentReader.put_apply_projection(data_dir, 0, index, [
               {projection.state_key, encoded, 0}
             ])

    true =
      :ets.insert(
        keydir,
        {projection.state_key, nil, 0, 0, {:waraft_apply_projection, index}, 0,
         byte_size(encoded)}
      )

    assert :ok = Ferricstore.Flow.LMDB.write_batch(lmdb_path, projection.ops)

    assert :ok =
             LMDBRebuilder.reconcile_shard(
               shard_path,
               keydir,
               0,
               %{data_dir: data_dir},
               nil,
               nil,
               nil,
               nil
             )

    assert {:ok, _terminal} = Ferricstore.Flow.LMDB.get(lmdb_path, projection.terminal_key)
    state_index_key = Keys.state_index_key(record.type, record.state, record.partition_key)
    assert {:ok, 1} = Ferricstore.Flow.LMDB.terminal_count(lmdb_path, state_index_key)
  end

  test "reconciliation locates every key in a repeated apply projection index" do
    data_dir =
      Path.join(
        System.tmp_dir!(),
        "ferricstore_lmdb_reconcile_repeated_projection_#{System.unique_integer([:positive])}"
      )

    shard_path = Ferricstore.DataDir.shard_data_path(data_dir, 0)
    lmdb_path = Ferricstore.Flow.LMDB.path(shard_path)
    keydir = :ets.new(:lmdb_rebuilder_repeated_projection_keydir, [:set])
    first = terminal_record("repeated-projection-a", "partition-repeated", 12)
    second = terminal_record("repeated-projection-b", "partition-repeated", 12)
    first_key = Keys.state_key(first.id, first.partition_key)
    second_key = Keys.state_key(second.id, second.partition_key)
    first_encoded = Ferricstore.Flow.encode_record(first)
    second_encoded = Ferricstore.Flow.encode_record(second)
    index = 41

    on_exit(fn ->
      Ferricstore.Raft.WARaftSegmentReader.clear_apply_projection_cache(data_dir, 0)
      File.rm_rf!(data_dir)
    end)

    assert :ok =
             Ferricstore.Raft.WARaftSegmentReader.put_apply_projection(data_dir, 0, index, [
               {first_key, first_encoded, 0}
             ])

    assert {:ok, 1} =
             Ferricstore.Raft.WARaftSegmentReader.spill_apply_projection_cache(data_dir, 0)

    assert :ok =
             Ferricstore.Raft.WARaftSegmentReader.put_apply_projection(data_dir, 0, index, [
               {second_key, second_encoded, 0}
             ])

    assert {:ok, 1} =
             Ferricstore.Raft.WARaftSegmentReader.spill_apply_projection_cache(data_dir, 0)

    true =
      :ets.insert(keydir, [
        {first_key, nil, 0, 0, {:waraft_apply_projection, index}, 0, byte_size(first_encoded)},
        {second_key, nil, 0, 0, {:waraft_apply_projection, index}, 0, byte_size(second_encoded)}
      ])

    assert :ok =
             LMDBRebuilder.reconcile_shard(
               shard_path,
               keydir,
               0,
               %{data_dir: data_dir},
               nil,
               nil,
               nil,
               nil
             )

    requests =
      Enum.map([first_key, second_key], fn state_key ->
        assert {:ok, encoded_row} = Ferricstore.Flow.LMDB.get(lmdb_path, state_key)
        assert {:ok, %{locator: locator}} = QueryRowCodec.decode(encoded_row, state_key)

        %{
          file_id: locator.file_id,
          ordinal: locator.segment_generation,
          offset: locator.offset,
          frame_size: locator.frame_size,
          key: state_key
        }
      end)

    assert {:ok, %{^first_key => ^first_encoded, ^second_key => ^second_encoded}} =
             Ferricstore.Raft.WARaftSegmentReader.read_physical_values(
               %{data_dir: data_dir},
               0,
               requests,
               5_000,
               :include_expired
             )
  end

  test "online reconciliation removes a stale terminal projection for cold active state" do
    data_dir =
      Path.join(
        System.tmp_dir!(),
        "ferricstore_lmdb_reconcile_cold_active_terminal_#{System.unique_integer([:positive])}"
      )

    shard_path = Ferricstore.DataDir.shard_data_path(data_dir, 0)
    lmdb_path = Ferricstore.Flow.LMDB.path(shard_path)
    keydir = :ets.new(:lmdb_rebuilder_cold_active_terminal_keydir, [:set])
    record = active_record("cold-active-flow", "partition-cold-active", 15)
    state_key = Keys.state_key(record.id, record.partition_key)
    registry_key = Keys.registry_key(record.id, record.partition_key)
    terminal_index_key = Keys.state_index_key(record.type, "completed", record.partition_key)
    count_key = Ferricstore.Flow.LMDB.terminal_count_key(terminal_index_key)

    terminal_key =
      Ferricstore.Flow.LMDB.terminal_index_key(
        terminal_index_key,
        record.id,
        record.updated_at_ms - 1
      )

    terminal_value =
      Ferricstore.Flow.LMDB.encode_terminal_index_value(
        record.id,
        record.updated_at_ms - 1,
        0,
        state_key,
        count_key
      )

    reverse_key = Ferricstore.Flow.LMDB.terminal_by_state_key_key(state_key)
    assert {:ok, query_row} = QueryRowCodec.encode(state_key, record, locator(record, 4), 0)

    on_exit(fn -> File.rm_rf!(data_dir) end)

    true = :ets.insert(keydir, {registry_key, <<1>>, 0, 0, :hot, 0, 1})

    assert :ok =
             Ferricstore.Flow.LMDB.write_batch(lmdb_path, [
               {:put, state_key, query_row},
               {:put, terminal_key, terminal_value},
               {:put, reverse_key, terminal_key},
               {:put, count_key, Ferricstore.Flow.LMDB.encode_count(1)}
             ])

    assert :ok =
             LMDBRebuilder.reconcile_shard(
               shard_path,
               keydir,
               0,
               nil,
               nil,
               nil,
               nil,
               nil,
               prune_terminal_keydir?: true
             )

    assert {:ok, _state_blob} = Ferricstore.Flow.LMDB.get(lmdb_path, state_key)
    assert :not_found = Ferricstore.Flow.LMDB.get(lmdb_path, terminal_key)
    assert :not_found = Ferricstore.Flow.LMDB.get(lmdb_path, reverse_key)
    assert :not_found = Ferricstore.Flow.LMDB.get(lmdb_path, count_key)
  end

  test "online reconciliation repairs a missing count before deleting a stale terminal" do
    data_dir =
      Path.join(
        System.tmp_dir!(),
        "ferricstore_lmdb_reconcile_stale_terminal_#{System.unique_integer([:positive])}"
      )

    shard_path = Ferricstore.DataDir.shard_data_path(data_dir, 0)
    lmdb_path = Ferricstore.Flow.LMDB.path(shard_path)
    keydir = :ets.new(:lmdb_rebuilder_stale_terminal_keydir, [:set])
    record = terminal_record("stale-terminal", "partition-stale-terminal", 20)
    state_key = Keys.state_key(record.id, record.partition_key)
    state_index_key = Keys.state_index_key(record.type, record.state, record.partition_key)
    count_key = Ferricstore.Flow.LMDB.terminal_count_key(state_index_key)

    terminal_key =
      Ferricstore.Flow.LMDB.terminal_index_key(
        state_index_key,
        record.id,
        record.updated_at_ms
      )

    terminal_value =
      Ferricstore.Flow.LMDB.encode_terminal_index_value(
        record.id,
        record.updated_at_ms,
        0,
        state_key,
        count_key
      )

    reverse_key = Ferricstore.Flow.LMDB.terminal_by_state_key_key(state_key)
    encoded = Ferricstore.Flow.encode_record(record)

    on_exit(fn -> File.rm_rf!(data_dir) end)

    assert :ok =
             Ferricstore.Flow.LMDB.write_batch(lmdb_path, [
               {:put, state_key, Ferricstore.Flow.LMDB.encode_value(encoded, 0)},
               {:put, terminal_key, terminal_value},
               {:put, reverse_key, terminal_key}
             ])

    assert :ok =
             LMDBRebuilder.reconcile_shard(
               shard_path,
               keydir,
               0,
               nil,
               nil,
               nil,
               nil,
               nil,
               prune_terminal_keydir?: true
             )

    assert :not_found = Ferricstore.Flow.LMDB.get(lmdb_path, state_key)
    assert :not_found = Ferricstore.Flow.LMDB.get(lmdb_path, terminal_key)
    assert :not_found = Ferricstore.Flow.LMDB.get(lmdb_path, reverse_key)
    assert :not_found = Ferricstore.Flow.LMDB.get(lmdb_path, count_key)
  end

  test "online reconciliation deletes stale terminals sharing one count key atomically" do
    data_dir =
      Path.join(
        System.tmp_dir!(),
        "ferricstore_lmdb_reconcile_stale_terminal_group_#{System.unique_integer([:positive])}"
      )

    shard_path = Ferricstore.DataDir.shard_data_path(data_dir, 0)
    lmdb_path = Ferricstore.Flow.LMDB.path(shard_path)
    keydir = :ets.new(:lmdb_rebuilder_stale_terminal_group_keydir, [:set])

    projections =
      for {id, sequence} <- [{"stale-terminal-a", 30}, {"stale-terminal-b", 40}] do
        id
        |> terminal_record("partition-stale-terminal-group", sequence)
        |> terminal_projection()
      end

    [first, second] = projections
    assert first.count_key == second.count_key

    on_exit(fn -> File.rm_rf!(data_dir) end)

    assert :ok =
             Ferricstore.Flow.LMDB.write_batch(
               lmdb_path,
               Enum.flat_map(projections, & &1.ops) ++
                 [{:put, first.count_key, Ferricstore.Flow.LMDB.encode_count(2)}]
             )

    assert :ok =
             LMDBRebuilder.reconcile_shard(
               shard_path,
               keydir,
               0,
               nil,
               nil,
               nil,
               nil,
               nil,
               prune_terminal_keydir?: true
             )

    for projection <- projections do
      assert :not_found = Ferricstore.Flow.LMDB.get(lmdb_path, projection.state_key)
      assert :not_found = Ferricstore.Flow.LMDB.get(lmdb_path, projection.terminal_key)
      assert :not_found = Ferricstore.Flow.LMDB.get(lmdb_path, projection.reverse_key)
    end

    assert :not_found = Ferricstore.Flow.LMDB.get(lmdb_path, first.count_key)
  end

  test "history rebuild staging retains exact latest events without an all-events map" do
    history_key = "f:{f}:h:flow-1"

    entries = [
      {history_key, "300-1", 300, "compound-300"},
      {"f:{f}:h:flow-2", "250-1", 250, "other-flow"},
      {history_key, "100-1", 100, "compound-100"},
      {history_key, "200-1", 200, "compound-200"}
    ]

    assert LMDBRebuilder.__retained_staged_history_entries_for_test__(
             entries,
             history_key,
             2
           ) == [
             {"200-1", 200, "compound-200"},
             {"300-1", 300, "compound-300"}
           ]

    source =
      File.read!(Path.expand("../../../lib/ferricstore/flow/lmdb_rebuilder.ex", __DIR__))

    refute source =~ "history_entries_by_key"
  end

  test "history rebuild staging retains a millisecond's latest versions" do
    history_key = "f:{f}:h:flow-1"
    entries = Enum.map(1..13, &{history_key, "1000-#{&1}", 1_000, "compound-#{&1}"})

    assert LMDBRebuilder.__retained_staged_history_entries_for_test__(
             entries,
             history_key,
             4
           ) == Enum.map(10..13, &{"1000-#{&1}", 1_000, "compound-#{&1}"})
  end

  defp active_record(id, partition_key, sequence) do
    %{
      id: id,
      type: "job",
      state: "queued",
      version: 1,
      attempts: 0,
      fencing_token: 0,
      created_at_ms: sequence,
      updated_at_ms: sequence,
      next_run_at_ms: 10_000,
      priority: 0,
      partition_key: partition_key,
      state_enter_seq: sequence,
      root_flow_id: id
    }
  end

  defp hot_state_entry(record, offset) do
    encoded = Ferricstore.Flow.encode_record(record)

    {Keys.state_key(record.id, record.partition_key), encoded, 0, 0, 7, offset,
     byte_size(encoded)}
  end

  defp deleted_state_entry(state_key),
    do: {state_key, nil, 0, :flow_state_deleted, :deleted, 0, 0}

  defp terminal_record(id, partition_key, sequence) do
    id
    |> active_record(partition_key, sequence)
    |> Map.merge(%{state: "completed", version: 3, next_run_at_ms: 0})
  end

  defp terminal_projection(record) do
    state_key = Keys.state_key(record.id, record.partition_key)
    state_index_key = Keys.state_index_key(record.type, record.state, record.partition_key)
    count_key = Ferricstore.Flow.LMDB.terminal_count_key(state_index_key)

    terminal_key =
      Ferricstore.Flow.LMDB.terminal_index_key(
        state_index_key,
        record.id,
        record.updated_at_ms
      )

    terminal_value =
      Ferricstore.Flow.LMDB.encode_terminal_index_value(
        record.id,
        record.updated_at_ms,
        0,
        state_key,
        count_key
      )

    reverse_key = Ferricstore.Flow.LMDB.terminal_by_state_key_key(state_key)
    encoded = Ferricstore.Flow.encode_record(record)

    %{
      count_key: count_key,
      state_key: state_key,
      terminal_key: terminal_key,
      reverse_key: reverse_key,
      ops: [
        {:put, state_key, Ferricstore.Flow.LMDB.encode_value(encoded, 0)},
        {:put, terminal_key, terminal_value},
        {:put, reverse_key, terminal_key}
      ]
    }
  end

  defp locator(record, file_id) do
    Locator.new!(
      flow_id: record.id,
      kind: :state,
      version: record.version,
      raft_index: record.version,
      file_id: file_id,
      offset: 0,
      value_size: 256,
      checksum: :crypto.hash(:sha256, Ferricstore.Flow.encode_record(record)),
      expire_at_ms: 0
    )
  end
end
