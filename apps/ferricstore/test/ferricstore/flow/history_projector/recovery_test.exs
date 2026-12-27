defmodule Ferricstore.Flow.HistoryProjector.RecoveryTest do
  use ExUnit.Case, async: true
  @moduletag :flow

  alias Ferricstore.Flow.HistoryProjector.Recovery
  alias Ferricstore.Flow.HistoryProjector.Storage
  alias Ferricstore.Flow.{Keys, LMDB, Locator, StorageScope}
  alias Ferricstore.Flow.Query.QueryRowCodec
  alias Ferricstore.Raft.WARaftSegmentReader
  alias Ferricstore.Store.{BlobRef, BlobStore}

  test "loads history routing metadata directly from a query row" do
    shard_data_path =
      Path.join(
        System.tmp_dir!(),
        "ferricstore_history_query_row_#{System.unique_integer([:positive])}"
      )

    on_exit(fn -> File.rm_rf!(shard_data_path) end)

    state_key = Keys.state_key("history-query-row", "tenant-a")

    record = %{
      id: "history-query-row",
      type: "job",
      state: "completed",
      version: 3,
      partition_key: "tenant-a",
      history_max_events: 10_000,
      history_hot_max_events: 123
    }

    locator =
      Locator.new!(
        flow_id: record.id,
        kind: :state,
        version: record.version,
        raft_index: 9,
        file_id: {:waraft_segment, 9},
        offset: 0,
        value_size: 512,
        frame_size: 512,
        checksum: :binary.copy(<<1>>, 32),
        expire_at_ms: 0,
        segment_generation: 0
      )

    assert {:ok, query_row} = QueryRowCodec.encode(state_key, record, locator, 0)
    assert :ok = LMDB.write_batch(LMDB.path(shard_data_path), [{:put, state_key, query_row}])

    assert {:ok, %{history_hot_max_events: 123}} =
             Recovery.load_lmdb_history_state_record(state_key, shard_data_path)
  end

  test "loads expired query-row routing metadata during recovery" do
    {shard_data_path, state_key, record, locator} = query_row_fixture("expired-query-row")
    on_exit(fn -> File.rm_rf!(shard_data_path) end)

    assert {:ok, query_row} = QueryRowCodec.encode(state_key, record, locator, 1)
    assert :ok = LMDB.write_batch(LMDB.path(shard_data_path), [{:put, state_key, query_row}])

    assert {:ok, %{history_hot_max_events: 123}} =
             Recovery.load_lmdb_history_state_record(state_key, shard_data_path)
  end

  test "loads routing metadata from LMDB for a WARaft-backed keydir row" do
    {shard_data_path, state_key, record, locator} = query_row_fixture("waraft-keydir-row")
    on_exit(fn -> File.rm_rf!(shard_data_path) end)
    keydir = :ets.new(:history_recovery_waraft_keydir_row, [:set])

    assert {:ok, query_row} = QueryRowCodec.encode(state_key, record, locator, 0)
    assert :ok = LMDB.write_batch(LMDB.path(shard_data_path), [{:put, state_key, query_row}])

    true =
      :ets.insert(
        keydir,
        {state_key, nil, 0, 0, locator.file_id, locator.offset, locator.value_size}
      )

    assert {:ok, %{history_hot_max_events: 123}} =
             Recovery.load_history_state_record(state_key, keydir, shard_data_path)
  end

  test "loads routing metadata for a cached blob ref without opening the blob" do
    {shard_data_path, state_key, record, locator} = query_row_fixture("blob-ref-keydir-row")
    on_exit(fn -> File.rm_rf!(shard_data_path) end)
    keydir = :ets.new(:history_recovery_blob_ref_keydir_row, [:set])

    encoded_ref =
      BlobRef.encode!(%BlobRef{
        checksum: locator.checksum,
        size: 1_024,
        segment_id: 7,
        offset: 11
      })

    locator = Locator.relocate!(locator, value_size: byte_size(encoded_ref))
    assert {:ok, query_row} = QueryRowCodec.encode(state_key, record, locator, 0)
    assert :ok = LMDB.write_batch(LMDB.path(shard_data_path), [{:put, state_key, query_row}])

    true =
      :ets.insert(
        keydir,
        {state_key, encoded_ref, 0, 0, locator.file_id, locator.offset, locator.value_size}
      )

    assert {:ok, %{history_hot_max_events: 123}} =
             Recovery.load_history_state_record(state_key, keydir, shard_data_path)
  end

  test "rejects stale LMDB routing metadata for an indirect keydir row" do
    {shard_data_path, state_key, record, locator} = query_row_fixture("stale-query-row")
    on_exit(fn -> File.rm_rf!(shard_data_path) end)
    keydir = :ets.new(:history_recovery_stale_query_row, [:set])

    assert {:ok, query_row} = QueryRowCodec.encode(state_key, record, locator, 0)
    assert :ok = LMDB.write_batch(LMDB.path(shard_data_path), [{:put, state_key, query_row}])

    true =
      :ets.insert(
        keydir,
        {state_key, nil, 0, 0, {:waraft_segment, 10}, locator.offset, locator.value_size}
      )

    assert {:error, :corrupt_history_query_row_location} =
             Recovery.load_history_state_record(state_key, keydir, shard_data_path)
  end

  test "accepts relocated LMDB metadata from the same WARaft generation" do
    {shard_data_path, state_key, record, source_locator} =
      query_row_fixture("relocated-query-row")

    on_exit(fn -> File.rm_rf!(shard_data_path) end)
    keydir = :ets.new(:history_recovery_relocated_query_row, [:set])

    relocated =
      Locator.relocate!(source_locator,
        file_id: 22,
        offset: 4_096,
        frame_size: nil,
        segment_generation: nil
      )

    assert {:ok, query_row} = QueryRowCodec.encode(state_key, record, relocated, 0)
    assert :ok = LMDB.write_batch(LMDB.path(shard_data_path), [{:put, state_key, query_row}])

    true =
      :ets.insert(
        keydir,
        {state_key, nil, 0, 0, {:waraft_apply_projection, source_locator.raft_index}, 0,
         source_locator.value_size}
      )

    assert {:ok, %{history_hot_max_events: 123}} =
             Recovery.load_history_state_record(state_key, keydir, shard_data_path)
  end

  # A Flow's row can name a place in the replication log, with no value in
  # memory, before the LMDB writer has mirrored it. A projector that restarts
  # just then must read the record there: failing its start again and again
  # used up the shard supervisor's restarts and stopped every shard.
  describe "a state record LMDB has not mirrored yet" do
    setup do
      data_dir = tmp_path("unmirrored")
      shard_data_path = Ferricstore.DataDir.shard_data_path(data_dir, 0)
      File.mkdir_p!(shard_data_path)
      ctx = %{data_dir: data_dir, blob_side_channel_threshold_bytes: 1}

      on_exit(fn ->
        WARaftSegmentReader.clear_apply_projection_cache(data_dir, 0)
        File.rm_rf!(data_dir)
      end)

      %{
        ctx: ctx,
        shard_data_path: shard_data_path,
        keydir: :ets.new(:history_recovery_unmirrored, [:set, :public]),
        read_source: Recovery.source_reader(ctx, 0)
      }
    end

    test "is read from its place in the replication log", fixture do
      {state_key, encoded} = encoded_state("log-only", 123)
      location = {:waraft_apply_projection, 6}
      put_in_log(fixture.ctx, 6, state_key, encoded)
      put_row(fixture.keydir, state_key, nil, location, byte_size(encoded))

      assert {:ok, %{history_hot_max_events: 123}} = load(fixture, state_key)
    end

    test "is read through the blob file when the log holds a blob ref", fixture do
      {state_key, encoded} = encoded_state("log-blob-ref", 124)
      ref = put_blob(fixture.ctx, encoded)
      put_in_log(fixture.ctx, 7, state_key, ref)
      put_row(fixture.keydir, state_key, nil, {:waraft_apply_projection, 7}, byte_size(ref))

      assert {:ok, %{history_hot_max_events: 124}} = load(fixture, state_key)
    end

    test "is read through the blob file when the row itself holds the ref", fixture do
      {state_key, encoded} = encoded_state("row-blob-ref", 125)
      ref = put_blob(fixture.ctx, encoded)
      put_row(fixture.keydir, state_key, ref, 3, byte_size(ref))

      assert {:ok, %{history_hot_max_events: 125}} = load(fixture, state_key)
    end

    test "is read from the log when LMDB still holds an older version", fixture do
      {_path, state_key, record, locator} = query_row_fixture("log-newer")
      assert {:ok, query_row} = QueryRowCodec.encode(state_key, record, locator, 0)
      lmdb = LMDB.path(fixture.shard_data_path)
      assert :ok = LMDB.write_batch(lmdb, [{:put, state_key, query_row}])

      {^state_key, encoded} = encoded_state("log-newer", 126)
      put_in_log(fixture.ctx, 10, state_key, encoded)

      put_row(
        fixture.keydir,
        state_key,
        nil,
        {:waraft_apply_projection, 10},
        byte_size(encoded)
      )

      assert {:ok, %{history_hot_max_events: 126}} = load(fixture, state_key)
    end

    test "is looked up again when its row moved while it was read", fixture do
      {state_key, encoded} = encoded_state("moving", 127)
      put_row(fixture.keydir, state_key, nil, {:waraft_segment, 11}, byte_size(encoded))

      read_source = fn ^state_key, {:waraft_segment, 11} ->
        put_row(fixture.keydir, state_key, encoded, 4, byte_size(encoded))
        {:error, :segment_entry_not_found}
      end

      assert {:ok, %{history_hot_max_events: 127}} =
               load(%{fixture | read_source: read_source}, state_key)
    end

    test "counts as absent when it was deleted while it was read", fixture do
      {state_key, encoded} = encoded_state("deleted-meanwhile", 128)
      put_row(fixture.keydir, state_key, nil, {:waraft_segment, 12}, byte_size(encoded))

      read_source = fn ^state_key, {:waraft_segment, 12} ->
        :ets.delete(fixture.keydir, state_key)
        :not_found
      end

      assert :not_found = load(%{fixture | read_source: read_source}, state_key)
    end

    test "counts as absent while a delete hides the LMDB copy", fixture do
      {_path, state_key, record, locator} = query_row_fixture("deleted-marker")
      assert {:ok, query_row} = QueryRowCodec.encode(state_key, record, locator, 0)
      lmdb = LMDB.path(fixture.shard_data_path)
      assert :ok = LMDB.write_batch(lmdb, [{:put, state_key, query_row}])
      marker = {state_key, nil, 0, :flow_state_deleted, :deleted, 0, 0}
      true = :ets.insert(fixture.keydir, marker)

      assert :not_found = load(fixture, state_key)
    end

    test "counts as absent once it expired", fixture do
      {state_key, encoded} = encoded_state("expired-in-log", 129)
      size = byte_size(encoded)
      true = :ets.insert(fixture.keydir, {state_key, nil, 1, 0, {:waraft_segment, 13}, 0, size})

      assert :not_found =
               load(%{fixture | read_source: fn _key, _file_id -> :not_found end}, state_key)
    end

    test "stays an error when neither store can show it", fixture do
      {state_key, encoded} = encoded_state("nowhere", 130)
      put_row(fixture.keydir, state_key, nil, {:waraft_segment, 14}, byte_size(encoded))

      assert {:error, {:history_state_read_failed, :segment_entry_not_found}} =
               load(
                 %{fixture | read_source: fn _k, _f -> {:error, :segment_entry_not_found} end},
                 state_key
               )
    end

    test "stays an error when the log holds another Flow's record", fixture do
      {state_key, _encoded} = encoded_state("mine", 131)
      {_other_key, foreign} = encoded_state("foreign", 131)
      put_in_log(fixture.ctx, 15, state_key, foreign)
      location = {:waraft_apply_projection, 15}
      put_row(fixture.keydir, state_key, nil, location, byte_size(foreign))

      assert {:error, :corrupt_history_state_record} = load(fixture, state_key)
    end
  end

  test "does not mask malformed inline state with valid LMDB metadata" do
    {shard_data_path, state_key, record, locator} = query_row_fixture("malformed-inline-row")
    on_exit(fn -> File.rm_rf!(shard_data_path) end)
    keydir = :ets.new(:history_recovery_malformed_inline_row, [:set])

    assert {:ok, query_row} = QueryRowCodec.encode(state_key, record, locator, 0)
    assert :ok = LMDB.write_batch(LMDB.path(shard_data_path), [{:put, state_key, query_row}])

    true =
      :ets.insert(
        keydir,
        {state_key, "not-a-flow-record", 0, 0, locator.file_id, locator.offset,
         locator.value_size}
      )

    assert {:error, :corrupt_history_state_record} =
             Recovery.load_history_state_record(state_key, keydir, shard_data_path)
  end

  test "history entry recovery rejects corrupt query rows instead of applying the default cap" do
    shard_data_path = tmp_path("corrupt-query-row")
    on_exit(fn -> File.rm_rf!(shard_data_path) end)
    keydir = :ets.new(:history_recovery_corrupt_query_row, [:set])

    id = "corrupt-query-row"
    state_key = Keys.state_key(id, "tenant-a")
    history_key = Keys.history_key(id, "tenant-a")

    entry_key =
      Ferricstore.Flow.HistoryProjector.KeyCodec.history_entry_key(history_key, "1000-1")

    assert :ok = LMDB.write_batch(LMDB.path(shard_data_path), [{:put, state_key, "corrupt"}])

    assert {:error, :corrupt_history_query_row} =
             Recovery.recovered_history_entries(
               %{entry_key => {10, 20, 0}},
               keydir,
               shard_data_path
             )
  end

  test "history entry recovery rejects a hot record with foreign sealed scope" do
    shard_data_path = tmp_path("forged-hot-state")
    on_exit(fn -> File.rm_rf!(shard_data_path) end)
    keydir = :ets.new(:history_recovery_forged_hot_state, [:set])

    scope = <<42::unsigned-big-64>>
    assert {:ok, physical_partition} = StorageScope.physical_partition_key("tenant-a", scope)
    id = "forged-hot-state"
    state_key = Keys.state_key(id, physical_partition)
    history_key = Keys.history_key(id, physical_partition)

    entry_key =
      Ferricstore.Flow.HistoryProjector.KeyCodec.history_entry_key(history_key, "1000-1")

    forged = %{
      id: id,
      type: "job",
      state: "completed",
      version: 3,
      attempts: 0,
      fencing_token: 0,
      created_at_ms: 1,
      updated_at_ms: 2,
      next_run_at_ms: 3,
      priority: 0,
      partition_key: physical_partition,
      root_flow_id: id,
      state_enter_seq: 1,
      history_hot_max_events: 123,
      system_metadata: scope_metadata(99)
    }

    encoded = Ferricstore.Flow.encode_record(forged)
    true = :ets.insert(keydir, {state_key, encoded, 0, 0, 0, 0, byte_size(encoded)})

    assert {:error, :corrupt_history_state_record} =
             Recovery.recovered_history_entries(
               %{entry_key => {10, 20, 0}},
               keydir,
               shard_data_path
             )
  end

  test "history entry recovery defaults only when the owning state is absent" do
    shard_data_path = tmp_path("missing-state")
    on_exit(fn -> File.rm_rf!(shard_data_path) end)
    keydir = :ets.new(:history_recovery_missing_state, [:set])

    history_key = Keys.history_key("missing-state", "tenant-a")

    entry_key =
      Ferricstore.Flow.HistoryProjector.KeyCodec.history_entry_key(history_key, "1000-1")

    assert {:ok, {[entry], [{10, 20}]}} =
             Recovery.recovered_history_entries(
               %{entry_key => {10, 20, 0}},
               keydir,
               shard_data_path
             )

    assert entry.history_hot_max_events == Recovery.default_history_hot_max_events()
  end

  test "history log recovery never treats a directory as an empty safe log" do
    dir =
      Path.join(
        System.tmp_dir!(),
        "ferricstore_history_recovery_path_#{System.unique_integer([:positive])}"
      )

    history_log = Path.join([dir, "history", "00000.log"])
    File.mkdir_p!(history_log)
    on_exit(fn -> File.rm_rf!(dir) end)

    refute Recovery.history_log_safe_to_skip?(dir)
    assert Storage.ensure_history_file(dir) == {:error, {:invalid_history_file_type, :directory}}
  end

  test "history recovery rejects unknown current-log keys instead of silently dropping them" do
    history_key = Ferricstore.Flow.Keys.history_key("recovery-schema")
    event_id = "1000-1"

    physical_key =
      Ferricstore.Flow.HistoryProjector.KeyCodec.history_entry_key(history_key, event_id)

    assert Recovery.live_history_records([{physical_key, 10, 20, 0, false}]) ==
             {:ok, %{physical_key => {10, 20, 0}}}

    value_key = Ferricstore.Flow.Keys.value_key("recovery-schema", :payload, 1)
    assert Recovery.live_history_records([{value_key, 30, 40, 0, false}]) == {:ok, %{}}

    assert Recovery.live_history_records([{"unknown-log-key", 0, 1, 0, false}]) ==
             {:error, {:invalid_history_log_key, "unknown-log-key"}}
  end

  defp load(%{keydir: keydir, shard_data_path: path, read_source: read_source}, state_key),
    do: Recovery.load_history_state_record(state_key, keydir, path, read_source)

  defp put_row(keydir, state_key, value, file_id, size),
    do: true = :ets.insert(keydir, {state_key, value, 0, 0, file_id, 0, size})

  defp put_in_log(ctx, index, state_key, value) do
    :ok =
      WARaftSegmentReader.put_apply_projection(ctx.data_dir, 0, index, [{state_key, value, 0}])
  end

  defp put_blob(ctx, value) do
    assert {:ok, ref} = BlobStore.put(ctx.data_dir, 0, value)
    BlobRef.encode!(ref)
  end

  defp encoded_state(id, history_hot_max_events) do
    record = %{
      id: id,
      type: "job",
      state: "completed",
      version: 3,
      attempts: 0,
      fencing_token: 0,
      created_at_ms: 1,
      updated_at_ms: 2,
      next_run_at_ms: 3,
      priority: 0,
      partition_key: "tenant-a",
      root_flow_id: id,
      state_enter_seq: 1,
      history_hot_max_events: history_hot_max_events
    }

    {Keys.state_key(id, "tenant-a"), Ferricstore.Flow.encode_record(record)}
  end

  defp query_row_fixture(suffix) do
    shard_data_path = tmp_path(suffix)
    state_key = Keys.state_key(suffix, "tenant-a")

    record = %{
      id: suffix,
      type: "job",
      state: "completed",
      version: 3,
      partition_key: "tenant-a",
      history_max_events: 10_000,
      history_hot_max_events: 123
    }

    locator =
      Locator.new!(
        flow_id: record.id,
        kind: :state,
        version: record.version,
        raft_index: 9,
        file_id: {:waraft_segment, 9},
        offset: 0,
        value_size: 512,
        frame_size: 512,
        checksum: :binary.copy(<<1>>, 32),
        expire_at_ms: 0,
        segment_generation: 0
      )

    {shard_data_path, state_key, record, locator}
  end

  defp tmp_path(suffix) do
    Path.join(
      System.tmp_dir!(),
      "ferricstore_history_recovery_#{suffix}_#{System.unique_integer([:positive])}"
    )
  end

  defp scope_metadata(value), do: %{0x8001 => {1, :uint64, :isolation_scope, value}}
end
