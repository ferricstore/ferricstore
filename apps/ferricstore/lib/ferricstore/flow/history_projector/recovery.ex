defmodule Ferricstore.Flow.HistoryProjector.Recovery do
  @moduledoc false

  alias Ferricstore.Bitcask.NIF
  alias Ferricstore.Flow.HistoryProjectedIndex
  alias Ferricstore.Flow.HistoryProjector
  alias Ferricstore.Flow.HistoryProjector.Files
  alias Ferricstore.Flow.HistoryProjector.KeyCodec
  alias Ferricstore.Flow.HistoryProjector.Keydir
  alias Ferricstore.Flow.HistoryProjector.Log
  alias Ferricstore.Flow.HistoryProjector.Trim
  alias Ferricstore.Flow.Keys
  alias Ferricstore.Flow.Locator
  alias Ferricstore.Flow.Query.QueryRowCodec
  alias Ferricstore.Flow.RecordIdentity
  alias Ferricstore.Raft.WARaftSegmentReader
  alias Ferricstore.Raft.WARaftSegmentReader.CommandValues
  alias Ferricstore.Store.BlobRef
  alias Ferricstore.Store.BlobStore
  alias Ferricstore.Store.Shard.ETS, as: ShardETS

  @max_exact_integer 9_007_199_254_740_991
  @tombstone_batch_size 4_096
  @row_attempts 10

  # Replays the history files in id order from `start`: an offset in file 0,
  # or {file_id, offset}. A later record of a key wins over an earlier one,
  # across files as within one.
  def recover_history_log(
        instance_ctx,
        shard_index,
        shard_data_path,
        keydir_override,
        start \\ 0
      ) do
    {start_file_id, start_offset} = recovery_start(start)
    keydir = keydir_override || HistoryProjector.keydir(instance_ctx, shard_index)
    recovery_ctx = {instance_ctx, shard_index, shard_data_path, keydir}

    case scan_history_files(shard_data_path, start_file_id, start_offset, recovery_ctx) do
      {:ok, {:ok, live_records, tombstones}}
      when map_size(live_records) == 0 and map_size(tombstones) == 0 ->
        :ok

      {:ok, {:ok, live_records, tombstones}} ->
        with :ok <- delete_recovered_tombstones(tombstones, recovery_ctx),
             {:ok, {entries, locations}} <-
               recovered_history_entries(
                 live_records,
                 keydir,
                 shard_data_path,
                 source_reader(instance_ctx, shard_index)
               ),
             :ok <-
               publish_recovered_locations(
                 instance_ctx,
                 shard_index,
                 shard_data_path,
                 keydir,
                 entries,
                 locations
               ),
             :ok <- HistoryProjector.publish_history_index(instance_ctx, shard_index, entries),
             :ok <-
               HistoryProjector.trim_history_hot_cache(instance_ctx, shard_index, keydir, entries) do
          :ok
        end

      {:ok, {:error, reason}} ->
        {:error, reason}

      {:error, reason} ->
        {:error, {:history_scan_failed, reason}}

      other ->
        {:error, {:history_scan_unexpected, other}}
    end
  rescue
    error -> {:error, {:history_recover_exception, error}}
  end

  defp recovery_start({file_id, offset})
       when is_integer(file_id) and file_id >= 0 and is_integer(offset) and offset >= 0,
       do: {file_id, offset}

  defp recovery_start(offset) when is_integer(offset) and offset >= 0, do: {0, offset}

  defp scan_history_files(shard_data_path, start_file_id, start_offset, recovery_ctx) do
    with {:ok, file_ids} <- Files.list(shard_data_path) do
      file_ids
      |> Enum.filter(&(&1 >= start_file_id))
      |> Enum.reduce_while({:ok, {:ok, %{}, %{}}}, fn file_id, {:ok, acc} ->
        offset = if file_id == start_file_id, do: start_offset, else: 0

        case Log.reduce_metadata_pages_buffered(
               HistoryProjector.history_file_path(shard_data_path, file_id),
               offset,
               acc,
               fn record, acc -> recover_history_record(record, acc, recovery_ctx, file_id) end
             ) do
          {:ok, {:ok, _live, _tombstones} = next_acc} -> {:cont, {:ok, next_acc}}
          {:ok, {:error, _reason}} = error -> {:halt, error}
          other -> {:halt, other}
        end
      end)
    end
  end

  # Locations published per file: each recovered record carries its file id.
  defp publish_recovered_locations(
         instance_ctx,
         shard_index,
         shard_data_path,
         keydir,
         entries,
         locations
       ) do
    entries
    |> Enum.zip(locations)
    |> Enum.group_by(
      fn
        {_entry, {file_id, _offset, _value_size}} -> file_id
        {_entry, {_offset, _value_size}} -> 0
      end,
      fn
        {entry, {_file_id, offset, value_size}} -> {entry, {offset, value_size}}
        {entry, location} -> {entry, location}
      end
    )
    |> Enum.sort_by(fn {file_id, _items} -> file_id end)
    |> Enum.reduce_while(:ok, fn {file_id, items}, :ok ->
      {file_entries, file_locations} = Enum.unzip(items)

      with :ok <-
             HistoryProjector.publish_lmdb_history_locations(
               shard_data_path,
               file_id,
               file_entries,
               file_locations
             ),
           :ok <-
             HistoryProjector.publish_keydir_entries(
               instance_ctx,
               shard_index,
               keydir,
               file_id,
               file_entries,
               file_locations
             ) do
        {:cont, :ok}
      else
        {:error, _reason} = error -> {:halt, error}
      end
    end)
  end

  def live_history_records(records) do
    Enum.reduce(records, {:ok, %{}}, &accumulate_live_history_record/2)
  end

  defp recover_history_record(_record, {:error, _reason} = error, _ctx, _file_id), do: error

  defp recover_history_record(record, {:ok, live_records, tombstones}, ctx, file_id) do
    with {:ok, live_records} <-
           accumulate_live_history_record(record, {:ok, live_records}, file_id) do
      tombstones =
        case record do
          {key, _offset, _size, _expiry, true} ->
            case KeyCodec.parse_history_entry_key(key) do
              {:ok, history_key, event_id, _event_ms} ->
                Map.put(tombstones, key, {history_key, event_id, key})

              :error ->
                tombstones
            end

          _live ->
            tombstones
        end

      if map_size(tombstones) >= @tombstone_batch_size do
        with :ok <- delete_recovered_tombstones(tombstones, ctx) do
          {:ok, live_records, %{}}
        end
      else
        {:ok, live_records, tombstones}
      end
    end
  end

  defp delete_recovered_tombstones(tombstones, _ctx) when map_size(tombstones) == 0, do: :ok

  defp delete_recovered_tombstones(
         tombstones,
         {instance_ctx, shard_index, shard_data_path, keydir}
       ) do
    # Replay durable deletes into derived views in bounded batches. A later
    # live record for the same event is republished after the scan completes.
    items = Map.values(tombstones)

    with :ok <- Trim.delete_lmdb_history_entries(shard_data_path, items) do
      Trim.evict_hot_history_items(
        items,
        instance_ctx,
        shard_index,
        keydir,
        Trim.history_native_index(instance_ctx, shard_index, items),
        %{delete_keydir_row: &Keydir.delete_keydir_row/4}
      )
    end
  end

  defp accumulate_live_history_record(record, acc),
    do: accumulate_live_history_record(record, acc, nil)

  defp accumulate_live_history_record(_record, {:error, _reason} = error, _file_id), do: error

  defp accumulate_live_history_record(
         {key, offset, value_size, expire_at_ms, deleted?} = record,
         {:ok, acc},
         file_id
       ),
       do:
         accumulate_valid_history_record(
           record,
           key,
           offset,
           value_size,
           expire_at_ms,
           deleted?,
           acc,
           file_id
         )

  defp accumulate_live_history_record(record, {:ok, _acc}, _file_id),
    do: {:error, {:invalid_history_log_record, record}}

  defp accumulate_valid_history_record(
         _record,
         key,
         offset,
         value_size,
         expire_at_ms,
         deleted?,
         acc,
         file_id
       )
       when is_binary(key) and is_integer(offset) and offset >= 0 and is_integer(value_size) and
              value_size >= 0 and is_integer(expire_at_ms) and expire_at_ms >= 0 and
              expire_at_ms <= @max_exact_integer and is_boolean(deleted?) do
    case KeyCodec.parse_history_entry_key(key) do
      {:ok, _history_key, _event_id, _event_ms} ->
        cond do
          deleted? -> {:ok, Map.delete(acc, key)}
          is_nil(file_id) -> {:ok, Map.put(acc, key, {offset, value_size, expire_at_ms})}
          true -> {:ok, Map.put(acc, key, {file_id, offset, value_size, expire_at_ms})}
        end

      :error ->
        if Keys.value_key?(key) do
          {:ok, acc}
        else
          {:error, {:invalid_history_log_key, key}}
        end
    end
  end

  defp accumulate_valid_history_record(
         record,
         _key,
         _offset,
         _size,
         _expire,
         _deleted,
         _acc,
         _file_id
       ),
       do: {:error, {:invalid_history_log_record, record}}

  # A live record is {offset, value_size, expire_at_ms} in file 0, or
  # {file_id, offset, value_size, expire_at_ms}; its location keeps that shape
  # without the expiry.
  def recovered_history_entries(
        live_records,
        keydir,
        shard_data_path,
        read_source \\ &no_source/2
      ) do
    stores = {keydir, shard_data_path, read_source}

    live_records
    |> Enum.reduce_while({:ok, [], [], %{}}, fn
      {key, {file_id, offset, value_size, expire_at_ms}}, acc ->
        recovered_history_entry(
          key,
          {file_id, offset, value_size},
          expire_at_ms,
          stores,
          acc
        )

      {key, {offset, value_size, expire_at_ms}}, acc ->
        recovered_history_entry(
          key,
          {offset, value_size},
          expire_at_ms,
          stores,
          acc
        )

      _invalid, _acc ->
        {:halt, {:error, :invalid_history_recovery_entry}}
    end)
    |> case do
      {:ok, entries, locations, _caps} ->
        {:ok, {Enum.reverse(entries), Enum.reverse(locations)}}

      {:error, _reason} = error ->
        error
    end
  end

  defp recovered_history_entry(
         key,
         location,
         expire_at_ms,
         stores,
         {:ok, entries, locations, caps}
       ) do
    case KeyCodec.parse_history_entry_key(key) do
      {:ok, history_key, event_id, event_ms} ->
        case recovered_history_hot_cap(history_key, stores, caps) do
          {:ok, history_hot_max_events, next_caps} ->
            entry = %{
              key: key,
              expire_at_ms: expire_at_ms,
              history_key: history_key,
              event_id: event_id,
              event_ms: event_ms,
              version: recovered_history_event_version(event_id),
              history_hot_max_events: history_hot_max_events
            }

            {:cont, {:ok, [entry | entries], [location | locations], next_caps}}

          {:error, _reason} = error ->
            {:halt, error}
        end

      :error ->
        {:halt, {:error, {:invalid_history_log_key, key}}}
    end
  end

  defp recovered_history_hot_cap(history_key, stores, caps) do
    case Map.fetch(caps, history_key) do
      {:ok, max_events} ->
        {:ok, max_events, caps}

      :error ->
        case load_history_hot_cap(history_key, stores) do
          {:ok, max_events} -> {:ok, max_events, Map.put(caps, history_key, max_events)}
          {:error, _reason} = error -> error
        end
    end
  end

  def recovered_history_event_version(event_id) do
    case KeyCodec.parse_event_version(event_id) do
      {:ok, version} -> version
      :error -> 1
    end
  end

  defp load_history_hot_cap(history_key, {keydir, shard_data_path, read_source}) do
    case history_state_key(history_key) do
      {:ok, state_key} ->
        case load_history_state_record(state_key, keydir, shard_data_path, read_source) do
          {:ok, %{history_hot_max_events: max_events}}
          when is_integer(max_events) and max_events >= 0 and max_events <= @max_exact_integer ->
            {:ok, max_events}

          :not_found ->
            {:ok, default_history_hot_max_events()}

          {:ok, _invalid} ->
            {:error, :invalid_history_hot_cap}

          {:error, _reason} = error ->
            error
        end

      :error ->
        {:error, :invalid_history_key}
    end
  end

  @doc """
  Loads a Flow's state record from its keydir row, or from LMDB without one.

  A row whose value is not in memory is served by LMDB when that holds the same
  version, which spares the blob read. LMDB is written behind the keydir, so it
  can be older or have nothing yet: then `read_source` reads the record from the
  place the row names. A row that moved during the read is looked up again.

  ## Examples

      read_source = Recovery.source_reader(instance_ctx, 0)

      {:ok, %{history_hot_max_events: 64}} =
        Recovery.load_history_state_record(state_key, keydir, shard_data_path, read_source)
  """
  def load_history_state_record(
        state_key,
        keydir,
        shard_data_path,
        read_source \\ &no_source/2
      ),
      do: load_state_record(state_key, keydir, shard_data_path, read_source, @row_attempts)

  defp load_state_record(state_key, keydir, shard_data_path, read_source, attempts) do
    case HistoryProjector.safe_ets_lookup(keydir, state_key) do
      # Deleted; the row only hides the LMDB copy until the LMDB writer removes it.
      [{^state_key, nil, _expire_at_ms, :flow_state_deleted, :deleted, _offset, _value_size}] ->
        :not_found

      [{^state_key, _value, _expire_at_ms, _lfu, _file_id, _offset, _value_size} = row] ->
        with {:error, _reason} = error <-
               load_history_keydir_state_record(state_key, row, shard_data_path, read_source) do
          if attempts > 1 and row_moved?(keydir, state_key, row),
            do: load_state_record(state_key, keydir, shard_data_path, read_source, attempts - 1),
            else: error
        end

      [] ->
        load_lmdb_history_state_record(state_key, shard_data_path)

      _invalid ->
        {:error, :corrupt_history_state_keydir_entry}
    end
  end

  # The access counter changes with every read of the key; the rest only with
  # a write, a flush, a compaction or an eviction.
  defp row_moved?(keydir, state_key, {_key, value, expire_at_ms, _lfu, file_id, offset, size}) do
    case HistoryProjector.safe_ets_lookup(keydir, state_key) do
      [{^state_key, ^value, ^expire_at_ms, _now, ^file_id, ^offset, ^size}] -> false
      _moved -> true
    end
  end

  @doc """
  Returns the reader `load_history_state_record/4` uses for a record's bytes.

  It takes the state key and a blob ref or a replication-log location, and
  returns the record's encoded bytes.

  ## Examples

      read_source = Recovery.source_reader(instance_ctx, 0)
      {:ok, encoded} = read_source.(state_key, {:waraft_segment, 42})
  """
  def source_reader(%{data_dir: data_dir} = instance_ctx, shard_index)
      when is_binary(data_dir) do
    fn
      _state_key, %BlobRef{} = ref ->
        BlobStore.get(data_dir, shard_index, ref)

      state_key, file_id ->
        with {:ok, value} <-
               WARaftSegmentReader.read_value_from_location_including_expired(
                 instance_ctx,
                 shard_index,
                 file_id,
                 state_key
               ) do
          read_source_blob(data_dir, shard_index, value)
        end
    end
  end

  def source_reader(_instance_ctx, _shard_index), do: &no_source/2

  defp read_source_blob(data_dir, shard_index, value) do
    case BlobRef.decode(value) do
      {:ok, ref} -> BlobStore.get(data_dir, shard_index, ref)
      :error -> {:ok, value}
    end
  end

  defp no_source(_state_key, _source), do: :unavailable

  defp load_history_keydir_state_record(state_key, row, shard_data_path, read_source) do
    case keydir_row_value(shard_data_path, row) do
      {:ok, value} ->
        case decode_owned_flow_record(value, state_key) do
          {:ok, record} ->
            {:ok, record}

          :error ->
            load_indirect_history_state_record(
              value,
              state_key,
              row,
              shard_data_path,
              read_source,
              {:error, :corrupt_history_state_record}
            )
        end

      {:error, reason} ->
        {:error, {:history_state_read_failed, reason}}

      _invalid ->
        load_indirect_history_state_record(
          nil,
          state_key,
          row,
          shard_data_path,
          read_source,
          {:error, :corrupt_history_state_keydir_entry}
        )
    end
  end

  defp decode_owned_flow_record(value, state_key) do
    case decode_flow_record(value) do
      {:ok, record} when is_map(record) ->
        if RecordIdentity.owns_state_key?(record, state_key), do: {:ok, record}, else: :error

      _invalid ->
        :error
    end
  end

  defp load_indirect_history_state_record(
         value,
         state_key,
         row,
         shard_data_path,
         read_source,
         fallback
       ) do
    if indirect_history_state_row?(value, row) do
      case load_lmdb_history_query_row(state_key, shard_data_path) do
        {:ok, query_row} ->
          if query_row_matches_keydir?(query_row, row) do
            {:ok, query_row.record}
          else
            stale = {:error, :corrupt_history_query_row_location}
            load_source_state_record(value, state_key, row, read_source, stale)
          end

        :not_found ->
          load_source_state_record(value, state_key, row, read_source, fallback)

        {:error, _reason} = error ->
          error
      end
    else
      fallback
    end
  end

  defp load_source_state_record(
         value,
         state_key,
         {_key, _value, expire_at_ms, _lfu, file_id, _offset, _size},
         read_source,
         fallback
       ) do
    case read_source.(state_key, record_source(value, file_id)) do
      {:ok, encoded} ->
        with :error <- decode_owned_flow_record(encoded, state_key),
             do: {:error, :corrupt_history_state_record}

      :unavailable ->
        fallback

      :not_found ->
        if CommandValues.live_expire_at?(expire_at_ms, CommandValues.now_ms()),
          do: {:error, {:history_state_read_failed, :not_found}},
          else: :not_found

      {:error, reason} ->
        {:error, {:history_state_read_failed, reason}}
    end
  end

  # A row that has a value here has a blob ref (indirect_history_state_row?/2).
  defp record_source(nil, file_id), do: file_id

  defp record_source(encoded_ref, _file_id) do
    {:ok, ref} = BlobRef.decode(encoded_ref)
    ref
  end

  defp indirect_history_state_row?(
         nil,
         {_key, nil, expire_at_ms, _lfu, file_id, offset, value_size}
       ) do
    valid_history_keydir_location?(expire_at_ms, file_id, offset, value_size, :waraft)
  end

  defp indirect_history_state_row?(
         value,
         {_key, _stored, expire_at_ms, _lfu, file_id, offset, value_size}
       )
       when is_binary(value) do
    BlobRef.ref?(value) and
      valid_history_keydir_location?(expire_at_ms, file_id, offset, value_size, :any)
  end

  defp indirect_history_state_row?(_value, _row), do: false

  defp valid_history_keydir_location?(expire_at_ms, file_id, offset, value_size, source)
       when is_integer(expire_at_ms) and expire_at_ms >= 0 and
              expire_at_ms <= @max_exact_integer and is_integer(offset) and offset >= 0 and
              is_integer(value_size) and value_size > 0 do
    case Locator.storage_source(file_id) do
      {:ok, 0, _id} -> source == :any
      {:ok, tag, _id} when tag in 1..3 -> true
      _invalid -> false
    end
  end

  defp valid_history_keydir_location?(
         _expire_at_ms,
         _file_id,
         _offset,
         _value_size,
         _source
       ),
       do: false

  defp query_row_matches_keydir?(
         %{
           expire_at_ms: expire_at_ms,
           locator: %Locator{file_id: file_id, offset: offset, value_size: value_size}
         },
         {_key, _value, expire_at_ms, _lfu, file_id, offset, value_size}
       ),
       do: true

  defp query_row_matches_keydir?(
         %{
           expire_at_ms: expire_at_ms,
           locator: %Locator{
             raft_index: raft_index,
             value_size: value_size,
             checksum: checksum
           }
         },
         {_key, stored, expire_at_ms, _lfu, {source, raft_index}, _offset, value_size}
       )
       when source in [:waraft_segment, :waraft_projection, :waraft_apply_projection] and
              is_integer(raft_index) and raft_index > 0 and is_integer(value_size) and
              value_size > 0 and is_binary(checksum) and byte_size(checksum) == 32 do
    case stored do
      nil ->
        true

      encoded_ref when is_binary(encoded_ref) ->
        case BlobRef.decode(encoded_ref) do
          {:ok, %BlobRef{checksum: ref_checksum}} ->
            :crypto.hash_equals(ref_checksum, checksum)

          :error ->
            false
        end

      _invalid ->
        false
    end
  end

  defp query_row_matches_keydir?(_query_row, _row), do: false

  def load_lmdb_history_state_record(state_key, shard_data_path) do
    case load_lmdb_history_query_row(state_key, shard_data_path) do
      {:ok, %{record: record}} when is_map(record) -> {:ok, record}
      other -> other
    end
  end

  defp load_lmdb_history_query_row(state_key, shard_data_path) do
    path = Ferricstore.Flow.LMDB.path(shard_data_path)

    case Ferricstore.Flow.LMDB.get(path, state_key) do
      {:ok, blob} when is_binary(blob) ->
        case QueryRowCodec.decode(blob, state_key) do
          {:ok, %{record: record} = query_row} when is_map(record) -> {:ok, query_row}
          _invalid -> {:error, :corrupt_history_query_row}
        end

      :not_found ->
        :not_found

      {:error, reason} ->
        {:error, {:history_query_row_read_failed, reason}}

      _invalid ->
        {:error, :corrupt_history_query_row}
    end
  end

  def history_state_key(history_key) when is_binary(history_key) do
    case :binary.split(history_key, ":h:") do
      [prefix, id] when byte_size(prefix) > 0 and byte_size(id) > 0 ->
        {:ok, prefix <> ":s:" <> id}

      _ ->
        :error
    end
  end

  def keydir_row_value(
        _shard_data_path,
        {_key, value, _expire_at_ms, _lfu, _file_id, _offset, _size}
      )
      when is_binary(value),
      do: {:ok, value}

  def keydir_row_value(shard_data_path, {_key, nil, _expire_at_ms, _lfu, file_id, offset, _size})
      when is_integer(file_id) and file_id >= 0 and is_integer(offset) and offset >= 0 do
    shard_data_path
    |> ShardETS.file_path(file_id)
    |> NIF.v2_pread_at(offset)
  end

  def keydir_row_value(_shard_data_path, _row), do: :error

  def decode_flow_record(value) when is_binary(value) do
    {:ok, HistoryProjector.flow_call(:decode_record, [value])}
  rescue
    _ -> :error
  end

  def default_history_hot_max_events do
    Ferricstore.Flow.RetryPolicy.default_retention().history_hot_max_events
  rescue
    _ -> 1
  end

  def skip_history_log_recover?(shard_data_path, projected)
      when is_integer(projected) and projected >= 0 do
    default_history_hot_max_events() == 0 and lmdb_projection_present?(shard_data_path) and
      history_log_safe_to_skip?(shard_data_path)
  end

  def skip_history_log_recover?(_shard_data_path, _projected), do: false

  # Every history file is empty, or none exists.
  def history_log_safe_to_skip?(shard_data_path) do
    case Files.list(shard_data_path) do
      {:ok, []} ->
        history_file_empty?(HistoryProjector.history_file_path(shard_data_path, 0))

      {:ok, file_ids} ->
        Enum.all?(
          file_ids,
          &history_file_empty?(HistoryProjector.history_file_path(shard_data_path, &1))
        )

      {:error, _reason} ->
        false
    end
  end

  defp history_file_empty?(path) do
    case File.stat(path) do
      {:ok, %{type: :regular, size: 0}} -> true
      {:error, :enoent} -> true
      _ -> false
    end
  end

  def lmdb_projection_present?(shard_data_path) do
    shard_data_path
    |> Ferricstore.Flow.LMDB.path()
    |> Path.join("data.mdb")
    |> File.stat()
    |> case do
      {:ok, %{type: :regular, size: size}} when size > 0 -> true
      _ -> false
    end
  end

  def prepare_recovered_history_projector(instance_ctx, shard_index, shard_data_path) do
    with :ok <- HistoryProjector.ensure_history_file(shard_data_path) do
      projected = HistoryProjectedIndex.read(shard_data_path)

      HistoryProjector.publish_projected_index(
        instance_ctx,
        shard_index,
        shard_data_path,
        projected
      )
    end
  rescue
    error -> {:error, {:history_projector_prepare_failed, error}}
  end
end
