defmodule Ferricstore.Flow.LMDBRebuilder do
  @moduledoc false

  alias Ferricstore.Flow
  alias Ferricstore.Flow.HistoryEvent
  alias Ferricstore.Flow.KeydirSpill
  alias Ferricstore.Flow.LMDB
  alias Ferricstore.Flow.LMDBFlushCoordinator
  alias Ferricstore.Flow.LMDBRebuilder.ActiveIndexes
  alias Ferricstore.Flow.LMDBRebuilder.ColdState
  alias Ferricstore.Flow.LMDBRebuilder.TerminalCounts
  alias Ferricstore.Flow.LMDBRebuilder.TerminalProjection
  alias Ferricstore.Flow.Locator
  alias Ferricstore.Flow.NativeOrderedIndex, as: NativeFlowIndex
  alias Ferricstore.Flow.LMDBWriter.ProjectionOps
  alias Ferricstore.Flow.PolicyMirrorRecovery
  alias Ferricstore.Flow.PolicyMigration
  alias Ferricstore.Flow.Query.{CompositeProjection, Limits, QueryRowCodec, SourceCatalog}
  alias Ferricstore.Flow.SharedRefBackfill
  alias Ferricstore.Store.Shard.ZSetIndex

  @batch_size 512
  # State reconciliation prefetches one composite reverse row per source.
  # Keep its entire page inside the projection admission bound.
  @state_page_size min(@batch_size, Limits.max_projection_page_records())
  # State rows wait in a bounded window that is sorted by source location
  # before it is cut into pages.
  @state_window_rows 4_096
  @state_window_bytes 8 * 1_024 * 1_024
  @max_reconcile_source_retries 2
  @default_history_projection_page_size 4_096
  @max_history_projection_page_size 65_536

  def init_startup_active_rebuild_limiter,
    do: ActiveIndexes.init_startup_active_rebuild_limiter()

  @doc false
  def __startup_active_rebuild_concurrency_for_test__,
    do: ActiveIndexes.startup_active_rebuild_concurrency()

  @doc false
  def __with_startup_active_rebuild_slot_for_test__(fun) when is_function(fun, 0),
    do: ActiveIndexes.with_startup_active_rebuild_slot(fun)

  def rebuild_active_indexes_from_keydir(
        shard_path,
        keydir,
        shard_index,
        instance_ctx,
        zset_score_index,
        zset_score_lookup,
        flow_index \\ nil,
        flow_lookup \\ nil
      ) do
    Process.put(:flow_lmdb_rebuild_cold_read_errors, 0)

    try do
      with {:ok, stats} <-
             reduce_state_entries(
               keydir,
               %{seen: 0, active: 0, terminal: 0, cold_read_errors: 0},
               fn entries, acc ->
                 entries
                 |> Enum.reject(&flow_state_delete_marker?/1)
                 |> ColdState.read_and_decode(shard_path, shard_index, instance_ctx)
                 |> Enum.reduce(
                   %{acc | seen: acc.seen + length(entries)},
                   fn {_key, _value, _expire_at_ms, record, _locator}, next_acc ->
                     if LMDB.terminal_state?(Map.get(record, :state)) do
                       %{next_acc | terminal: next_acc.terminal + 1}
                     else
                       ActiveIndexes.rebuild_score_indexes(
                         zset_score_index,
                         zset_score_lookup,
                         record
                       )

                       ActiveIndexes.rebuild_flow_indexes(flow_index, flow_lookup, record)
                       %{next_acc | active: next_acc.active + 1}
                     end
                   end
                 )
               end
             ) do
        stats =
          Map.put(
            stats,
            :cold_read_errors,
            Process.get(:flow_lmdb_rebuild_cold_read_errors, 0)
          )

        :telemetry.execute(
          [:ferricstore, :flow, :active_index_rebuild],
          stats,
          %{shard_index: shard_index}
        )

        case stats.cold_read_errors do
          0 -> :ok
          count -> {:error, {:cold_read_errors, count}}
        end
      end
    after
      Process.delete(:flow_lmdb_rebuild_cold_read_errors)
    end
  end

  def reconcile_shard(
        shard_path,
        keydir,
        shard_index,
        instance_ctx,
        zset_score_index,
        zset_score_lookup,
        flow_index \\ nil,
        flow_lookup \\ nil,
        opts \\ []
      )

  def reconcile_shard(
        shard_path,
        keydir,
        shard_index,
        instance_ctx,
        zset_score_index,
        zset_score_lookup,
        flow_index,
        flow_lookup,
        opts
      ) do
    instance_name = Map.get(instance_ctx || %{}, :name, :default)

    LMDBFlushCoordinator.with_shard_permit(instance_name, shard_index, fn ->
      do_reconcile_shard(
        shard_path,
        keydir,
        shard_index,
        instance_ctx,
        zset_score_index,
        zset_score_lookup,
        flow_index,
        flow_lookup,
        opts
      )
    end)
  end

  defp do_reconcile_shard(
         shard_path,
         keydir,
         shard_index,
         instance_ctx,
         zset_score_index,
         zset_score_lookup,
         flow_index,
         flow_lookup,
         opts
       ) do
    lmdb_path = LMDB.path(shard_path)
    prune_terminal_keydir? = Keyword.get(opts, :prune_terminal_keydir?, false)
    Process.put(:flow_lmdb_rebuild_cold_read_errors, 0)

    try do
      with {:ok, query_index_definitions} <-
             FerricStore.Flow.QueryIndexProvider.projection_definitions(
               instance_ctx,
               shard_index
             ),
           {:ok, state_entries_present?} <- state_entries_present?(keydir),
           {:ok, marker_started?} <-
             begin_reconcile_marker(lmdb_path, state_entries_present?),
           :ok <-
             maybe_reset_active_projection(
               lmdb_path,
               Keyword.get(opts, :reset_active_projection?, false)
             ),
           {:ok, stats} <-
             reduce_state_entries(
               keydir,
               initial_reconcile_stats(
                 lmdb_path,
                 keydir,
                 shard_path,
                 shard_index,
                 instance_ctx
               ),
               fn entries, acc ->
                 reconcile_batch(
                   entries,
                   shard_path,
                   lmdb_path,
                   keydir,
                   shard_index,
                   instance_ctx,
                   zset_score_index,
                   zset_score_lookup,
                   flow_index,
                   flow_lookup,
                   prune_terminal_keydir?,
                   query_index_definitions,
                   acc
                 )
               end
             ),
           {:ok, policy_mirror_rebuilt} <-
             reconcile_policy_mirrors(
               lmdb_path,
               keydir,
               shard_path,
               shard_index,
               instance_ctx
             ) do
        stats = Map.put(stats, :policy_mirror_rebuilt, policy_mirror_rebuilt)
        stats = TerminalCounts.persist(stats, lmdb_path)

        lmdb_active_rebuild_result =
          ActiveIndexes.rebuild_flow_indexes_from_lmdb(
            lmdb_path,
            zset_score_index,
            zset_score_lookup,
            flow_index,
            flow_lookup
          )

        {lmdb_active_rebuilt, active_index_lmdb_errors} =
          case lmdb_active_rebuild_result do
            {:ok, rebuilt} when is_integer(rebuilt) and rebuilt >= 0 -> {rebuilt, 0}
            {:error, _reason} -> {0, 1}
            _invalid -> {0, 1}
          end

        {history_count, history_lmdb_errors} =
          maybe_rebuild_flow_history_indexes(
            keydir,
            shard_path,
            lmdb_path,
            shard_index,
            instance_ctx,
            flow_index,
            flow_lookup
          )

        stats =
          stats
          |> Map.put(:lmdb_active_rebuilt, lmdb_active_rebuilt)
          |> Map.put(:cold_read_errors, Process.get(:flow_lmdb_rebuild_cold_read_errors, 0))
          |> Map.put(:history, history_count)
          |> Map.put(:history_lmdb_errors, history_lmdb_errors)
          |> Map.update!(
            :lmdb_errors,
            &(&1 + history_lmdb_errors + active_index_lmdb_errors)
          )

        {stats, healthy?} = finalize_reconcile_marker(lmdb_path, marker_started?, stats)

        ColdState.publish_mirror_health(instance_ctx, shard_index, stats)

        telemetry_stats =
          stats
          |> Map.put_new(:terminal_count_keys, 0)

        :telemetry.execute(
          [:ferricstore, :flow, :lmdb_rebuild],
          telemetry_stats,
          %{shard_index: shard_index}
        )

        cond do
          not healthy? ->
            {:error,
             {:flow_lmdb_reconcile_unhealthy,
              Map.take(stats, [:lmdb_errors, :cold_read_errors, :history_lmdb_errors])}}

          Keyword.get(opts, :rotate_policy_source?, false) ->
            PolicyMigration.rotate_source_token(lmdb_path)

          true ->
            :ok
        end
      end
    after
      Process.delete(:flow_lmdb_rebuild_cold_read_errors)
    end
  end

  def reconcile_startup_shard(
        shard_path,
        keydir,
        shard_index,
        instance_ctx,
        zset_score_index,
        zset_score_lookup,
        flow_index,
        flow_lookup,
        opts \\ []
      )

  def reconcile_startup_shard(
        shard_path,
        keydir,
        shard_index,
        instance_ctx,
        zset_score_index,
        zset_score_lookup,
        flow_index,
        flow_lookup,
        opts
      ) do
    instance_name = Map.get(instance_ctx || %{}, :name, :default)

    LMDBFlushCoordinator.with_shard_permit(instance_name, shard_index, fn ->
      do_reconcile_startup_shard(
        shard_path,
        keydir,
        shard_index,
        instance_ctx,
        zset_score_index,
        zset_score_lookup,
        flow_index,
        flow_lookup,
        opts
      )
    end)
  end

  defp do_reconcile_startup_shard(
         shard_path,
         keydir,
         shard_index,
         %{name: :default} = instance_ctx,
         zset_score_index,
         zset_score_lookup,
         flow_index,
         flow_lookup,
         opts
       ) do
    lmdb_path = LMDB.path(shard_path)

    result =
      cond do
        Keyword.get(opts, :force_full_reconcile?, false) ->
          case do_reconcile_shard(
                 shard_path,
                 keydir,
                 shard_index,
                 instance_ctx,
                 zset_score_index,
                 zset_score_lookup,
                 flow_index,
                 flow_lookup,
                 Keyword.merge(opts,
                   rotate_policy_source?: true,
                   reset_active_projection?: true
                 )
               ) do
            :ok ->
              :telemetry.execute(
                [:ferricstore, :flow, :lmdb_startup_rebuild],
                %{lmdb_active_rebuilt: 0, full_reconcile: 1},
                %{
                  shard_index: shard_index,
                  mode: :default_waraft_active_projection,
                  reason: Keyword.get(opts, :reason, :forced_full_reconcile)
                }
              )

              :ok

            {:error, _reason} = error ->
              error
          end

        LMDB.flush_in_progress?(lmdb_path) ->
          case do_reconcile_shard(
                 shard_path,
                 keydir,
                 shard_index,
                 instance_ctx,
                 zset_score_index,
                 zset_score_lookup,
                 flow_index,
                 flow_lookup,
                 Keyword.merge(opts,
                   rotate_policy_source?: true,
                   reset_active_projection?: true
                 )
               ) do
            :ok ->
              :telemetry.execute(
                [:ferricstore, :flow, :lmdb_startup_rebuild],
                %{lmdb_active_rebuilt: 0, full_reconcile: 1},
                %{
                  shard_index: shard_index,
                  mode: :default_waraft_active_projection,
                  reason: :incomplete_lmdb_flush
                }
              )

              :ok

            {:error, _reason} = error ->
              error
          end

        not LMDB.env_present?(lmdb_path) ->
          case do_reconcile_shard(
                 shard_path,
                 keydir,
                 shard_index,
                 instance_ctx,
                 zset_score_index,
                 zset_score_lookup,
                 flow_index,
                 flow_lookup,
                 Keyword.merge(opts,
                   rotate_policy_source?: true,
                   reset_active_projection?: true
                 )
               ) do
            :ok ->
              :telemetry.execute(
                [:ferricstore, :flow, :lmdb_startup_rebuild],
                %{lmdb_active_rebuilt: 0, full_reconcile: 1},
                %{
                  shard_index: shard_index,
                  mode: :default_waraft_active_projection,
                  reason: :missing_lmdb_env
                }
              )

              :ok

            {:error, _reason} = error ->
              error
          end

        true ->
          case ActiveIndexes.rebuild_flow_indexes_from_lmdb(
                 lmdb_path,
                 zset_score_index,
                 zset_score_lookup,
                 flow_index,
                 flow_lookup
               ) do
            {:ok, rebuilt} when is_integer(rebuilt) and rebuilt >= 0 ->
              :telemetry.execute(
                [:ferricstore, :flow, :lmdb_startup_rebuild],
                %{lmdb_active_rebuilt: rebuilt, full_reconcile: 0, lmdb_errors: 0},
                %{shard_index: shard_index, mode: :default_waraft_active_projection}
              )

              :ok

            {:error, reason} ->
              repair_invalid_startup_active_projection(
                shard_path,
                keydir,
                shard_index,
                instance_ctx,
                zset_score_index,
                zset_score_lookup,
                flow_index,
                flow_lookup,
                reason
              )
          end
      end

    with :ok <- result do
      maybe_run_shared_ref_backfill(
        shard_path,
        keydir,
        shard_index,
        instance_ctx,
        flow_index,
        flow_lookup,
        opts
      )
    end
  end

  defp do_reconcile_startup_shard(
         shard_path,
         keydir,
         shard_index,
         instance_ctx,
         zset_score_index,
         zset_score_lookup,
         flow_index,
         flow_lookup,
         opts
       ) do
    with :ok <-
           do_reconcile_shard(
             shard_path,
             keydir,
             shard_index,
             instance_ctx,
             zset_score_index,
             zset_score_lookup,
             flow_index,
             flow_lookup,
             opts
           ) do
      maybe_run_shared_ref_backfill(
        shard_path,
        keydir,
        shard_index,
        instance_ctx,
        flow_index,
        flow_lookup,
        opts
      )
    end
  end

  defp repair_invalid_startup_active_projection(
         shard_path,
         keydir,
         shard_index,
         instance_ctx,
         zset_score_index,
         zset_score_lookup,
         flow_index,
         flow_lookup,
         reason
       ) do
    lmdb_path = LMDB.path(shard_path)

    result =
      with :ok <-
             reset_startup_active_indexes(
               zset_score_index,
               zset_score_lookup,
               flow_index,
               flow_lookup
             ) do
        do_reconcile_shard(
          shard_path,
          keydir,
          shard_index,
          instance_ctx,
          zset_score_index,
          zset_score_lookup,
          flow_index,
          flow_lookup,
          rotate_policy_source?: true,
          reset_active_projection?: true
        )
      end

    :telemetry.execute(
      [:ferricstore, :flow, :lmdb_startup_rebuild],
      %{lmdb_active_rebuilt: 0, full_reconcile: 1, lmdb_errors: 1},
      %{
        shard_index: shard_index,
        mode: :default_waraft_active_projection,
        reason: reason
      }
    )

    case {result, LMDB.flush_in_progress?(lmdb_path)} do
      {:ok, false} ->
        :ok

      {{:error, _repair_reason} = error, _marker_state} ->
        error

      {_invalid_or_unhealthy, _marker_state} ->
        {:error, {:flow_lmdb_startup_reconcile_failed, reason}}
    end
  end

  defp reset_startup_active_indexes(
         zset_score_index,
         zset_score_lookup,
         flow_index,
         flow_lookup
       ) do
    with :ok <- reset_startup_flow_score_index(zset_score_index, zset_score_lookup) do
      reset_startup_flow_index(flow_index, flow_lookup)
    end
  end

  defp reset_startup_flow_score_index(nil, _zset_score_lookup), do: :ok
  defp reset_startup_flow_score_index(_zset_score_index, nil), do: :ok

  defp reset_startup_flow_score_index(zset_score_index, zset_score_lookup) do
    ZSetIndex.clear_key_prefix(
      zset_score_index,
      zset_score_lookup,
      "f:{",
      &Ferricstore.Flow.InternalKey.internal?/1
    )
  end

  defp reset_startup_flow_index(nil, _flow_lookup), do: :ok
  defp reset_startup_flow_index(_flow_index, nil), do: :ok

  defp reset_startup_flow_index(flow_index, flow_lookup) do
    _resource = NativeFlowIndex.reset(flow_index, flow_lookup)
    :ok
  end

  defp maybe_run_shared_ref_backfill(
         shard_path,
         keydir,
         shard_index,
         instance_ctx,
         flow_index,
         flow_lookup,
         opts
       ) do
    cond do
      Keyword.get(opts, :shared_ref_backfill?, true) == false ->
        :ok

      shared_ref_backfill_empty_keydir?(keydir, shard_index) ->
        SharedRefBackfill.finalize_empty_shard!(
          shard_path,
          keydir,
          shard_index,
          instance_ctx,
          opts
        )

      true ->
        SharedRefBackfill.run!(
          shard_path,
          keydir,
          shard_index,
          instance_ctx,
          flow_index,
          flow_lookup,
          opts
        )
    end
  end

  defp shared_ref_backfill_empty_keydir?(keydir, shard_index) do
    case :ets.info(keydir, :size) do
      0 ->
        true

      size when is_integer(size) and size <= 2 ->
        allowed = [
          Flow.Keys.shared_value_ref_backfill_key(shard_index),
          SharedRefBackfill.progress_key(shard_index)
        ]

        Enum.count(allowed, &:ets.member(keydir, &1)) == size

      _nonempty_or_missing ->
        false
    end
  rescue
    ArgumentError -> false
  end

  defp reconcile_batch(
         entries,
         shard_path,
         lmdb_path,
         keydir,
         shard_index,
         instance_ctx,
         zset_score_index,
         zset_score_lookup,
         flow_index,
         flow_lookup,
         prune_terminal_keydir?,
         query_index_definitions,
         acc
       ) do
    case read_reconcile_batch(
           entries,
           shard_path,
           keydir,
           shard_index,
           instance_ctx,
           @max_reconcile_source_retries
         ) do
      {:ok, entries, decoded} ->
        deleted_entries = Enum.filter(entries, &flow_state_delete_marker?/1)

        {ops, terminal_prunes, active_records, projected_records, projection_read_errors} =
          Enum.reduce(decoded, {[], [], [], [], 0}, fn decoded_state, state ->
            reconcile_decoded_state(decoded_state, lmdb_path, state)
          end)

        finish = fn write_result, read_errors ->
          finish_reconcile_batch(
            write_result,
            entries,
            lmdb_path,
            keydir,
            shard_path,
            shard_index,
            instance_ctx,
            zset_score_index,
            zset_score_lookup,
            flow_index,
            flow_lookup,
            prune_terminal_keydir?,
            terminal_prunes,
            active_records,
            length(decoded),
            read_errors,
            acc
          )
        end

        case deleted_state_projection_ops(lmdb_path, deleted_entries, query_index_definitions) do
          {:ok, deleted_ops, composite_cache} ->
            case rebuild_composite_projection_ops(
                   lmdb_path,
                   Enum.reverse(projected_records),
                   query_index_definitions,
                   composite_cache
                 ) do
              {:ok, composite_ops} ->
                finish.(
                  LMDB.write_batch(
                    lmdb_path,
                    :lists.reverse(ops, deleted_ops ++ composite_ops)
                  ),
                  projection_read_errors
                )

              {:error, _reason} ->
                finish.({:error, :composite_projection_rebuild_failed}, projection_read_errors)
            end

          {:error, _reason} ->
            finish.(
              {:error, :deleted_state_projection_rebuild_failed},
              projection_read_errors + 1
            )
        end

      {:error, :source_changed} ->
        %{acc | seen: acc.seen + length(entries), lmdb_errors: acc.lmdb_errors + 1}
    end
  end

  defp read_reconcile_batch(
         entries,
         shard_path,
         keydir,
         shard_index,
         instance_ctx,
         retries_left
       ) do
    source_entries = Enum.reject(entries, &flow_state_delete_marker?/1)

    {decoded, changed_keys} =
      ColdState.read_and_decode_with_status(
        source_entries,
        shard_path,
        shard_index,
        instance_ctx,
        keydir
      )

    cond do
      changed_keys == [] ->
        {:ok, entries, decoded}

      retries_left > 0 ->
        read_reconcile_batch(
          refresh_reconcile_entries(entries, keydir),
          shard_path,
          keydir,
          shard_index,
          instance_ctx,
          retries_left - 1
        )

      true ->
        {:error, :source_changed}
    end
  end

  defp refresh_reconcile_entries(entries, keydir) do
    Enum.flat_map(entries, fn
      {key, _value, _expire_at_ms, _lfu, _fid, _off, _vsize} = entry ->
        case :ets.lookup(keydir, key) do
          [current] -> [current]
          [] -> []
          _invalid -> [entry]
        end

      entry ->
        [entry]
    end)
  rescue
    ArgumentError -> entries
  end

  defp finish_reconcile_batch(
         write_result,
         entries,
         lmdb_path,
         keydir,
         shard_path,
         shard_index,
         instance_ctx,
         zset_score_index,
         zset_score_lookup,
         flow_index,
         flow_lookup,
         prune_terminal_keydir?,
         terminal_prunes,
         active_records,
         decoded_count,
         projection_read_errors,
         acc
       ) do
    case write_result do
      :ok ->
        active_records = Enum.reverse(active_records)

        cleanup_result =
          Enum.reduce_while(active_records, {:ok, []}, fn {key, record}, {:ok, reversed_ops} ->
            case TerminalProjection.cleanup_stale_terminal_ops(lmdb_path, key, record) do
              {:ok, ops} -> {:cont, {:ok, :lists.reverse(ops, reversed_ops)}}
              {:error, _reason} = error -> {:halt, error}
            end
          end)
          |> case do
            {:ok, reversed_ops} -> LMDB.write_batch(lmdb_path, Enum.reverse(reversed_ops))
            {:error, _reason} = error -> error
          end

        Enum.each(active_records, fn {_key, record} ->
          ActiveIndexes.rebuild_score_indexes(zset_score_index, zset_score_lookup, record)
          ActiveIndexes.rebuild_flow_indexes(flow_index, flow_lookup, record)
        end)

        _dropped =
          Ferricstore.Flow.Hibernation.drop_cached_values(
            keydir,
            entries,
            active_records,
            System.system_time(:millisecond),
            Ferricstore.Raft.ApplyContext.from_runtime()
          )

        if prune_terminal_keydir? do
          prune_terminal_keydir_entries(
            keydir,
            shard_path,
            shard_index,
            Enum.reverse(terminal_prunes),
            instance_ctx
          )
        end

        %{
          acc
          | seen: acc.seen + length(entries),
            lmdb: acc.lmdb + decoded_count,
            terminal: acc.terminal + length(terminal_prunes),
            active: acc.active + length(active_records),
            lmdb_errors:
              acc.lmdb_errors + projection_read_errors +
                if(cleanup_result == :ok, do: 0, else: 1)
        }

      {:error, _reason} ->
        Enum.each(Enum.reverse(active_records), fn {_key, record} ->
          ActiveIndexes.rebuild_score_indexes(zset_score_index, zset_score_lookup, record)
          ActiveIndexes.rebuild_flow_indexes(flow_index, flow_lookup, record)
        end)

        %{
          acc
          | seen: acc.seen + length(entries),
            active: acc.active + length(active_records),
            lmdb_errors: acc.lmdb_errors + projection_read_errors + 1
        }
    end
  end

  defp deleted_state_projection_ops(_lmdb_path, [], _definitions),
    do: {:ok, [], CompositeProjection.new_cache()}

  defp deleted_state_projection_ops(lmdb_path, entries, definitions) when is_list(entries) do
    # Every operation committed in this batch must see prior pending counter and
    # reverse-row changes, including deletes before the live-row projection.
    Enum.reduce_while(entries, {:ok, [], CompositeProjection.new_cache()}, fn
      {state_key, nil, 0, :flow_state_deleted, :deleted, _offset, _value_size},
      {:ok, reversed_ops, cache}
      when is_binary(state_key) ->
        case LMDB.get(lmdb_path, state_key) do
          :not_found ->
            {:cont, {:ok, reversed_ops, cache}}

          {:ok, query_row} when is_binary(query_row) ->
            case deleted_state_projection_ops(lmdb_path, state_key, query_row, definitions, cache) do
              {:ok, ops, cache} -> {:cont, {:ok, :lists.reverse(ops, reversed_ops), cache}}
              {:error, _reason} = error -> {:halt, error}
            end

          {:error, _reason} = error ->
            {:halt, error}

          invalid ->
            {:halt, {:error, {:invalid_deleted_state_projection_read, state_key, invalid}}}
        end

      invalid, _acc ->
        {:halt, {:error, {:invalid_deleted_state_projection_entry, invalid}}}
    end)
    |> case do
      {:ok, reversed_ops, cache} -> {:ok, Enum.reverse(reversed_ops), cache}
      {:error, _reason} = error -> error
    end
  end

  defp deleted_state_projection_ops(lmdb_path, state_key, query_row, definitions, cache) do
    with {:ok, %{record: record}} <- QueryRowCodec.decode(query_row, state_key),
         {:ok, fixed_query_ops} <-
           ProjectionOps.stale_fixed_query_delete_ops(lmdb_path, state_key, nil),
         {:ok, active_ops} <- LMDB.active_index_delete_ops_result(lmdb_path, state_key),
         {:ok, terminal_ops} <-
           TerminalProjection.cleanup_stale_terminal_ops(lmdb_path, state_key, record),
         {:ok, source_catalog_delete} <- source_catalog_delete_op(record, state_key),
         {:ok, composite_ops, cache} <-
           stale_composite_delete_ops(lmdb_path, state_key, definitions, cache) do
      {:ok,
       [{:compare, state_key, query_row}, {:delete, state_key}] ++
         fixed_query_ops ++
         active_ops ++
         terminal_ops ++
         composite_ops ++
         [source_catalog_delete], cache}
    else
      :error -> {:error, :invalid_deleted_state_projection}
      {:error, _reason} = error -> error
    end
  rescue
    ArgumentError -> {:error, :invalid_deleted_state_projection}
  end

  defp source_catalog_delete_op(%{type: type}, state_key)
       when is_binary(type) and type != "" and is_binary(state_key) do
    SourceCatalog.delete_op(Flow.Keys.type_catalog_member_key(type, state_key))
  end

  defp source_catalog_delete_op(_record, _state_key),
    do: {:error, :invalid_deleted_state_source_catalog}

  defp stale_composite_delete_ops(lmdb_path, state_key, definitions, cache) do
    case CompositeProjection.remove(
           lmdb_path,
           state_key,
           definitions,
           cache
         ) do
      {:ok, ops, cache} -> {:ok, ops, cache}
      {:error, _reason} = error -> error
      invalid -> {:error, {:invalid_deleted_state_composite_projection, invalid}}
    end
  end

  defp rebuild_composite_projection_ops(_lmdb_path, _records, [], _cache), do: {:ok, []}

  defp rebuild_composite_projection_ops(lmdb_path, records, definitions, cache) do
    state_keys = Enum.map(records, &elem(&1, 0))

    with {:ok, cache} <-
           CompositeProjection.prefetch_reverse_values(
             lmdb_path,
             state_keys,
             cache
           ) do
      Enum.reduce_while(records, {:ok, [], cache}, fn
        {state_key, record, expire_at_ms}, {:ok, reversed_ops, cache} ->
          case CompositeProjection.reconcile(
                 lmdb_path,
                 state_key,
                 record,
                 expire_at_ms,
                 definitions,
                 cache
               ) do
            {:ok, ops, cache} ->
              {:cont, {:ok, :lists.reverse(ops, reversed_ops), cache}}

            {:error, _reason} = error ->
              {:halt, error}
          end
      end)
      |> case do
        {:ok, reversed_ops, _cache} -> {:ok, Enum.reverse(reversed_ops)}
        {:error, _reason} = error -> error
      end
    end
  end

  defp reconcile_decoded_state(
         {key, _value, expire_at_ms, record, %Locator{} = locator},
         lmdb_path,
         state
       ) do
    projection_expire_at_ms = flow_state_projection_expire_at(record, expire_at_ms)

    with {:ok, query_row} <- QueryRowCodec.encode(key, record, locator, projection_expire_at_ms),
         type when is_binary(type) and type != "" <- Map.get(record, :type),
         catalog_key <- Flow.Keys.type_catalog_member_key(type, key),
         {:ok, {:put, source_key, source_value}} <- SourceCatalog.put_op(catalog_key, key) do
      state_put_ops = [{:put, key, query_row}, {:put_new, source_key, source_value}]

      if LMDB.terminal_state?(Map.get(record, :state)) do
        reconcile_terminal_state(
          key,
          record,
          projection_expire_at_ms,
          state_put_ops,
          lmdb_path,
          state
        )
      else
        reconcile_active_state(
          key,
          record,
          projection_expire_at_ms,
          state_put_ops,
          lmdb_path,
          state
        )
      end
    else
      _invalid -> increment_projection_read_errors(state)
    end
  rescue
    ArgumentError -> increment_projection_read_errors(state)
  end

  defp reconcile_decoded_state(_invalid, _lmdb_path, state),
    do: increment_projection_read_errors(state)

  defp reconcile_terminal_state(
         key,
         record,
         projection_expire_at_ms,
         state_put_ops,
         lmdb_path,
         {ops, prunes, active, projected, read_errors}
       ) do
    index_key =
      Flow.Keys.state_index_key(
        record.type,
        record.state,
        Map.get(record, :partition_key)
      )

    count_key = LMDB.terminal_count_key(index_key)
    updated_at_ms = Map.get(record, :updated_at_ms, 0)
    terminal_key = LMDB.terminal_index_key(index_key, record.id, updated_at_ms)

    terminal_value =
      LMDB.encode_terminal_index_row(
        terminal_key,
        record.id,
        updated_at_ms,
        projection_expire_at_ms,
        key,
        count_key
      )

    terminal_expire_key = LMDB.terminal_expire_key(projection_expire_at_ms, terminal_key)
    terminal_expire_value = LMDB.encode_terminal_expire_value(terminal_key, key, count_key)

    terminal_expire_ops =
      if is_binary(terminal_expire_key),
        do: [{:put, terminal_expire_key, terminal_expire_value}],
        else: []

    reverse_key = LMDB.terminal_by_state_key_key(key)
    metadata_ops = TerminalProjection.query_metadata_index_ops(record, projection_expire_at_ms)

    {active_delete_ops, next_read_errors} =
      case LMDB.active_index_delete_ops_result(lmdb_path, key) do
        {:ok, active_delete_ops} -> {active_delete_ops, read_errors}
        {:error, _reason} -> {[], read_errors + 1}
      end

    reconcile_ops =
      active_delete_ops ++
        state_put_ops ++
        [
          {:put, reverse_key, terminal_key},
          {:put, terminal_key, terminal_value}
        ] ++ terminal_expire_ops ++ metadata_ops

    {
      :lists.reverse(reconcile_ops, ops),
      [{key, record} | prunes],
      active,
      [{key, record, projection_expire_at_ms} | projected],
      next_read_errors
    }
  end

  defp reconcile_active_state(
         key,
         record,
         projection_expire_at_ms,
         state_put_ops,
         lmdb_path,
         {ops, prunes, active, projected, read_errors}
       ) do
    attribute_ops =
      Ferricstore.Flow.LMDBWriter.ProjectionOps.flow_attribute_query_ops(
        record,
        projection_expire_at_ms,
        key
      )

    {active_ops, next_read_errors} =
      case LMDB.active_index_delete_ops_result(lmdb_path, key) do
        {:ok, active_delete_ops} ->
          {active_put_ops, _reverse_value} =
            LMDB.active_index_put_ops_with_reverse(key, record, projection_expire_at_ms)

          {active_delete_ops ++ active_put_ops, read_errors}

        {:error, _reason} ->
          {[], read_errors + 1}
      end

    reconcile_ops = state_put_ops ++ active_ops ++ attribute_ops

    {
      :lists.reverse(reconcile_ops, ops),
      prunes,
      [{key, record} | active],
      [{key, record, projection_expire_at_ms} | projected],
      next_read_errors
    }
  end

  defp increment_projection_read_errors({ops, prunes, active, projected, read_errors}),
    do: {ops, prunes, active, projected, read_errors + 1}

  defp initial_reconcile_stats(lmdb_path, keydir, shard_path, shard_index, instance_ctx) do
    {cleanup_op_count, scan_errors} =
      case cleanup_stale_terminal_reverse(
             lmdb_path,
             keydir,
             shard_path,
             shard_index,
             instance_ctx
           ) do
        {:ok, cleanup_op_count} -> {cleanup_op_count, 0}
        {:error, _reason} -> {0, 1}
      end

    %{
      seen: 0,
      lmdb: 0,
      terminal: 0,
      active: 0,
      lmdb_errors: scan_errors,
      cold_read_errors: 0,
      terminal_reverse_cleanup_scans: 1,
      terminal_reverse_cleanup_ops: cleanup_op_count
    }
  end

  defp reconcile_policy_mirrors(
         lmdb_path,
         keydir,
         shard_path,
         shard_index,
         instance_ctx
       )
       when is_map(instance_ctx) do
    PolicyMirrorRecovery.reconcile_shard(
      lmdb_path,
      keydir,
      shard_path,
      shard_index,
      instance_ctx
    )
  end

  defp reconcile_policy_mirrors(_lmdb_path, _keydir, _shard_path, _shard_index, _instance_ctx),
    do: {:ok, 0}

  # A cold source may sit in a WARaft segment, which only the shard's
  # instance context can read.
  defp cleanup_stale_terminal_reverse(lmdb_path, keydir, shard_path, shard_index, instance_ctx) do
    TerminalProjection.cleanup_stale_terminal_reverse(lmdb_path, keydir, fn entry ->
      ColdState.read_and_decode([entry], shard_path, shard_index, instance_ctx)
    end)
  end

  defp begin_reconcile_marker(lmdb_path, state_entries_present?) do
    marker_required? = state_entries_present? or LMDB.env_present?(lmdb_path)

    if marker_required? do
      case LMDB.write_batch(lmdb_path, [LMDB.flush_in_progress_put_op()]) do
        :ok -> {:ok, true}
        {:error, _reason} = error -> error
      end
    else
      {:ok, false}
    end
  end

  defp maybe_reset_active_projection(_lmdb_path, false), do: :ok

  defp maybe_reset_active_projection(lmdb_path, true) do
    [LMDB.active_index_global_prefix(), LMDB.active_by_state_global_prefix()]
    |> Enum.reduce_while(:ok, fn prefix, :ok ->
      case delete_projection_prefix(lmdb_path, prefix, <<>>) do
        :ok -> {:cont, :ok}
        {:error, _reason} = error -> {:halt, error}
      end
    end)
  end

  defp delete_projection_prefix(lmdb_path, prefix, after_key) do
    case LMDB.prefix_entries_after(lmdb_path, prefix, after_key, @batch_size) do
      {:ok, []} ->
        :ok

      {:ok, entries} when is_list(entries) ->
        case List.last(entries) do
          {last_key, _value} when is_binary(last_key) and last_key > after_key ->
            delete_ops = Enum.map(entries, fn {key, _value} -> {:delete, key} end)

            with :ok <- LMDB.write_batch(lmdb_path, delete_ops) do
              delete_projection_prefix(lmdb_path, prefix, last_key)
            end

          _invalid ->
            {:error, :invalid_active_projection_page}
        end

      {:error, _reason} = error ->
        error

      _invalid ->
        {:error, :invalid_active_projection_page}
    end
  end

  defp finalize_reconcile_marker(lmdb_path, marker_started?, stats) do
    healthy? = stats.lmdb_errors == 0 and Map.get(stats, :cold_read_errors, 0) == 0

    cond do
      marker_started? and healthy? ->
        case LMDB.write_batch(lmdb_path, [LMDB.flush_in_progress_delete_op()]) do
          :ok -> {stats, true}
          {:error, _reason} -> {%{stats | lmdb_errors: stats.lmdb_errors + 1}, false}
        end

      true ->
        {stats, healthy?}
    end
  end

  defp rebuild_flow_history_indexes(
         _keydir,
         _shard_path,
         _lmdb_path,
         _shard_index,
         _instance_ctx,
         nil,
         _flow_lookup
       ),
       do: {0, 0}

  defp rebuild_flow_history_indexes(
         _keydir,
         _shard_path,
         _lmdb_path,
         _shard_index,
         _instance_ctx,
         _flow_index,
         nil
       ),
       do: {0, 0}

  defp rebuild_flow_history_indexes(
         keydir,
         shard_path,
         lmdb_path,
         shard_index,
         instance_ctx,
         flow_index,
         flow_lookup
       ) do
    native = NativeFlowIndex.get(flow_index, flow_lookup)

    history_events =
      :ets.new(:flow_lmdb_rebuild_history_events, [:ordered_set, :private, :compressed])

    history_keys = :ets.new(:flow_lmdb_rebuild_history_keys, [:set, :private])

    try do
      count = stage_history_entries(keydir, history_events, history_keys, native)

      history_lmdb_errors =
        rebuild_staged_history_projections(
          keydir,
          shard_path,
          lmdb_path,
          shard_index,
          instance_ctx,
          native,
          history_events,
          history_keys
        )

      {count, history_lmdb_errors}
    after
      :ets.delete(history_events)
      :ets.delete(history_keys)
    end
  end

  defp maybe_rebuild_flow_history_indexes(
         keydir,
         shard_path,
         lmdb_path,
         shard_index,
         instance_ctx,
         flow_index,
         flow_lookup
       ) do
    if flow_async_history_enabled?() do
      {0, 0}
    else
      rebuild_flow_history_indexes(
        keydir,
        shard_path,
        lmdb_path,
        shard_index,
        instance_ctx,
        flow_index,
        flow_lookup
      )
    end
  end

  defp flow_async_history_enabled? do
    case Application.get_env(:ferricstore, :flow_async_history, true) do
      value when value in [true, "1", "true"] -> true
      value when value in [false, "0", "false"] -> false
      _ -> true
    end
  end

  defp stage_history_entries(keydir, history_events, history_keys, native) do
    :ets.foldl(
      fn
        {key, _value, _expire_at_ms, _lfu, _fid, _off, _vsize}, count when is_binary(key) ->
          case parse_flow_history_entry_key(key) do
            {:ok, history_key, event_id, event_ms} ->
              if native do
                NativeFlowIndex.put_member(native, history_key, event_id, event_ms)
              end

              stage_history_entry(
                history_events,
                history_keys,
                history_key,
                event_id,
                event_ms,
                key
              )

              count + 1

            :skip ->
              count
          end

        _entry, count ->
          count
      end,
      0,
      keydir
    )
  end

  defp stage_history_entry(
         history_events,
         history_keys,
         history_key,
         event_id,
         event_ms,
         compound_key
       ) do
    # Ordered by millisecond, then version (HistoryEvent.sort_key/1).
    :ets.insert(
      history_events,
      {{history_key, event_ms, HistoryEvent.version(event_id), event_id, compound_key}}
    )

    :ets.update_counter(history_keys, history_key, {2, 1}, {history_key, 0})
    :ok
  end

  defp rebuild_staged_history_projections(
         keydir,
         shard_path,
         lmdb_path,
         shard_index,
         instance_ctx,
         native,
         history_events,
         history_keys
       ) do
    :ets.foldl(
      fn {history_key, event_count}, errors ->
        with {:ok, state_key} <- state_key_from_history_key(history_key),
             {:ok, record} <-
               read_rebuild_state_record(
                 keydir,
                 shard_path,
                 lmdb_path,
                 state_key,
                 shard_index,
                 instance_ctx
               ) do
          max_events = Map.get(record, :history_max_events)

          if is_integer(max_events) and max_events > 0 and native != nil do
            trim_rebuilt_flow_history_index(native, history_key, max_events)
          end

          if LMDB.terminal_state?(Map.get(record, :state)) do
            errors +
              rebuild_lmdb_history_projection(
                lmdb_path,
                history_key,
                record,
                history_events,
                event_count
              )
          else
            errors
          end
        else
          _ -> errors
        end
      end,
      0,
      history_keys
    )
  end

  defp trim_rebuilt_flow_history_index(native, history_key, max) do
    case NativeFlowIndex.count_all(native, history_key) do
      count when count > max ->
        delete_count = count - max

        event_ids =
          native
          |> NativeFlowIndex.rank_range(history_key, 0, delete_count - 1, false)
          |> Enum.map(fn {event_id, _score} -> event_id end)

        NativeFlowIndex.delete_members(native, history_key, event_ids)

      _ ->
        :ok
    end
  end

  defp rebuild_lmdb_history_projection(
         lmdb_path,
         history_key,
         record,
         history_events,
         event_count
       ) do
    expire_at_ms = flow_record_expire_at(record)

    with :ok <- delete_existing_history_projection(lmdb_path, history_key),
         :ok <-
           write_staged_history_projection(
             lmdb_path,
             history_events,
             history_key,
             event_count,
             Map.get(record, :history_max_events),
             expire_at_ms
           ) do
      0
    else
      {:error, _reason} -> 1
    end
  end

  defp write_staged_history_projection(
         lmdb_path,
         history_events,
         history_key,
         event_count,
         max_events,
         expire_at_ms
       ) do
    retained_count = retained_history_event_count(event_count, max_events)
    skip_count = event_count - retained_count

    initial_ops =
      case LMDB.history_flow_expire_key(expire_at_ms, history_key) do
        nil ->
          []

        expire_key when retained_count > 0 ->
          [
            {:put, expire_key, LMDB.encode_history_flow_expire_value(history_key, expire_at_ms)}
          ]

        _expire_key ->
          []
      end

    with {:ok, reversed_ops, op_count} <-
           append_history_projection_ops(lmdb_path, [], 0, initial_ops) do
      history_events
      |> first_staged_history_event(history_key)
      |> stream_staged_history_projection(
        history_events,
        history_key,
        skip_count,
        expire_at_ms,
        lmdb_path,
        reversed_ops,
        op_count
      )
    end
  end

  defp first_staged_history_event(history_events, history_key),
    do: :ets.next(history_events, {history_key, -1, -1, <<>>, <<>>})

  defp stream_staged_history_projection(
         :"$end_of_table",
         _history_events,
         _history_key,
         _skip_count,
         _expire_at_ms,
         lmdb_path,
         reversed_ops,
         _op_count
       ),
       do: flush_staged_history_projection_ops(lmdb_path, reversed_ops)

  defp stream_staged_history_projection(
         {history_key, _event_ms, _version, _event_id, _compound_key} = staged_key,
         history_events,
         history_key,
         skip_count,
         expire_at_ms,
         lmdb_path,
         reversed_ops,
         op_count
       )
       when skip_count > 0 do
    staged_key
    |> then(&:ets.next(history_events, &1))
    |> stream_staged_history_projection(
      history_events,
      history_key,
      skip_count - 1,
      expire_at_ms,
      lmdb_path,
      reversed_ops,
      op_count
    )
  end

  defp stream_staged_history_projection(
         {history_key, event_ms, _version, event_id, compound_key} = staged_key,
         history_events,
         history_key,
         0,
         expire_at_ms,
         lmdb_path,
         reversed_ops,
         op_count
       ) do
    history_index_key = LMDB.history_index_key(history_key, event_id, event_ms)

    event_ops = [
      {:put, history_index_key,
       LMDB.encode_history_index_row(
         history_index_key,
         event_id,
         event_ms,
         compound_key,
         expire_at_ms,
         nil
       )}
    ]

    event_ops =
      case LMDB.history_expire_key(expire_at_ms, history_index_key) do
        nil ->
          event_ops

        expire_key ->
          [{:put, expire_key, LMDB.encode_history_expire_value(history_index_key)} | event_ops]
      end

    with {:ok, reversed_ops, op_count} <-
           append_history_projection_ops(lmdb_path, reversed_ops, op_count, event_ops) do
      staged_key
      |> then(&:ets.next(history_events, &1))
      |> stream_staged_history_projection(
        history_events,
        history_key,
        0,
        expire_at_ms,
        lmdb_path,
        reversed_ops,
        op_count
      )
    end
  end

  defp stream_staged_history_projection(
         _next_history_key,
         _history_events,
         _history_key,
         _skip_count,
         _expire_at_ms,
         lmdb_path,
         reversed_ops,
         _op_count
       ),
       do: flush_staged_history_projection_ops(lmdb_path, reversed_ops)

  defp append_history_projection_ops(lmdb_path, reversed_ops, op_count, ops) do
    added_count = length(ops)

    if op_count > 0 and op_count + added_count > @batch_size do
      with :ok <- flush_staged_history_projection_ops(lmdb_path, reversed_ops) do
        {:ok, Enum.reverse(ops), added_count}
      end
    else
      {:ok, :lists.reverse(ops, reversed_ops), op_count + added_count}
    end
  end

  defp flush_staged_history_projection_ops(_lmdb_path, []), do: :ok

  defp flush_staged_history_projection_ops(lmdb_path, reversed_ops),
    do: write_lmdb_history_projection_batch(lmdb_path, Enum.reverse(reversed_ops))

  defp retained_history_event_count(event_count, max_events)
       when is_integer(max_events) and max_events > 0,
       do: min(event_count, max_events)

  defp retained_history_event_count(event_count, _max_events), do: event_count

  defp delete_existing_history_projection(lmdb_path, history_key) do
    result =
      LMDB.reduce_prefix_entries(
        lmdb_path,
        LMDB.history_index_prefix(history_key),
        history_projection_page_size(),
        :ok,
        fn existing, :ok ->
          with {:ok, delete_ops} <- strict_history_delete_ops(lmdb_path, existing),
               :ok <- write_lmdb_history_projection_ops(lmdb_path, delete_ops) do
            {:ok, :ok}
          end
        end
      )

    case result do
      {:ok, :ok} -> :ok
      {:error, _reason} = error -> error
    end
  end

  defp write_lmdb_history_projection_ops(lmdb_path, ops) do
    ops
    |> Enum.chunk_every(@batch_size)
    |> Enum.reduce_while(:ok, fn batch, :ok ->
      case write_lmdb_history_projection_batch(lmdb_path, batch) do
        :ok -> {:cont, :ok}
        {:error, _reason} = error -> {:halt, error}
      end
    end)
  end

  defp strict_history_delete_ops(lmdb_path, existing) do
    Enum.reduce_while(existing, {:ok, []}, fn
      {history_index_key, _value}, {:ok, reversed_ops} when is_binary(history_index_key) ->
        case LMDB.history_index_delete_ops_result(lmdb_path, history_index_key) do
          {:ok, ops} -> {:cont, {:ok, :lists.reverse(ops, reversed_ops)}}
          {:error, _reason} = error -> {:halt, error}
        end

      invalid, _acc ->
        {:halt, {:error, {:invalid_history_index_entry, invalid}}}
    end)
    |> case do
      {:ok, reversed_ops} -> {:ok, Enum.reverse(reversed_ops)}
      {:error, _reason} = error -> error
    end
  end

  defp write_lmdb_history_projection_batch(lmdb_path, ops) do
    case Application.get_env(:ferricstore, :flow_lmdb_rebuild_history_write_hook) do
      fun when is_function(fun, 2) -> fun.(lmdb_path, ops)
      _ -> LMDB.write_batch(lmdb_path, ops)
    end
  rescue
    reason -> {:error, {:history_projection_write_hook_failed, reason}}
  catch
    kind, reason -> {:error, {:history_projection_write_hook_failed, kind, reason}}
  end

  defp history_projection_page_size do
    case Application.get_env(
           :ferricstore,
           :flow_lmdb_history_rebuild_page_size,
           @default_history_projection_page_size
         ) do
      value when is_integer(value) and value > 0 ->
        min(value, @max_history_projection_page_size)

      _invalid ->
        @default_history_projection_page_size
    end
  end

  @doc false
  def __history_projection_scan_limit_for_test__, do: history_projection_page_size()

  @doc false
  def __retained_staged_history_entries_for_test__(entries, history_key, max_events)
      when is_list(entries) and is_binary(history_key) do
    history_events = :ets.new(:flow_lmdb_rebuild_history_events_test, [:ordered_set, :private])
    history_keys = :ets.new(:flow_lmdb_rebuild_history_keys_test, [:set, :private])

    try do
      Enum.each(entries, fn
        {entry_history_key, event_id, event_ms, compound_key}
        when is_binary(entry_history_key) and is_binary(event_id) and is_integer(event_ms) and
               event_ms >= 0 and is_binary(compound_key) ->
          stage_history_entry(
            history_events,
            history_keys,
            entry_history_key,
            event_id,
            event_ms,
            compound_key
          )

        _invalid ->
          :ok
      end)

      event_count =
        case :ets.lookup(history_keys, history_key) do
          [{^history_key, count}] -> count
          [] -> 0
        end

      skip_count = event_count - retained_history_event_count(event_count, max_events)

      history_events
      |> first_staged_history_event(history_key)
      |> collect_staged_history_entries(history_events, history_key, skip_count, [])
    after
      :ets.delete(history_events)
      :ets.delete(history_keys)
    end
  end

  defp collect_staged_history_entries(
         :"$end_of_table",
         _history_events,
         _history_key,
         _skip_count,
         acc
       ),
       do: Enum.reverse(acc)

  defp collect_staged_history_entries(
         {history_key, _event_ms, _version, _event_id, _compound_key} = staged_key,
         history_events,
         history_key,
         skip_count,
         acc
       )
       when skip_count > 0 do
    collect_staged_history_entries(
      :ets.next(history_events, staged_key),
      history_events,
      history_key,
      skip_count - 1,
      acc
    )
  end

  defp collect_staged_history_entries(
         {history_key, event_ms, _version, event_id, compound_key} = staged_key,
         history_events,
         history_key,
         0,
         acc
       ) do
    collect_staged_history_entries(
      :ets.next(history_events, staged_key),
      history_events,
      history_key,
      0,
      [{event_id, event_ms, compound_key} | acc]
    )
  end

  defp collect_staged_history_entries(
         _next_history_key,
         _history_events,
         _history_key,
         _skip_count,
         acc
       ),
       do: Enum.reverse(acc)

  defp flow_record_expire_at(%{terminal_retention_until_ms: expire_at_ms})
       when is_integer(expire_at_ms),
       do: expire_at_ms

  defp flow_record_expire_at(_record), do: 0

  defp flow_state_projection_expire_at(record, fallback_expire_at_ms) when is_map(record) do
    case flow_record_expire_at(record) do
      expire_at_ms when is_integer(expire_at_ms) and expire_at_ms > 0 -> expire_at_ms
      _other -> fallback_expire_at_ms
    end
  end

  defp state_key_from_history_key(history_key) when is_binary(history_key) do
    case :binary.split(history_key, "}:h:") do
      [prefix, id] -> {:ok, prefix <> "}:s:" <> id}
      _ -> :error
    end
  end

  defp state_key_from_history_key(_history_key), do: :error

  defp read_rebuild_state_record(
         keydir,
         shard_path,
         lmdb_path,
         state_key,
         shard_index,
         instance_ctx
       ) do
    case :ets.lookup(keydir, state_key) do
      [{^state_key, value, expire_at_ms, _lfu, _fid, _off, _vsize}] when is_binary(value) ->
        case ColdState.decode_state_record(
               state_key,
               value,
               expire_at_ms,
               shard_index,
               instance_ctx
             ) do
          [{_key, _value, _expire_at_ms, record, _locator}] -> {:ok, record}
          _ -> :error
        end

      [
        {^state_key, nil, expire_at_ms, _lfu, fid, off, vsize}
      ]
      when is_integer(fid) and is_integer(off) and is_integer(vsize) and off >= 0 and vsize >= 0 ->
        shard_path
        |> ColdState.cold_locations_for_state(state_key, expire_at_ms, fid, off, vsize)
        |> ColdState.read_cold_locations(shard_index, instance_ctx)
        |> case do
          [{_key, _value, _expire_at_ms, record, _locator}] -> {:ok, record}
          _ -> :error
        end

      _ ->
        read_lmdb_rebuild_state_record(lmdb_path, state_key)
    end
  end

  defp read_lmdb_rebuild_state_record(lmdb_path, state_key) do
    with {:ok, blob} <- LMDB.get(lmdb_path, state_key),
         {:ok, %{record: %{id: id} = record, expire_at_ms: expire_at_ms}} <-
           QueryRowCodec.decode(blob, state_key, System.system_time(:millisecond)),
         true <- is_binary(id) do
      {:ok, restore_query_row_expiry(record, expire_at_ms)}
    else
      _ -> :error
    end
  rescue
    _ -> :error
  end

  defp restore_query_row_expiry(record, expire_at_ms)
       when is_map(record) and is_integer(expire_at_ms) and expire_at_ms > 0 do
    if LMDB.terminal_state?(Map.get(record, :state)),
      do: Map.put(record, :terminal_retention_until_ms, expire_at_ms),
      else: record
  end

  defp restore_query_row_expiry(record, _expire_at_ms), do: record

  defp parse_flow_history_entry_key("X:" <> rest) do
    case :binary.split(rest, <<0>>) do
      [history_key, event_id] ->
        with true <- String.starts_with?(history_key, "f:{f"),
             true <- String.contains?(history_key, "}:h:"),
             {:ok, event_ms} <- parse_history_event_ms(event_id) do
          {:ok, history_key, event_id, event_ms}
        else
          _ -> :skip
        end

      _ ->
        :skip
    end
  end

  defp parse_flow_history_entry_key(_key), do: :skip

  defp parse_history_event_ms(event_id) do
    case String.split(event_id, "-", parts: 2) do
      [ms, _seq] ->
        case Integer.parse(ms) do
          {value, ""} when value >= 0 -> {:ok, value}
          _ -> :error
        end

      _ ->
        :error
    end
  end

  defp reduce_state_entries(keydir, acc, reducer) when is_function(reducer, 2) do
    with :ok <- safe_fix_keydir(keydir) do
      try do
        with {:ok, page} <- safe_select_initial_state_entry_page(keydir) do
          reduce_state_entry_chunks(page, acc, reducer)
        end
      after
        safe_unfix_keydir(keydir)
      end
    end
  end

  @doc false
  def __reduce_state_entries_for_test__(keydir, acc, reducer),
    do: reduce_state_entries(keydir, acc, reducer)

  @doc false
  def __select_state_entries_for_test__(keydir) do
    case reduce_state_entries(keydir, [], fn entries, acc -> [entries | acc] end) do
      {:ok, reversed} -> {:ok, Enum.reverse(reversed)}
      {:error, _reason} = error -> error
    end
  end

  # A Flow owns several keydir rows, so a keydir page holds only a few state
  # rows. Each reducer call is an LMDB commit that also reads every raft frame
  # its rows came from, and one frame can hold hundreds of Flows. State rows
  # are collected across keydir pages into a window, sorted by location, and
  # handed over in full pages that share frames.
  defp reduce_state_entry_chunks(page, acc, reducer),
    do: reduce_state_entry_chunks(page, [], 0, 0, acc, reducer)

  defp reduce_state_entry_chunks(:"$end_of_table", window, _count, _bytes, acc, reducer),
    do: {:ok, reduce_state_window(window, acc, reducer)}

  defp reduce_state_entry_chunks({entries, continuation}, window, count, bytes, acc, reducer) do
    {window, count, bytes} =
      Enum.reduce(entries, {window, count, bytes}, fn entry, {window, count, bytes} ->
        if flow_state_entry?(entry),
          do: {[entry | window], count + 1, bytes + state_entry_bytes(entry)},
          else: {window, count, bytes}
      end)

    {window, count, bytes, acc} =
      if count >= @state_window_rows or bytes >= @state_window_bytes,
        do: {[], 0, 0, reduce_state_window(window, acc, reducer)},
        else: {window, count, bytes, acc}

    with {:ok, page} <- safe_select_state_entry_page(continuation) do
      reduce_state_entry_chunks(page, window, count, bytes, acc, reducer)
    end
  end

  defp reduce_state_window([], acc, _reducer), do: acc

  defp reduce_state_window(window, acc, reducer) do
    window
    |> Enum.sort_by(&{elem(&1, 4), elem(&1, 5)})
    |> Enum.chunk_every(@state_page_size)
    |> Enum.reduce(acc, reducer)
  end

  defp state_entry_bytes({key, value, _expire_at_ms, _lfu, _fid, _off, _vsize})
       when is_binary(value),
       do: byte_size(key) + byte_size(value)

  defp state_entry_bytes({key, _value, _expire_at_ms, _lfu, _fid, _off, _vsize}),
    do: byte_size(key)

  defp safe_fix_keydir(keydir) do
    :ets.safe_fixtable(keydir, true)
    :ok
  rescue
    ArgumentError -> {:error, :source_keydir_unavailable}
  end

  defp safe_unfix_keydir(keydir) do
    :ets.safe_fixtable(keydir, false)
    :ok
  rescue
    ArgumentError -> :ok
  end

  defp safe_select_initial_state_entry_page(keydir) do
    {:ok, :ets.select(keydir, keydir_match_spec(), @state_page_size)}
  rescue
    ArgumentError -> {:error, :source_keydir_unavailable}
  end

  defp safe_select_state_entry_page(continuation) do
    {:ok, :ets.select(continuation)}
  rescue
    ArgumentError -> {:error, :source_keydir_unavailable}
  end

  defp state_entries_present?(keydir) do
    :ets.safe_fixtable(keydir, true)

    try do
      {:ok,
       state_entry_chunk_present?(:ets.select(keydir, keydir_match_spec(), @state_page_size))}
    after
      :ets.safe_fixtable(keydir, false)
    end
  rescue
    ArgumentError -> {:error, :source_keydir_unavailable}
  end

  defp state_entry_chunk_present?(:"$end_of_table"), do: false

  defp state_entry_chunk_present?({entries, continuation}) do
    if Enum.any?(entries, &flow_state_entry?/1) do
      true
    else
      state_entry_chunk_present?(:ets.select(continuation))
    end
  end

  # Each row is checked on its own, then the apply-projection rows that passed
  # are made durable in one call, which reads each Raft command's batch from
  # disk once instead of once per row. If that call fails, each row is made
  # durable on its own, so one bad row keeps only itself in the keydir.
  defp prune_terminal_keydir_entries(keydir, shard_path, shard_index, prunes, instance_ctx) do
    candidates =
      Enum.flat_map(prunes, fn {key, record} ->
        case prunable_terminal_keydir_row(
               keydir,
               shard_path,
               shard_index,
               key,
               record,
               instance_ctx
             ) do
          {:ok, row, current} -> [{key, row, current}]
          :skip -> []
        end
      end)

    rows_durable? =
      ensure_apply_projection_rows_durable(
        instance_ctx,
        shard_index,
        Enum.map(candidates, fn {_key, row, _current} -> row end)
      ) == :ok

    Enum.each(candidates, fn {key, row, current} ->
      if rows_durable? or
           ensure_apply_projection_row_durable(instance_ctx, shard_index, row) == :ok do
        delete_pruned_terminal_row(keydir, shard_index, key, row, current, instance_ctx)
      end
    end)
  end

  defp prunable_terminal_keydir_row(keydir, shard_path, shard_index, key, record, instance_ctx) do
    version = Map.get(record, :version)
    incarnation = Map.get(record, :incarnation)

    with [row] <- :ets.lookup(keydir, key),
         true <- Ferricstore.Store.Keydir.outlives_keydir?(row),
         {:ok, current} <-
           prune_terminal_keydir_record(row, shard_path, shard_index, key, instance_ctx),
         ^version <- Map.get(current, :version),
         ^incarnation <- Map.get(current, :incarnation),
         true <- LMDB.terminal_state?(Map.get(current, :state)) do
      {:ok, row, current}
    else
      _not_prunable -> :skip
    end
  rescue
    ArgumentError -> :skip
  end

  defp delete_pruned_terminal_row(keydir, shard_index, key, row, current, instance_ctx) do
    if Ferricstore.Store.Keydir.delete_unchanged_source(keydir, row) do
      track_pruned_binary_remove(row, shard_index, instance_ctx)
      KeydirSpill.request(instance_ctx, shard_index, keydir, current, key)
    end

    :ok
  rescue
    ArgumentError -> :ok
  end

  defp ensure_apply_projection_rows_durable(%{data_dir: data_dir}, shard_index, rows)
       when is_binary(data_dir) and is_integer(shard_index) and shard_index >= 0 do
    refs =
      for {key, _value, _expire_at_ms, _lfu, {:waraft_apply_projection, index}, _offset,
           _value_size} <- rows,
          is_binary(key) and is_integer(index) and index > 0,
          do: {index, key}

    case refs do
      [] ->
        :ok

      [_ | _] ->
        case Ferricstore.Raft.WARaftSegmentReader.ensure_apply_projection_entries_durable(
               data_dir,
               shard_index,
               refs
             ) do
          {:ok, _removed} -> :ok
          {:error, reason} -> {:error, {:source_not_durable, reason}}
        end
    end
  rescue
    error -> {:error, {:source_not_durable, error}}
  end

  defp ensure_apply_projection_rows_durable(_instance_ctx, _shard_index, _rows), do: :ok

  defp ensure_apply_projection_row_durable(
         %{data_dir: data_dir},
         shard_index,
         {key, _value, _expire_at_ms, _lfu, {:waraft_apply_projection, index}, _offset,
          _value_size}
       )
       when is_binary(data_dir) and is_integer(shard_index) and shard_index >= 0 and
              is_binary(key) and is_integer(index) and index > 0 do
    case Ferricstore.Raft.WARaftSegmentReader.ensure_apply_projection_entries_durable(
           data_dir,
           shard_index,
           [{index, key}]
         ) do
      {:ok, _removed} -> :ok
      {:error, reason} -> {:error, {:source_not_durable, reason}}
    end
  rescue
    error -> {:error, {:source_not_durable, error}}
  end

  defp ensure_apply_projection_row_durable(_instance_ctx, _shard_index, _row), do: :ok

  defp prune_terminal_keydir_record(
         {key, value, expire_at_ms, _lfu, _fid, _off, _vsize},
         _shard_path,
         shard_index,
         key,
         instance_ctx
       )
       when is_binary(value) do
    case ColdState.decode_state_record(key, value, expire_at_ms, shard_index, instance_ctx) do
      [{^key, _materialized, _expire_at_ms, record, _locator}] -> {:ok, record}
      _ -> :error
    end
  end

  defp prune_terminal_keydir_record(
         {key, nil, expire_at_ms, _lfu, fid, off, vsize},
         shard_path,
         shard_index,
         key,
         instance_ctx
       ) do
    shard_path
    |> ColdState.cold_locations_for_state(key, expire_at_ms, fid, off, vsize)
    |> ColdState.read_cold_locations(shard_index, instance_ctx)
    |> case do
      [{^key, _materialized, _expire_at_ms, record, _locator}] -> {:ok, record}
      _ -> :error
    end
  end

  defp prune_terminal_keydir_record(_row, _shard_path, _shard_index, _key, _instance_ctx),
    do: :error

  defp keydir_match_spec do
    [
      {{:"$1", :"$2", :"$3", :"$4", :"$5", :"$6", :"$7"}, [],
       [{{:"$1", :"$2", :"$3", :"$4", :"$5", :"$6", :"$7"}}]}
    ]
  end

  defp flow_state_entry?({key, _value, _expire_at_ms, _lfu, _fid, _off, _vsize})
       when is_binary(key) do
    Flow.Keys.state_key?(key)
  end

  defp flow_state_entry?(_entry), do: false

  defp flow_state_delete_marker?(
         {_key, nil, 0, :flow_state_deleted, :deleted, _offset, _value_size}
       ),
       do: true

  defp flow_state_delete_marker?(_entry), do: false

  defp track_pruned_binary_remove(
         {key, value, _expire_at_ms, _lfu, _fid, _off, _vsize},
         shard_index,
         instance_ctx
       ) do
    ref = keydir_binary_ref(instance_ctx, shard_index)

    if ref do
      bytes = offheap_size(key) + offheap_size(value)

      if bytes > 0, do: :atomics.sub(ref, shard_index + 1, bytes)
    end
  end

  defp keydir_binary_ref(%{keydir_binary_bytes: ref, shard_count: count}, shard_index)
       when ref != nil do
    if shard_index < count, do: ref, else: nil
  end

  defp keydir_binary_ref(_instance_ctx, _shard_index), do: nil

  defp offheap_size(value) when is_binary(value) and byte_size(value) > 64, do: byte_size(value)
  defp offheap_size(_value), do: 0
end
