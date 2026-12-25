defmodule Ferricstore.Store.Router.Part08 do
  @moduledoc false

  # Extracted from Router: expand_flow_transition_batch_results .. zpopmax
  defmacro __using__(_opts) do
    quote do
      alias Ferricstore.CommandTime
      alias Ferricstore.ErrorReasons
      alias Ferricstore.HLC
      alias Ferricstore.HyperLogLog, as: HLL
      alias Ferricstore.Flow.Locator
      alias Ferricstore.Flow.NativeOrderedIndex, as: NativeFlowIndex
      alias Ferricstore.Flow.NifSchedule
      alias Ferricstore.Raft.ReplyAwaiter
      alias Ferricstore.Stats
      alias Ferricstore.Store.BlobRef
      alias Ferricstore.Store.BlobStore
      alias Ferricstore.Store.BlobValue
      alias Ferricstore.Store.CompoundCommand
      alias Ferricstore.Store.CompoundKey
      alias Ferricstore.Store.LFU
      alias Ferricstore.Store.ListOps
      alias Ferricstore.Store.Router
      alias Ferricstore.Store.SlotMap
      alias Ferricstore.Store.TypeRegistry

      @doc false
      def __merge_flow_batch_results_for_test__(valid, indexed_results, valid_results),
        do: merge_flow_batch_results(valid, indexed_results, valid_results)

      @doc false
      def __expand_flow_pipeline_results_for_test__(count, rejected, groups, group_results),
        do: expand_flow_pipeline_results(count, rejected, groups, group_results)

      @doc false
      def __expand_flow_transition_results_for_test__(count, groups, group_results),
        do: expand_flow_transition_batch_results(count, groups, group_results)

      defp merge_flow_batch_results(valid, indexed_results, valid_results)
           when is_list(valid_results) do
        if same_list_length?(valid, valid_results) do
          merge_exact_flow_batch_results(valid, valid_results, indexed_results)
        else
          put_unknown_flow_batch_results(valid, indexed_results)
        end
      end

      defp merge_flow_batch_results(valid, indexed_results, _invalid_results),
        do: put_unknown_flow_batch_results(valid, indexed_results)

      defp merge_exact_flow_batch_results([], [], indexed_results), do: indexed_results

      defp merge_exact_flow_batch_results(
             [{index, _key, _command} | valid],
             [result | valid_results],
             indexed_results
           ) do
        merge_exact_flow_batch_results(
          valid,
          valid_results,
          Map.put(indexed_results, index, result)
        )
      end

      defp put_unknown_flow_batch_results(valid, indexed_results) do
        unknown = ErrorReasons.write_timeout_unknown()

        Enum.reduce(valid, indexed_results, fn {index, _key, _command}, results ->
          Map.put(results, index, unknown)
        end)
      end

      defp expand_flow_transition_batch_results(count, groups, group_results) do
        results =
          groups
          |> zip_batch_groups_with_results(group_results)
          |> Enum.reduce(new_waraft_result_tuple(count), fn
            {{_key, indices, _cmd}, results}, acc when is_list(results) ->
              put_flow_transition_batch_results(
                indices,
                exact_flow_group_results(indices, results),
                acc
              )

            {{_key, indices, _cmd}, {:error, _reason} = error}, acc ->
              Enum.reduce(indices, acc, fn idx, next -> put_elem(next, idx, error) end)

            {{_key, indices, _cmd}, other}, acc ->
              Enum.reduce(indices, acc, fn idx, next -> put_elem(next, idx, other) end)
          end)

        Tuple.to_list(results)
      end

      defp put_flow_transition_batch_results([], _results, acc), do: acc
      defp put_flow_transition_batch_results(_indices, [], acc), do: acc

      defp put_flow_transition_batch_results([index | indices], [result | results], acc) do
        put_flow_transition_batch_results(indices, results, put_elem(acc, index, result))
      end

      @doc false
      def flow_transition_many(ctx, partition_key, attrs_list)
          when is_binary(partition_key) and is_list(attrs_list) do
        key = Ferricstore.Flow.Keys.state_key("__transition_batch__", partition_key)

        if byte_size(key) > @max_key_size do
          {:error, "ERR key too large (max #{@max_key_size} bytes)"}
        else
          idx = shard_for(ctx, key)

          raft_write(
            ctx,
            idx,
            key,
            {:flow_transition_many, key, flow_transition_many_command_attrs(attrs_list)}
          )
        end
      end

      def flow_transition_many(ctx, nil, attrs_list) when is_list(attrs_list) do
        flow_many_by_shard(ctx, attrs_list, :flow_transition_many, "__transition_batch__")
      end

      @doc false
      def flow_retry(ctx, %{id: id} = attrs) when is_binary(id) do
        key = Ferricstore.Flow.Keys.state_key(id, Map.get(attrs, :partition_key))

        if byte_size(key) > @max_key_size do
          {:error, "ERR key too large (max #{@max_key_size} bytes)"}
        else
          case flow_cross_terminal_keys(ctx, id, Map.get(attrs, :partition_key)) do
            {:ok, keys} ->
              flow_cross_shard_tx(ctx, keys, {:flow_cross_terminal, :retry, attrs})

            :same_or_none ->
              idx = shard_for(ctx, key)
              raft_write(ctx, idx, key, {:flow_retry, key, attrs})
          end
        end
      end

      @doc false
      def flow_retry_many(ctx, partition_key, attrs_list)
          when is_binary(partition_key) and is_list(attrs_list) do
        key = Ferricstore.Flow.Keys.state_key("__retry_batch__", partition_key)

        if byte_size(key) > @max_key_size do
          {:error, "ERR key too large (max #{@max_key_size} bytes)"}
        else
          case flow_cross_terminal_many_keys(ctx, attrs_list) do
            {:ok, keys} ->
              flow_cross_shard_tx(
                ctx,
                keys,
                {:flow_cross_terminal_many, :retry, %{records: attrs_list}}
              )

            :same_or_none ->
              idx = shard_for(ctx, key)

              raft_write(
                ctx,
                idx,
                key,
                {:flow_retry_many, key, %{records: attrs_list}}
              )
          end
        end
      end

      def flow_retry_many(ctx, nil, attrs_list) when is_list(attrs_list) do
        case flow_cross_terminal_many_keys(ctx, attrs_list) do
          {:ok, keys} ->
            flow_cross_shard_tx(
              ctx,
              keys,
              {:flow_cross_terminal_many, :retry, %{records: attrs_list}}
            )

          :same_or_none ->
            flow_many_by_shard(ctx, attrs_list, :flow_retry_many, "__retry_batch__")
        end
      end

      @doc false
      def flow_fail(ctx, %{id: id} = attrs) when is_binary(id) do
        key = Ferricstore.Flow.Keys.state_key(id, Map.get(attrs, :partition_key))

        if byte_size(key) > @max_key_size do
          {:error, "ERR key too large (max #{@max_key_size} bytes)"}
        else
          case flow_cross_terminal_keys(ctx, id, Map.get(attrs, :partition_key)) do
            {:ok, keys} ->
              flow_cross_shard_tx(ctx, keys, {:flow_cross_terminal, :fail, attrs})

            :same_or_none ->
              idx = shard_for(ctx, key)
              raft_write(ctx, idx, key, {:flow_fail, key, attrs})
          end
        end
      end

      @doc false
      def flow_fail_many(ctx, partition_key, attrs_list)
          when is_binary(partition_key) and is_list(attrs_list) do
        key = Ferricstore.Flow.Keys.state_key("__fail_batch__", partition_key)

        if byte_size(key) > @max_key_size do
          {:error, "ERR key too large (max #{@max_key_size} bytes)"}
        else
          case flow_cross_terminal_many_keys(ctx, attrs_list) do
            {:ok, keys} ->
              flow_cross_shard_tx(
                ctx,
                keys,
                {:flow_cross_terminal_many, :fail, %{records: attrs_list}}
              )

            :same_or_none ->
              idx = shard_for(ctx, key)

              raft_write(
                ctx,
                idx,
                key,
                {:flow_fail_many, key, %{records: attrs_list}}
              )
          end
        end
      end

      def flow_fail_many(ctx, nil, attrs_list) when is_list(attrs_list) do
        case flow_cross_terminal_many_keys(ctx, attrs_list) do
          {:ok, keys} ->
            flow_cross_shard_tx(
              ctx,
              keys,
              {:flow_cross_terminal_many, :fail, %{records: attrs_list}}
            )

          :same_or_none ->
            flow_many_by_shard(ctx, attrs_list, :flow_fail_many, "__fail_batch__")
        end
      end

      @doc false
      def flow_cancel(ctx, %{id: id} = attrs) when is_binary(id) do
        key = Ferricstore.Flow.Keys.state_key(id, Map.get(attrs, :partition_key))

        if byte_size(key) > @max_key_size do
          {:error, "ERR key too large (max #{@max_key_size} bytes)"}
        else
          case flow_cross_terminal_keys(ctx, id, Map.get(attrs, :partition_key)) do
            {:ok, keys} ->
              flow_cross_shard_tx(ctx, keys, {:flow_cross_terminal, :cancel, attrs})

            :same_or_none ->
              idx = shard_for(ctx, key)
              raft_write(ctx, idx, key, {:flow_cancel, key, attrs})
          end
        end
      end

      defp flow_cross_terminal_keys(ctx, id, partition_key) do
        case flow_terminal_keys(ctx, id, partition_key) do
          {:ok, keys} ->
            if flow_keys_cross_shard?(ctx, keys), do: {:ok, keys}, else: :same_or_none

          :missing ->
            :same_or_none
        end
      end

      defp flow_cross_terminal_many_keys(ctx, attrs_list) do
        entries = flow_terminal_many_key_entries(ctx, attrs_list)

        if Enum.any?(entries, &flow_terminal_key_entry_cross_shard?(ctx, &1)) do
          keys =
            entries
            |> Enum.flat_map(fn
              {:ok, keys} -> keys
              :missing -> []
            end)
            |> Enum.uniq()

          {:ok, keys}
        else
          :same_or_none
        end
      end

      defp flow_terminal_many_key_entries(ctx, attrs_list) do
        keyed_attrs =
          Enum.map(attrs_list, fn
            %{id: id} = attrs when is_binary(id) and id != "" ->
              partition_key = Map.get(attrs, :partition_key)
              {Ferricstore.Flow.Keys.state_key(id, partition_key), id, partition_key}

            _attrs ->
              :missing
          end)

        keys =
          keyed_attrs
          |> Enum.flat_map(fn
            {key, _id, _partition_key} -> [key]
            :missing -> []
          end)

        values = flow_terminal_many_values(ctx, keys)
        value_by_key = Map.new(Enum.zip(keys, values))
        noop_by_key = Map.new(Enum.zip(keys, flow_terminal_many_noop_flags(values)))

        Enum.map(keyed_attrs, fn
          {child_key, _id, _partition_key} ->
            case Map.get(value_by_key, child_key) do
              value when is_binary(value) ->
                if Map.get(noop_by_key, child_key) do
                  {:ok, [child_key]}
                else
                  flow_terminal_key_entry_decode(child_key, value)
                end

              _other ->
                :missing
            end

          :missing ->
            :missing
        end)
      end

      defp terminal_after_noop_nif(binaries) do
        if NifSchedule.normal_terminal_check?(length(binaries)) and
             NifSchedule.normal_record?(NifSchedule.binary_bytes(binaries)),
           do: Ferricstore.Bitcask.NIF.flow_records_terminal_after_noop(binaries),
           else: Ferricstore.Bitcask.NIF.flow_records_terminal_after_noop_dirty(binaries)
      end

      @doc false
      # For each stored Flow, whether its end concerns no parent and no children.
      def flow_terminal_after_noop_flags(values), do: flow_terminal_many_noop_flags(values)

      defp flow_terminal_many_noop_flags(values) do
        binaries = for value <- values, is_binary(value), do: value

        flags =
          case binaries do
            [] -> []
            [_ | _] -> terminal_after_noop_nif(binaries)
          end

        {result, _remaining} =
          Enum.map_reduce(values, flags, fn
            value, [flag | remaining] when is_binary(value) ->
              {flag == true, remaining}

            value, remaining when is_binary(value) ->
              {false, remaining}

            _value, remaining ->
              {false, remaining}
          end)

        result
      rescue
        _ -> List.duplicate(false, length(values))
      end

      defp flow_terminal_key_entry_decode(child_key, value) do
        case Ferricstore.Flow.decode_record(value) do
          %{partition_key: _partition_key} = record ->
            {:ok,
             [child_key]
             |> flow_maybe_add_parent_key(record)
             |> flow_add_child_group_keys(record)
             |> Enum.uniq()}

          _other ->
            :missing
        end
      rescue
        _ -> :missing
      end

      defp flow_terminal_many_values(_ctx, []), do: []

      defp flow_terminal_many_values(ctx, keys) do
        if hook = Process.get(:ferricstore_flow_terminal_many_values_hook) do
          hook.(keys)
        end

        values = batch_get(ctx, keys)
        missing_keys = for {key, nil} <- Enum.zip(keys, values), do: key
        missing_values = flow_batch_get_lmdb(ctx, missing_keys, :lagged)

        {merged, []} =
          Enum.map_reduce(values, missing_values, fn
            value, remaining when is_binary(value) -> {value, remaining}
            nil, [value | remaining] -> {value, remaining}
            nil, [] -> {nil, []}
            _other, remaining -> {nil, remaining}
          end)

        merged
      end

      defp flow_terminal_key_entry_cross_shard?(ctx, {:ok, keys}),
        do: flow_keys_cross_shard?(ctx, keys)

      defp flow_terminal_key_entry_cross_shard?(_ctx, _entry), do: false

      defp flow_terminal_keys(ctx, id, partition_key) do
        child_key = Ferricstore.Flow.Keys.state_key(id, partition_key)

        case flow_get(ctx, id, partition_key) do
          value when is_binary(value) ->
            flow_terminal_key_entry_decode(child_key, value)

          _other ->
            :missing
        end
      rescue
        _ -> :missing
      end

      defp flow_maybe_add_parent_key(keys, record) do
        parent_id = Map.get(record, :parent_flow_id)

        parent_partition =
          Map.get(record, :parent_partition_key) || Map.get(record, :partition_key)

        if is_binary(parent_id) and parent_id != "" do
          [Ferricstore.Flow.Keys.state_key(parent_id, parent_partition) | keys]
        else
          keys
        end
      end

      defp flow_add_child_group_keys(keys, record) do
        partition_key = Map.get(record, :partition_key)

        record
        |> Map.get(:child_groups, %{})
        |> Enum.flat_map(fn {_group_id, group} ->
          child_partitions = Map.get(group, "child_partitions", %{})

          group
          |> Map.get("children", %{})
          |> Enum.flat_map(fn
            {child_id, "running"} ->
              [
                Ferricstore.Flow.Keys.state_key(
                  child_id,
                  Map.get(child_partitions, child_id, partition_key)
                )
              ]

            _other ->
              []
          end)
        end)
        |> Kernel.++(keys)
      end

      @doc false
      def flow_cancel_many(ctx, partition_key, attrs_list)
          when is_binary(partition_key) and is_list(attrs_list) do
        key = Ferricstore.Flow.Keys.state_key("__cancel_batch__", partition_key)

        if byte_size(key) > @max_key_size do
          {:error, "ERR key too large (max #{@max_key_size} bytes)"}
        else
          case flow_cross_terminal_many_keys(ctx, attrs_list) do
            {:ok, keys} ->
              flow_cross_shard_tx(
                ctx,
                keys,
                {:flow_cross_terminal_many, :cancel, %{records: attrs_list}}
              )

            :same_or_none ->
              idx = shard_for(ctx, key)

              raft_write(
                ctx,
                idx,
                key,
                {:flow_cancel_many, key, %{records: attrs_list}}
              )
          end
        end
      end

      def flow_cancel_many(ctx, nil, attrs_list) when is_list(attrs_list) do
        case flow_cross_terminal_many_keys(ctx, attrs_list) do
          {:ok, keys} ->
            flow_cross_shard_tx(
              ctx,
              keys,
              {:flow_cross_terminal_many, :cancel, %{records: attrs_list}}
            )

          :same_or_none ->
            flow_many_by_shard(ctx, attrs_list, :flow_cancel_many, "__cancel_batch__")
        end
      end

      @doc false
      def flow_create_pipeline_batch(_ctx, []), do: []

      def flow_create_pipeline_batch(ctx, attrs_list) when is_list(attrs_list) do
        {buckets, count, rejected} =
          Enum.reduce(attrs_list, {flow_fixed_shard_buckets(ctx.shard_count), 0, %{}}, fn
            %{id: id} = attrs, {buckets, index, rejected} ->
              key = Ferricstore.Flow.Keys.state_key(id, Map.get(attrs, :partition_key))

              if flow_create_admission_rejected?(ctx, key) do
                {buckets, index + 1, Map.put(rejected, index, flow_create_overloaded_error())}
              else
                shard_idx = shard_for(ctx, key)

                {flow_put_shard_bucket(buckets, shard_idx, {index, key, attrs}), index + 1,
                 rejected}
              end
          end)

        groups =
          flow_nonempty_shard_buckets(buckets, ctx.shard_count, fn shard_idx, entries ->
            entries = Enum.reverse(entries)
            {indices, keys, attrs} = flow_create_pipeline_entries(entries, [], [], [])
            route_key = List.first(keys)

            {shard_idx, route_key, indices,
             {:flow_create_pipeline_batch, route_key,
              flow_stamp_shard(%{records: attrs}, shard_idx)}}
          end)

        keyed_commands = Enum.map(groups, fn {_shard_idx, key, _indices, cmd} -> {key, cmd} end)
        group_results = batch_quorum_commands(ctx, keyed_commands)
        expand_flow_pipeline_results(count, rejected, groups, group_results)
      end

      @doc false
      def flow_start_and_claim_pipeline_batch(_ctx, []), do: []

      def flow_start_and_claim_pipeline_batch(ctx, attrs_list) when is_list(attrs_list) do
        {buckets, count, rejected} =
          Enum.reduce(attrs_list, {flow_fixed_shard_buckets(ctx.shard_count), 0, %{}}, fn
            %{id: id} = attrs, {buckets, index, rejected} ->
              key = Ferricstore.Flow.Keys.state_key(id, Map.get(attrs, :partition_key))

              if flow_create_admission_rejected?(ctx, key) do
                {buckets, index + 1, Map.put(rejected, index, flow_create_overloaded_error())}
              else
                shard_idx = shard_for(ctx, key)

                {flow_put_shard_bucket(buckets, shard_idx, {index, key, attrs}), index + 1,
                 rejected}
              end
          end)

        groups =
          flow_nonempty_shard_buckets(buckets, ctx.shard_count, fn shard_idx, entries ->
            entries = Enum.reverse(entries)
            {indices, keys, attrs} = flow_create_pipeline_entries(entries, [], [], [])
            route_key = List.first(keys)

            {shard_idx, route_key, indices,
             {:flow_start_and_claim_pipeline_batch, route_key,
              flow_stamp_shard(%{records: attrs}, shard_idx)}}
          end)

        keyed_commands = Enum.map(groups, fn {_shard_idx, key, _indices, cmd} -> {key, cmd} end)
        group_results = batch_quorum_commands(ctx, keyed_commands)
        expand_flow_pipeline_results(count, rejected, groups, group_results)
      end

      @doc false
      def flow_named_value_put_pipeline_batch(_ctx, []), do: []

      def flow_named_value_put_pipeline_batch(ctx, attrs_list) when is_list(attrs_list) do
        {buckets, count, rejected} =
          Enum.reduce(attrs_list, {flow_fixed_shard_buckets(ctx.shard_count), 0, %{}}, fn
            %{id: id} = attrs, {buckets, index, rejected} when is_binary(id) ->
              key = Ferricstore.Flow.Keys.state_key(id, Map.get(attrs, :partition_key))

              if byte_size(key) > @max_key_size do
                {buckets, index + 1,
                 Map.put(
                   rejected,
                   index,
                   {:error, "ERR key too large (max #{@max_key_size} bytes)"}
                 )}
              else
                shard_idx = shard_for(ctx, key)

                {flow_put_shard_bucket(buckets, shard_idx, {index, key, attrs}), index + 1,
                 rejected}
              end
          end)

        groups =
          flow_nonempty_shard_buckets(buckets, ctx.shard_count, fn shard_idx, entries ->
            entries = Enum.reverse(entries)
            {indices, keys, attrs} = flow_create_pipeline_entries(entries, [], [], [])
            route_key = List.first(keys)

            {shard_idx, route_key, indices,
             {:flow_named_value_put_pipeline_batch, route_key,
              flow_stamp_shard(%{records: attrs}, shard_idx)}}
          end)

        keyed_commands = Enum.map(groups, fn {_shard_idx, key, _indices, cmd} -> {key, cmd} end)
        group_results = batch_quorum_commands(ctx, keyed_commands)
        expand_flow_pipeline_results(count, rejected, groups, group_results)
      end

      @doc false
      def flow_create_pipeline_batch_ok_on_success(_ctx, []), do: :ok

      def flow_create_pipeline_batch_ok_on_success(ctx, attrs_list) when is_list(attrs_list) do
        {buckets, count, rejected} =
          Enum.reduce(attrs_list, {flow_fixed_shard_buckets(ctx.shard_count), 0, %{}}, fn
            %{id: id} = attrs, {buckets, index, rejected} ->
              key = Ferricstore.Flow.Keys.state_key(id, Map.get(attrs, :partition_key))

              if flow_create_admission_rejected?(ctx, key) do
                {buckets, index + 1, Map.put(rejected, index, flow_create_overloaded_error())}
              else
                shard_idx = shard_for(ctx, key)

                {flow_put_shard_bucket(buckets, shard_idx, {index, key, attrs}), index + 1,
                 rejected}
              end
          end)

        groups =
          flow_nonempty_shard_buckets(buckets, ctx.shard_count, fn shard_idx, entries ->
            entries = Enum.reverse(entries)
            {indices, keys, attrs} = flow_create_pipeline_entries(entries, [], [], [])
            route_key = List.first(keys)

            {shard_idx, route_key, indices,
             {:flow_create_pipeline_batch, route_key,
              flow_stamp_shard(%{records: attrs}, shard_idx)}}
          end)

        keyed_commands = Enum.map(groups, fn {_shard_idx, key, _indices, cmd} -> {key, cmd} end)
        group_results = batch_quorum_commands(ctx, keyed_commands)

        if map_size(rejected) == 0 and flow_pipeline_groups_succeeded?(groups, group_results) do
          :ok
        else
          expand_flow_pipeline_results(count, rejected, groups, group_results)
        end
      end

      defp flow_pipeline_groups_succeeded?([], []), do: true

      defp flow_pipeline_groups_succeeded?(
             [{_shard_idx, _route_key, indices, _cmd} | groups],
             [result | group_results]
           ) do
        flow_pipeline_group_succeeded?(indices, result) and
          flow_pipeline_groups_succeeded?(groups, group_results)
      end

      defp flow_pipeline_groups_succeeded?(_groups, _group_results), do: false

      defp flow_pipeline_group_succeeded?(_indices, :ok), do: true

      defp flow_pipeline_group_succeeded?(indices, results) when is_list(results) do
        same_list_length?(indices, results) and Enum.all?(results, &(&1 == :ok))
      end

      defp flow_pipeline_group_succeeded?(_indices, _result), do: false

      defp expand_flow_pipeline_results(count, rejected, groups, group_results) do
        results =
          groups
          |> zip_batch_groups_with_results(group_results)
          |> Enum.reduce(flow_result_tuple(count, rejected), fn
            {{_shard_idx, _route_key, indices, _cmd}, result}, acc ->
              indices
              |> exact_flow_group_results(result)
              |> Enum.zip(indices)
              |> Enum.reduce(acc, fn {result, index}, results ->
                put_elem(results, index, result)
              end)
          end)

        Tuple.to_list(results)
      end

      defp exact_flow_group_results(indices, results) when is_list(results) do
        if same_list_length?(indices, results) do
          results
        else
          List.duplicate(ErrorReasons.write_timeout_unknown(), length(indices))
        end
      end

      defp exact_flow_group_results(indices, result), do: List.duplicate(result, length(indices))

      defp flow_create_pipeline_entries([], indices, keys, attrs) do
        {Enum.reverse(indices), Enum.reverse(keys), Enum.reverse(attrs)}
      end

      defp flow_create_pipeline_entries([{index, key, record_attrs} | rest], indices, keys, attrs) do
        flow_create_pipeline_entries(rest, [index | indices], [key | keys], [record_attrs | attrs])
      end

      defp flow_fixed_shard_buckets(shard_count) when is_integer(shard_count) and shard_count > 0,
        do: :erlang.make_tuple(shard_count, [])

      defp flow_put_shard_bucket(buckets, shard_idx, entry) do
        put_elem(buckets, shard_idx, [entry | elem(buckets, shard_idx)])
      end

      defp flow_nonempty_shard_buckets(buckets, shard_count, fun) do
        0..(shard_count - 1)
        |> Enum.reduce([], fn shard_idx, acc ->
          case elem(buckets, shard_idx) do
            [] -> acc
            entries -> [fun.(shard_idx, entries) | acc]
          end
        end)
        |> Enum.reverse()
      end

      defp flow_result_tuple(count, rejected \\ %{}) when is_integer(count) and count >= 0 do
        base = :erlang.make_tuple(count, ErrorReasons.write_timeout_unknown())

        Enum.reduce(rejected, base, fn {index, result}, acc ->
          put_elem(acc, index, result)
        end)
      end

      @doc false
      def flow_terminal_command_batch(_ctx, []), do: []

      def flow_terminal_command_batch(ctx, commands) when is_list(commands) do
        case flow_terminal_pipeline_batch(ctx, commands) do
          {:ok, results} ->
            results

          :fallback ->
            commands
            |> flow_terminal_command_batch(ctx, [], [])
            |> Enum.reverse()
        end
      end

      @doc false
      def flow_terminal_command_batch_independent(_ctx, []), do: []

      def flow_terminal_command_batch_independent(ctx, commands) when is_list(commands) do
        case flow_terminal_pipeline_independent_batch(ctx, commands) do
          {:ok, results} ->
            results

          :fallback ->
            commands
            |> flow_terminal_command_batch_independent(ctx, [], [])
            |> Enum.reverse()
        end
      end

      defp flow_terminal_pipeline_batch(ctx, commands) do
        with {:ok, op, attrs_list} <- flow_terminal_homogeneous_attrs(commands),
             :ok <- flow_terminal_pipeline_keys_valid?(attrs_list),
             :same_or_none <- flow_cross_terminal_many_keys(ctx, attrs_list) do
          {:ok, flow_terminal_pipeline_same_shard(ctx, op, attrs_list)}
        else
          _other -> :fallback
        end
      end

      defp flow_terminal_pipeline_independent_batch(ctx, commands) do
        with {:ok, op, attrs_list} <- flow_terminal_homogeneous_attrs(commands),
             :ok <- flow_terminal_pipeline_keys_valid?(attrs_list) do
          {:ok, flow_terminal_pipeline_same_shard(ctx, op, attrs_list)}
        else
          _other -> :fallback
        end
      end

      defp flow_terminal_homogeneous_attrs([{op, %{id: id} = attrs} | rest])
           when op in [:complete, :retry, :fail, :cancel] and is_binary(id) and id != "" do
        flow_terminal_homogeneous_attrs(rest, op, [attrs])
      end

      defp flow_terminal_homogeneous_attrs(_commands), do: :fallback

      defp flow_terminal_homogeneous_attrs([], op, acc), do: {:ok, op, Enum.reverse(acc)}

      defp flow_terminal_homogeneous_attrs([{op, %{id: id} = attrs} | rest], op, acc)
           when op in [:complete, :retry, :fail, :cancel] and is_binary(id) and id != "" do
        flow_terminal_homogeneous_attrs(rest, op, [attrs | acc])
      end

      defp flow_terminal_homogeneous_attrs(_commands, _op, _acc), do: :fallback

      defp flow_terminal_pipeline_keys_valid?(attrs_list) do
        if Enum.all?(attrs_list, fn %{id: id} = attrs ->
             key = Ferricstore.Flow.Keys.state_key(id, Map.get(attrs, :partition_key))
             byte_size(key) <= @max_key_size
           end) do
          :ok
        else
          :fallback
        end
      end

      defp flow_terminal_pipeline_same_shard(ctx, op, attrs_list) do
        {buckets, count} =
          attrs_list
          |> Enum.with_index()
          |> Enum.reduce({flow_fixed_shard_buckets(ctx.shard_count), 0}, fn {%{id: id} = attrs,
                                                                             index},
                                                                            {buckets, count} ->
            key = Ferricstore.Flow.Keys.state_key(id, Map.get(attrs, :partition_key))
            shard_idx = shard_for(ctx, key)

            {flow_put_shard_bucket(buckets, shard_idx, {index, key, attrs}),
             max(count, index + 1)}
          end)

        groups =
          buckets
          |> flow_nonempty_shard_buckets(ctx.shard_count, fn shard_idx, entries ->
            {shard_idx, entries}
          end)
          |> Enum.map(fn {shard_idx, entries} ->
            entries = Enum.reverse(entries)
            {indices, keys, attrs} = flow_terminal_pipeline_entries(entries, [], [], [])
            route_key = List.first(keys)

            {shard_idx, route_key, indices,
             {:flow_terminal_pipeline_batch, op, route_key,
              flow_stamp_shard(%{records: attrs}, shard_idx)}}
          end)

        keyed_commands = Enum.map(groups, fn {_shard_idx, key, _indices, cmd} -> {key, cmd} end)
        group_results = batch_quorum_commands(ctx, keyed_commands)

        results =
          expand_flow_pipeline_results(count, %{}, groups, group_results)

        results
      end

      defp flow_terminal_pipeline_entries([], indices, keys, attrs) do
        {Enum.reverse(indices), Enum.reverse(keys), Enum.reverse(attrs)}
      end

      defp flow_terminal_pipeline_entries(
             [{index, key, record_attrs} | rest],
             indices,
             keys,
             attrs
           ) do
        flow_terminal_pipeline_entries(rest, [index | indices], [key | keys], [
          record_attrs | attrs
        ])
      end

      defp flow_terminal_command_batch([], ctx, batch_acc, result_acc) do
        flow_terminal_flush_batch(ctx, batch_acc, result_acc)
      end

      defp flow_terminal_command_batch(
             [{op, %{id: id} = attrs} | rest],
             ctx,
             batch_acc,
             result_acc
           )
           when op in [:complete, :retry, :fail, :cancel] and is_binary(id) do
        case flow_terminal_batch_command(ctx, op, attrs) do
          {:batch, key, command} ->
            flow_terminal_command_batch(rest, ctx, [{key, command} | batch_acc], result_acc)

          {:direct, keys, command} ->
            result_acc = flow_terminal_flush_batch(ctx, batch_acc, result_acc)
            result = flow_cross_shard_tx(ctx, keys, command)
            flow_terminal_command_batch(rest, ctx, [], [result | result_acc])

          {:result, result} ->
            result_acc = flow_terminal_flush_batch(ctx, batch_acc, result_acc)
            flow_terminal_command_batch(rest, ctx, [], [result | result_acc])
        end
      end

      defp flow_terminal_command_batch([_invalid | rest], ctx, batch_acc, result_acc) do
        result_acc = flow_terminal_flush_batch(ctx, batch_acc, result_acc)

        flow_terminal_command_batch(
          rest,
          ctx,
          [],
          [{:error, "ERR flow id must be a non-empty string"} | result_acc]
        )
      end

      defp flow_terminal_flush_batch(_ctx, [], result_acc), do: result_acc

      defp flow_terminal_flush_batch(ctx, batch_acc, result_acc) do
        results = batch_quorum_commands(ctx, Enum.reverse(batch_acc), nil)

        Enum.reverse(results) ++ result_acc
      end

      defp flow_terminal_command_batch_independent([], ctx, batch_acc, result_acc) do
        flow_terminal_flush_batch(ctx, batch_acc, result_acc)
      end

      defp flow_terminal_command_batch_independent(
             [{op, %{id: id} = attrs} | rest],
             ctx,
             batch_acc,
             result_acc
           )
           when op in [:complete, :retry, :fail, :cancel] and is_binary(id) do
        case flow_terminal_batch_command_independent(op, attrs) do
          {:batch, key, command} ->
            flow_terminal_command_batch_independent(
              rest,
              ctx,
              [{key, command} | batch_acc],
              result_acc
            )

          {:result, result} ->
            result_acc = flow_terminal_flush_batch(ctx, batch_acc, result_acc)
            flow_terminal_command_batch_independent(rest, ctx, [], [result | result_acc])
        end
      end

      defp flow_terminal_command_batch_independent([_invalid | rest], ctx, batch_acc, result_acc) do
        result_acc = flow_terminal_flush_batch(ctx, batch_acc, result_acc)

        flow_terminal_command_batch_independent(
          rest,
          ctx,
          [],
          [{:error, "ERR flow id must be a non-empty string"} | result_acc]
        )
      end

      defp flow_terminal_batch_command_independent(op, %{id: id} = attrs)
           when op in [:complete, :retry, :fail, :cancel] do
        key = Ferricstore.Flow.Keys.state_key(id, Map.get(attrs, :partition_key))

        if byte_size(key) > @max_key_size do
          {:result, {:error, "ERR key too large (max #{@max_key_size} bytes)"}}
        else
          {:batch, key, flow_terminal_raft_command(op, key, attrs)}
        end
      end

      defp flow_terminal_batch_command(ctx, op, %{id: id} = attrs) do
        partition_key = Map.get(attrs, :partition_key)
        key = Ferricstore.Flow.Keys.state_key(id, partition_key)

        if byte_size(key) > @max_key_size do
          {:result, {:error, "ERR key too large (max #{@max_key_size} bytes)"}}
        else
          case flow_cross_terminal_keys(ctx, id, partition_key) do
            {:ok, keys} ->
              {:direct, keys, {:flow_cross_terminal, op, attrs}}

            :same_or_none ->
              {:batch, key, flow_terminal_raft_command(op, key, attrs)}
          end
        end
      end

      defp flow_terminal_raft_command(:complete, key, attrs), do: {:flow_complete, key, attrs}
      defp flow_terminal_raft_command(:retry, key, attrs), do: {:flow_retry, key, attrs}
      defp flow_terminal_raft_command(:fail, key, attrs), do: {:flow_fail, key, attrs}
      defp flow_terminal_raft_command(:cancel, key, attrs), do: {:flow_cancel, key, attrs}

      @doc false
      def flow_retention_cleanup(ctx, attrs) when is_map(attrs) do
        with {:ok, attrs} <- flow_retention_decode_continuation(ctx, attrs) do
          flow_retention_cleanup_planned(ctx, attrs)
        end
      end

      defp flow_retention_cleanup_planned(ctx, attrs) do
        attrs = flow_retention_planning_attrs(ctx, attrs)
        active_attrs = Map.put(attrs, :plan_kind, :active)

        with {:ok, active_plan} <- flow_retention_plan_shards(ctx, active_attrs) do
          if active_plan.continuation do
            with {:ok, active_result} <-
                   flow_retention_cleanup_active(ctx, active_attrs, active_plan.plans) do
              {:ok, flow_retention_result(active_result, active_plan.continuation)}
            end
          else
            flow_retention_cleanup_with_terminal_plan(ctx, attrs, active_attrs, active_plan)
          end
        end
      end

      defp flow_retention_cleanup_with_terminal_plan(ctx, attrs, active_attrs, active_plan) do
        terminal_plan_attrs = Map.put(attrs, :plan_kind, :terminal)

        with {:ok, terminal_plan} <- flow_retention_plan_shards(ctx, terminal_plan_attrs),
             {:ok, active_result} <-
               flow_retention_cleanup_active(ctx, active_attrs, active_plan.plans) do
          remaining_limit = max(attrs.limit - Map.get(active_result, :active_timeouts, 0), 0)
          terminal_plan = flow_retention_limit_terminal_plan(terminal_plan, remaining_limit)

          if remaining_limit == 0 do
            {:ok, flow_retention_result(active_result, terminal_plan.continuation)}
          else
            terminal_attrs = Map.put(terminal_plan_attrs, :limit, remaining_limit)

            with {:ok, result} <-
                   flow_retention_cleanup_terminal_shards(
                     ctx,
                     terminal_attrs,
                     terminal_plan.plans,
                     active_result
                   ) do
              {:ok, flow_retention_result(result, terminal_plan.continuation)}
            end
          end
        end
      end

      defp flow_retention_limit_terminal_plan(plan, limit) do
        {plans, {_remaining, first_omitted_shard}} =
          Enum.map_reduce(plan.plans, {limit, nil}, fn shard_plan, {remaining, omitted_shard} ->
            candidates = shard_plan.terminal_candidates
            selected = Enum.take(candidates, remaining)

            omitted_shard =
              if is_nil(omitted_shard) and length(selected) < length(candidates),
                do: shard_plan.shard_index,
                else: omitted_shard

            {%{shard_plan | terminal_candidates: selected},
             {remaining - length(selected), omitted_shard}}
          end)

        continuation =
          if is_integer(first_omitted_shard),
            do: flow_retention_continuation(:terminal, first_omitted_shard),
            else: plan.continuation

        %{plan | plans: plans, continuation: continuation}
      end

      defp flow_retention_plan_shards(ctx, attrs) do
        plan_kind = Map.fetch!(attrs, :plan_kind)
        key_budget = Map.fetch!(attrs, :cleanup_key_budget)
        byte_budget = Map.fetch!(attrs, :cleanup_byte_budget)

        initial = %{
          plans: [],
          remaining_limit: Map.get(attrs, :limit, 100),
          remaining_keys: key_budget,
          remaining_bytes: byte_budget,
          key_budget: key_budget,
          byte_budget: byte_budget,
          continuation: nil
        }

        ctx.shard_count
        |> flow_retention_shard_order(flow_retention_start_shard(attrs, plan_kind))
        |> Enum.reduce_while({:ok, initial}, fn idx, {:ok, acc} ->
          selecting? =
            acc.remaining_limit > 0 and acc.remaining_keys > 0 and acc.remaining_bytes > 0

          {limit, remaining_keys, remaining_bytes} =
            if selecting? do
              {min(acc.remaining_limit, acc.remaining_keys), acc.remaining_keys,
               acc.remaining_bytes}
            else
              {1, acc.key_budget, acc.byte_budget}
            end

          shard_attrs =
            attrs
            |> Map.put(:limit, limit)
            |> Map.put(:cleanup_key_budget, remaining_keys)
            |> Map.put(:cleanup_byte_budget, remaining_bytes)

          case flow_retention_plan_shard(ctx, idx, shard_attrs) do
            {:ok, {:ok, plan}} ->
              candidates = flow_retention_plan_kind_candidates(plan, attrs.plan_kind)

              if flow_retention_valid_candidates?(candidates) do
                plan_more? = flow_retention_plan_more?(plan, plan_kind)

                if selecting? do
                  {selected, remaining_limit, remaining_keys, remaining_bytes} =
                    flow_retention_take_planned_candidates(
                      candidates,
                      idx,
                      acc.remaining_limit,
                      acc.remaining_keys,
                      acc.remaining_bytes
                    )

                  plan = flow_retention_put_plan_kind_candidates(plan, attrs.plan_kind, selected)
                  known_more? = plan_more? or length(selected) < length(candidates)

                  next = %{
                    acc
                    | plans: [plan | acc.plans],
                      remaining_limit: remaining_limit,
                      remaining_keys: remaining_keys,
                      remaining_bytes: remaining_bytes,
                      continuation:
                        if(known_more?,
                          do:
                            flow_retention_continuation(
                              plan_kind,
                              flow_retention_next_shard(ctx.shard_count, idx)
                            ),
                          else: nil
                        )
                  }

                  if known_more?, do: {:halt, {:ok, next}}, else: {:cont, {:ok, next}}
                else
                  if candidates != [] or plan_more? do
                    {:halt,
                     {:ok,
                      %{
                        acc
                        | continuation: flow_retention_continuation(plan_kind, idx)
                      }}}
                  else
                    {:cont, {:ok, acc}}
                  end
                end
              else
                {:halt, {:error, "ERR invalid flow retention candidate"}}
              end

            :unavailable ->
              {:halt, {:error, "ERR flow retention cleanup planning unavailable"}}

            _other ->
              {:halt, {:error, "ERR flow retention cleanup planning failed"}}
          end
        end)
        |> case do
          {:ok, %{plans: plans} = result} -> {:ok, %{result | plans: Enum.reverse(plans)}}
          {:error, _reason} = error -> error
        end
      end

      defp flow_retention_valid_candidates?(candidates) do
        Enum.all?(candidates, fn
          %{
            expected_version: version,
            expected_guard: guard,
            planned_key_count: key_count
          }
          when is_integer(version) and is_binary(guard) and is_integer(key_count) and
                 key_count > 0 ->
            true

          _invalid ->
            false
        end)
      end

      defp flow_retention_plan_more?(plan, :active), do: Map.get(plan, :active_more?, false)
      defp flow_retention_plan_more?(plan, :terminal), do: Map.get(plan, :terminal_more?, false)

      defp flow_retention_start_shard(%{continuation: %{phase: phase, shard_index: idx}}, phase),
        do: idx

      defp flow_retention_start_shard(_attrs, _phase), do: 0

      defp flow_retention_shard_order(shard_count, start_shard) do
        Enum.map(0..(shard_count - 1), &rem(start_shard + &1, shard_count))
      end

      defp flow_retention_next_shard(shard_count, shard_index),
        do: rem(shard_index + 1, shard_count)

      defp flow_retention_continuation(:active, shard_index),
        do: <<1, 0, shard_index::unsigned-big-32>>

      defp flow_retention_continuation(:terminal, shard_index),
        do: <<1, 1, shard_index::unsigned-big-32>>

      defp flow_retention_decode_continuation(_ctx, %{continuation: nil} = attrs),
        do: {:ok, attrs}

      defp flow_retention_decode_continuation(
             ctx,
             %{continuation: <<1, phase, shard_index::unsigned-big-32>>} = attrs
           )
           when phase in [0, 1] and shard_index < ctx.shard_count do
        decoded_phase = if(phase == 0, do: :active, else: :terminal)

        {:ok, Map.put(attrs, :continuation, %{phase: decoded_phase, shard_index: shard_index})}
      end

      defp flow_retention_decode_continuation(_ctx, %{continuation: _invalid}),
        do: {:error, "ERR invalid flow retention continuation"}

      defp flow_retention_decode_continuation(_ctx, attrs),
        do: {:ok, Map.put(attrs, :continuation, nil)}

      defp flow_retention_result(result, continuation) do
        result
        |> Map.take([:flows, :history, :values, :active_timeouts])
        |> Map.put(:continuation, continuation)
        |> Map.put(:more?, not is_nil(continuation))
      end

      defp flow_retention_plan_kind_candidates(plan, :active), do: plan.active_candidates
      defp flow_retention_plan_kind_candidates(plan, :terminal), do: plan.terminal_candidates

      defp flow_retention_put_plan_kind_candidates(plan, :active, candidates) do
        %{plan | active_candidates: candidates, terminal_candidates: []}
      end

      defp flow_retention_put_plan_kind_candidates(plan, :terminal, candidates) do
        %{plan | active_candidates: [], terminal_candidates: candidates}
      end

      defp flow_retention_take_planned_candidates(
             candidates,
             shard_index,
             remaining_limit,
             remaining_keys,
             remaining_bytes
           ) do
        {selected, remaining_limit, remaining_keys, remaining_bytes} =
          Enum.reduce_while(
            candidates,
            {[], remaining_limit, remaining_keys, remaining_bytes},
            fn candidate, {selected, limit, keys, bytes} ->
              candidate = Map.put(candidate, :shard_index, shard_index)
              candidate_keys = Map.fetch!(candidate, :planned_key_count)
              candidate_bytes = :erlang.external_size(candidate)

              cond do
                limit <= 0 or keys <= 0 or bytes <= 0 ->
                  {:halt, {selected, limit, keys, bytes}}

                candidate_keys > keys or candidate_bytes > bytes ->
                  {:cont, {selected, limit, keys, bytes}}

                true ->
                  {:cont,
                   {
                     [candidate | selected],
                     limit - 1,
                     keys - candidate_keys,
                     bytes - candidate_bytes
                   }}
              end
            end
          )

        {Enum.reverse(selected), remaining_limit, remaining_keys, remaining_bytes}
      end

      defp flow_retention_plan_shard(ctx, idx, attrs) do
        if selected_waraft_ctx?(ctx) do
          flow_retention_plan_waraft_snapshot(ctx, idx, attrs)
        else
          safe_read_call(ctx, idx, {:flow_retention_plan, attrs})
        end
      end

      defp flow_retention_plan_waraft_snapshot(ctx, idx, attrs) do
        {active_file_id, active_file_path, shard_data_path} =
          Ferricstore.Store.ActiveFile.get(ctx, idx)

        {flow_index_name, flow_lookup_name} = NativeFlowIndex.table_names(ctx.name, idx)

        state = %{
          shard_index: idx,
          shard_data_path: shard_data_path,
          shard_data_path_expanded: Path.expand(shard_data_path),
          active_file_id: active_file_id,
          active_file_path: active_file_path,
          ets: elem(ctx.keydir_refs, idx),
          data_dir: ctx.data_dir,
          data_dir_expanded: Path.expand(ctx.data_dir),
          instance_ctx: ctx,
          apply_context:
            Map.get_lazy(ctx, :apply_context, &Ferricstore.Raft.ApplyContext.default/0),
          instance_name: ctx.name,
          flow_index_name: flow_index_name,
          flow_lookup_name: flow_lookup_name,
          flow_lmdb_path: Ferricstore.Flow.LMDB.path(shard_data_path),
          flow_lmdb_mirror?: false
        }

        {:ok, Ferricstore.Raft.StateMachine.flow_retention_plan(state, attrs)}
      end

      defp flow_retention_cleanup_active(ctx, attrs, plans) do
        active_candidates =
          plans
          |> Enum.flat_map(& &1.active_candidates)
          |> flow_retention_command_candidates(ctx, attrs, :active)

        with :ok <- flow_retention_run_after_plan_hook(:active, active_candidates) do
          if active_candidates == [] do
            {:ok,
             %{
               flows: 0,
               history: 0,
               values: 0,
               active_timeouts: 0,
               shard_counts: %{},
               candidate_count: 0
             }}
          else
            commands =
              flow_retention_shard_commands(
                active_candidates,
                Map.fetch!(attrs, :now_ms),
                :active
              )

            manifest = flow_retention_command_manifest(commands)

            with :ok <- flow_retention_run_command_hook(:active, manifest),
                 {:ok, result} <-
                   flow_retention_execute_shard_commands(ctx, commands, %{
                     flows: 0,
                     history: 0,
                     values: 0,
                     active_timeouts: 0,
                     shard_counts: %{}
                   }) do
              {:ok, Map.put(result, :candidate_count, Map.get(result, :active_timeouts, 0))}
            end
          end
        end
      end

      defp flow_retention_cleanup_terminal_shards(ctx, attrs, plans, active_result) do
        initial =
          Map.take(active_result, [:flows, :history, :values, :active_timeouts])

        terminal_candidates =
          plans
          |> Enum.flat_map(& &1.terminal_candidates)
          |> flow_retention_command_candidates(ctx, attrs, :terminal)

        with :ok <- flow_retention_run_after_plan_hook(:terminal, terminal_candidates) do
          if terminal_candidates == [] do
            {:ok, initial}
          else
            commands =
              flow_retention_shard_commands(
                terminal_candidates,
                Map.fetch!(attrs, :now_ms),
                :terminal
              )

            manifest = flow_retention_command_manifest(commands)

            with :ok <- flow_retention_run_command_hook(:terminal, manifest),
                 {:ok, result} <-
                   flow_retention_execute_shard_commands(ctx, commands, initial) do
              {:ok, Map.drop(result, [:shard_counts])}
            end
          end
        end
      end

      defp flow_retention_shard_commands(candidates, now_ms, kind) do
        field = if(kind == :active, do: :active_candidates, else: :terminal_candidates)

        candidates
        |> Enum.group_by(&Map.fetch!(&1, :shard_index))
        |> Enum.sort_by(&elem(&1, 0))
        |> Enum.map(fn {shard_index, shard_candidates} ->
          key = shard_candidates |> hd() |> Map.fetch!(:state_key)
          attrs = %{field => shard_candidates, now_ms: now_ms}
          {shard_index, key, {:flow_retention_cleanup, key, attrs}}
        end)
      end

      defp flow_retention_command_manifest(commands) do
        {:flow_retention_shard_commands,
         Enum.map(commands, fn {shard_index, _key, command} -> {shard_index, command} end)}
      end

      defp flow_retention_execute_shard_commands(ctx, commands, initial) do
        keyed_commands = Enum.map(commands, fn {_shard_index, key, command} -> {key, command} end)
        results = pipeline_write_batch(ctx, keyed_commands)

        commands
        |> zip_batch_groups_with_results(results)
        |> Enum.reduce_while({:ok, initial}, fn
          {{shard_index, _key, _command}, {:ok, counts}}, {:ok, acc} when is_map(counts) ->
            {:cont, {:ok, flow_retention_merge_shard_result(acc, shard_index, counts)}}

          {{shard_index, _key, _command}, counts}, {:ok, acc} when is_map(counts) ->
            {:cont, {:ok, flow_retention_merge_shard_result(acc, shard_index, counts)}}

          {{_shard_index, _key, _command}, {:error, _reason} = error}, _acc ->
            {:halt, error}

          _invalid, _acc ->
            {:halt, {:error, "ERR flow retention cleanup failed"}}
        end)
      end

      defp flow_retention_merge_shard_result(acc, shard_index, counts) do
        shard_counts =
          Map.update(Map.get(acc, :shard_counts, %{}), shard_index, counts, fn existing ->
            merge_flow_cleanup_counts(existing, counts)
          end)

        acc
        |> merge_flow_cleanup_counts(counts)
        |> Map.put(:shard_counts, shard_counts)
      end

      defp flow_retention_command_candidates(candidates, _ctx, attrs, kind) do
        byte_budget = Map.fetch!(attrs, :cleanup_byte_budget)
        key_budget = Map.fetch!(attrs, :cleanup_key_budget)
        limit = Map.get(attrs, :limit, 100)
        now_ms = Map.fetch!(attrs, :now_ms)
        base_bytes = :erlang.external_size({:flow_retention_shard_commands, []})

        {selected, _keys, _bytes, _count, _shards} =
          Enum.reduce_while(candidates, {[], 0, base_bytes, 0, MapSet.new()}, fn candidate,
                                                                                 {selected, keys,
                                                                                  bytes, count,
                                                                                  shards} ->
            candidate_keys = Map.fetch!(candidate, :planned_key_count)
            candidate_bytes = :erlang.external_size(candidate) + 32
            shard_index = Map.fetch!(candidate, :shard_index)

            {candidate_bytes, selected_shards} =
              if MapSet.member?(shards, shard_index) do
                {candidate_bytes, shards}
              else
                empty_command =
                  flow_retention_shard_commands(
                    [Map.put(candidate, :planned_key_count, 0)],
                    now_ms,
                    kind
                  )
                  |> hd()
                  |> elem(2)

                {candidate_bytes + :erlang.external_size(empty_command),
                 MapSet.put(shards, shard_index)}
              end

            if count >= limit or keys >= key_budget or bytes >= byte_budget do
              {:halt, {selected, keys, bytes, count, shards}}
            else
              if keys + candidate_keys > key_budget or bytes + candidate_bytes > byte_budget do
                {:cont, {selected, keys, bytes, count, shards}}
              else
                {:cont,
                 {
                   [candidate | selected],
                   keys + candidate_keys,
                   bytes + candidate_bytes,
                   count + 1,
                   selected_shards
                 }}
              end
            end
          end)

        selected
        |> Enum.reverse()
        |> flow_retention_trim_to_byte_budget(now_ms, kind, byte_budget)
      end

      defp flow_retention_trim_to_byte_budget([], _now_ms, _kind, _byte_budget), do: []

      defp flow_retention_trim_to_byte_budget(candidates, now_ms, kind, byte_budget) do
        size =
          candidates
          |> flow_retention_shard_commands(now_ms, kind)
          |> flow_retention_command_manifest()
          |> :erlang.external_size()

        if size <= byte_budget do
          candidates
        else
          candidates
          |> Enum.drop(-1)
          |> flow_retention_trim_to_byte_budget(now_ms, kind, byte_budget)
        end
      end

      defp flow_retention_planning_attrs(ctx, attrs) do
        context =
          case Map.get(ctx, :apply_context) do
            %Ferricstore.Raft.ApplyContext{} = apply_context -> apply_context
            _missing -> Ferricstore.Raft.ApplyContext.default()
          end

        attrs
        |> Map.put(
          :cleanup_key_budget,
          flow_retention_planning_budget(
            Map.get(attrs, :cleanup_key_budget),
            context.flow_retention_cleanup_key_budget
          )
        )
        |> Map.put(
          :cleanup_byte_budget,
          flow_retention_planning_budget(
            Map.get(attrs, :cleanup_byte_budget),
            context.flow_retention_cleanup_byte_budget
          )
        )
      end

      defp flow_retention_planning_budget(value, maximum)
           when is_integer(value) and value > 0,
           do: min(value, maximum)

      defp flow_retention_planning_budget(_invalid, maximum), do: maximum

      defp flow_retention_run_after_plan_hook(kind, candidates) do
        case Application.get_env(:ferricstore, :flow_retention_after_plan_hook) do
          hook when is_function(hook, 2) -> hook.(kind, candidates)
          _missing -> :ok
        end
      end

      defp flow_retention_run_command_hook(kind, command) do
        case Application.get_env(:ferricstore, :flow_retention_command_hook) do
          hook when is_function(hook, 2) -> hook.(kind, command)
          _missing -> :ok
        end
      end

      defp merge_flow_cleanup_counts(left, right) do
        %{
          flows: Map.get(left, :flows, 0) + Map.get(right, :flows, 0),
          history: Map.get(left, :history, 0) + Map.get(right, :history, 0),
          values: Map.get(left, :values, 0) + Map.get(right, :values, 0),
          active_timeouts:
            Map.get(left, :active_timeouts, 0) + Map.get(right, :active_timeouts, 0)
        }
      end

      @doc false
      def flow_rewind(ctx, %{id: id} = attrs) when is_binary(id) do
        key = Ferricstore.Flow.Keys.state_key(id, Map.get(attrs, :partition_key))

        if byte_size(key) > @max_key_size do
          {:error, "ERR key too large (max #{@max_key_size} bytes)"}
        else
          idx = shard_for(ctx, key)
          raft_write(ctx, idx, key, {:flow_rewind, key, attrs})
        end
      end

      @doc false
      # See Ferricstore.Flow.HistoryValueRelease.
      def flow_history_release_values(ctx, %{id: id} = attrs) when is_binary(id) do
        key = Ferricstore.Flow.Keys.state_key(id, Map.get(attrs, :partition_key))

        if byte_size(key) > @max_key_size do
          {:error, "ERR key too large (max #{@max_key_size} bytes)"}
        else
          idx = shard_for(ctx, key)
          raft_write(ctx, idx, key, {:flow_history_release_values, key, attrs})
        end
      end

      @doc false
      def pfadd(ctx, key, elements) when is_binary(key) and is_list(elements) do
        if Enum.all?(elements, &is_binary/1),
          do: forced_single_key_quorum(ctx, key, {:pfadd, key, elements}),
          else: {:error, "ERR pfadd elements must be strings"}
      end

      @doc false
      def pfmerge(ctx, dest_key, source_keys)
          when is_binary(dest_key) and is_list(source_keys) and source_keys != [] do
        with {:ok, [_dest_sketch | source_sketches]} <-
               hll_read_sketches(ctx, [dest_key | source_keys]) do
          forced_single_key_quorum(
            ctx,
            dest_key,
            {:pfmerge, dest_key, source_keys, source_sketches}
          )
        end
      end

      def pfmerge(_ctx, _dest_key, _source_keys),
        do: {:error, "ERR wrong number of arguments for 'pfmerge' command"}

      @doc false
      def spop(ctx, key, count) when is_binary(key) and (is_nil(count) or is_integer(count)) do
        forced_single_key_quorum(ctx, key, {:spop, key, count})
      end

      @doc false
      def zpopmin(ctx, key, count) when is_binary(key) and is_integer(count) do
        forced_single_key_quorum(ctx, key, {:zpop, key, count, :min})
      end

      @doc false
      def zpopmax(ctx, key, count) when is_binary(key) and is_integer(count) do
        forced_single_key_quorum(ctx, key, {:zpop, key, count, :max})
      end
    end
  end
end
