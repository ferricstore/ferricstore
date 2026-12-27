defmodule Ferricstore.Store.DiskAdmission do
  @moduledoc """
  Decides which writes a shard still takes while its disk is nearly full.

  `Ferricstore.Store.DiskPressure` says when a shard's disk is full. Then a
  write that stores data is refused, and one that frees space, changes an
  expiry or moves on work that exists goes on, so a full disk can be emptied:

      iex> alias Ferricstore.Store.DiskAdmission
      iex> DiskAdmission.stores_data?({:hset_single, "user:1", "name", "Ada"})
      true
      iex> DiskAdmission.stores_data?({:srem_single, "tags", "old"})
      false

  Flow has its own rules (`Ferricstore.Flow.Admission`): new Flows are refused
  earlier, and those that exist are finished at every level. So its entries go
  on, and so do the approvals, budgets, limits, circuits and effects its steps
  need, which are records under keys of their own.

  ## Where it is asked

  The Router asks before it submits a write that is one replicated entry
  (`check_write/4`), and `Ferricstore.Transaction.Coordinator` before it submits
  a transaction or pipeline (`check_command/3`).

  A command that writes several entries is asked once, before its first write
  (`admit/3`). SUNIONSTORE deletes its destination and then writes the result:
  refused in between, it would lose the destination. A disk that fills up while
  such a command runs therefore does not stop it.
  """

  alias Ferricstore.Commands.{Bitfield, PreparedCommand}
  alias Ferricstore.Flow.InternalKey
  alias Ferricstore.Store.{CompoundKey, DiskPressure, Router}
  alias Ferricstore.Transaction.ExecutionEntry

  @type refusal :: {:error, binary()}

  @admitted :ferricstore_disk_admitted

  # Commands that write and yet free space, change an expiry or move on work
  # that exists. Every other write command stores data.
  @goes_on ~w(
    DEL UNLINK GETDEL GETEX EXPIRE PEXPIRE EXPIREAT PEXPIREAT PERSIST
    HDEL HGETDEL HGETEX HEXPIRE HPEXPIRE HEXPIREAT HPEXPIREAT HPERSIST
    LPOP RPOP LMPOP LREM LTRIM SREM SPOP
    ZREM ZREMRANGEBYRANK ZREMRANGEBYSCORE ZREMRANGEBYLEX ZPOPMIN ZPOPMAX ZMPOP
    CF.DEL TDIGEST.RESET
  )
  @goes_on_commands MapSet.new(@goes_on)
  @goes_on_tags @goes_on
                |> Enum.map(&(&1 |> String.downcase() |> String.replace(".", "_")))
                |> MapSet.new(&String.to_atom/1)

  # Replicated entries that store data, by their tag.
  @storing_entries ~w(
    put put_blob_ref put_batch put_blob_batch set set_blob_ref
    mset mset_blob_batch msetnx msetnx_blob_batch
    append append_blob_ref getset getset_blob_ref setrange setrange_blob_ref setbit
    incr incr_float cas cas_blob_ref lock ratelimit_add key_lifecycle
    fetch_or_compute_lock fetch_or_compute_publish fetch_or_compute_publish_blob_ref
    hset_single hincrby hincrbyfloat sadd_single
    lpush_single rpush_single list_op_lmove
    zadd_single zadd_many_single zincrby
    stream_append stream_append_blob_ref stream_append_many_auto stream_append_grouped_auto
    pfadd pfmerge prob_restore
    bloom_create bloom_add bloom_madd cuckoo_create cuckoo_add cuckoo_addnx
    cms_create cms_incrby cms_merge topk_create topk_add topk_incrby
  )a
  @storing_entry_set MapSet.new(@storing_entries)

  # Entries that store data or not by what they carry.
  @mixed_entries ~w(list_op stream_mutate compound_command)a

  # Entries that are never refused: they free space, change an expiry, give a
  # lock or lease back, or are the server's own.
  @freeing_entries ~w(
    delete delete_batch delete_prefix getdel getex spop srem_single zpop zrem_single cuckoo_del
    unlock extend fetch_or_compute_fail fetch_or_compute_release
    compound_delete compound_batch_delete compound_delete_prefix
    expire_if_batch flush_shard clear_key_locks
    watch_token watch_tokens ferricstore_apply_context_barrier prob_file_repair
    server_catalog_mutate server_catalog_replace
  )a

  # Parts of a command that writes several entries, and envelopes. Their
  # command was asked before its first write.
  @asked_before_entries ~w(
    compound_put compound_put_blob_ref compound_batch_put compound_blob_batch_put
    compound_type_claim batch tx_execute cross_shard_tx
  )a

  @doc false
  # Every tag of a replicated entry that is not Flow's.
  @spec classified_tags() :: [atom()]
  def classified_tags,
    do: @storing_entries ++ @mixed_entries ++ @freeing_entries ++ @asked_before_entries

  @doc """
  Refuses to store data under `key`, which `shard_index` holds, while the
  shard's disk is nearly full.

      iex> ctx = FerricStore.Instance.get(:default)
      iex> Ferricstore.Store.DiskAdmission.check(ctx, 0, "user:1")
      :ok
  """
  @spec check(FerricStore.Instance.t(), non_neg_integer(), binary()) :: :ok | refusal()
  def check(ctx, shard_index, key) do
    if DiskPressure.under_pressure?(ctx, shard_index) and not admitted?() and
         not InternalKey.governance?(key),
       do: refusal(shard_index),
       else: :ok
  end

  @doc """
  Checks one replicated entry for `key`: `:ok`, or the refusal when it stores
  data on a shard whose disk is nearly full.

      iex> ctx = FerricStore.Instance.get(:default)
      iex> Ferricstore.Store.DiskAdmission.check_write(ctx, 0, "visits", {:incr, "visits", 1})
      :ok
  """
  @spec check_write(FerricStore.Instance.t(), non_neg_integer(), binary(), tuple()) ::
          :ok | refusal()
  def check_write(ctx, shard_index, key, entry) do
    case check(ctx, shard_index, key) do
      :ok -> :ok
      refusal -> if stores_data?(entry), do: refusal, else: :ok
    end
  end

  @doc """
  Checks one command of a transaction or pipeline that runs on `shard_index`.
  `command` is a prepared command, or its execution entry.

      iex> ctx = FerricStore.Instance.get(:default)
      iex> {:ok, hset} = Ferricstore.Commands.PreparedCommand.prepare("HSET", ["h", "f", "v"])
      iex> Ferricstore.Store.DiskAdmission.check_command(ctx, 0, hset)
      :ok
  """
  @spec check_command(
          FerricStore.Instance.t(),
          non_neg_integer(),
          PreparedCommand.t() | ExecutionEntry.t()
        ) :: :ok | refusal()
  def check_command(ctx, shard_index, %{command: command} = prepared) do
    if DiskPressure.under_pressure?(ctx, shard_index) and not admitted?() and
         not MapSet.member?(@goes_on_commands, command) and not only_reads?(prepared),
       do: refusal(shard_index),
       else: :ok
  end

  @doc """
  Runs a command that stores data under `keys` in more than one write. It is
  refused before the first write or runs to its end: once admitted, none of its
  writes is refused, also when the disk fills up meanwhile.

  Only an instance is checked. Inside a transaction, or where the state machine
  applies an entry, the command has been admitted already.

      iex> ctx = FerricStore.Instance.get(:default)
      iex> Ferricstore.Store.DiskAdmission.admit(ctx, ["copy"], fn -> :written end)
      :written
  """
  @spec admit(term(), [binary()], (-> result)) :: result | refusal() when result: term()
  def admit(%FerricStore.Instance{} = ctx, keys, run)
      when is_list(keys) and is_function(run, 0) do
    refusal =
      Enum.find_value(keys, fn key ->
        key = CompoundKey.extract_redis_key(key)

        case check(ctx, Router.shard_for(ctx, key), key) do
          :ok -> nil
          refusal -> refusal
        end
      end)

    refusal || go_on(run)
  end

  def admit(_store, _keys, run) when is_function(run, 0), do: run.()

  @doc """
  Runs a command that rewrites what a key holds to free space or to change its
  expiry. Its writes are never refused.

      iex> Ferricstore.Store.DiskAdmission.go_on(fn -> :expiry_changed end)
      :expiry_changed
  """
  @spec go_on((-> result)) :: result when result: term()
  def go_on(run) when is_function(run, 0) do
    if admitted?() do
      run.()
    else
      Process.put(@admitted, true)

      try do
        run.()
      after
        Process.delete(@admitted)
      end
    end
  end

  @doc """
  Whether a replicated entry stores data. Entries that do not are never refused
  for a full disk.

      iex> Ferricstore.Store.DiskAdmission.stores_data?({:list_op, "jobs", {:rpush, ["a"]}})
      true
      iex> Ferricstore.Store.DiskAdmission.stores_data?({:list_op, "jobs", {:lpop, 1}})
      false
  """
  @spec stores_data?(tuple()) :: boolean()
  def stores_data?({:list_op, _key, operation}),
    do: elem(operation, 0) not in [:lpop, :rpop, :lrem, :ltrim]

  def stores_data?({:stream_mutate, _key, operation}),
    do: elem(operation, 0) in [:create, :create_consumer, :set_last_id]

  def stores_data?({:compound_command, _key, command}),
    do: not MapSet.member?(@goes_on_tags, elem(command, 0))

  def stores_data?(entry), do: MapSet.member?(@storing_entry_set, elem(entry, 0))

  defp refusal(shard_index),
    do: {:error, "ERR disk pressure on shard #{shard_index}, rejecting write"}

  # BITFIELD names its key as written, also when all it does is GET.
  defp only_reads?(%{ast: {:bitfield, [_key | args]}}),
    do: match?({:ok, _gets}, Bitfield.parse(args, :read))

  defp only_reads?(%{write_keys: write_keys}), do: write_keys == []

  defp admitted?, do: Process.get(@admitted, false)
end
