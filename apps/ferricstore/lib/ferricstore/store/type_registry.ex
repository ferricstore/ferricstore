defmodule Ferricstore.Store.TypeRegistry do
  @moduledoc """
  Manages type metadata for Redis keys that hold data structures.

  When a key is first used as a hash, list, set, or sorted set, a type
  metadata entry is written to the same Bitcask shard:

      T:keyname -> "hash" | "list" | "set" | "zset"

  Subsequent commands check this metadata and return a WRONGTYPE error if
  the command's expected type does not match. String keys do NOT get a type
  entry -- only data structure keys do. This matches Redis behavior where
  string operations on a data structure key return WRONGTYPE.

  ## Type Enforcement

  The `check_or_set/3` function either:
  1. Sets the type if the key has no type yet (first use)
  2. Returns `:ok` if the key already has the expected type
  3. Returns `{:error, wrongtype_message}` if the type mismatches
  """

  alias Ferricstore.Store.{CompoundKey, DiskAdmission, LocalTxStore, Ops, Promotion, ReadResult}

  @wrongtype_msg "WRONGTYPE Operation against a key holding the wrong kind of value"

  @doc """
  Checks that `redis_key` has the expected `type`, or sets it if the key
  has no type metadata yet.

  ## Parameters

    - `redis_key` - the Redis key to check
    - `type` - the expected data type (`:hash`, `:list`, `:set`, `:zset`)
    - `store` - the store (Instance, LocalTxStore, or closure map)

  ## Returns

    - `:ok` if the type matches or was newly set
    - `{:error, wrongtype_message}` if the type mismatches
  """
  @spec check_or_set(binary(), CompoundKey.data_type(), map()) :: :ok | {:error, term()}
  def check_or_set(redis_key, type, store) do
    case check_or_set_status(redis_key, type, store) do
      {:ok, :created} -> :ok
      other -> other
    end
  end

  @doc false
  @spec command_check_or_set(binary(), CompoundKey.data_type(), map()) :: :ok | {:error, term()}
  def command_check_or_set(redis_key, type, store) do
    redis_key
    |> check_or_set(type, store)
    |> ReadResult.command_result()
  end

  @doc false
  @spec check_or_set_status(binary(), CompoundKey.data_type(), map()) ::
          :ok | {:ok, :created} | {:error, term()} | ReadResult.failure()
  def check_or_set_status(redis_key, type, store) do
    # A command that stores members claims the type first, so a full disk
    # refuses it here, before it writes anything.
    DiskAdmission.admit(store, [redis_key], fn -> claim_type(redis_key, type, store) end)
  end

  defp claim_type(redis_key, type, store) do
    case Ops.compound_type_claim(store, redis_key, type) do
      :unsupported -> do_check_or_set_status(redis_key, type, store)
      :ok -> :ok
      {:ok, :created} = created -> created
      {:error, _reason} = error -> error
      invalid -> {:error, {:invalid_compound_type_claim_result, invalid}}
    end
  end

  defp do_check_or_set_status(redis_key, type, store) do
    type_key = CompoundKey.type_key(redis_key)
    expected = CompoundKey.encode_type(type)

    case Ops.compound_get(store, redis_key, type_key) do
      {:error, {:storage_read_failed, _reason}} = failure ->
        failure

      nil ->
        # No type metadata. If the key exists as a plain string, reject.
        if has_exists?(store) and Ops.exists?(store, redis_key) do
          {:error, @wrongtype_msg}
        else
          write_type_marker_created(redis_key, type_key, expected, store)
        end

      actual ->
        if matching_type_marker?(actual, expected) do
          :ok
        else
          case get_type(redis_key, store) do
            {:error, {:storage_read_failed, _reason}} = failure ->
              failure

            "none" ->
              write_type_marker_created(redis_key, type_key, expected, store)

            _live_type ->
              {:error, @wrongtype_msg}
          end
        end
    end
  end

  @doc false
  @spec serialized_claim_status(binary(), CompoundKey.data_type(), map()) ::
          :ok | {:ok, :created} | {:error, term()} | ReadResult.failure()
  def serialized_claim_status(redis_key, type, store) do
    type_key = CompoundKey.type_key(redis_key)
    expected = CompoundKey.encode_type(type)

    case Ops.compound_get(store, redis_key, type_key) do
      {:error, {:storage_read_failed, _reason}} = failure ->
        failure

      nil ->
        if has_exists?(store) and Ops.exists?(store, redis_key) do
          {:error, @wrongtype_msg}
        else
          write_type_marker_created(redis_key, type_key, expected, store)
        end

      actual ->
        if matching_type_marker?(actual, expected), do: :ok, else: {:error, @wrongtype_msg}
    end
  end

  @doc false
  @spec command_check_or_set_status(binary(), CompoundKey.data_type(), map()) ::
          :ok | {:ok, :created} | {:error, term()}
  def command_check_or_set_status(redis_key, type, store) do
    redis_key
    |> check_or_set_status(type, store)
    |> ReadResult.command_result()
  end

  @doc """
  Returns the type of a Redis key, or `nil` if no type metadata exists.

  Used by the TYPE command.

  ## Parameters

    - `redis_key` - the Redis key to look up
    - `store` - the store (Instance, LocalTxStore, or closure map)

  ## Returns

    - `"hash"`, `"list"`, `"set"`, `"zset"`, `"string"`, or `"none"`
  """
  @spec get_type(binary(), map()) :: binary() | ReadResult.failure()
  def get_type(redis_key, store) do
    if Ops.has_compound?(store) do
      # Check compound key type registry first (for hash/set/zset)
      type_key = CompoundKey.type_key(redis_key)

      case Ops.compound_get(store, redis_key, type_key) do
        {:error, {:storage_read_failed, _reason}} = failure ->
          failure

        nil ->
          plain_string_type(redis_key, store)

        type_str ->
          resolve_type_marker(redis_key, type_str, store)
      end
    else
      plain_string_type(redis_key, store)
    end
  end

  @doc false
  @spec command_get_type(binary(), map()) :: binary() | {:error, binary()}
  def command_get_type(redis_key, store) do
    redis_key
    |> get_type(store)
    |> ReadResult.command_result()
  end

  @doc false
  @spec resolve_type_marker(binary(), binary(), map()) :: binary() | ReadResult.failure()
  def resolve_type_marker(redis_key, type_marker, store) do
    live_type_or_none(redis_key, CompoundKey.type_name(type_marker), store)
  end

  defp plain_string_type(redis_key, store) do
    if has_exists?(store) do
      if Ops.exists?(store, redis_key), do: "string", else: "none"
    else
      case Ops.get(store, redis_key) do
        {:error, {:storage_read_failed, _reason}} = failure -> failure
        nil -> "none"
        _value -> "string"
      end
    end
  end

  defp live_type_or_none(redis_key, type_str, store) do
    case live_compound_type?(redis_key, type_str, store) do
      {:error, {:storage_read_failed, _reason}} = failure ->
        failure

      live? ->
        if live? or Ops.exists?(store, redis_key) do
          type_str
        else
          delete_type(redis_key, store)
          "none"
        end
    end
  end

  defp live_compound_type?(redis_key, "hash", store),
    do: compound_prefix_live?(store, redis_key, CompoundKey.hash_prefix(redis_key))

  defp live_compound_type?(redis_key, "list", store) do
    case Ops.compound_get(store, redis_key, CompoundKey.list_meta_key(redis_key)) do
      {:error, {:storage_read_failed, _reason}} = failure ->
        failure

      nil ->
        false

      _meta ->
        compound_prefix_live?(store, redis_key, CompoundKey.list_prefix(redis_key))
    end
  end

  defp live_compound_type?(redis_key, "set", store),
    do: compound_prefix_live?(store, redis_key, CompoundKey.set_prefix(redis_key))

  defp live_compound_type?(redis_key, "zset", store),
    do: compound_prefix_live?(store, redis_key, CompoundKey.zset_prefix(redis_key))

  defp live_compound_type?(redis_key, "stream", store) do
    case Ops.compound_get(store, redis_key, CompoundKey.stream_meta_key(redis_key)) do
      {:error, {:storage_read_failed, _reason}} = failure -> failure
      nil -> compound_prefix_live?(store, redis_key, CompoundKey.stream_prefix(redis_key))
      _durable_meta -> true
    end
  end

  defp live_compound_type?(_redis_key, _type_str, _store), do: true

  defp compound_prefix_live?(store, redis_key, prefix) do
    case Ops.compound_count(store, redis_key, prefix) do
      {:error, {:storage_read_failed, _reason}} = failure -> failure
      count when is_integer(count) and count >= 0 -> count > 0
      invalid -> ReadResult.failure({:invalid_compound_count_result, invalid})
    end
  end

  @doc """
  Removes the type metadata for a Redis key.

  Called when DEL removes a data structure key.

  ## Parameters

    - `redis_key` - the Redis key whose type to remove
    - `store` - the store (Instance, LocalTxStore, or closure map). A promoted
      collection requires an owner-aware Instance or closure map so its
      dedicated storage can be retired atomically.
  """
  @spec delete_type(binary(), map()) :: :ok | {:error, term()} | ReadResult.failure()
  def delete_type(redis_key, store) do
    type_key = CompoundKey.type_key(redis_key)

    with :ok <- cleanup_promoted_collection(redis_key, store) do
      Ops.compound_delete(store, redis_key, type_key)
    end
  end

  @doc """
  The expiry a member written into `redis_key`'s collection takes.

  A key's TTL is stored on each of its members (and on its type key). Where
  `Ops.level_6_writes?/1` allows it, a member written into a collection whose
  type key has a TTL in the future takes that TTL, so members added after
  EXPIRE expire with the rest; otherwise 0, as older releases write.
  """
  @spec member_expire_at(binary(), map()) :: non_neg_integer()
  def member_expire_at(redis_key, store) do
    if Ops.level_6_writes?(store) and member_meta_readable?(store) do
      case Ops.compound_get_meta(store, redis_key, CompoundKey.type_key(redis_key)) do
        {_type, expire_at_ms} when is_integer(expire_at_ms) and expire_at_ms > 0 ->
          if expire_at_ms > Ferricstore.CommandTime.now_ms(), do: expire_at_ms, else: 0

        _none_or_failure ->
          0
      end
    else
      0
    end
  end

  defp member_meta_readable?(store) when is_map(store) and not is_struct(store),
    do: is_map_key(store, :compound_get_meta)

  defp member_meta_readable?(_store), do: true

  @doc false
  @spec rollback_created_type(binary(), map()) :: :ok | {:error, term()}
  def rollback_created_type(redis_key, store) do
    Ops.compound_delete(store, redis_key, CompoundKey.type_key(redis_key))
  end

  @doc """
  Gives back a type marker this command claimed, after the write meant to
  follow it failed (`reason`) or wrote nothing.

  On the instance the claim and that write are separate replicated writes. A
  timed-out write may have committed, and other clients may have written
  members under the marker since, so the marker goes only when the write did
  not time out and the collection is still empty; otherwise it stays, and a
  marker left over an empty collection is removed by the next type lookup.
  Elsewhere (in apply) the claim is simply rolled back.
  """
  @spec release_created_type(binary(), atom(), map(), term()) :: :ok | {:error, term()}
  def release_created_type(redis_key, type, %FerricStore.Instance{} = ctx, reason) do
    if reason != Ferricstore.ErrorReasons.write_timeout_unknown() and
         live_compound_type?(redis_key, CompoundKey.encode_type(type), ctx) == false do
      _ = rollback_created_type(redis_key, ctx)
    end

    :ok
  end

  def release_created_type(redis_key, _type, store, _reason),
    do: rollback_created_type(redis_key, store)

  defp cleanup_promoted_collection(redis_key, store) do
    case Ops.compound_get(store, redis_key, Promotion.marker_key(redis_key)) do
      nil ->
        :ok

      {:error, {:storage_read_failed, _reason}} = failure ->
        failure

      marker when is_binary(marker) ->
        case Promotion.decode_marker(marker) do
          {:ok, type, :promoted, _generation} ->
            cleanup_promoted_prefix(store, redis_key, type)

          {:ok, _type, _intent, _generation} ->
            :ok

          {:error, reason} ->
            ReadResult.failure({:invalid_promotion_marker, reason})

          :error ->
            ReadResult.failure(:invalid_promotion_marker)
        end
    end
  end

  defp cleanup_promoted_prefix(%LocalTxStore{}, _redis_key, _type),
    do: ReadResult.failure(:promoted_cleanup_requires_owner_context)

  defp cleanup_promoted_prefix(store, redis_key, type),
    do: Ops.compound_delete_prefix(store, redis_key, promotable_prefix(type, redis_key))

  defp promotable_prefix(:hash, redis_key), do: CompoundKey.hash_prefix(redis_key)
  defp promotable_prefix(:set, redis_key), do: CompoundKey.set_prefix(redis_key)
  defp promotable_prefix(:zset, redis_key), do: CompoundKey.zset_prefix(redis_key)
  defp promotable_prefix(:zset_tree, redis_key), do: CompoundKey.zset_prefix(redis_key)

  @doc """
  Checks that a key either does not exist or has the expected type,
  WITHOUT setting the type if it doesn't exist. Used for read-only
  operations that should not create keys.

  ## Returns

    - `:ok` if the key doesn't exist or has the expected type
    - `{:error, wrongtype_message}` if the type mismatches
  """
  @spec check_type(binary(), CompoundKey.data_type(), map()) ::
          :ok | {:error, binary()} | ReadResult.failure()
  def check_type(redis_key, type, store) do
    type_key = CompoundKey.type_key(redis_key)
    expected = CompoundKey.encode_type(type)

    case Ops.compound_get(store, redis_key, type_key) do
      {:error, {:storage_read_failed, _reason}} = failure ->
        failure

      nil ->
        # No type metadata. Check if the key exists as a plain string --
        # if so, it is a type mismatch for data structure commands.
        if has_exists?(store) do
          if Ops.exists?(store, redis_key), do: {:error, @wrongtype_msg}, else: :ok
        else
          :ok
        end

      actual ->
        if matching_type_marker?(actual, expected) do
          :ok
        else
          case get_type(redis_key, store) do
            {:error, {:storage_read_failed, _reason}} = failure -> failure
            "none" -> :ok
            _live_type -> {:error, @wrongtype_msg}
          end
        end
    end
  end

  @doc false
  @spec check_type_status(binary(), CompoundKey.data_type(), binary(), map()) ::
          {:ok, boolean()} | {:error, binary()} | ReadResult.failure()
  def check_type_status(redis_key, type, type_key, store)
      when is_binary(redis_key) and is_binary(type_key) do
    expected = CompoundKey.encode_type(type)

    case Ops.compound_get(store, redis_key, type_key) do
      {:error, {:storage_read_failed, _reason}} = failure ->
        failure

      nil ->
        if has_exists?(store) and Ops.exists?(store, redis_key) do
          {:error, @wrongtype_msg}
        else
          {:ok, false}
        end

      actual ->
        checked_observed_type_status(redis_key, actual, expected, store)
    end
  end

  @doc false
  @spec command_check_type(binary(), CompoundKey.data_type(), map()) ::
          :ok | {:error, binary()}
  def command_check_type(redis_key, type, store) do
    redis_key
    |> check_type(type, store)
    |> ReadResult.command_result()
  end

  defp matching_type_marker?(actual, expected) do
    CompoundKey.type_name(actual) == expected
  end

  defp checked_observed_type_status(_redis_key, actual, expected, _store)
       when actual == expected,
       do: {:ok, true}

  defp checked_observed_type_status(redis_key, actual, expected, store) do
    if matching_type_marker?(actual, expected) do
      {:ok, true}
    else
      case resolve_type_marker(redis_key, actual, store) do
        {:error, {:storage_read_failed, _reason}} = failure -> failure
        "none" -> {:ok, false}
        _live_type -> {:error, @wrongtype_msg}
      end
    end
  end

  # Check if the store supports `exists?` — closure maps may omit it.
  defp has_exists?(%FerricStore.Instance{}), do: true
  defp has_exists?(%Ferricstore.Store.LocalTxStore{}), do: true
  defp has_exists?(store) when is_map(store), do: is_map_key(store, :exists?)

  defp write_type_marker(redis_key, type_key, expected, store) do
    case Ops.compound_put(store, redis_key, type_key, expected, 0) do
      :ok -> :ok
      true -> :ok
      {:error, _reason} = error -> error
      other -> {:error, other}
    end
  end

  defp write_type_marker_created(redis_key, type_key, expected, store) do
    case write_type_marker(redis_key, type_key, expected, store) do
      :ok -> {:ok, :created}
      {:error, _} = error -> error
    end
  end
end
