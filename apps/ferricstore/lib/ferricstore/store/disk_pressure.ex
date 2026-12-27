defmodule Ferricstore.Store.DiskPressure do
  @moduledoc """
  Per-shard atomic disk pressure flags.

  When a Bitcask flush fails (e.g., ENOSPC), the shard sets its IO disk pressure
  flag. The operational guard can also set a separate capacity-derived pressure
  flag when the data directory crosses the configured reject ratio. Both sources
  are checked before a write that stores data is accepted, returning an error
  instead of silently queuing data that can't be persisted.
  `Ferricstore.Store.DiskAdmission` decides which writes those are.

  IO pressure is cleared when a flush succeeds, or by the shard's
  `Ferricstore.Store.BitcaskCheckpointer` once the disk takes a file again: with
  the writes refused, no flush might come. Operational pressure is cleared
  only by the operational guard once disk usage drops below reject level. The two
  sources are intentionally separate so proactive recovery never hides a real IO
  failure.

  Uses `:atomics` for lock-free ~5ns reads from any process.
  """

  @pt_key :ferricstore_disk_pressure
  @operational_pt_key :ferricstore_operational_disk_pressure

  @spec init(pos_integer()) :: :ok
  def init(shard_count) do
    ref = :atomics.new(shard_count, signed: false)
    :persistent_term.put(@pt_key, ref)
    operational_ref = :atomics.new(shard_count, signed: false)
    :persistent_term.put(@operational_pt_key, operational_ref)
    :ok
  end

  @spec set(non_neg_integer()) :: :ok
  def set(shard_index) do
    ref = :persistent_term.get(@pt_key)
    size = :atomics.info(ref).size
    if shard_index < size, do: :atomics.put(ref, shard_index + 1, 1)
    :ok
  end

  @doc "Sets disk pressure flag for a shard using instance ctx."
  @spec set(FerricStore.Instance.t(), non_neg_integer()) :: :ok
  def set(nil, _shard_index),
    do: raise(ArgumentError, "instance_ctx is required — shard must be started with instance_ctx")

  def set(ctx, shard_index) do
    ref = ctx.disk_pressure
    size = :atomics.info(ref).size
    if shard_index < size, do: :atomics.put(ref, shard_index + 1, 1)
    :ok
  end

  @doc "Sets capacity-derived operational disk pressure for a shard."
  @spec set_operational(non_neg_integer()) :: :ok
  def set_operational(shard_index) do
    ref = :persistent_term.get(@operational_pt_key)
    size = :atomics.info(ref).size
    if shard_index < size, do: :atomics.put(ref, shard_index + 1, 1)
    :ok
  end

  @spec clear(non_neg_integer()) :: :ok
  def clear(shard_index) do
    ref = :persistent_term.get(@pt_key)
    size = :atomics.info(ref).size
    if shard_index < size, do: :atomics.put(ref, shard_index + 1, 0)
    :ok
  end

  @doc "Clears disk pressure flag for a shard using instance ctx."
  @spec clear(FerricStore.Instance.t(), non_neg_integer()) :: :ok
  def clear(nil, _shard_index),
    do: raise(ArgumentError, "instance_ctx is required — shard must be started with instance_ctx")

  def clear(ctx, shard_index) do
    ref = ctx.disk_pressure
    size = :atomics.info(ref).size
    if shard_index < size, do: :atomics.put(ref, shard_index + 1, 0)
    :ok
  end

  @doc "Clears capacity-derived operational disk pressure for a shard."
  @spec clear_operational(non_neg_integer()) :: :ok
  def clear_operational(shard_index) do
    ref = :persistent_term.get(@operational_pt_key)
    size = :atomics.info(ref).size
    if shard_index < size, do: :atomics.put(ref, shard_index + 1, 0)
    :ok
  end

  @spec under_pressure?(non_neg_integer()) :: boolean()
  def under_pressure?(shard_index) do
    ref = :persistent_term.get(@pt_key)
    size = :atomics.info(ref).size

    if shard_index < size do
      :atomics.get(ref, shard_index + 1) == 1 or operational_under_pressure?(shard_index)
    else
      false
    end
  end

  @doc "Checks disk pressure for a shard using instance ctx."
  @spec under_pressure?(FerricStore.Instance.t(), non_neg_integer()) :: boolean()
  def under_pressure?(nil, _shard_index),
    do: raise(ArgumentError, "instance_ctx is required — shard must be started with instance_ctx")

  def under_pressure?(ctx, shard_index) do
    ref = ctx.disk_pressure
    size = :atomics.info(ref).size

    if shard_index < size do
      :atomics.get(ref, shard_index + 1) == 1 or operational_under_pressure?(ctx, shard_index)
    else
      false
    end
  end

  @doc """
  Whether the last write of a shard to its disk failed, whatever the operational
  guard says of the space.

      iex> Ferricstore.Store.DiskPressure.write_failed?(FerricStore.Instance.get(:default), 0)
      false
  """
  @spec write_failed?(FerricStore.Instance.t(), non_neg_integer()) :: boolean()
  def write_failed?(%{disk_pressure: ref}, shard_index) do
    shard_index < :atomics.info(ref).size and :atomics.get(ref, shard_index + 1) == 1
  end

  @doc """
  Whether any shard of the instance is under disk pressure: one cheap look for
  a batch, which then asks for the shard of each of its writes.

      iex> Ferricstore.Store.DiskPressure.any?(FerricStore.Instance.get(:default))
      false
  """
  @spec any?(FerricStore.Instance.t()) :: boolean()
  def any?(ctx), do: Enum.any?(0..(ctx.shard_count - 1), &under_pressure?(ctx, &1))

  defp operational_under_pressure?(%{name: :default}, shard_index),
    do: operational_under_pressure?(shard_index)

  defp operational_under_pressure?(_custom_ctx, _shard_index), do: false

  defp operational_under_pressure?(shard_index) do
    ref = :persistent_term.get(@operational_pt_key, nil)

    case ref do
      nil ->
        false

      ref ->
        size = :atomics.info(ref).size
        shard_index < size and :atomics.get(ref, shard_index + 1) == 1
    end
  end
end
