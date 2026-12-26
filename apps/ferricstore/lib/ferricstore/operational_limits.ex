defmodule Ferricstore.OperationalLimits do
  @moduledoc """
  Capacity-derived operational budgets for a FerricStore node.

  Defaults are ratios of the actual runtime environment: detected cgroup/host
  memory, the filesystem backing `:data_dir`, and scheduler count. Operators can
  override the detected ceilings in application config, but normal deployments
  should not need hand tuning when moving between instance sizes.

  ## Disks that hold other data

  A disk that FerricStore has to itself is as full as its used bytes say. On a
  disk it shares, the files of others say nothing about how much room its own
  data needs, so `count_store_share/3` goes by the part FerricStore uses of what
  it can have: its own bytes of its own and the free ones.
  """

  @default_rss_warn_ratio 0.70
  @default_rss_pressure_ratio 0.80
  @default_rss_reject_ratio 0.88
  @default_rss_panic_ratio 0.94

  @default_disk_warn_ratio 0.70
  @default_disk_pressure_ratio 0.80
  @default_disk_reject_ratio 0.90
  @default_disk_panic_ratio 0.95

  # Free space counts as if a disk were at most this large. At the default
  # ratios new Flows pause below 11.5 GiB free and writes stop below 6.4 GiB,
  # whoever filled the disk.
  @default_disk_ratio_max_bytes 64 * 1024 * 1024 * 1024

  @default_inline_value_max_bytes 64 * 1024
  @default_blob_threshold_bytes 256 * 1024
  @parallel_startup_memory_bytes 4 * 1024 * 1024 * 1024
  @three_shard_startup_memory_bytes div(9 * 1024 * 1024 * 1024, 2)

  @type level :: :ok | :warn | :pressure | :reject | :panic | :unknown

  @spec startup_recovery_concurrency(term()) :: 1 | 2 | 3
  def startup_recovery_concurrency(memory_bytes) when is_integer(memory_bytes) do
    schedulers = System.schedulers_online()

    cond do
      schedulers >= 3 and memory_bytes >= @three_shard_startup_memory_bytes -> 3
      schedulers > 1 and memory_bytes >= @parallel_startup_memory_bytes -> 2
      true -> 1
    end
  end

  def startup_recovery_concurrency(_unknown), do: 1

  @spec snapshot(keyword()) :: map()
  def snapshot(opts \\ []) do
    data_dir = Keyword.get(opts, :data_dir, Application.get_env(:ferricstore, :data_dir, "data"))

    cpu_count =
      positive_int(
        Keyword.get(opts, :cpu_count),
        configured_int(:node_cpu_count),
        System.schedulers_online()
      )

    shard_count =
      positive_int(
        Keyword.get(opts, :shard_count),
        Application.get_env(:ferricstore, :shard_count),
        cpu_count
      )

    memory_limit = memory_limit_bytes(opts)
    rss_bytes = Keyword.get(opts, :rss_bytes) || safe_rss_bytes()
    disk = disk_capacity(opts, data_dir)

    rss_ratios = %{
      warn: ratio(opts, :rss_warn_ratio, :operational_rss_warn_ratio, @default_rss_warn_ratio),
      pressure:
        ratio(
          opts,
          :rss_pressure_ratio,
          :operational_rss_pressure_ratio,
          @default_rss_pressure_ratio
        ),
      reject:
        ratio(opts, :rss_reject_ratio, :operational_rss_reject_ratio, @default_rss_reject_ratio),
      panic: ratio(opts, :rss_panic_ratio, :operational_rss_panic_ratio, @default_rss_panic_ratio)
    }

    disk_ratios = disk_ratios(opts)

    rss_ratio = ratio_of(rss_bytes, memory_limit)
    disk_ratio = ratio_of(disk.used_bytes, disk.total_bytes)

    memory = %{
      limit_bytes: memory_limit,
      rss_bytes: rss_bytes,
      rss_ratio: rss_ratio,
      level: classify_ratio(rss_ratio, rss_ratios),
      thresholds: bytes_thresholds(memory_limit, rss_ratios)
    }

    disk =
      Map.merge(disk, %{
        used_ratio: disk_ratio,
        pressure_ratio: disk_ratio,
        level: classify_ratio(disk_ratio, disk_ratios),
        thresholds: bytes_thresholds(disk.total_bytes, disk_ratios)
      })

    %{
      data_dir: data_dir,
      cpu_count: cpu_count,
      shard_count: shard_count,
      memory: memory,
      disk: disk,
      recommendations: recommendations(cpu_count, shard_count, memory_limit, disk.total_bytes)
    }
  end

  @doc """
  The size a disk is taken to have at most when its free space is judged:
  `:operational_disk_ratio_max_bytes`, 64 GiB by default.

      iex> Ferricstore.OperationalLimits.disk_ratio_max_bytes(disk_ratio_max_bytes: 1_000)
      1000
  """
  @spec disk_ratio_max_bytes(keyword()) :: pos_integer()
  def disk_ratio_max_bytes(opts \\ []) do
    positive_int([
      Keyword.get(opts, :disk_ratio_max_bytes),
      configured_int(:operational_disk_ratio_max_bytes),
      @default_disk_ratio_max_bytes
    ])
  end

  @doc """
  Judges the disk of a `snapshot/1` by what FerricStore itself stores on it.

  `:pressure_ratio` and `:level` go by the larger of two parts: what
  `store_bytes` are of themselves and the free space, and what is used of a disk
  of `disk_ratio_max_bytes/1` with this free space. They never come out higher
  than the part of the whole disk in use, so nothing changes for a disk that
  FerricStore fills itself, or one no larger than that size.

  Here others use 1,700 of 1,800 GiB, and FerricStore 10:

      iex> gib = 1024 * 1024 * 1024
      iex> disk = %{total_bytes: 1_800 * gib, used_bytes: 1_710 * gib, available_bytes: 90 * gib, used_ratio: 0.95}
      iex> shared = Ferricstore.OperationalLimits.count_store_share(disk, 10 * gib)
      iex> {shared.level, shared.pressure_ratio}
      {:ok, 0.1}
  """
  @spec count_store_share(map(), non_neg_integer(), keyword()) :: map()
  def count_store_share(disk, store_bytes, opts \\ []) do
    if disk.total_bytes > disk_ratio_max_bytes(opts) do
      available = disk.available_bytes
      judged_total = disk_ratio_max_bytes(opts)

      own_part = ratio_of(store_bytes, store_bytes + available) || 1.0
      judged_part = max(judged_total - available, 0) / judged_total
      ratio = min(disk.used_ratio, max(own_part, judged_part))

      Map.merge(disk, %{
        store_bytes: store_bytes,
        pressure_ratio: ratio,
        level: classify_ratio(ratio, disk_ratios(opts))
      })
    else
      disk
    end
  end

  @spec memory_limit_bytes(keyword()) :: non_neg_integer()
  def memory_limit_bytes(opts \\ []) do
    positive_int([
      Keyword.get(opts, :memory_bytes),
      configured_int(:operational_memory_limit_bytes),
      configured_int(:max_memory_bytes)
    ]) || safe_memory_limit() || 0
  end

  @spec classify_ratio(nil | number(), map()) :: level()
  def classify_ratio(nil, _thresholds), do: :unknown
  def classify_ratio(ratio, %{panic: panic}) when ratio >= panic, do: :panic
  def classify_ratio(ratio, %{reject: reject}) when ratio >= reject, do: :reject
  def classify_ratio(ratio, %{pressure: pressure}) when ratio >= pressure, do: :pressure
  def classify_ratio(ratio, %{warn: warn}) when ratio >= warn, do: :warn
  def classify_ratio(_ratio, _thresholds), do: :ok

  defp recommendations(cpu_count, shard_count, memory_limit, disk_total) do
    memory_gib = div(memory_limit, 1024 * 1024 * 1024)
    disk_gib = div(disk_total, 1024 * 1024 * 1024)

    %{
      shard_count: max(shard_count, 1),
      queue_workers_per_node: max(cpu_count * 2, 4),
      queue_worker_concurrency: max(cpu_count * 250, 500),
      create_batch_size: 500,
      claim_batch_size: 500,
      pipeline_depth: 50,
      max_connections_hint: max(cpu_count * 16, 64),
      inline_value_max_bytes: @default_inline_value_max_bytes,
      blob_threshold_bytes:
        configured_int(:blob_side_channel_threshold_bytes) || @default_blob_threshold_bytes,
      memory_headroom_gib: max(memory_gib - div(memory_gib * 88, 100), 0),
      disk_headroom_gib: max(disk_gib - div(disk_gib * 90, 100), 0),
      overload: %{
        disk_pressure: "accelerate retention and compaction",
        disk_reject: "reject new writes with backpressure until free space recovers",
        rss_pressure: "skip cold-read promotion and increase cleanup pressure",
        rss_reject: "reject writes according to eviction policy/backpressure"
      }
    }
  end

  defp disk_ratios(opts) do
    %{
      warn: ratio(opts, :disk_warn_ratio, :operational_disk_warn_ratio, @default_disk_warn_ratio),
      pressure:
        ratio(
          opts,
          :disk_pressure_ratio,
          :operational_disk_pressure_ratio,
          @default_disk_pressure_ratio
        ),
      reject:
        ratio(
          opts,
          :disk_reject_ratio,
          :operational_disk_reject_ratio,
          @default_disk_reject_ratio
        ),
      panic:
        ratio(opts, :disk_panic_ratio, :operational_disk_panic_ratio, @default_disk_panic_ratio)
    }
  end

  defp disk_capacity(opts, data_dir) do
    case Keyword.get(opts, :disk) do
      %{total_bytes: total, available_bytes: available} = disk ->
        %{
          path: Map.get(disk, :path, data_dir),
          total_bytes: max(total, 0),
          available_bytes: max(available, 0),
          used_bytes: max(total - available, 0)
        }

      _ ->
        configured_disk_capacity(data_dir) || detected_disk_capacity(data_dir)
    end
  end

  defp configured_disk_capacity(data_dir) do
    total = configured_int(:operational_disk_total_bytes)
    available = configured_int(:operational_disk_available_bytes)

    if total && available do
      %{
        path: data_dir,
        total_bytes: total,
        available_bytes: available,
        used_bytes: max(total - available, 0)
      }
    end
  end

  defp detected_disk_capacity(data_dir) do
    path = existing_parent(data_dir)

    case Ferricstore.Bitcask.NIF.disk_capacity(path) do
      {:ok, total, used, available} ->
        %{path: path, total_bytes: total, used_bytes: used, available_bytes: available}

      _ ->
        unknown_disk(path)
    end
  rescue
    _ -> unknown_disk(data_dir)
  end

  defp unknown_disk(path) do
    %{path: path, total_bytes: 0, used_bytes: 0, available_bytes: 0}
  end

  defp existing_parent(path) do
    expanded = Path.expand(path || ".")

    cond do
      Ferricstore.FS.exists?(expanded) ->
        expanded

      Path.dirname(expanded) == expanded ->
        expanded

      true ->
        existing_parent(Path.dirname(expanded))
    end
  end

  defp ratio(opts, opt_key, env_key, default) do
    case Keyword.get(opts, opt_key, Application.get_env(:ferricstore, env_key, default)) do
      value when is_number(value) and value > 0 and value < 1 -> value * 1.0
      _ -> default
    end
  end

  defp ratio_of(_value, 0), do: nil
  defp ratio_of(nil, _limit), do: nil
  defp ratio_of(value, limit) when limit > 0, do: value / limit

  defp bytes_thresholds(0, _ratios), do: %{warn: 0, pressure: 0, reject: 0, panic: 0}

  defp bytes_thresholds(limit, ratios) do
    %{
      warn: trunc(limit * ratios.warn),
      pressure: trunc(limit * ratios.pressure),
      reject: trunc(limit * ratios.reject),
      panic: trunc(limit * ratios.panic)
    }
  end

  defp positive_int(values) when is_list(values) do
    Enum.find_value(values, fn
      value when is_integer(value) and value > 0 -> value
      _ -> nil
    end)
  end

  defp positive_int(value1, value2, default) do
    positive_int([value1, value2, default])
  end

  defp configured_int(key) do
    case Application.get_env(:ferricstore, key) do
      value when is_integer(value) and value > 0 -> value
      _ -> nil
    end
  end

  defp safe_memory_limit do
    Ferricstore.MemoryGuard.detect_memory_limit()
  rescue
    _ -> nil
  catch
    _, _ -> nil
  end

  defp safe_rss_bytes do
    Ferricstore.MemoryGuard.process_rss_bytes()
  rescue
    _ -> nil
  catch
    _, _ -> nil
  end
end
