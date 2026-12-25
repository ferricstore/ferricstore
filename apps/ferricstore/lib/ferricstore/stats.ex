defmodule Ferricstore.Stats do
  @moduledoc """
  Tracks global server statistics using `:counters` for lock-free atomic increments.

  Maintains the following counters:

    * `total_connections_received` — number of TCP connections accepted since startup
    * `total_commands_processed` — number of commands dispatched since startup
    * `hot_reads` — number of reads served from the ETS hot cache
    * `cold_reads` — number of reads that fell through to Bitcask on disk

  Also stores the server start time and a random run ID (hex string) generated at
  startup.

  ## Hot/cold read tracking

  User-facing KV reads through `Router.get/1` are classified as either *hot*
  (served from ETS) or *cold* (required a Bitcask disk read). Flow, compound
  data-structure, and other internal storage keys are excluded so dashboard
  cache stats describe client KV access instead of background/index reads.
  Counts are tracked at two
  levels:

  1. **Global** — via atomic counters (slots 3 and 4), used for `INFO stats`.
  2. **Per-prefix** — via the `:ferricstore_hotness` ETS table, used by the
     `FERRICSTORE.HOTNESS` command. The prefix is the first colon-delimited
     component of the key, or `"_root"` when no colon is present.

  The per-prefix table is capped at `@max_tracked_prefixes` (1000). Once the
  cap is reached, new prefixes that would exceed it are bucketed under the
  `"_other"` pseudo-prefix to bound memory usage.

  ## Architecture

  Uses a single `:counters` reference with four slots for the hot-path
  counters. The start time and run ID are stored via `:persistent_term` for
  zero-cost reads from any process. The hotness ETS table is a public
  `:set` table allowing concurrent writers from any process.

  ## Usage

      Ferricstore.Stats.incr_connections()
      Ferricstore.Stats.incr_commands()
      Ferricstore.Stats.record_hot_read("user:42")
      Ferricstore.Stats.record_cold_read("user:42")
      Ferricstore.Stats.total_hot_reads()
      Ferricstore.Stats.total_cold_reads()
      Ferricstore.Stats.hotness_top(5)
  """

  use GenServer

  alias Ferricstore.Stats.HotnessWindow

  @counter_connections 1
  @counter_commands 2
  @counter_hot_reads 3
  @counter_cold_reads 4
  @counter_active_connections 5
  @counter_keyspace_hits 6
  @counter_keyspace_misses 7
  @counter_expired_keys 8
  @counter_evicted_keys 9
  @counter_keys_with_expiry 10

  @hotness_table :ferricstore_hotness
  @hotness_meta_table :ferricstore_hotness_meta
  @hotness_overflow_marker :overflow
  @hotness_overflow_prefix "_other"
  @max_tracked_prefixes 1000
  @max_named_prefixes @max_tracked_prefixes - 1
  @keyspace_hit_sample_acc {__MODULE__, :keyspace_hit_sample_acc}
  @keyspace_miss_sample_acc {__MODULE__, :keyspace_miss_sample_acc}
  @sample_epoch_key {__MODULE__, :sample_epoch}
  @cache_tracking_disabled {__MODULE__, :cache_tracking_disabled}

  # ---------------------------------------------------------------------------
  # Types
  # ---------------------------------------------------------------------------

  @typedoc "A prefix hotness entry: `{prefix, hot_count, cold_count, cold_pct}`."
  @type hotness_entry :: {binary(), non_neg_integer(), non_neg_integer(), float()}

  # ---------------------------------------------------------------------------
  # Public API
  # ---------------------------------------------------------------------------

  @doc "Starts the Stats process and initialises counters."
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @doc """
  Increments the total connections received counter by 1 and the active
  connection counter by 1.

  Also checks the current active connection count against `maxclients` and
  emits a `[:ferricstore, :connection, :threshold]` telemetry event when
  the count crosses the 80% or 95% thresholds.
  """
  @spec incr_connections() :: :ok
  def incr_connections do
    ref = FerricStore.Instance.get(:default).stats_counter
    :counters.add(ref, @counter_connections, 1)

    try do
      :counters.add(ref, @counter_active_connections, 1)
      check_connection_threshold()
    rescue
      ArgumentError -> :ok
    end

    :ok
  end

  @doc """
  Decrements the active connection counter by 1.

  Called when a connection closes. The total_connections counter is not
  decremented (it tracks lifetime connections accepted).
  """
  @spec decr_connections() :: :ok
  def decr_connections do
    try do
      :counters.add(
        FerricStore.Instance.get(:default).stats_counter,
        @counter_active_connections,
        -1
      )
    rescue
      ArgumentError -> :ok
    end

    :ok
  end

  @doc "Returns the current number of active connections."
  @spec active_connections() :: non_neg_integer()
  def active_connections do
    try do
      max(
        0,
        :counters.get(
          FerricStore.Instance.get(:default).stats_counter,
          @counter_active_connections
        )
      )
    rescue
      ArgumentError -> 0
    end
  end

  @doc "Increments the total commands processed counter by 1."
  @spec incr_commands() :: :ok
  def incr_commands do
    :counters.add(FerricStore.Instance.get(:default).stats_counter, @counter_commands, 1)
    :ok
  end

  @doc "Increments the total commands processed counter using a cached counter ref."
  @spec incr_commands(reference()) :: :ok
  def incr_commands(counter_ref) do
    :counters.add(counter_ref, @counter_commands, 1)
    :ok
  end

  @doc "Increments the total commands processed counter by N using a cached counter ref."
  @spec incr_commands_by(reference(), pos_integer()) :: :ok
  def incr_commands_by(counter_ref, n) do
    :counters.add(counter_ref, @counter_commands, n)
    :ok
  end

  @doc "Returns the total number of connections received since startup."
  @spec total_connections() :: non_neg_integer()
  def total_connections do
    counter_get(@counter_connections)
  end

  @doc "Returns the total number of commands processed since startup."
  @spec total_commands() :: non_neg_integer()
  def total_commands do
    counter_get(@counter_commands)
  end

  @doc "Increments the keyspace_hits counter by 1."
  @spec incr_keyspace_hits() :: :ok
  def incr_keyspace_hits do
    :counters.add(FerricStore.Instance.get(:default).stats_counter, @counter_keyspace_hits, 1)
    :ok
  end

  @doc "Increments the keyspace_hits counter using instance ctx."
  @spec incr_keyspace_hits(FerricStore.Instance.t()) :: :ok
  def incr_keyspace_hits(ctx) do
    :counters.add(ctx.stats_counter, @counter_keyspace_hits, 1)
    :ok
  end

  @doc "Increments the keyspace_hits counter using instance ctx."
  @spec incr_keyspace_hits(FerricStore.Instance.t(), non_neg_integer()) :: :ok
  def incr_keyspace_hits(_ctx, 0), do: :ok

  def incr_keyspace_hits(ctx, count) when is_integer(count) and count > 0 do
    :counters.add(ctx.stats_counter, @counter_keyspace_hits, count)
    :ok
  end

  @doc "Increments the keyspace_misses counter by 1."
  @spec incr_keyspace_misses() :: :ok
  def incr_keyspace_misses do
    :counters.add(FerricStore.Instance.get(:default).stats_counter, @counter_keyspace_misses, 1)
    :ok
  end

  @doc "Increments the keyspace_misses counter using instance ctx."
  @spec incr_keyspace_misses(FerricStore.Instance.t()) :: :ok
  def incr_keyspace_misses(ctx) do
    :counters.add(ctx.stats_counter, @counter_keyspace_misses, 1)
    :ok
  end

  @doc "Increments the keyspace_misses counter using instance ctx."
  @spec incr_keyspace_misses(FerricStore.Instance.t(), non_neg_integer()) :: :ok
  def incr_keyspace_misses(_ctx, 0), do: :ok

  def incr_keyspace_misses(ctx, count) when is_integer(count) and count > 0 do
    :counters.add(ctx.stats_counter, @counter_keyspace_misses, count)
    :ok
  end

  @doc """
  Samples keyspace misses using the instance read sample rate.

  This mirrors hot-read sampling so miss-heavy workloads do not perform one
  atomic counter write per failed lookup. `read_sample_rate <= 1` keeps exact
  accounting for tests and users who explicitly disable sampling.
  """
  @spec sample_keyspace_misses(FerricStore.Instance.t(), non_neg_integer()) :: :ok
  def sample_keyspace_misses(ctx, count \\ 1)

  def sample_keyspace_misses(_ctx, 0), do: :ok

  def sample_keyspace_misses(ctx, count) when is_integer(count) and count > 0 do
    if cache_tracking_enabled?() do
      do_sample_keyspace_misses(ctx, count)
    else
      :ok
    end
  end

  @doc false
  @spec sample_keyspace_misses_for_key(FerricStore.Instance.t(), binary(), non_neg_integer()) ::
          :ok
  def sample_keyspace_misses_for_key(ctx, key, count \\ 1)

  def sample_keyspace_misses_for_key(_ctx, _key, 0), do: :ok

  def sample_keyspace_misses_for_key(ctx, key, count)
      when is_binary(key) and is_integer(count) and count > 0 do
    if track_cache_stats?(key) do
      do_sample_keyspace_misses(ctx, count)
    else
      :ok
    end
  end

  @doc """
  Samples keyspace hits using the instance read sample rate.

  Returns the sampled count written to the global counter. Router uses that
  return value to run LFU/hotness updates only when a sample is actually
  flushed. This avoids a PRNG call and a global counter write on every hot GET.
  """
  @spec sample_keyspace_hits(FerricStore.Instance.t(), non_neg_integer()) :: non_neg_integer()
  def sample_keyspace_hits(ctx, count \\ 1)

  def sample_keyspace_hits(_ctx, 0), do: 0

  def sample_keyspace_hits(ctx, count) when is_integer(count) and count > 0 do
    if cache_tracking_enabled?() do
      do_sample_keyspace_hits(ctx, count)
    else
      0
    end
  end

  @doc false
  @spec sample_keyspace_hits_for_key(FerricStore.Instance.t(), binary(), non_neg_integer()) ::
          non_neg_integer()
  def sample_keyspace_hits_for_key(ctx, key, count \\ 1)

  def sample_keyspace_hits_for_key(_ctx, _key, 0), do: 0

  def sample_keyspace_hits_for_key(ctx, key, count)
      when is_binary(key) and is_integer(count) and count > 0 do
    if track_cache_stats?(key) do
      do_sample_keyspace_hits(ctx, count)
    else
      0
    end
  end

  @doc false
  @spec with_cache_tracking_disabled((-> result)) :: result when result: var
  def with_cache_tracking_disabled(fun) when is_function(fun, 0) do
    previous = Process.get(@cache_tracking_disabled, false)
    Process.put(@cache_tracking_disabled, true)

    try do
      fun.()
    after
      if previous do
        Process.put(@cache_tracking_disabled, true)
      else
        Process.delete(@cache_tracking_disabled)
      end
    end
  end

  @doc false
  @spec cache_tracking_enabled?() :: boolean()
  def cache_tracking_enabled? do
    Process.get(@cache_tracking_disabled, false) != true
  end

  @doc false
  @spec cache_tracking_key?(term()) :: boolean()
  def cache_tracking_key?(key) when is_binary(key) do
    not flow_internal_key?(key) and not compound_internal_key?(key)
  end

  def cache_tracking_key?(_key), do: false

  @doc false
  @spec start_keyspace_hit_batch(FerricStore.Instance.t(), non_neg_integer()) ::
          {:exact, non_neg_integer()}
          | {:sampled_no_touch, pos_integer(), non_neg_integer(), non_neg_integer()}
          | {:sampled_touch, pos_integer(), non_neg_integer(), non_neg_integer(), pos_integer()}
  def start_keyspace_hit_batch(ctx, max_hits) when is_integer(max_hits) and max_hits >= 0 do
    if cache_tracking_enabled?() do
      rate = ctx.read_sample_rate

      if rate <= 1 do
        {:exact, 0}
      else
        key = {@keyspace_hit_sample_acc, ctx.stats_counter}
        {_epoch, previous} = sample_remainder(key)
        next_sample_offset = rate - previous

        if max_hits < next_sample_offset do
          {:sampled_no_touch, rate, previous, 0}
        else
          {:sampled_touch, rate, previous, 0, next_sample_offset}
        end
      end
    else
      {:exact, 0}
    end
  end

  @doc false
  @spec finish_keyspace_hit_batch(
          FerricStore.Instance.t(),
          {:exact, non_neg_integer()}
          | {:sampled_no_touch, pos_integer(), non_neg_integer(), non_neg_integer()}
          | {:sampled_touch, pos_integer(), non_neg_integer(), non_neg_integer(), pos_integer()}
        ) :: :ok
  def finish_keyspace_hit_batch(_ctx, {:exact, 0}), do: :ok

  def finish_keyspace_hit_batch(ctx, {:exact, count}) do
    incr_keyspace_hits(ctx, count)
  end

  def finish_keyspace_hit_batch(ctx, {:sampled_no_touch, rate, _previous, count}) do
    key = {@keyspace_hit_sample_acc, ctx.stats_counter}
    {epoch, current_previous} = sample_remainder(key)
    Process.put(key, {epoch, rem(current_previous + count, rate)})
    :ok
  end

  def finish_keyspace_hit_batch(
        ctx,
        {:sampled_touch, rate, _previous, count, _next_sample_offset}
      ) do
    key = {@keyspace_hit_sample_acc, ctx.stats_counter}
    {epoch, current_previous} = sample_remainder(key)
    sampled = div(current_previous + count, rate)

    if sampled > 0 do
      incr_keyspace_hits(ctx, sampled)
    end

    Process.put(key, {epoch, rem(current_previous + count, rate)})
    :ok
  end

  @doc "Returns the total number of successful key lookups since startup."
  @spec keyspace_hits() :: non_neg_integer()
  def keyspace_hits, do: counter_get(@counter_keyspace_hits)
  @doc "Returns keyspace hits using instance ctx."
  @spec keyspace_hits(FerricStore.Instance.t()) :: non_neg_integer()
  def keyspace_hits(ctx), do: :counters.get(ctx.stats_counter, @counter_keyspace_hits)
  @doc "Returns the total number of failed key lookups since startup."
  @spec keyspace_misses() :: non_neg_integer()
  def keyspace_misses, do: counter_get(@counter_keyspace_misses)
  @doc "Returns keyspace misses using instance ctx."
  @spec keyspace_misses(FerricStore.Instance.t()) :: non_neg_integer()
  def keyspace_misses(ctx), do: :counters.get(ctx.stats_counter, @counter_keyspace_misses)
  @doc "Increments the expired_keys counter by `count`."
  @spec incr_expired_keys(non_neg_integer()) :: :ok
  def incr_expired_keys(0), do: :ok

  def incr_expired_keys(count) when is_integer(count) and count > 0 do
    :counters.add(FerricStore.Instance.get(:default).stats_counter, @counter_expired_keys, count)
    :ok
  end

  @doc "Increments the expired_keys counter using instance ctx."
  @spec incr_expired_keys(FerricStore.Instance.t(), non_neg_integer()) :: :ok
  def incr_expired_keys(_ctx, 0), do: :ok

  def incr_expired_keys(ctx, count) when is_integer(count) and count > 0 do
    :counters.add(ctx.stats_counter, @counter_expired_keys, count)
    :ok
  end

  @doc "Increments the evicted_keys counter by `count`."
  @spec incr_evicted_keys(non_neg_integer()) :: :ok
  def incr_evicted_keys(0), do: :ok

  def incr_evicted_keys(count) when is_integer(count) and count > 0 do
    :counters.add(FerricStore.Instance.get(:default).stats_counter, @counter_evicted_keys, count)
    :ok
  end

  @doc "Increments the evicted_keys counter using instance ctx."
  @spec incr_evicted_keys(FerricStore.Instance.t(), non_neg_integer()) :: :ok
  def incr_evicted_keys(_ctx, 0), do: :ok

  def incr_evicted_keys(ctx, count) when is_integer(count) and count > 0 do
    :counters.add(ctx.stats_counter, @counter_evicted_keys, count)
    :ok
  end

  @doc "Returns expired keys count."
  @spec expired_keys() :: non_neg_integer()
  def expired_keys, do: counter_get(@counter_expired_keys)
  @doc "Returns evicted keys count."
  @spec evicted_keys() :: non_neg_integer()
  def evicted_keys, do: counter_get(@counter_evicted_keys)
  @doc "Returns evicted keys count using instance ctx."
  @spec evicted_keys(FerricStore.Instance.t()) :: non_neg_integer()
  def evicted_keys(ctx), do: :counters.get(ctx.stats_counter, @counter_evicted_keys)
  @doc "Returns expired keys count using instance ctx."
  @spec expired_keys(FerricStore.Instance.t()) :: non_neg_integer()
  def expired_keys(ctx) when is_map(ctx),
    do: :counters.get(ctx.stats_counter, @counter_expired_keys)

  @doc "Increments the keys_with_expiry counter (key gained a TTL)."
  @spec incr_keys_with_expiry() :: :ok
  def incr_keys_with_expiry do
    :counters.add(FerricStore.Instance.get(:default).stats_counter, @counter_keys_with_expiry, 1)
    :ok
  end

  @doc "Decrements the keys_with_expiry counter (key lost TTL or was deleted)."
  @spec decr_keys_with_expiry() :: :ok
  def decr_keys_with_expiry do
    ref = FerricStore.Instance.get(:default).stats_counter
    current = :counters.get(ref, @counter_keys_with_expiry)
    if current > 0, do: :counters.add(ref, @counter_keys_with_expiry, -1)
    :ok
  end

  @doc "Returns the number of keys that currently have a TTL set."
  @spec keys_with_expiry() :: non_neg_integer()
  def keys_with_expiry, do: max(0, counter_get(@counter_keys_with_expiry))

  @doc """
  Records a hot read (ETS cache hit) for the given key.

  Increments both the global hot-read counter and the per-prefix hot counter
  in the hotness ETS table.

  ## Parameters

    * `key` — the key that was read from ETS
  """
  @spec record_hot_read(binary()) :: :ok
  def record_hot_read(key) when is_binary(key) do
    if track_cache_stats?(key) do
      :counters.add(FerricStore.Instance.get(:default).stats_counter, @counter_hot_reads, 1)
      prefix = extract_prefix(key)
      resolved = resolve_prefix(prefix)
      update_hotness(resolved, :hot)
    end

    :ok
  end

  @doc "Records a hot read using instance ctx."
  @spec record_hot_read(FerricStore.Instance.t(), binary()) :: :ok
  def record_hot_read(ctx, key) when is_binary(key) do
    if track_cache_stats?(key) do
      :counters.add(ctx.stats_counter, @counter_hot_reads, 1)
      prefix = extract_prefix(key)
      resolved = resolve_prefix(prefix)
      update_hotness(resolved, :hot)
    end

    :ok
  end

  @doc """
  Records a cold read (Bitcask disk fallback) for the given key.

  Increments both the global cold-read counter and the per-prefix cold counter
  in the hotness ETS table.

  ## Parameters

    * `key` — the key that required a Bitcask read
  """
  @spec record_cold_read(binary()) :: :ok
  def record_cold_read(key) when is_binary(key) do
    if track_cache_stats?(key) do
      :counters.add(FerricStore.Instance.get(:default).stats_counter, @counter_cold_reads, 1)
      prefix = extract_prefix(key)
      resolved = resolve_prefix(prefix)
      update_hotness(resolved, :cold)
    end

    :ok
  end

  @doc "Records a cold read using instance ctx."
  @spec record_cold_read(FerricStore.Instance.t(), binary()) :: :ok
  def record_cold_read(ctx, key) when is_binary(key) do
    if track_cache_stats?(key) do
      :counters.add(ctx.stats_counter, @counter_cold_reads, 1)
      prefix = extract_prefix(key)
      resolved = resolve_prefix(prefix)
      update_hotness(resolved, :cold)
    end

    :ok
  end

  @doc "Returns the total number of hot reads (ETS cache hits) since startup."
  @spec total_hot_reads() :: non_neg_integer()
  def total_hot_reads, do: counter_get(@counter_hot_reads)
  @spec total_hot_reads(FerricStore.Instance.t()) :: non_neg_integer()
  def total_hot_reads(ctx), do: :counters.get(ctx.stats_counter, @counter_hot_reads)

  @doc "Returns the total number of cold reads (Bitcask fallbacks) since startup."
  @spec total_cold_reads() :: non_neg_integer()
  def total_cold_reads, do: counter_get(@counter_cold_reads)
  @spec total_cold_reads(FerricStore.Instance.t()) :: non_neg_integer()
  def total_cold_reads(ctx), do: :counters.get(ctx.stats_counter, @counter_cold_reads)

  @doc """
  Returns the hot read percentage as a float between 0.0 and 100.0.

  Returns 0.0 when no reads have been recorded.
  """
  @spec hot_read_pct() :: float()
  def hot_read_pct do
    hot = total_hot_reads()
    cold = total_cold_reads()
    total = hot + cold

    if total == 0 do
      0.0
    else
      Float.round(hot / total * 100.0, 2)
    end
  end

  @doc """
  Returns approximate cold reads per second since server startup.

  Uses `uptime_seconds/0` as the denominator. Returns 0.0 when uptime is 0.
  """
  @spec cold_reads_per_second() :: float()
  def cold_reads_per_second do
    uptime = uptime_seconds()

    if uptime == 0 do
      0.0
    else
      Float.round(total_cold_reads() / uptime, 2)
    end
  end

  @doc """
  Returns the top `n` prefixes sorted by cold read count (descending).

  Each entry is a tuple `{prefix, hot_count, cold_count, cold_pct}` where
  `cold_pct` is the percentage of reads for that prefix that were cold.

  ## Parameters

    * `n` — maximum number of entries to return (default: 10)

  ## Examples

      iex> Ferricstore.Stats.hotness_top(5)
      [{"user", 1000, 50, 4.76}, {"session", 500, 200, 28.57}]
  """
  @spec hotness_top(pos_integer()) :: [hotness_entry()]
  def hotness_top(n \\ 10) do
    top_entries(:ets.tab2list(@hotness_table), n)
  rescue
    ArgumentError -> []
  end

  @doc """
  Returns the reads of about the last `seconds`: in all, and of the top `n`
  prefixes as `hotness_top/1` does.

  `seconds` in the answer is the time the counts really span. It is up to ten
  seconds more than asked for (a minute more for windows over two minutes), and
  less when the counters started later or for a window over an hour.

  ## Examples

      iex> Ferricstore.Stats.hotness_window(60, 5)
      %{seconds: 64, hot_reads: 1200, cold_reads: 45, top: [{"user", 1000, 40, 3.85}]}
  """
  @spec hotness_window(pos_integer(), pos_integer()) :: %{
          seconds: non_neg_integer(),
          hot_reads: non_neg_integer(),
          cold_reads: non_neg_integer(),
          top: [hotness_entry()]
        }
  def hotness_window(seconds, n \\ 10) when is_integer(seconds) and seconds > 0 do
    {span_ms, {hot, cold, prefixes}} =
      GenServer.call(__MODULE__, {:hotness_window, seconds * 1_000})

    entries = for {prefix, {hot, cold}} <- prefixes, do: {prefix, hot, cold}

    %{
      seconds: div(span_ms, 1_000),
      hot_reads: hot,
      cold_reads: cold,
      top: top_entries(entries, n)
    }
  end

  defp top_entries(entries, n) do
    entries
    |> Enum.map(fn {prefix, hot, cold} ->
      total = hot + cold
      pct = if total == 0, do: 0.0, else: Float.round(cold / total * 100.0, 2)
      {prefix, hot, cold, pct}
    end)
    |> Enum.sort_by(fn {_prefix, _hot, cold, _pct} -> cold end, :desc)
    |> Enum.take(n)
  end

  @doc "Returns the observed counters for one prefix, or nil when it is not tracked."
  @spec hotness_for_prefix(binary()) :: {non_neg_integer(), non_neg_integer()} | nil
  def hotness_for_prefix(prefix) when is_binary(prefix) do
    case :ets.lookup(@hotness_table, prefix) do
      [{^prefix, hot, cold}] -> {hot, cold}
      [] -> nil
    end
  rescue
    ArgumentError -> nil
  end

  @doc """
  Resets all hotness counters (both global and per-prefix).

  `CONFIG RESETSTAT` does this too, with all other counters (`reset/0`).
  """
  @spec reset_hotness() :: :ok
  def reset_hotness do
    :counters.put(FerricStore.Instance.get(:default).stats_counter, @counter_hot_reads, 0)
    :counters.put(FerricStore.Instance.get(:default).stats_counter, @counter_cold_reads, 0)

    reset_hotness_table()

    :ok
  end

  @doc "Returns the server uptime in seconds."
  @spec uptime_seconds() :: non_neg_integer()
  def uptime_seconds do
    case :persistent_term.get({__MODULE__, :start_time}, nil) do
      nil -> 0
      start -> div(System.monotonic_time(:millisecond) - start, 1000)
    end
  end

  @doc "Returns the random hex run ID generated at startup."
  @spec run_id() :: binary()
  def run_id do
    :persistent_term.get({__MODULE__, :run_id}, String.duplicate("0", 40))
  end

  @doc "Returns the server start time as a monotonic millisecond timestamp."
  @spec start_time() :: integer()
  def start_time do
    :persistent_term.get({__MODULE__, :start_time}, System.monotonic_time(:millisecond))
  end

  @doc """
  Resets all Stats counters to zero: connections, commands, hot reads,
  and cold reads.

  Also clears the per-prefix hotness table. The run ID and start time
  are **not** reset.

  Used by `CONFIG RESETSTAT` to clear accumulated statistics.
  """
  @spec reset() :: :ok
  def reset do
    bump_sample_epoch()
    ref = FerricStore.Instance.get(:default).stats_counter
    :counters.put(ref, @counter_connections, 0)
    :counters.put(ref, @counter_commands, 0)
    :counters.put(ref, @counter_hot_reads, 0)
    :counters.put(ref, @counter_cold_reads, 0)
    :counters.put(ref, @counter_keyspace_hits, 0)
    :counters.put(ref, @counter_keyspace_misses, 0)
    :counters.put(ref, @counter_expired_keys, 0)
    :counters.put(ref, @counter_evicted_keys, 0)

    reset_hotness_table()

    :ok
  end

  @doc """
  Extracts the prefix from a key by splitting on the first colon.

  Returns the portion before the first `":"`, or `"_root"` when the key
  contains no colon.

  ## Examples

      iex> Ferricstore.Stats.extract_prefix("user:42")
      "user"

      iex> Ferricstore.Stats.extract_prefix("plain_key")
      "_root"

      iex> Ferricstore.Stats.extract_prefix("a:b:c")
      "a"
  """
  @spec extract_prefix(binary()) :: binary()
  def extract_prefix(key) when is_binary(key) do
    case :binary.split(key, ":") do
      [^key] -> "_root"
      [prefix, _rest] -> prefix
    end
  end

  # ---------------------------------------------------------------------------
  # GenServer callbacks
  # ---------------------------------------------------------------------------

  @impl true
  def init(_opts) do
    # Use the counter ref from the :default Instance (built before Stats starts).
    # No separate counter — Stats and Instance share the same ref.
    _ref = FerricStore.Instance.get(:default).stats_counter
    run_id = :crypto.strong_rand_bytes(20) |> Base.encode16(case: :lower)
    start_time = System.monotonic_time(:millisecond)

    # run_id and start_time are server-level metadata, not per-instance
    :persistent_term.put({__MODULE__, :run_id}, run_id)
    :persistent_term.put({__MODULE__, :start_time}, start_time)
    :persistent_term.put(@sample_epoch_key, :atomics.new(1, signed: false))

    # Create the per-prefix hotness table if it does not already exist.
    # The table is :public so any process (Router, Shard) can write to it
    # without going through this GenServer.
    case :ets.whereis(@hotness_table) do
      :undefined ->
        :ets.new(@hotness_table, [
          :set,
          :public,
          :named_table,
          {:read_concurrency, true},
          {:write_concurrency, :auto},
          {:decentralized_counters, true}
        ])

      _ref ->
        :ets.delete_all_objects(@hotness_table)
    end

    case :ets.whereis(@hotness_meta_table) do
      :undefined ->
        :ets.new(@hotness_meta_table, [
          :set,
          :protected,
          :named_table,
          {:read_concurrency, true}
        ])

      _ref ->
        :ets.delete_all_objects(@hotness_meta_table)
    end

    sample_hotness_later()
    {:ok, %{hotness_slots: 0, hotness_window: HotnessWindow.new(start_time)}}
  end

  @impl true
  def handle_info(:sample_hotness, state) do
    sample_hotness_later()
    now_ms = System.monotonic_time(:millisecond)
    {:noreply, update_in(state.hotness_window, &HotnessWindow.sample(&1, now_ms, hotness()))}
  end

  def handle_info(_message, state), do: {:noreply, state}

  @impl true
  def handle_call({:resolve_hotness_prefix, prefix}, _from, state) do
    case :ets.lookup(@hotness_table, prefix) do
      [{^prefix, _, _}] ->
        {:reply, prefix, state}

      [] when state.hotness_slots < @max_named_prefixes ->
        detached_prefix = :binary.copy(prefix)

        if :ets.insert_new(@hotness_table, {detached_prefix, 0, 0}) do
          {:reply, detached_prefix, %{state | hotness_slots: state.hotness_slots + 1}}
        else
          {:reply, prefix, state}
        end

      [] ->
        ensure_overflow_bucket()
        {:reply, @hotness_overflow_prefix, state}
    end
  end

  @impl true
  def handle_call(:reset_hotness_table, _from, state) do
    :ets.delete_all_objects(@hotness_table)
    :ets.delete_all_objects(@hotness_meta_table)
    window = HotnessWindow.new(System.monotonic_time(:millisecond))
    {:reply, :ok, %{state | hotness_slots: 0, hotness_window: window}}
  end

  @impl true
  def handle_call({:hotness_window, window_ms}, _from, state) do
    now_ms = System.monotonic_time(:millisecond)
    {:reply, HotnessWindow.last(state.hotness_window, now_ms, window_ms, hotness()), state}
  end

  # ---------------------------------------------------------------------------
  # Private
  # ---------------------------------------------------------------------------

  defp sample_hotness_later,
    do: Process.send_after(self(), :sample_hotness, HotnessWindow.interval_ms())

  defp hotness do
    prefixes =
      for {prefix, hot, cold} <- :ets.tab2list(@hotness_table),
          into: %{},
          do: {prefix, {hot, cold}}

    {total_hot_reads(), total_cold_reads(), prefixes}
  end

  defp counter_get(index) do
    :counters.get(FerricStore.Instance.get(:default).stats_counter, index)
  rescue
    ArgumentError -> 0
  end

  defp track_cache_stats?(key) when is_binary(key) do
    cache_tracking_enabled?() and cache_tracking_key?(key)
  end

  defp do_sample_keyspace_misses(ctx, count) do
    rate = ctx.read_sample_rate

    if rate <= 1 do
      incr_keyspace_misses(ctx, count)
    else
      key = {@keyspace_miss_sample_acc, ctx.stats_counter}
      {epoch, previous} = sample_remainder(key)
      total = previous + count
      sampled = div(total, rate)
      remainder = rem(total, rate)

      if sampled > 0 do
        incr_keyspace_misses(ctx, sampled)
      end

      Process.put(key, {epoch, remainder})
      :ok
    end
  end

  defp do_sample_keyspace_hits(ctx, count) do
    rate = ctx.read_sample_rate

    if rate <= 1 do
      incr_keyspace_hits(ctx, count)
      count
    else
      key = {@keyspace_hit_sample_acc, ctx.stats_counter}
      {epoch, previous} = sample_remainder(key)
      total = previous + count
      sampled = div(total, rate)
      remainder = rem(total, rate)

      if sampled > 0 do
        incr_keyspace_hits(ctx, sampled)
      end

      Process.put(key, {epoch, remainder})
      sampled
    end
  end

  defp sample_remainder(key) do
    epoch = sample_epoch()

    case Process.get(key) do
      {^epoch, remainder} when is_integer(remainder) and remainder >= 0 ->
        {epoch, remainder}

      _stale_or_missing ->
        Process.put(key, {epoch, 0})
        {epoch, 0}
    end
  end

  defp sample_epoch do
    case :persistent_term.get(@sample_epoch_key, nil) do
      nil -> 0
      epoch_ref -> :atomics.get(epoch_ref, 1)
    end
  rescue
    ArgumentError -> 0
  end

  defp bump_sample_epoch do
    case :persistent_term.get(@sample_epoch_key, nil) do
      nil -> :ok
      epoch_ref -> :atomics.add(epoch_ref, 1, 1)
    end
  rescue
    ArgumentError -> :ok
  end

  defp flow_internal_key?(<<"f:{", _rest::binary>>), do: true
  defp flow_internal_key?(_key), do: false

  defp compound_internal_key?(<<"XG:", _rest::binary>>), do: true
  defp compound_internal_key?(<<"XP:", _rest::binary>>), do: true
  defp compound_internal_key?(<<"XC:", _rest::binary>>), do: true

  defp compound_internal_key?(key) do
    Ferricstore.Store.CompoundKey.internal_key?(key)
  end

  # Resolves the prefix to track. Known prefixes stay on the direct ETS path;
  # only first-prefix allocation is serialized with reset through the owner.
  @spec resolve_prefix(binary()) :: binary()
  defp resolve_prefix(prefix) do
    try do
      case :ets.lookup(@hotness_table, prefix) do
        [{^prefix, _, _}] ->
          prefix

        [] ->
          if overflow_active?() do
            @hotness_overflow_prefix
          else
            GenServer.call(__MODULE__, {:resolve_hotness_prefix, prefix})
          end
      end
    rescue
      ArgumentError -> @hotness_overflow_prefix
    catch
      :exit, _reason -> @hotness_overflow_prefix
    end
  end

  defp reset_hotness_table do
    case Process.whereis(__MODULE__) do
      nil ->
        try do
          :ets.delete_all_objects(@hotness_table)
          :ets.delete_all_objects(@hotness_meta_table)
        rescue
          ArgumentError -> :ok
        end

      pid when pid == self() ->
        :ets.delete_all_objects(@hotness_table)
        :ets.delete_all_objects(@hotness_meta_table)

      _pid ->
        GenServer.call(__MODULE__, :reset_hotness_table)
    end
  end

  # Atomically increments either the hot or cold counter for a prefix.
  # Named rows are allocated only by the Stats owner. Avoid upserting them so a
  # reset racing with a caller's resolve step cannot recreate an unowned row.
  # The shared overflow bucket is also the fallback when the owner is
  # unreachable, so it may be created here rather than dropping the read.
  @spec update_hotness(binary(), :hot | :cold) :: :ok
  defp update_hotness(@hotness_overflow_prefix = prefix, kind) do
    position = if kind == :hot, do: 2, else: 3

    try do
      :ets.update_counter(@hotness_table, prefix, {position, 1}, {prefix, 0, 0})
    rescue
      ArgumentError -> :ok
    end

    :ok
  end

  defp update_hotness(prefix, :hot) do
    try do
      :ets.update_counter(@hotness_table, prefix, {2, 1})
    rescue
      ArgumentError -> :ok
    end

    :ok
  end

  defp update_hotness(prefix, :cold) do
    try do
      :ets.update_counter(@hotness_table, prefix, {3, 1})
    rescue
      ArgumentError -> :ok
    end

    :ok
  end

  defp overflow_active? do
    :ets.member(@hotness_meta_table, @hotness_overflow_marker)
  rescue
    ArgumentError -> false
  end

  defp ensure_overflow_bucket do
    case :ets.insert_new(@hotness_table, {@hotness_overflow_prefix, 0, 0}) do
      true ->
        :ets.insert(@hotness_meta_table, {@hotness_overflow_marker, true})

      false ->
        case :ets.lookup(@hotness_table, @hotness_overflow_prefix) do
          [{@hotness_overflow_prefix, _, _}] ->
            :ets.insert(@hotness_meta_table, {@hotness_overflow_marker, true})

          [] ->
            :ok
        end
    end
  rescue
    ArgumentError -> :ok
  end

  # Checks if the current active connection count crosses the 80% or 95%
  # thresholds of maxclients and emits a telemetry event if so.
  # Uses the atomic counter for a lock-free, non-blocking check.
  @connection_warn_threshold 0.80
  @connection_critical_threshold 0.95

  defp check_connection_threshold do
    maxclients = Application.get_env(:ferricstore, :maxclients, 10_000)
    active = active_connections()
    ratio = if maxclients > 0, do: active / maxclients, else: 0.0

    cond do
      ratio >= @connection_critical_threshold ->
        :telemetry.execute(
          [:ferricstore, :connection, :threshold],
          %{active: active, max: maxclients, ratio: ratio},
          %{level: :critical}
        )

      ratio >= @connection_warn_threshold ->
        :telemetry.execute(
          [:ferricstore, :connection, :threshold],
          %{active: active, max: maxclients, ratio: ratio},
          %{level: :warning}
        )

      true ->
        :ok
    end
  end
end
