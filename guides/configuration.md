# Configuration Reference

FerricStore can be configured through Elixir config files, environment variables, and selected runtime `CONFIG SET` commands.

Use this guide to answer:

- how to choose server vs embedded mode;
- how to set data directories, shards, memory, TLS, and clustering;
- which settings are safe production defaults;
- which runtime settings can be changed without restart.

> **Mode applicability.** Each option is tagged with its scope:
>
> - **Both** — applies to standalone and embedded mode
> - **Standalone only** — ignored in embedded mode (no TCP listener, no connections)
> - **Embedded only** — only relevant when running as an in-process library

## Mode

| Option | Type | Default | Applies to | Description |
|--------|------|---------|------------|-------------|
| `:mode` | `:standalone \| :embedded` | `:standalone` | Both | Operational mode. `:standalone` starts TCP/TLS listeners and HTTP health endpoint. `:embedded` starts only the core engine. |

```elixir
config :ferricstore, :mode, :embedded
```

## Network

*Standalone only — these options are ignored in embedded mode.*

| Option | Type | Default | Applies to | Description |
|--------|------|---------|------------|-------------|
| `:native_port` | `integer` | `6388` | Standalone only | TCP port for the Ferric native protocol listener. Use `0` for an OS-assigned ephemeral port (useful in tests). |
| `:health_port` | `integer` | `4000` | Standalone only | Legacy combined dashboard, metrics, and health HTTP port. Use `0` for ephemeral. |
| `:health_probe_port` | `integer` | `4001` | Standalone only | Isolated liveness/readiness port recommended for orchestrators. Use `0` for ephemeral. |
| `:socket_active_mode` | `:once \| true \| integer` | `true` | Standalone only | TCP socket active mode. `:once` reads one message at a time (back-pressure friendly). `true` pushes all data without flow control (highest throughput). An integer N reads N messages then switches to passive. |

The TCP listener also sets the following socket options (not configurable at runtime):

| Socket Option | Value | Description |
|---------------|-------|-------------|
| `nodelay` | `true` | Disable Nagle's algorithm for low-latency responses |
| `recbuf` | `65_536` | Receive buffer size (64 KB) |
| `sndbuf` | `65_536` | Send buffer size (64 KB) |
| `backlog` | `1024` | TCP listen backlog |
| `keepalive` | `true` | Enable TCP keepalive to detect dead connections |

```elixir
config :ferricstore, :native_port, 6388
config :ferricstore, :health_port, 4000
config :ferricstore, :health_probe_port, 4001
```

## Storage

> See [Architecture Guide — Three-Tier Storage](architecture.md#three-tier-storage)
> for how ETS, Bitcask, and mmap work together.

| Option | Type | Default | Applies to | Description |
|--------|------|---------|------------|-------------|
| `:data_dir` | `string` | `"data"` | Both | Root directory for Bitcask data files, WARaft segment logs, mmap structures, and hint files. Each shard gets a subdirectory. |
| `:data_format` | `1` or `2` | `2` | Both | On-disk format for a **new** data directory; an existing directory keeps the format it records in its `data_format` file, and a contradicting setting stops the boot. See [Data Formats](deployment.md#data-formats). |
| `:shard_count` | `integer` | `0` (auto) | Both | Number of shards. `0` = auto-detect via `System.schedulers_online()`. Each shard is a separate ETS table, Bitcask directory, and WARaft partition. More shards = more write parallelism but more file descriptors. Set at startup. |
| `:hot_cache_max_value_size` | `integer` | `65_536` | Both | Maximum value size (bytes) stored in ETS hot cache. Values larger than this are stored as `nil` in ETS and read from Bitcask on access. Prevents large binaries from being copied on every ETS lookup. |
| `:blob_side_channel_threshold_bytes` | `integer` | `262_144` | Both | Values at or above this size are stored in per-shard append blob segments with a small Bitcask reference. `0` disables the blob side channel. |
| `:blob_gc_sweeper_enabled` | `boolean` | `true` | Both | Enables automatic conservative cleanup of stale metadata tmp files and append segments with no live refs. Partial segment compaction is a separate maintenance path. |
| `:blob_gc_sweeper_initial_delay_ms` | `integer` | `60_000` | Both | Delay before the first automatic blob GC sweep. |
| `:blob_gc_sweeper_interval_ms` | `integer` | `600_000` | Both | Interval between automatic blob GC sweeps. Each tick first checks storage stats and skips the keydir scan when no blob segments or metadata tmp files exist. |
| `:max_active_file_size` | `integer` | `8_589_934_592` | Both | Maximum Bitcask active file size before rotation. Larger defaults reduce high-throughput rollover tail latency; lower this if reclaim granularity is more important than p99 write latency. |

```elixir
config :ferricstore, :data_dir, "data"
config :ferricstore, :shard_count, 0  # 0 = auto-detect from CPU cores
config :ferricstore, :hot_cache_max_value_size, 65_536
config :ferricstore, :blob_side_channel_threshold_bytes, 256 * 1024
config :ferricstore, :blob_gc_sweeper_enabled, true
config :ferricstore, :blob_gc_sweeper_interval_ms, 600_000
config :ferricstore, :max_active_file_size, 8 * 1024 * 1024 * 1024
```

## Supervisor

| Option | Type | Default | Applies to | Description |
|--------|------|---------|------------|-------------|
| `:supervisor_max_restarts` | `{integer, integer}` | `{20, 10}` | Both | `{max_restarts, max_seconds}` for the shard supervisor. Controls how many shard restarts are allowed within the time window before the supervisor itself shuts down. Increase for test suites that deliberately kill shards. |

```elixir
# Production default: 20 restarts in 10 seconds
config :ferricstore, :supervisor_max_restarts, {20, 10}

# Test config: generous budget for shard-kill tests
config :ferricstore, :supervisor_max_restarts, {1000, 60}
```

## Flow Scheduler

The built-in scheduler is enabled by default in standalone and embedded mode.
It claims durable schedule records through the same Raft-owned lease and
fencing path used by other Flow work. Disabling the runner does not delete or
pause schedules; it only stops automatic due execution until a runner is
enabled again or an explicit `FLOW.SCHEDULE.FIRE_DUE` caller takes ownership.

| Option | Type | Default | Applies to | Description |
|--------|------|---------|------------|-------------|
| `:flow_scheduler_enabled` | `boolean` | `true` | Both | Starts automatic due execution. Set `false` only for tests or a deployment with one intentionally managed custom runner. Invalid runtime values fail closed instead of starting an unintended runner. |
| `:flow_scheduler_limit` | positive `integer` | `100` | Both | Maximum due schedules claimed per scheduler pass, capped by `:flow_max_claim_limit` (default `1_000`). This bounds command work; catch-up within each interval schedule remains O(1). |
| `:flow_scheduler_initial_delay_ms` | non-negative `integer` | `2_000` | Both | Delay after application startup before the first due pass. Durable overdue intervals are bounded by their catch-up policy. |
| `:flow_scheduler_error_sleep_ms` | non-negative `integer` | `1_000` | Both | Delay before retrying after an idle or failed pass. |

```elixir
config :ferricstore,
  flow_scheduler_enabled: true,
  flow_scheduler_limit: 100,
  flow_scheduler_initial_delay_ms: 2_000,
  flow_scheduler_error_sleep_ms: 1_000
```

These are startup/application settings, not `CONFIG SET` parameters. See
[Flow Schedules](../docs/flow-schedules.md) for schedule and recovery behavior.

## Memory Management

| Option | Type | Default | Applies to | Description |
|--------|------|---------|------------|-------------|
| `:max_memory_bytes` | `integer` | `nil` | Both | Maximum total ETS memory budget in bytes. When unset, no memory limit is enforced. |
| `:eviction_policy` | `atom` | `:volatile_lru` | Both | Eviction policy when memory limit is reached. See policies below. |
| `:memory_guard_interval_ms` | `integer` | `100` | Both | How often (ms) MemoryGuard checks memory pressure. |
| `:keydir_max_ram` | `integer` | `268_435_456` | Both | Maximum RAM for ETS keydir metadata in bytes (default: 256 MB). |
| `:hot_cache_max_ram` | `integer` | derived | Both | Maximum RAM for hot cache values. Default: `max_memory_bytes - keydir_max_ram`, minimum 64 MB. |
| `:hot_cache_min_ram` | `integer` | `67_108_864` | Both | Minimum RAM for hot cache values in bytes (default: 64 MB). |
| `:maxclients` | `integer` | `10_000` | Standalone only | Maximum simultaneous client connections. Ignored in embedded mode (no TCP connections). |
| `:promotion_threshold` | `integer` | `100` | Both | Field/member count threshold for promoting collections (hash/set/zset) to dedicated Bitcask instances. |
| `:acl_auto_save` | `boolean` | `false` | Both | Auto-save ACL changes to disk when modified via `ACL SETUSER` or `ACL DELUSER`. |
| `:read_sample_rate` | `integer` | `100` | Both | LFU/stats sampling rate. `1` = update counters on every read, `100` = sample 1% of reads. Higher values reduce per-read overhead at the cost of LFU accuracy. |

### Eviction: How It Works

> See [Architecture Guide — LFU Eviction](architecture.md#lfu-eviction) and
> [Architecture Guide — Memory Guard](architecture.md#memory-guard) for
> implementation details.

> **Defaults out of the box:**
>
> | Setting | Default | Meaning |
> |---------|---------|---------|
> | `:max_memory_bytes` | `nil` (no limit) | Eviction is **disabled** until you set this. Without a limit, ETS grows unbounded. |
> | `:eviction_policy` | `:volatile_lru` | When eviction triggers, only keys with a TTL are candidates. Least-frequently-accessed go first. |
> | `:lfu_decay_time` | `1` minute | Counter decays by 1 every minute — keys that stop being accessed lose priority within minutes. |
> | `:lfu_log_factor` | `10` | Moderate increment curve. Matches FerricStore default. |
> | `:memory_guard_interval_ms` | `100` ms | Memory checked 10 times per second. |
>
> **If you set nothing**, eviction never happens and RAM grows until the OS kills the process.
> At minimum, set `:max_memory_bytes` in production.

FerricStore has a three-tier storage model:

```
                 ┌─────────────────────────┐
  Tier 1 (HOT)  │  ETS (RAM)              │  ~1-5 us reads
                 │  key → value in memory  │
                 └────────────┬────────────┘
                              │ eviction moves value
                              │ out of RAM (key stays)
                 ┌────────────▼────────────┐
  Tier 2 (COLD) │  ETS (RAM) metadata     │  ~50-200 us reads
                 │  key → nil (disk loc)   │  (pread from disk)
                 └────────────┬────────────┘
                              │ always persisted
                 ┌────────────▼────────────┐
  Tier 3 (DISK) │  Bitcask (append-only)  │  source of truth
                 │  all keys, all values   │
                 └─────────────────────────┘
```

**Eviction does NOT delete data.** When a key is evicted, its value is removed
from RAM (Tier 1 → Tier 2) but it stays on disk. The ETS entry keeps the key
and disk location (`file_id`, `offset`) so the next read can fetch it. The key
goes from "hot" (~1-5 us) to "cold" (~50-200 us) — slower but still accessible.

**Expiration makes data inaccessible.** When a key's TTL expires, `GET` returns
nil and `EXISTS` returns 0. The absolute expiry is stored in the Bitcask record,
so recovery cannot resurrect an expired value. Replicated active expiry records
a conditional delete through Raft; direct contexts remove only the exact ETS row
they observed, and compaction later reclaims obsolete disk records.
This is the same behavior as FerricStore `EXPIRE`.

When RAM usage reaches `max_memory_bytes`, MemoryGuard must choose which hot
keys to make cold. This involves two things:

1. **LFU scoring** — a counter on each key that tracks how often it's accessed
2. **Eviction policy** — a filter that decides which keys are *eligible*

They are **not separate systems** — they work together:

```
  RAM full → MemoryGuard triggers
         │
         ▼
  ┌──────────────────────────┐
  │  1. FILTER by policy     │  ← eviction policy controls this
  │     volatile_lru: only   │
  │       keys with TTL      │
  │     allkeys_lru: all     │
  │       keys               │
  │     volatile_ttl: only   │
  │       keys with TTL      │
  │     noeviction: nobody   │
  │       (reject writes)    │
  └────────────┬─────────────┘
               ▼
  ┌──────────────────────────┐
  │  2. SORT by score        │  ← LFU counter controls this
  │     volatile_lru: lowest │    (except volatile_ttl which
  │       LFU score first    │     sorts by shortest TTL)
  │     allkeys_lru: lowest  │
  │       LFU score first    │
  │     volatile_ttl: shortest│
  │       remaining TTL first│
  └────────────┬─────────────┘
               ▼
  ┌──────────────────────────┐
  │  3. EVICT                │
  │     Set value to nil in  │
  │     ETS. Key stays, disk │
  │     location preserved.  │
  └──────────────────────────┘
```

### Eviction Policies

| Policy | Which keys can be evicted? | How are victims chosen? | Use when... |
|--------|---------------------------|------------------------|-------------|
| `:volatile_lru` | Only keys **with a TTL** | Lowest LFU score (least accessed) | You have two types of data: permanent (no TTL) that must stay hot, and cache entries (with TTL) that can go cold. **Default. Best for most apps.** |
| `:allkeys_lru` | **Any key** | Lowest LFU score (least accessed) | All keys are cache entries, or you don't care which keys go cold — let the access pattern decide. Best RAM utilization. |
| `:volatile_ttl` | Only keys **with a TTL** | Shortest remaining TTL (expiring soonest) | TTL duration = importance. A 5-min cache entry should be evicted before a 24-hour session. Does **not** use LFU scores. |
| `:noeviction` | **None** | N/A — writes are rejected with OOM error | Your dataset fits in RAM and you'd rather fail writes than serve cold reads. |

> **Quick decision guide:**
>
> - "I have cache data (with TTL) and permanent data (no TTL)" → `:volatile_lru`
> - "Everything is cache data" or "I don't use TTLs" → `:allkeys_lru`
> - "Short-lived keys should go first" → `:volatile_ttl`
> - "My data fits in RAM, never evict" → `:noeviction`
>
> **If you're unsure, use `:volatile_lru`** (the default). Set a TTL on cache
> entries and leave permanent data without TTL.

### LFU Scoring (the counter behind `volatile_lru` and `allkeys_lru`)

Every key in ETS has an LFU counter — a packed 24-bit integer stored in the
7-tuple alongside the key and value. This counter answers: "how important is
this key based on recent access patterns?"

```
  ┌─────────────────────────────────────┐
  │  24-bit LFU counter                 │
  │  ┌──────────────┬──────────────┐    │
  │  │ ldt (16 bit) │ counter (8b) │    │
  │  │ last decay   │ log access   │    │
  │  │ timestamp    │ frequency    │    │
  │  └──────────────┴──────────────┘    │
  └─────────────────────────────────────┘
```

**How it works:**

1. **On every read** (GET, HGET, etc.), the counter is **probabilistically
   incremented**. "Probabilistically" means: the higher the counter already is,
   the harder it is to increment. A key accessed 1 million times won't have a
   much higher counter than one accessed 10,000 times — this prevents popular
   keys from monopolizing RAM forever.

2. **Over time, the counter decays.** Every `:lfu_decay_time` minutes (default: 1),
   the counter drops by 1. A key that was hot an hour ago but hasn't been
   accessed since will have a low score — even if it had millions of historical
   accesses. This is what makes it *adaptive*: access patterns change, and the
   counter follows.

3. **On eviction**, MemoryGuard compares the **effective counter** (after
   applying time decay) across candidate keys. The key with the lowest score
   gets evicted first.

**The two LFU config knobs:**

| Option | Default | What it controls | Tuning guidance |
|--------|---------|-----------------|-----------------|
| `:lfu_decay_time` | `1` | Minutes between decay steps. Lower = faster decay = more responsive to changing access patterns. `0` disables decay entirely. | Leave at `1` unless your workload has very slow access cycles (e.g., keys accessed once per hour — use `10` or higher). |
| `:lfu_log_factor` | `10` | How hard it is to increment the counter. Higher = harder to saturate = better differentiation between moderately and extremely hot keys. | Leave at `10` for most workloads. Use `100` if you have extreme hotspot keys (millions of reads/sec on a few keys) and want to distinguish them from merely popular keys. |

```elixir
config :ferricstore, :lfu_decay_time, 1
config :ferricstore, :lfu_log_factor, 10
```

> These match FerricStore's `lfu-decay-time` and `lfu-log-factor` exactly — same
> algorithm, same defaults, same behavior.

### Memory Pressure Thresholds

MemoryGuard monitors ETS memory at configurable intervals and takes action at
three pressure levels. All thresholds are relative to `max_memory_bytes`:

| Level | Threshold | What happens |
|-------|-----------|--------------|
| Normal | < 70% | Nothing. Writes proceed normally. |
| Warning | 70% | Logs a warning. No action taken — this is an early heads-up. |
| Pressure | 85% | Begins eviction. MemoryGuard samples keys from ETS and evicts the lowest-scored ones according to the eviction policy. Emits `:ferricstore.memory_pressure` telemetry event. |
| Reject | 95% | With `:noeviction` policy: new writes are rejected with `-OOM` error. With other policies: eviction continues aggressively. |

If `max_memory_bytes` is not set, MemoryGuard is disabled and no eviction or
rejection occurs. This is fine for development but **not recommended for
production** — an unbounded ETS can eventually exhaust system RAM.

```elixir
config :ferricstore, :max_memory_bytes, 4_294_967_296  # 4 GB
config :ferricstore, :eviction_policy, :allkeys_lru
config :ferricstore, :memory_guard_interval_ms, 100
```

### When the Disk or the Machine's Memory Fills Up

A second guard looks once a second at the disk under `:data_dir` and at the
memory of the whole process, against the container's or the machine's. It slows
work down while there is still room to finish what is running:

| Disk | Memory (RSS) | What happens |
|------|--------------|--------------|
| 80% | 80% | A warning in the log. Clean-up runs harder. |
| 82% | 88% | New Flows are refused: `BUSY FerricStore overloaded: new Flow creates paused; retry_after_ms=2000 reason=disk_pressure` (or `rss_pressure`). They are taken again below 78% (disk) or 84% (memory). |
| 90% | | Writes that store data are refused: `ERR disk pressure on shard 0, rejecting write`. See [below](#which-writes-a-full-disk-refuses). |
| | 94% | New keys are refused: `KEYDIR_FULL cannot accept new keys, keydir RAM limit reached`. Keys that exist can be written. |

Flows that exist are claimed and finished at every level, with the children they
spawn and the approvals, budgets, limits, circuits and effects their steps need,
and reads go on.

#### Which Writes a Full Disk Refuses

Refused at 90% is every command that stores data, whatever its type:

- strings, counters and bitmaps (`SET`, `MSET`, `INCR`, `APPEND`, `SETBIT`),
- hashes, lists, sets, sorted sets, geo and streams (`HSET`, `RPUSH`, `SADD`,
  `ZADD`, `GEOADD`, `XADD`, `XGROUP CREATE`),
- HyperLogLog and the probabilistic types (`PFADD`, `BF.ADD`, `TOPK.ADD`),
- commands that store a result or move data to another key (`COPY`, `RENAME`,
  `SUNIONSTORE`, `SORT ... STORE`, `LMOVE`, `SMOVE`). The destination keeps what
  it held.
- `LOCK`, `CAS`, `RATELIMIT.ADD`, `FETCH_OR_COMPUTE` for a value that is not
  cached, and `FLOW.VALUE.PUT` of a shared value (one without an owner Flow and
  a name).

These go on, so a full disk can be emptied and work can end:

- deletes and removals (`DEL`, `GETDEL`, `HDEL`, `LPOP`, `LTRIM`, `SREM`,
  `ZREM`, `XTRIM`, `CF.DEL`),
- expiries (`EXPIRE`, `PERSIST`, `GETEX`, `HEXPIRE`),
- reading and acknowledging a stream in a group (`XREADGROUP`, `XACK`, `XCLAIM`),
- `UNLOCK` and `EXTEND`.

In a pipeline each command gets its own answer. A `MULTI` with one refused
command is refused whole, before any of it runs.

A deleted key frees its space on disk when its file is compacted, not at once.

The same error answers these commands after a write to the disk failed, however
much space is left. FerricStore then tries the disk every 10 seconds, and takes
writes again once it works.

#### What Counts as Full

A disk up to 64 GiB is as full as its used space says.
On a larger one, only FerricStore's own data counts, not the files of other
programs: the guard compares what `:data_dir` holds with that and the free space
together. With 10 GiB of its own and 90 GiB free, FerricStore uses 10% of what it
can have, also on a 2 TB disk that is 95% full. Whoever filled the disk, little
free space is judged as if the disk had 64 GiB:

| Free space on a disk over 64 GiB | What happens |
|------------|--------------|
| under 11.5 GiB | New Flows are refused. |
| under 6.4 GiB | Writes that store data are refused. |

| Option | Type | Default | Applies to | Description |
|--------|------|---------|------------|-------------|
| `:operational_guard_enabled` | `boolean` | `true` | Both | `false` turns this guard off. Writes then fail when the disk is full. |
| `:operational_guard_interval_ms` | `integer` | `1_000` | Both | How often it looks. |
| `:operational_disk_ratio_max_bytes` | `integer` | `68_719_476_736` | Both | The 64 GiB above. A larger number keeps more space free; one as large as the disk counts everybody's files again. |
| `:flow_create_pause_disk_ratio`, `:flow_create_resume_disk_ratio` | `float` | `0.82`, `0.78` | Both | Where new Flows are refused, and taken again. |
| `:operational_disk_pressure_ratio`, `:operational_disk_reject_ratio` | `float` | `0.80`, `0.90` | Both | Where clean-up runs harder, and where writes that store data are refused. |
| `:flow_create_pause_rss_ratio`, `:flow_create_resume_rss_ratio` | `float` | `0.88`, `0.84` | Both | The same for memory: new Flows. |
| `:operational_rss_pressure_ratio`, `:operational_rss_panic_ratio` | `float` | `0.80`, `0.94` | Both | The same for memory: clean-up, and new keys. |

This node refuses new Flows under 23 GiB free, and writes that store data under
12.8 GiB:

```elixir
config :ferricstore, :operational_disk_ratio_max_bytes, 128 * 1024 * 1024 * 1024
```

## Raft Consensus & Durability

> See [Architecture Guide — Raft Consensus](architecture.md#raft-consensus) for
> the full write path, state machine internals, and batcher design.

Raft controls **write durability**: client writes are acknowledged only after
the Raft entry is committed and applied through the durable write path. The
old per-namespace `durability` switch was removed; namespaces now tune only
the group-commit window.

### What Raft does

Every write follows this path:

```
  Client writes SET key value
         │
         ▼
  Batcher accumulates writes     ← groups writes for throughput
         │
         ▼
  ra (Raft library) commits      ← blocks until quorum confirms
         │                          (single node = self-quorum)
         ▼
  v2_append_batch + fsync        ← persisted to disk
         │
         ▼
  ETS updated                    ← reads see committed value
         │
         ▼
  Client gets OK                 ← crash-safe at this point
```

The default namespace commit window is 1ms. You can tune that window per
namespace with `FERRICSTORE.CONFIG SET <prefix> window_ms <n>`.

### How Raft log replication works (multi-node)

In a multi-node cluster, one node is the **leader** and the others are
**followers**. All writes go to the leader.

```
  Client: SET key value
         │
         ▼
  Leader node
    1. Appends write to its local Raft log
    2. Sends AppendEntries RPC to all followers (in parallel)
    3. Followers write to their local Raft log and acknowledge
    4. Once majority (2 of 3) have acknowledged → committed
    5. Leader replies OK to client
    6. Leader applies the write (ETS + Bitcask)
    7. Followers apply the write on their side
```

Replication happens **continuously** as writes arrive — the leader streams new
log entries to followers, piggybacked on heartbeats (every ~100-500ms). There
is no separate "replication phase."

**If a follower is down or slow**, it misses some entries. When it comes back
online, the leader detects the gap and sends all missing entries in bulk. The
follower replays them in order and catches up. This is automatic — no manual
intervention needed.

**Single-node mode** (the common case): the leader is its own quorum. Writes
are committed as soon as they're fsynced locally. No network round-trips.

### Leader elections

A follower that hears nothing from its shard's leader for a random 1.5-3 s
starts an election; the leader heartbeats every 120 ms, so that is a dozen
heartbeats missed in a row. In a 3-node test a shard whose leader was killed
took writes again about 2 s later. Before it raises its term a node asks its
peers whether it could win (pre-vote), and a peer agrees only once it has
itself missed the leader for 1.5 s. A node that stalled or was cut off
therefore cannot unseat a leader the others still follow.

An election only decides who leads: a spurious one pauses that shard's writes
for about as long as a failover and loses nothing. Raise both timeouts where
heartbeats can stall for longer, such as replicas across regions or shared
disks with multi-second fsync stalls. wa_raft counts failed pre-votes
(`candidate.pre_vote.failed`); a rising count means followers miss the leader
too often for the timeouts.

| Option | Type | Default | Applies to | Description |
|--------|------|---------|------------|-------------|
| `:waraft_election_timeout_ms` | `pos_integer` | `1500` | Both | Shortest wait for the leader before an election. Set at startup. |
| `:waraft_election_timeout_ms_max` | `pos_integer` | `3000` | Both | Longest wait; each wait is random between the two. Set at startup. |
| `:waraft_election_pre_vote` | `boolean` | `true` | Both | Ask peers whether the node could win before raising its term. Set at startup. |

Configure per-namespace at runtime:

```bash
# Latency-sensitive keys: 1ms batch window (default)
FERRICSTORE.CONFIG SET latency window_ms 1

# Analytics counters: 5ms batch window
FERRICSTORE.CONFIG SET analytics window_ms 5

# Reset to defaults
FERRICSTORE.CONFIG RESET analytics
```

Or in Elixir config:

```elixir
config :ferricstore, :namespace_config, %{
  "latency" => %{window_ms: 1},
  "analytics" => %{window_ms: 5}
}
```

## Connection Limits

Safety limits that prevent a single connection from consuming unbounded memory.
These protect against oversized payloads, slow-drip buffer attacks, and
runaway transactions or pipelines.

| Option | Type | Default | Hard Cap | Applies to | Description |
|--------|------|---------|----------|------------|-------------|
| `:max_value_size` | `integer` | `1_048_576` (1 MB) | `67_108_864` (64 MB) | Both | Maximum value size in bytes. Enforced during native body validation and in embedded `FerricStore.set/3`. The hard cap of 64 MB is non-configurable. |
| `:native_max_frame_bytes` | `integer` | `16_777_216` (16 MB) | `134_217_704` (128 MiB minus the 24-byte header) | Standalone only | Maximum native frame body size before command dispatch. Startup rejects values outside `1..134_217_704`. |
| `:native_unauthenticated_max_frame_bytes` | `integer` | `65_536` (64 KiB) | `:native_max_frame_bytes` | Standalone only | Maximum frame body accepted before authentication. |
| `:native_frame_assembly_timeout_ms` | `integer` | `15_000` | — | Standalone only | Absolute deadline for completing an incomplete wire frame or logical chunk stream. Unrelated traffic does not extend it. |
| `:native_max_value_items` | `integer` | `100_000` | — | Standalone only | Maximum aggregate typed-value items across a nested request payload. |
| `:native_max_value_depth` | `integer` | `64` | — | Standalone only | Maximum typed-value container nesting depth. |
| `:native_max_lanes_per_connection` | `integer` | `1024` | — | Standalone only | Maximum active native protocol lanes per connection. |
| `:native_lane_max_queue` | `integer` | `1024` | — | Standalone only | Maximum queued/inflight requests per native lane before `busy` responses. |
| `:native_max_pipeline_commands` | `integer` | `1024` | — | Standalone only | Maximum commands accepted in one native pipeline request. |
| `:native_max_inflight_per_connection` | `integer` | `4096` | — | Standalone only | Maximum total in-flight native requests per connection. |
| `:native_max_inflight_per_lane` | `integer` | `1024` | — | Standalone only | Maximum in-flight native requests per lane. |
| `:native_max_pending_chunks` | `integer` | `1024` | — | Standalone only | Maximum incomplete chunked request streams per connection. |
| `:native_max_pending_chunk_bytes` | `integer` | `67_108_864` (64 MB) | — | Standalone only | Maximum memory held by incomplete native request chunks per connection. |
| `:native_max_collection_response_items` | `integer` | `10_000` | — | Standalone only | Maximum collection elements materialized by bounded native collection responses. |
| `:native_max_response_bytes` | `integer` | `67_108_864` (64 MB) | — | Standalone only | Maximum encoded size of a successful native response. Oversized results become a bounded error response. |
| `:native_idle_timeout_ms` | `integer` | `90_000` | — | Standalone only | Closes an idle connection when it has no in-flight command. Active commands retain their own deadlines. |
| `:native_max_global_executions` | `integer` | `8 × schedulers` | — | Standalone only | Node-wide concurrent command execution leases, including session `EXEC` and `WATCH`. |
| `:native_max_global_lanes` | `integer` | `32 × schedulers` | — | Standalone only | Node-wide active lane process leases. |
| `:native_max_global_blocking_requests` | `integer` | `4096` | — | Standalone only | Node-wide blocking command leases. |
| `:native_max_global_pending_chunks` | `integer` | `4096` | — | Standalone only | Node-wide incomplete logical chunk stream leases. |
| `:native_max_global_pending_chunk_bytes` | `integer` | `268_435_456` (256 MB) | — | Standalone only | Node-wide bytes leased by incomplete logical chunk streams. |
| `:native_max_global_inbound_buffer_bytes` | `integer` | `268_435_456` (256 MB) | — | Standalone only | Node-wide bytes leased by connection receive buffers. |
| `:native_request_compression_enabled` | `boolean` | `false` | — | Standalone only | Allows clients to negotiate zlib request compression. Disabled by default to keep decompression work opt-in. |
| Connection buffer limit | compile-time | `134_217_728` (128 MiB) | — | Standalone only | Maximum incomplete wire bytes accumulated before the connection is closed. A complete boundary-sized frame may carry at most 64 KiB of coalesced continuation into immediate decode. Defined in `Native.Connection.FrameBuffer`. |
| MULTI queue limit | compile-time | `100_000` | — | Standalone only | Maximum commands queued inside a `MULTI` transaction. When exceeded, the transaction is auto-discarded and an error is returned. |

### Max value size

Applied at two levels:

1. **Native protocol body validation** — native command payloads are decoded with bounded frame and typed-value limits before command dispatch. Oversized values return an error without executing the command.
2. **Embedded API** — `FerricStore.set/3` checks `byte_size(value)` before writing and returns `{:error, "ERR value too large ..."}` if the value exceeds the limit.

```elixir
# Allow values up to 10 MB (capped at 64 MB hard limit)
config :ferricstore, :max_value_size, 10_485_760
```

### Native frame, lane, and transaction limits

The native listener rejects or backpressures clients before one connection or
the aggregate connection population can consume unbounded resources.
Runtime-configurable limits bound frame bodies, typed-value expansion, active
lanes, execution concurrency, in-flight requests, receive buffers, and chunked
requests. The per-connection receive-buffer and `MULTI` command-count caps are
compile-time safeguards.

- **Frame too large** — a native frame body larger than `native_max_frame_bytes`
  is rejected before command dispatch; unauthenticated clients have a lower cap.
- **Assembly timeout** — incomplete wire frames and logical chunk streams have
  an absolute deadline that unrelated traffic cannot postpone.
- **Decode amplification** — nesting depth and aggregate typed-value item counts
  are checked during the single decode pass.
- **Buffer overflow** — a client sending incomplete native frames faster than
  they can be parsed will accumulate data in the receive buffer. At 128 MB the
  connection is closed; the global inbound-byte lease can reject it earlier.
- **Lane or inflight overflow** — a client exceeding lane or in-flight limits
  receives a `busy` response instead of growing server memory without bound.
- **Global saturation** — node-wide execution, lane, blocking, and chunk leases
  reject excess work without allocating an unbounded waiter population.
- **Response overflow** — a successful value whose encoded representation
  exceeds `native_max_response_bytes` is replaced by a bounded error.
- **MULTI queue overflow** — a client queueing more than 100K commands inside
  `MULTI` triggers an automatic `DISCARD` with `ERR MULTI queue overflow`.

## Native Response Framing

Standalone native responses are encoded as native frames. The server can
coalesce adjacent responses to reduce socket writes, and can split large
responses into bounded chunks so one client cannot force unbounded response
memory.

| Option | Type | Default | Applies to | Description |
|--------|------|---------|------------|-------------|
| `:native_response_chunk_bytes` | `integer` | `0` | Standalone only | Preferred maximum native response payload bytes per chunk. `0` uses `native_max_frame_bytes`; larger values are clamped to that frame limit. |
| `:native_response_coalesce_max` | `integer` | `64` | Standalone only | Maximum ready responses to coalesce into one socket flush. |
| `:native_response_coalesce_bytes` | `integer` | `8_388_608` (8 MB) | Standalone only | Approximate byte limit for coalesced response iodata before flushing. |

```elixir
config :ferricstore,
  native_response_chunk_bytes: 0,
  native_response_coalesce_max: 64,
  native_response_coalesce_bytes: 8 * 1024 * 1024
```

The native TCP/TLS data plane uses response framing, coalescing, and chunking.
Every emitted response frame stays within the connection's advertised
`native_max_frame_bytes` limit.

## TLS

*Standalone only — embedded mode has no network listener so TLS does not apply.*

> See [Security Guide — TLS](security.md#tls) for certificate setup and mutual
> TLS configuration.

| Option | Type | Default | Applies to | Description |
|--------|------|---------|------------|-------------|
| `:native_tls_port` | `integer` | `nil` | Standalone only | Ferric native protocol TLS port to bind. Not started unless configured. |
| `:native_tls_cert_file` | `string` | `nil` | Standalone only | Path to PEM certificate file. |
| `:native_tls_key_file` | `string` | `nil` | Standalone only | Path to PEM private key file. |
| `:native_tls_ca_cert_file` | `string` | `nil` | Standalone only | Path to CA certificate bundle (optional, for mutual TLS). |
| `:require_tls` | `boolean` | `false` | Standalone only | When `true`, reject plaintext TCP connections. |

```elixir
config :ferricstore, :native_tls_port, 6389
config :ferricstore, :native_tls_cert_file, "/etc/ssl/ferricstore/cert.pem"
config :ferricstore, :native_tls_key_file, "/etc/ssl/ferricstore/key.pem"
config :ferricstore, :native_tls_ca_cert_file, "/etc/ssl/ferricstore/ca.pem"
config :ferricstore, :require_tls, true
```

## Merge / Compaction

> See [Architecture Guide — Merge / Compaction](architecture.md#merge--compaction)
> for the compaction lifecycle, semaphore, and file selection.

Bitcask files are append-only and accumulate dead entries over time. The merge scheduler periodically compacts data files by copying live entries to new files and discarding the old ones.

| Option | Type | Default | Applies to | Description |
|--------|------|---------|------------|-------------|
| `:merge.check_interval_ms` | `integer` | varies | Both | How often the merge scheduler checks for fragmentation. |
| `:merge.fragmentation_threshold` | `float` | `0.5` | Both | Fragmentation ratio (dead/total) above which a merge is triggered. |

```elixir
config :ferricstore, :merge,
  check_interval_ms: 60_000,
  fragmentation_threshold: 0.5
```

## Expiry Sweep

| Option | Type | Default | Applies to | Description |
|--------|------|---------|------------|-------------|
| `:expiry_sweep_interval_ms` | `integer` | `1_000` | Both | How often each shard scans for expired keys. See below. |

When you set a TTL on a key (`SET key value EX 60` or `FerricStore.set("key", "value", ttl: 60_000)`),
the key doesn't disappear the instant it expires. FerricStore uses two complementary strategies to
clean up expired keys — just like FerricStore:

**1. Lazy expiry (on read):** When any command reads a key, it checks
`expire_at_ms`. If the key is past its TTL, it's deleted on the spot and the
command returns as if the key doesn't exist. This is free — it piggybacks on
the read that was happening anyway. Hot keys are always cleaned up instantly.

**2. Active expiry sweep (background):** Every `:expiry_sweep_interval_ms`
(default: 1 second), each shard samples keys from ETS and deletes any that
have expired. This catches keys that nobody is reading — without the sweep,
a key set with a 5-minute TTL that nobody ever reads again would sit in ETS
and on disk forever, wasting RAM.

```
  Lazy expiry (on read):              Active sweep (background):

  GET key                             Every 1 second per shard:
    │                                   │
    ▼                                   ▼
  Check expire_at_ms                  Sample keys from ETS
    │                                   │
    ├─ not expired → return value       ├─ expired → conditional delete
    │                                   │             of the observed version
    └─ expired → delete + return nil    └─ not expired → skip
```

**Tuning guidance:**

| Value | Effect |
|-------|--------|
| `1_000` (default) | Good balance. Expired keys linger at most ~1 second after their TTL. |
| `100` | Aggressive cleanup. More CPU per shard but tighter TTL precision. Use if you have many short-TTL keys (sub-second) and need them gone fast. |
| `10_000` | Lazy cleanup. Expired keys may linger up to 10 seconds. Saves CPU if you have few expiring keys or don't care about precise cleanup. |
| `600_000` | Effectively disables active sweep (10 minutes). Only lazy expiry on read. Good for tests or when you don't use TTLs at all. |

Replicated sweeps commit conditional deletes so a stale sweep cannot remove a
newer value. Direct sweeps exact-delete the scanned ETS tuple; the expired log
record remains harmless because recovery checks its absolute expiry, and
compaction reclaims it later.

> See [Architecture Guide — Recovery](architecture.md#recovery) for how expired
> keys are handled during shard restart.

```elixir
config :ferricstore, :expiry_sweep_interval_ms, 1_000
```

## Sync Flush

| Option | Type | Default | Applies to | Description |
|--------|------|---------|------------|-------------|
| `:sync_flush_timeout_ms` | `integer` | `5_000` | Both | Maximum time to wait for an in-flight disk flush to complete. See below. |

FerricStore has two disk write modes that work together:

**Async flush (normal writes):** During regular operation, writes accumulate in
a pending list and are flushed to disk periodically via `v2_append_batch_nosync`
(page cache only, ~1us). A separate async fsync is then submitted to Tokio
to make the data durable. This async fsync runs in the background — the shard
GenServer continues processing commands while the disk syncs.

**Sync flush (durability-critical operations):** Certain operations need to
guarantee that ALL pending data is on disk before they can proceed. These
include: DEL (tombstone must be durable), KEYS/SCAN (must reflect latest
state), shutdown (must not lose data), and any explicit flush request. For
these, the shard calls `flush_pending_sync` which:

1. Writes all pending entries to disk via `v2_append_batch` (includes fsync)
2. If an async fsync is already in-flight from a previous batch, **waits** for
   it to complete before proceeding

The `sync_flush_timeout_ms` controls step 2 — how long the shard GenServer
will block waiting for an in-flight async fsync to finish. If the timeout
expires (disk is very slow, I/O stall), the shard logs an error and proceeds
anyway to avoid permanently blocking the GenServer.

```
  Normal write path (async):

  pending list → v2_append_batch_nosync → page cache
                                            │
                                            └─ v2_fsync_async → Tokio → disk
                                                (background, non-blocking)

  Durability-critical path (sync):

  flush_pending_sync
    │
    ├─ 1. Write pending → v2_append_batch (includes fsync)
    │
    └─ 2. If async fsync in-flight from previous batch:
           wait up to sync_flush_timeout_ms for it to complete
           │
           ├─ completed → proceed (data is durable)
           └─ timeout → log error, proceed anyway (avoid GenServer deadlock)
```

**Tuning guidance:**

| Value | When to use |
|-------|-------------|
| `5_000` (default) | Good for most deployments. NVMe/SSD fsync completes in 1-10ms. The 5s timeout is a safety net for edge cases (I/O queue depth spikes, slow cloud disks). |
| `1_000` | Fast-fail on slow I/O. If fsync takes >1s something is seriously wrong — better to log and move on than block the shard for 5s. Good for NVMe-only deployments. |
| `10_000` | Tolerant of slow I/O. Use on network-attached storage (EBS, GCE PD) or spinning disks where fsync can occasionally take seconds under load. |
| `30_000` | Very tolerant. Only for extremely slow storage or debugging I/O issues. |

> **If this timeout fires in production**, it means your disk can't keep up with
> write throughput. Check: I/O utilization (`iostat`), disk queue depth, whether
> the filesystem journal is creating write amplification. Consider fewer shards
> or faster storage.

> See [Architecture Guide — Write Path](architecture.md#write-path) for the full
> write pipeline and how async/sync flushes interact with Raft group commit.

```elixir
config :ferricstore, :sync_flush_timeout_ms, 5_000
```

## Large Value Warning

| Option | Type | Default | Applies to | Description |
|--------|------|---------|------------|-------------|
| `:embedded_large_value_warning_bytes` | `integer` | `524_288` | Embedded only | At startup, scan ETS for values exceeding this threshold and log a warning. Helps catch accidental large-value storage in embedded mode. In standalone native mode, large responses are bounded by native response framing and optional chunking. |

```elixir
config :ferricstore, :embedded_large_value_warning_bytes, 512 * 1024
```

## Node Discovery (libcluster)

FerricStore uses [libcluster](https://hexdocs.pm/libcluster/) for automatic node discovery in multi-node deployments. The base config disables libcluster so standalone nodes do not open a gossip listener. Runtime config enables discovery only when `FERRICSTORE_NODE_NAME` is set.

```elixir
# Local single-host development: Gossip (multicast, loopback-bound)
config :libcluster,
  topologies: [
    ferricstore: [
      strategy: Cluster.Strategy.Gossip,
      config: [
        port: 45892,
        if_addr: "127.0.0.1",
        multicast_if: "127.0.0.1",
        multicast_addr: "230.1.1.251",
        secret: System.fetch_env!("FERRICSTORE_COOKIE")
      ]
    ]
  ]

# Kubernetes: DNS
config :libcluster,
  topologies: [
    ferricstore: [
      strategy: Cluster.Strategy.Kubernetes.DNS,
      config: [
        service: "ferricstore-headless",
        application_name: "ferricstore"
      ]
    ]
  ]

# Disable (tests, single-node)
config :libcluster, topologies: :disabled
```

## Example: Development Configuration

```elixir
# config/dev.exs
config :ferricstore, :native_port, 6388
config :ferricstore, :data_dir, "data"
config :ferricstore, :max_memory_bytes, 1_073_741_824  # 1 GB
config :ferricstore, :eviction_policy, :volatile_lru

config :libcluster,
  topologies: [
    ferricstore: [
      strategy: Cluster.Strategy.Gossip,
      config: [
        if_addr: "127.0.0.1",
        multicast_if: "127.0.0.1",
        secret: System.fetch_env!("FERRICSTORE_COOKIE")
      ]
    ]
  ]
```

## Example: Test Configuration

```elixir
# config/test.exs
config :ferricstore, :native_port, 0
config :ferricstore, :health_port, 0
config :ferricstore, :health_probe_port, 0
config :ferricstore, :data_dir, System.tmp_dir!() <> "/ferricstore_test_#{:os.getpid()}"
config :ferricstore, :shard_count, 4
config :ferricstore, :sync_flush_timeout_ms, 1_000
config :ferricstore, :max_memory_bytes, 1_073_741_824
config :ferricstore, :eviction_policy, :volatile_lru
config :ferricstore, :memory_guard_interval_ms, 5_000
config :ferricstore, :merge, check_interval_ms: 600_000, fragmentation_threshold: 0.99
config :ferricstore, :expiry_sweep_interval_ms, 600_000
config :ferricstore, :read_sample_rate, 1

# Generous supervisor budget for shard-kill tests
config :ferricstore, :supervisor_max_restarts, {1000, 60}

config :libcluster, topologies: :disabled
```

## Example: Production Configuration

```bash
export FERRICSTORE_NATIVE_PORT=6388
export FERRICSTORE_DATA_DIR=/var/lib/ferricstore
export FERRICSTORE_REQUIRE_TLS=true
export FERRICSTORE_NATIVE_TLS_PORT=6389
export FERRICSTORE_NATIVE_TLS_CERT_FILE=/etc/ferricstore/tls/tls.crt
export FERRICSTORE_NATIVE_TLS_KEY_FILE=/etc/ferricstore/tls/tls.key

# Clustered production nodes must use a strong shared cookie.
export FERRICSTORE_NODE_NAME=ferricstore-0@ferricstore-0.ferricstore-headless
export FERRICSTORE_COOKIE="$(cat /etc/ferricstore/erlang-cookie)"

# Prefer DNS discovery in Kubernetes. Gossip remains loopback-bound unless
# FERRICSTORE_GOSSIP_IF_ADDR is set explicitly.
export FERRICSTORE_DISCOVERY=dns
export FERRICSTORE_DNS_NAME=ferricstore-headless
```

## Runtime Environment Variables

These environment variables are read from `config/runtime.exs` in production (`MIX_ENV=prod`). They configure FerricStore when running as a release or Docker container.

### Core

| Variable | Default | Description |
|----------|---------|-------------|
| `FERRICSTORE_NATIVE_PORT` | `6388` | TCP port for the Ferric native protocol listener |
| `FERRICSTORE_NATIVE_ADVERTISE_HOST` | derived from node name / localhost | Hostname or IP advertised to native SDKs in `HELLO`, `ROUTE`, and `SHARDS` |
| `FERRICSTORE_NATIVE_ADVERTISE_PORT` | live native listener port | Port advertised to native SDKs for plaintext native connections |
| `FERRICSTORE_HEALTH_PORT` | `6380` | Legacy combined dashboard, metrics, and health HTTP port |
| `FERRICSTORE_HEALTH_PROBE_PORT` | `6381` | Isolated liveness/readiness probe port |
| `FERRICSTORE_DATA_DIR` | `/data` | Root data directory (Bitcask, WARaft segments, mmap) |
| `FERRICSTORE_SHARD_COUNT` | `0` (auto) | Number of shards. `0` = `System.schedulers_online()` |
| `FERRICSTORE_FLOW_SCHEDULER_ENABLED` | `true` | Runs the built-in durable Flow schedule worker. Disable only when exactly one custom runner owns `FLOW.SCHEDULE.FIRE_DUE`. |
| `FERRICSTORE_FLOW_SCHEDULER_LIMIT` | `100` | Positive maximum number of due schedules claimed per worker pass, capped by `:flow_max_claim_limit` (default `1_000`). |
| `FERRICSTORE_FLOW_SCHEDULER_INITIAL_DELAY_MS` | `2000` | Non-negative startup delay before the first schedule claim. |
| `FERRICSTORE_FLOW_SCHEDULER_ERROR_SLEEP_MS` | `1000` | Non-negative delay after an idle or failed worker pass. |

### Memory & Eviction

| Variable | Default | Description |
|----------|---------|-------------|
| `FERRICSTORE_MAX_MEMORY` | `0` (unlimited) | Max memory bytes. 0 = no limit |
| `FERRICSTORE_EVICTION_POLICY` | `volatile_lru` | Eviction policy when memory limit reached |
| `FERRICSTORE_MAX_VALUE_SIZE` | `1048576` (1MB) | Max value size in bytes |
| `FERRICSTORE_HOT_CACHE_MAX_VALUE_SIZE` | `65536` (64KB) | Values larger than this are stored cold (disk only) |
| `FERRICSTORE_BLOB_SIDE_CHANNEL_THRESHOLD_BYTES` | `262144` (256KB) | Values at or above this size use append-segment blob side-channel storage. `0` disables it. |
| `FERRICSTORE_BLOB_GC_SWEEPER_ENABLED` | `true` | Enables automatic conservative cleanup of stale metadata tmp files and append segments with no live refs. |
| `FERRICSTORE_BLOB_GC_SWEEPER_INITIAL_DELAY_MS` | `60000` | Delay before the first automatic blob GC sweep. |
| `FERRICSTORE_BLOB_GC_SWEEPER_INTERVAL_MS` | `600000` | Interval between automatic blob GC sweeps. |
| `FERRICSTORE_MEMORY_GUARD_INTERVAL_MS` | `5000` | Memory pressure check interval |

### LFU Scoring

| Variable | Default | Description |
|----------|---------|-------------|
| `FERRICSTORE_LFU_DECAY_TIME` | `1` | Minutes between LFU counter decay |
| `FERRICSTORE_LFU_LOG_FACTOR` | `10` | Logarithmic factor for LFU increment probability |
| `FERRICSTORE_READ_SAMPLE_RATE` | `100` | 1-in-N reads trigger LFU/stats update (1 = every read) |

### Expiry

| Variable | Default | Description |
|----------|---------|-------------|
| `FERRICSTORE_EXPIRY_SWEEP_INTERVAL_MS` | `100` | Active expiry sweep interval |
| `FERRICSTORE_EXPIRY_MAX_KEYS_PER_SWEEP` | `20` | Max keys to expire per sweep cycle |

### Slow Log

| Variable | Default | Description |
|----------|---------|-------------|
| `FERRICSTORE_SLOWLOG_SLOWER_THAN_US` | `10000` (10ms) | Log commands slower than this |
| `FERRICSTORE_SLOWLOG_MAX_LEN` | `128` | Max slow log entries (ring buffer) |

### Security

| Variable | Default | Description |
|----------|---------|-------------|
| `FERRICSTORE_PROTECTED_MODE` | `true` | Reject non-localhost connections without auth |
| `FERRICSTORE_MAXCLIENTS` | `10000` | Max concurrent TCP connections |
| `FERRICSTORE_AUDIT_LOG` | `false` | Enable audit logging |
| `FERRICSTORE_ACL_AUTO_SAVE` | `false` | Auto-save ACL changes to disk |
| `FERRICSTORE_DASHBOARD_REMOTE_ACCESS` | `false` | Permit dashboard requests from non-loopback peers |
| `FERRICSTORE_DASHBOARD_ALLOW_INSECURE_HTTP` | `false` | Permit explicitly enabled remote dashboard access over plaintext HTTP |
| `FERRICSTORE_DASHBOARD_TRUST_PROXY_HEADERS` | `false` | Honor forwarded dashboard scheme/host headers from configured trusted proxies |
| `FERRICSTORE_DASHBOARD_TRUSTED_PROXIES` | unset | Comma-separated proxy IPs/CIDRs allowed to supply forwarded headers |
| `FERRICSTORE_DASHBOARD_COOKIE_SECURE` | `auto` | Set dashboard cookies Secure automatically, always, or never |
| `FERRICSTORE_DASHBOARD_ALLOWED_ORIGINS` | unset | Additional comma-separated Origins accepted for dashboard POSTs |
| `FERRICSTORE_DASHBOARD_SESSION_SECRET` | unset | Session-signing secret of at least 32 bytes; required when remote dashboard access is enabled |
| `FERRICSTORE_DASHBOARD_BOOTSTRAP_TOKEN_FILE` | unset | File containing the 32-4096 byte credential required for remote first-time dashboard setup; one trailing LF or CRLF is ignored |
| `FERRICSTORE_AUTH_RATE_LIMIT_MAX_ATTEMPTS` | `10` | Authentication attempts allowed per username and source IP window |
| `FERRICSTORE_AUTH_RATE_LIMIT_WINDOW_MS` | `60000` | Authentication rate-limit window in milliseconds |
| `FERRICSTORE_AUTH_RATE_LIMIT_MAX_ENTRIES` | `10000` | Maximum bounded authentication limiter entries |

### TLS

| Variable | Default | Description |
|----------|---------|-------------|
| `FERRICSTORE_NATIVE_TLS_PORT` | `6389` | TLS listener port (only if cert configured) |
| `FERRICSTORE_NATIVE_ADVERTISE_TLS_PORT` | live TLS listener port | TLS port advertised to native SDKs |
| `FERRICSTORE_NATIVE_TLS_CERT_FILE` | unset | Path to TLS certificate. Setting this enables TLS |
| `FERRICSTORE_NATIVE_TLS_KEY_FILE` | unset | Path to TLS private key |
| `FERRICSTORE_NATIVE_TLS_CA_CERT_FILE` | unset | Path to CA certificate for client verification |
| `FERRICSTORE_REQUIRE_TLS` | `false` | Reject non-TLS connections when TLS is configured |

### HTTP and HTTPS API

The HTTP application is included in the release and disabled by default. Its values are validated
before the listener starts.

| Variable | Default | Description |
|----------|---------|-------------|
| `FERRICSTORE_HTTP_ENABLED` | `false` | Start the HTTP/HTTPS API listener |
| `FERRICSTORE_HTTP_BIND` | `127.0.0.1` | Numeric IPv4 or IPv6 bind address; the container image sets `0.0.0.0` while keeping the listener disabled |
| `FERRICSTORE_HTTP_PORT` | `8080` | HTTP/HTTPS API port |
| `FERRICSTORE_HTTP2_ENABLED` | `false` | Advertise HTTP/2 in addition to HTTP/1.1 |
| `FERRICSTORE_HTTP_TLS_ENABLED` | `false` | Enable TLS; certificate and key paths become required |
| `FERRICSTORE_HTTP_TLS_CERT_FILE` | unset | PEM certificate-chain path |
| `FERRICSTORE_HTTP_TLS_KEY_FILE` | unset | Matching PEM private-key path |
| `FERRICSTORE_HTTP_REQUEST_TIMEOUT_MS` | `30000` | Absolute command-request time budget |
| `FERRICSTORE_HTTP_MAX_BODY_BYTES` | `1048576` | Maximum request body size |
| `FERRICSTORE_HTTP_MAX_BATCH_COMMANDS` | `1000` | Maximum commands in one request |
| `FERRICSTORE_HTTP_MAX_CONNECTIONS` | `1024` | Maximum accepted connections |
| `FERRICSTORE_HTTP_MAX_IN_FLIGHT_REQUESTS` | `1024` | Maximum admitted concurrent streams |
| `FERRICSTORE_HTTP_METRICS_ENABLED` | `true` | Start the HTTP metrics collector and expose `/metrics` |
| `FERRICSTORE_HTTP_INVOCATIONS_ENABLED` | `false` | Enable authenticated invocation and scoped-value routes |
| `FERRICSTORE_HTTP_INVOCATION_DEFINITIONS_FILE` | unset | JSON definition file loaded through the runner identity at startup |
| `FERRICSTORE_HTTP_RUNNER_ENABLED` | `false` | Start the invocation runner; requires invocations and its own ACL credentials |
| `FERRICSTORE_HTTP_RUNNER_USERNAME` | unset | Default environment variable containing the runner ACL username |
| `FERRICSTORE_HTTP_RUNNER_PASSWORD` | unset | Default environment variable containing the runner ACL password |
| `FERRICSTORE_HTTP_RUNNER_TARGET_TIMEOUT_MS` | `30000` | Default outbound target deadline |
| `FERRICSTORE_HTTP_TARGET_ALLOWED_HOSTS` | `localhost,127.0.0.1,::1` | Comma-separated outbound target host allowlist |
| `FERRICSTORE_HTTP_TARGET_REQUIRE_HTTPS` | `false` | Reject non-HTTPS target URLs when true |
| `FERRICSTORE_HTTP_TARGET_DENY_PRIVATE_NETWORKS` | `true` | Reject private, loopback, link-local, and translated-private targets unless explicitly allowed |
| `FERRICSTORE_HTTP_TARGET_MAX_RESPONSE_BYTES` | `1048576` | Maximum accepted target response body |

See [HTTP and HTTPS API](http-api.md) for certificates, ACL setup, Docker, client examples,
invocation controls, and outbound-target restrictions.

### Connection

| Variable | Default | Description |
|----------|---------|-------------|
| `FERRICSTORE_SOCKET_ACTIVE_MODE` | `true` | TCP active mode: `true`, `once`, or integer N |

### Flow Storage

| Variable | Default | Description |
|----------|---------|-------------|
| `FERRICSTORE_FLOW_LMDB_STARTUP_COMPACTION` | `true` | At startup, rewrites a shard's Flow LMDB file without its free pages when both thresholds below are met. LMDB never shrinks its file on its own, so this is how space freed by retention is returned to the filesystem. |
| `FERRICSTORE_FLOW_LMDB_COMPACTION_MIN_FREE_RATIO` | `0.5` | Minimum fraction of the LMDB file that must be free pages before startup compaction runs. |
| `FERRICSTORE_FLOW_LMDB_COMPACTION_MIN_FILE_BYTES` | `268435456` | Minimum LMDB file size (256 MiB) before startup compaction runs. |
| `FERRICSTORE_FLOW_QUERY_BUILTIN_INDEXES` | `all` | Built-in composite query indexes to keep: `all`, `none`, or a comma-separated list of ids (`flow_runs_tenant_updated`, `flow_runs_tenant_state_updated`, `flow_runs_tenant_type_updated`, `flow_runs_tenant_type_state_updated`, `flow_runs_tenant_type_state_lease_deadline`). Each index costs LMDB space per Flow; deselected indexes are retired and FQL plans fall back to other access paths. |
| `FERRICSTORE_FLOW_KEYDIR_SPILL` | `false` | Moves bookkeeping rows of each completed (pruned) Flow out of the in-RAM keydir into LMDB: its type-catalog row (about 0.5 KB), its retention guard (about 0.2 KB) and one retention cleanup row per value it owns, such as its payload or result (about 0.55 KB each). LMDB grows by about 0.2-0.3 KB per moved row. Enable only after every node runs a version that reads spilled rows: an older node, or one that receives a snapshot from a spilling node, would read those rows as missing. Once spilled rows exist, keep running versions that read them even if this is turned off. |

### Flow Policy Migration

| Variable | Default | Description |
|----------|---------|-------------|
| `FERRICSTORE_FLOW_POLICY_MIGRATION_WORKER_ENABLED` | `true` | Runs durable exact-type catalog backfill and policy migration work. |
| `FERRICSTORE_FLOW_LIMIT_STORAGE_CLEANUP_INTERVAL_MS` | `1000` | Idle delay between detached limit-reservation cleanup passes. |
| `FERRICSTORE_FLOW_LIMIT_STORAGE_CLEANUP_PAGES_PER_TICK` | `16` | Maximum one-page cleanup Raft commands per scheduler turn; capped at 64, with 256 reservation IDs per command. |
| `FERRICSTORE_FLOW_POLICY_MIGRATION_WORKER_INITIAL_DELAY_MS` | `1000` | Delay before the first migration pass. |
| `FERRICSTORE_FLOW_POLICY_MIGRATION_WORKER_INTERVAL_MS` | `1000` | Poll interval when no immediate work remains. |
| `FERRICSTORE_FLOW_POLICY_MIGRATION_WORKER_CATCHUP_DELAY_MS` | `10` | Delay between bounded passes while work remains. |
| `FERRICSTORE_FLOW_POLICY_MIGRATION_WORKER_BATCH_SIZE` | `32` | Maximum catalog members in one policy migration command; capped at 256. |
| `FERRICSTORE_FLOW_POLICY_MIGRATION_WORKER_BACKFILL_BATCH_SIZE` | `256` | Maximum staged keys in one catalog backfill command; capped at 256. |
| `FERRICSTORE_FLOW_POLICY_MIGRATION_WORKER_BACKFILL_MAX_BYTES` | `2097152` | Maximum hydrated candidate bytes in a backfill pass; capped at 64 MiB. |

### WARaft Internals

| Variable | Default | Description |
|----------|---------|-------------|
| `FERRICSTORE_RELEASE_CURSOR_INTERVAL` | `200000` | Applied-entry interval for emitting release-cursor effects. |
| `FERRICSTORE_WAL_COMMIT_DELAY_US` | `6000` | Max adaptive WARaft segment group-commit delay in microseconds. |
| `FERRICSTORE_WARAFT_LOG_ROTATION_INTERVAL` | `50000` | WARaft segment rotation interval in entries. |
| `FERRICSTORE_WARAFT_LOG_ROTATION_KEEP` | `100000` | Entries to keep around rotation/compaction boundaries. |
| `FERRICSTORE_WARAFT_MAX_RETAINED_ENTRIES` | `100000` | Max retained entries after release-cursor trimming. |
| `FERRICSTORE_WARAFT_APPLY_PROJECTION_CACHE_MAX_ENTRIES` | adaptive | Per-shard cap for WARaft-applied Flow rows waiting for lagged LMDB/history projection. Too low can force synchronous spill/compaction during terminal Flow bursts; validate changes with the 1M Flow benchmark. |
| `FERRICSTORE_MAX_ACTIVE_FILE_SIZE` | `8589934592` (8 GiB) | Max active Bitcask file size before rollover. Larger values reduce active-file rotation tail spikes on high-throughput write workloads. |
| `FERRICSTORE_PROMOTION_THRESHOLD` | `100` | Field count to promote collection to dedicated Bitcask |

### Clustering

| Variable | Default | Description |
|----------|---------|-------------|
| `FERRICSTORE_NODE_NAME` | unset | Full Erlang node name. Setting this enables clustering and automatically configures the matching release node identity. |
| `FERRICSTORE_COOKIE` | `ferricstore` | Erlang distribution cookie. Override with a strong shared secret for clustered production; releases inherit it unless `RELEASE_COOKIE` is explicitly set to the same value. |
| `FERRICSTORE_CLUSTER_NODES` | unset | Comma-separated peer node names |
| `FERRICSTORE_DISCOVERY` | `gossip` | Discovery strategy when `FERRICSTORE_NODE_NAME` is set (`gossip`, `dns`, `epmd`, `consul`, `etcd`, `none`) |
| `FERRICSTORE_EPMD_POLL_INTERVAL_MS` | `5000` | Retry interval for static `epmd` peers; DNS is resolved again on each attempt so stable names can follow replacement IPs |
| `FERRICSTORE_GOSSIP_IF_ADDR` | `127.0.0.1` | Local interface used by gossip discovery. Set explicitly for LAN/container gossip. |
| `FERRICSTORE_GOSSIP_MULTICAST_IF` | `FERRICSTORE_GOSSIP_IF_ADDR` | Multicast interface used by gossip discovery |
| `FERRICSTORE_GOSSIP_PORT` | `45892` | UDP port used by gossip discovery |
| `FERRICSTORE_GOSSIP_MULTICAST_ADDR` | `230.1.1.251` | Multicast address used by gossip discovery |
| `FERRICSTORE_GOSSIP_MULTICAST_TTL` | `1` | Gossip multicast TTL |

### Supervisor (advanced)

| Variable | Default | Description |
|----------|---------|-------------|
| `FERRICSTORE_MAX_RESTARTS` | `20` | Max child restarts before supervisor gives up |
| `FERRICSTORE_MAX_RESTARTS_SECONDS` | `10` | Time window for max restarts |

## Runtime Configuration (CONFIG SET)

Some parameters can be changed at runtime **without restarting FerricStore**.
This works in both standalone and embedded mode — same parameters, same
behavior, different API.

### Standalone mode (native protocol)

```bash
CONFIG SET maxmemory-policy allkeys-lru
CONFIG GET maxmemory
CONFIG GET *             # get all parameters
```

### Embedded mode (Elixir API)

```elixir
# Set a parameter
:ok = Ferricstore.Config.set("maxmemory-policy", "allkeys-lru")

# Get a single parameter (fast ETS read, ~100ns)
"allkeys-lru" = Ferricstore.Config.get_value("maxmemory-policy")

# Get parameters matching a pattern (returns list of {key, value} pairs)
pairs = Ferricstore.Config.get("*")            # all parameters
pairs = Ferricstore.Config.get("maxmemory*")   # matching pattern

# Read-only parameter
{:error, "ERR Unsupported CONFIG parameter: maxmemory (read-only)"} =
  Ferricstore.Config.set("maxmemory", "999")
```

Changes take effect immediately. A `[:ferricstore, :config, :changed]`
telemetry event is emitted on every successful `CONFIG SET`.

### Read-Write Parameters

| Parameter | Description | Applies to |
|-----------|-------------|------------|
| `maxmemory-policy` | Eviction policy (`volatile-lru`, `allkeys-lru`, `volatile-ttl`, `noeviction`) | Both |
| `notify-keyspace-events` | Keyspace notification flags (Redis's `K`, `E`, `g`, `$`, `h`, `l`, `s`, `z`, `t`, `A`). Commands from native and HTTP clients, including MULTI and pipelines, publish `__keyspace@0__:<key>` and `__keyevent@0__:<event>` messages, by this node's setting, to subscribers on every node; embedded API calls and expirations do not | Standalone only |
| `slowlog-log-slower-than` | Slowlog threshold in microseconds | Both |
| `slowlog-max-len` | Maximum slowlog entries | Both |
| `hz` | Server tick frequency (1-500) | Standalone only |
| `keydir-max-ram` | Maximum RAM for ETS keydir in bytes (default: 256 MB) | Both |
| `hot-cache-max-ram` | Maximum RAM for hot cache values in bytes | Both |
| `hot-cache-min-ram` | Minimum RAM for hot cache values in bytes (default: 64 MB) | Both |
| `hot-cache-max-value-size` | Maximum value size stored hot in ETS (default: 65536). Values above this are stored cold. | Both |

### Read-Only Parameters (CONFIG GET only)

These reflect the startup configuration and cannot be changed at runtime.

| Parameter | Description | Applies to |
|-----------|-------------|------------|
| `maxmemory` | Max memory budget in bytes | Both |
| `maxclients` | Maximum simultaneous client connections | Standalone only |
| `native-port` | TCP port | Standalone only |
| `data-dir` | Bitcask data directory | Both |
| `native-tls-port` | TLS port | Standalone only |
| `native-tls-cert-file` | PEM certificate path | Standalone only |
| `native-tls-key-file` | PEM key path | Standalone only |
| `native-tls-ca-cert-file` | CA certificate bundle path | Standalone only |
| `require-tls` | Whether plaintext is rejected | Standalone only |

### Namespace-Specific Configuration

FerricStore supports per-namespace tuning for group commit windows. The
namespace is derived from the key prefix (everything before the first `:`).

**Standalone mode:**

```bash
# Latency-sensitive keys: 1ms batch window
FERRICSTORE.CONFIG SET latency window_ms 1

# Analytics counters: 5ms batch window
FERRICSTORE.CONFIG SET analytics window_ms 5

# Reset to defaults
FERRICSTORE.CONFIG RESET analytics
```

**Embedded mode:**

```elixir
# Same thing via Elixir — call the Config command handler directly
alias Ferricstore.Commands.Server

# Set namespace config (builds a store map for the handler)
Server.handle("FERRICSTORE.CONFIG", ["SET", "latency", "window_ms", "1"], %{})
Server.handle("FERRICSTORE.CONFIG", ["SET", "analytics", "window_ms", "5"], %{})

# Reset
Server.handle("FERRICSTORE.CONFIG", ["RESET", "analytics"], %{})
```

> See [Raft Consensus & Durability](#raft-consensus--durability) and the
> [Architecture Guide](architecture.md) for how namespace-aware group commit works.
