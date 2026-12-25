# Commands Reference

This is the command reference for the native TCP server, embedded API, and FerricFlow.

Start here if you need command syntax, logical return values, embedded API equivalents, or native protocol mapping notes. For a first walkthrough, use [Getting Started](getting-started.md). For the KV store model and storage path, use [Key-Value Store](kv-store.md).

Native TCP clients normally use dedicated opcodes with typed map payloads. For
commands outside the compact opcode set, native clients use `COMMAND_EXEC` with
`{"command": "...", "args": [...]}`. The command examples below show the
logical command name and arguments, not a text wire protocol.

FerricFlow commands use the `FLOW.*` prefix and model durable workflow state:
create, claim due work, fused start/step execution, transition, retry, complete,
fail, cancel, signal, value refs, fanout, query, schedules, policies, and
governance.

## Command Surface Summary

### Implemented Command Families

FerricStore implements these command names and argument shapes across native TCP
mode and the embedded API:

GET, SET (EX/PX/EXAT/PXAT/NX/XX/GET/KEEPTTL), DEL, EXISTS, MGET, MSET, MSETNX, INCR, DECR, INCRBY, DECRBY, INCRBYFLOAT,
APPEND, STRLEN, GETSET, GETDEL, GETEX, SETNX, SETEX, PSETEX, GETRANGE, SETRANGE, LCS,
HSET, HMSET, HGET, HDEL, HMGET, HGETALL, HEXISTS, HKEYS, HVALS, HLEN, HINCRBY, HINCRBYFLOAT,
HSETNX, HSTRLEN, HRANDFIELD, HSCAN, HEXPIRE, HTTL, HPERSIST, HPEXPIRE, HPTTL, HEXPIRETIME, HEXPIREAT,
HPEXPIREAT, HPEXPIRETIME, HGETDEL, HGETEX, HSETEX,
LPUSH, RPUSH, LPOP, RPOP, LMPOP, LRANGE, LLEN, LINDEX, LSET, LREM, LTRIM, LPOS, LINSERT, LMOVE, RPOPLPUSH, LPUSHX, RPUSHX,
SADD, SREM, SMEMBERS, SISMEMBER, SMISMEMBER, SCARD, SRANDMEMBER, SPOP, SDIFF, SINTER, SUNION,
SDIFFSTORE, SINTERSTORE, SUNIONSTORE, SINTERCARD, SMOVE, SSCAN,
ZADD (NX/XX/GT/LT/CH/INCR), ZSCORE, ZRANK, ZREVRANK, ZRANGE, ZREVRANGE, ZCARD, ZREM, ZINCRBY,
ZCOUNT, ZPOPMIN, ZPOPMAX, ZRANDMEMBER, ZMSCORE, ZRANGEBYSCORE, ZREVRANGEBYSCORE, ZSCAN,
ZUNION, ZINTER, ZDIFF, ZUNIONSTORE, ZINTERSTORE, ZDIFFSTORE, ZINTERCARD, ZRANGESTORE,
ZRANGEBYLEX, ZREVRANGEBYLEX, ZLEXCOUNT, ZREMRANGEBYRANK, ZREMRANGEBYSCORE, ZREMRANGEBYLEX, ZMPOP,
XADD, XLEN, XRANGE, XREVRANGE, XREAD (including BLOCK), XTRIM, XDEL, XSETID, XINFO STREAM,
XINFO GROUPS, XINFO CONSUMERS, XGROUP CREATE, XGROUP DESTROY, XGROUP CREATECONSUMER,
XGROUP DELCONSUMER, XGROUP SETID, XREADGROUP, XACK, XPENDING, XCLAIM, XAUTOCLAIM,
EXPIRE, PEXPIRE, EXPIREAT, PEXPIREAT, TTL, PTTL, PERSIST, EXPIRETIME, PEXPIRETIME,
SETBIT, GETBIT, BITCOUNT, BITPOS, BITOP, BITFIELD, BITFIELD_RO,
PFADD, PFCOUNT, PFMERGE,
GEOADD, GEOPOS, GEODIST, GEOHASH, GEOSEARCH, GEOSEARCHSTORE,
PING, ECHO, TIME, LATENCY, DBSIZE, KEYS, FLUSHDB, FLUSHALL, INFO, TYPE, TOUCH, SORT, SORT_RO, UNLINK, RENAME, RENAMENX, COPY, RANDOMKEY,
OBJECT HELP/REFCOUNT, SCAN, CONFIG GET/SET/RESETSTAT/REWRITE,
SLOWLOG GET/LEN/RESET, COMMAND/COMMAND COUNT/COMMAND LIST/COMMAND INFO/COMMAND DOCS/COMMAND GETKEYS,
MULTI, EXEC, DISCARD, WATCH, UNWATCH, SUBSCRIBE, UNSUBSCRIBE, PSUBSCRIBE, PUNSUBSCRIBE, PUBLISH,
SSUBSCRIBE, SUNSUBSCRIBE, SPUBLISH, PUBSUB SHARDCHANNELS/SHARDNUMSUB,
CLIENT ID/SETNAME/GETNAME/INFO/LIST/TRACKING/CACHING/TRACKINGINFO/GETREDIR, HELLO, AUTH, QUIT, RESET

### FerricStore-Native Flow Commands

Flow commands are FerricStore-native workflow commands, not FerricStore
data-structure commands. They are exposed through native TCP mode and the embedded API:

`FLOW.CREATE`, `FLOW.CREATE_MANY`, `FLOW.VALUE.PUT`, `FLOW.VALUE.MGET`, `FLOW.SIGNAL`,
`FLOW.SPAWN_CHILDREN`, `FLOW.GET`, `FLOW.CLAIM_DUE`, `FLOW.RECLAIM`,
`FLOW.EXTEND_LEASE`, `FLOW.COMPLETE`, `FLOW.COMPLETE_MANY`, `FLOW.RETRY`,
`FLOW.RETRY_MANY`, `FLOW.FAIL`, `FLOW.FAIL_MANY`, `FLOW.CANCEL`,
`FLOW.CANCEL_MANY`, `FLOW.TRANSITION`, `FLOW.TRANSITION_MANY`,
`FLOW.START_AND_CLAIM`, `FLOW.STEP_CONTINUE`, `FLOW.RUN_STEPS_MANY`,
`FLOW.REWIND`, `FLOW.STATS`, `FLOW.INFO`, `FLOW.HISTORY`,
`FLOW.POLICY.SET`, `FLOW.POLICY.GET`, `FLOW.ATTRIBUTES`,
`FLOW.ATTRIBUTE_VALUES`, `FLOW.QUERY`, `FLOW.QUERY.INDEXES`,
`FLOW.RETENTION_CLEANUP`,
`FLOW.SCHEDULE.CREATE`, `FLOW.SCHEDULE.GET`, `FLOW.SCHEDULE.LIST`,
`FLOW.SCHEDULE.FIRE`, `FLOW.SCHEDULE.FIRE_DUE`, `FLOW.SCHEDULE.PAUSE`,
`FLOW.SCHEDULE.RESUME`, `FLOW.SCHEDULE.DELETE`, `FLOW.EFFECT.RESERVE`,
`FLOW.EFFECT.CONFIRM`, `FLOW.EFFECT.FAIL`, `FLOW.EFFECT.COMPENSATE`,
`FLOW.EFFECT.GET`, `FLOW.APPROVAL.REQUEST`, `FLOW.APPROVAL.APPROVE`,
`FLOW.APPROVAL.REJECT`, `FLOW.APPROVAL.GET`, `FLOW.APPROVAL.LIST`,
`FLOW.CIRCUIT.OPEN`, `FLOW.CIRCUIT.CLOSE`, `FLOW.CIRCUIT.GET`,
`FLOW.BUDGET.RESERVE`, `FLOW.BUDGET.COMMIT`, `FLOW.BUDGET.RELEASE`,
`FLOW.BUDGET.GET`, `FLOW.BUDGET.LIST`, `FLOW.LIMIT.LEASE`,
`FLOW.LIMIT.SPEND`, `FLOW.LIMIT.RELEASE`, `FLOW.LIMIT.GET`,
`FLOW.LIMIT.LIST`, `FLOW.GOVERNANCE.LEDGER`, and
`FLOW.GOVERNANCE.OVERVIEW`.

Flow attributes are small indexed metadata fields for query and dashboard
filters. They are separate from payload and named value refs:

```text
FLOW.CREATE order-1 TYPE order STATE queued ATTRIBUTE tenant acme ATTRIBUTE region us
FLOW.TRANSITION order-1 queued charged LEASE_TOKEN <token> FENCING 1 ATTRIBUTE_MERGE phase charge
FLOW.STATS order STATE queued ATTRIBUTE tenant acme
FLOW.QUERY FQL1 "FROM runs WHERE partition_key = @partition AND type = @type AND state = @state AND attribute.tenant = @tenant ORDER BY updated_at_ms ASC LIMIT 100 RETURN RECORDS" partition tenant-a type order state queued tenant acme
```

Use `FLOW.QUERY` as the versioned read/query envelope. The OSS default provider
supports authoritative point/history reads and every bounded shape advertised
by the capability manifest:

```text
FLOW.QUERY FQL1 "FROM runs WHERE partition_key = 'tenant-a' AND run_id = 'order-1' RETURN RECORD"
FLOW.QUERY FQL1 "FROM runs WHERE partition_key = @partition AND run_id = @flow_id RETURN RECORD" partition tenant-a flow_id order-1
FLOW.QUERY FQL1 "FROM runs WHERE partition_key = @partition AND run_id = @flow_id RETURN RECORD (run_id, state, attributes)" partition tenant-a flow_id order-1
FLOW.QUERY FQL1 "EXPLAIN FROM runs WHERE partition_key = @partition AND run_id = @flow_id RETURN RECORD" partition tenant-a flow_id order-1
FLOW.QUERY FQL1 "FROM runs WHERE partition_key = @partition AND parent_flow_id = @parent ORDER BY updated_at_ms DESC LIMIT 50 RETURN RECORDS" partition tenant-a parent checkout-root
```

Collection reads require one `partition_key` equality. A point read that omits
it addresses only the run ID's deterministic auto-partition; explicitly
partitioned runs require the predicate. The OSS default includes bounded
composite collections, exact `RETURN COUNT`, cursors, statistics, index status,
and full explain analysis. The planner, indexes, and FlowGuard primitives are
OSS features. Enterprise uses the same provider and may add enterprise
metadata scope and policy integration without changing the query contracts.

```text
FLOW.QUERY FQL1 "FROM runs WHERE partition_key = @partition AND state = 'failed' ORDER BY updated_at_ms DESC LIMIT 50 RETURN RECORDS" partition tenant-a
FLOW.QUERY FQL1 "FROM runs WHERE partition_key = @partition AND type = 'order' RETURN COUNT" partition tenant-a
```

All editions reject unadvertised shapes and predicate or ordering combinations
that have no bounded plan. See the [Flow Query Guide](../docs/flow-query.md) for
the complete FQL1, EXPLAIN, result, index, and operational reference.

Bare record returns use a structural allowlist including attributes and state
metadata. Add up to 32 source-specific fields after `RETURN RECORD` or
`RETURN RECORDS` to return a sparse map, for example
`(run_id, state, attribute['customer'])`. Projection occurs after
authorization, authoritative recheck, ordering, and cursor derivation, so it
reduces encoding and transfer work without weakening correctness. The
allowlist always excludes payload/result/error refs, named values, child
bookkeeping, and worker lease/fencing credentials.

Durable schedules create Flow targets from one-shot, delay, interval, or cron
rules. Recurring targets cannot use a fixed target `id`; set `id_prefix` to
choose the generated prefix, or omit it to use the schedule ID. One-shot and
delay targets may use a fixed `id`:

```text
FLOW.SCHEDULE.CREATE billing-sweep KIND interval EVERY_MS 60000 CATCHUP_POLICY fire_once OVERLAP_POLICY queue_after_previous TARGET <typed-map>
FLOW.SCHEDULE.GET billing-sweep
FLOW.SCHEDULE.LIST KIND interval STATE active COUNT 100
FLOW.SCHEDULE.PAUSE billing-sweep
FLOW.SCHEDULE.RESUME billing-sweep
FLOW.SCHEDULE.DELETE billing-sweep
```

`fire_once` is the default and only interval catch-up policy. When an interval
is at least one complete period overdue, one target is created, additional
elapsed occurrences are counted in `coalesced_count`, and the next run is one
interval after recovery. This is an O(1) calculation and never replays a burst
of missed work. `fire_count` counts targets actually created; coalesced
occurrences do not consume `max_fires`.

This bounded recovery rule applies only to intervals. An overdue cron schedule
advances one matching occurrence per successful automatic fire. Use an
interval when recovery must remain O(1) after extended downtime. A schedule is
transiently `running` while its due occurrence is claimed; the complete state
set is `active`, `paused`, `running`, `completed`, `failed`, and `cancelled`.
Unknown or duplicate schedule options and create target fields are rejected.
List state filters must use that state set or `all`, and `from_ms` cannot exceed
`to_ms`. A planning failure persists `end_reason: planning_failed` and
`last_planning_error` without creating a target.

Schedule create, get, fire, pause, resume, and list responses include the
complete recurrence shape. `created_at_ms`, `every_ms`, `cron`, and
`overlap_retry_ms` are always present; non-applicable optional values are
null. Lists are globally ordered by next due time and ID (reversed by `REV`),
scan the durable exact-type catalog in bounded pages, and hydrate only the
requested top results. There is no fixed total-candidate ceiling.

The built-in scheduler owns automatic due execution. `FLOW.SCHEDULE.FIRE_DUE`
is exposed for tests, administration, or deployments that intentionally use a
custom scheduler; its result includes `claimed`, `fired`, `skipped`,
`coalesced`, and bounded per-schedule `errors`. A failure to request a later
claim wave is returned separately as `claim_error`, preserving the invariant
that every claimed schedule has exactly one fired, skipped, or error outcome.
Do not run an unnecessary second polling loop alongside the built-in
scheduler. See [Flow Schedules](../docs/flow-schedules.md) for timing, overlap,
pause/resume, and recovery semantics.

Bound the total non-terminal lifetime of a Flow with a type policy or a
per-create override:

```text
FLOW.POLICY.SET order MAX_ACTIVE_MS 300000
FLOW.CREATE order-1 TYPE order STATE queued MAX_ACTIVE_MS 60000
FLOW.CREATE order-no-deadline TYPE order STATE queued MAX_ACTIVE_MS INFINITY
```

The limit is measured from Flow creation, is type-level rather than state-level,
and includes queued, scheduled, running, and retry time. An overdue Flow fails
with history reason `max_active_ms`.

`FLOW.CLAIM_DUE ... BLOCK 5000` waits up to five seconds for work and returns as
soon as there is some: a Flow another command creates or moves to the claimed
state, one whose `RUN_AT` comes, a parent whose last child ends, or a running
Flow whose worker let its lease run out. `BLOCK 0` waits without end.

`FLOW.GET` and claims return named values with `VALUE <name>`. With
`VALUE_MAX_BYTES 65536` a value over that size stays out of `values`; the reply
lists it in `value_omitted`, with its size in `value_sizes`, and
`FLOW.VALUE.MGET` reads it when it is needed.

An approval that nobody decided before it expired reads as `expired`, in
`FLOW.APPROVAL.GET`, `FLOW.APPROVAL.LIST` and the counts of
`FLOW.GOVERNANCE.OVERVIEW`.

Configure execution ordering independently for each state in the type policy:

```text
FLOW.POLICY.SET order STATE queued MODE FIFO STATE review MODE PARALLEL
```

States are parallel unless configured otherwise. FIFO is a property of the
type/state/partition lane, so it cannot be overridden by an individual create,
transition, or claim command. FIFO states require a partition key and do not
support priority ordering.

Policy updates patch the existing snapshot by default, including nested state
settings. Use `REPLACE TRUE` for an intentional full replacement. Both
`FLOW.POLICY.SET` and `FLOW.POLICY.GET` return the replicated monotonic
`generation`. A caller that read generation 7 can require compare-and-swap:

```text
FLOW.POLICY.SET order EXPECTED_GENERATION 7 STATE queued MODE FIFO
```

A mismatched generation returns `ERR stale flow policy generation` without
changing the policy. Enabling FIFO on a populated state uses the existing
durable state-entry order. Already-issued parallel leases are not revoked; new
claims remain blocked behind the earliest active lane entry while those leases
drain.

Use attributes for values you want to filter or count by, such as tenant,
region, campaign, device group, or model. Use value refs for large bytes or
state-specific data. Attribute query projection is asynchronous, so use
`CONSISTENT_PROJECTION true` when an admin/debug read must wait for projection
catch-up.

State metadata is per logical Flow state. It is retained with the record/history
for that state and does not overwrite metadata stored for earlier states:

```text
FLOW.POLICY.SET order INDEXED_STATE_META version
FLOW.CREATE order-1 TYPE order STATE accept STATE_META version 1
FLOW.COMPLETE order-1 <lease-token> FENCING <fencing-token> STATE_META version 3
FLOW.QUERY FQL1 "FROM runs WHERE partition_key = @partition AND type = @type AND state_meta.accept.version = @version ORDER BY updated_at_ms ASC LIMIT 100 RETURN RECORDS" partition tenant-a type order version 1
```

Only one state metadata key can be indexed per Flow type. Non-indexed state
metadata is still returned by `FLOW.GET`, but broad `state_meta` search requires
the type policy to index the searched key. Changing the indexed state metadata
key backfills existing Flow records of that type and removes stale query rows
for the previous key.

Production semantics, retry policy, history caps, LMDB cold projection, and
operator metrics are documented in `docs/flow-production-readiness.md` and
`docs/flow-retry-policy.md`. The Elixir workflow SDK for the embedded API is
documented in `guides/flow-elixir-sdk.md`.

### Command-Specific Differences

| Command | Difference |
|---------|-----------|
| `ZRANGE` | `BYLEX` reads every member of the set to answer the range |
| `ZADD`/`ZINCRBY` | Scores must be finite: `+inf`, `-inf` and `inf` answer `ERR value is not a valid float` (Redis stores them). They remain valid as range bounds |
| `SCAN`, `HSCAN`/`SSCAN`/`ZSCAN` | The cursor is an opaque text, not a number. Start with `0`, pass each reply's cursor back as it is, and stop at `0`. A page can be empty before the end |
| `FLUSHDB`/`FLUSHALL` | `ASYNC`/`SYNC` accepted but both execute synchronously; true async reclaim happens during Bitcask merge |
| `UNLINK` | Semantically identical to `DEL` -- async reclaim is deferred to Bitcask merge |
| `OBJECT ENCODING` | Returns type-specific logical encodings (`"embstr"`, `"raw"`, `"hashtable"`, `"quicklist"`, `"skiplist"`, `"stream"`) rather than exposing internal storage layouts |
| `OBJECT FREQ` | Returns the LFU counter from keydir |
| `OBJECT IDLETIME` | Returns idle seconds derived from LFU last-decrement-time |
| `SELECT` | Returns error -- FerricStore is single-database |
| `INFO` | Returns FerricStore-specific sections (`raft`, `bitcask`, `ferricstore`, `keydir_analysis`, `namespace_config`) |
| `WAIT` | Always returns `0` immediately (no replica acknowledgement) |
| `BLPOP`/`BRPOP`/`BLMOVE`/`BLMPOP`/`BZPOPMIN`/`BZPOPMAX`/`BZMPOP` | Supported by native TCP and as one isolated transport-gateway request; not available in embedded mode |
| `XREAD BLOCK`/`XREADGROUP BLOCK` | Supported by native TCP and as one isolated transport-gateway request via stream waiters; not available in embedded mode |

### FerricStore-Only Commands

These are FerricStore-native commands:

`CAS`, `LOCK`, `UNLOCK`, `EXTEND`, `RATELIMIT.ADD`, `FETCH_OR_COMPUTE`,
`FETCH_OR_COMPUTE_RESULT`, `FETCH_OR_COMPUTE_ERROR`, `FERRICSTORE.CONFIG`,
`FERRICSTORE.METRICS`, `FERRICSTORE.HOTNESS`, `FERRICSTORE.KEY_INFO`, `FERRICSTORE.DOCTOR`,
`CLUSTER.HEALTH`, `CLUSTER.STATS`, `CLUSTER.KEYSLOT`, `CLUSTER.SLOTS`

### Command Names Not Yet Supported

`EVAL`, `EVALSHA`, `EVALSHA_RO`, `EVAL_RO` (Lua scripting),
`OBJECT` extended subcommands (`OBJECT PERSIST`, `OBJECT COPY`),
`CLUSTER` (full cluster command family),
`DUMP`, `RESTORE`, `MIGRATE`, `MOVE`,
`CLIENT KILL`, `CLIENT NO-EVICT`, `CLIENT PAUSE`, `CLIENT UNPAUSE`,
`DEBUG` (most subcommands)

---

## String Commands

String commands operate on simple key-value pairs. Values are stored as raw byte strings in Bitcask. All writes go through Raft group-commit.

### GET

Retrieves the value of a key. Returns a `WRONGTYPE` error if the key holds a non-string data structure (hash, list, set, zset). FerricStore detects data structure types by peeking at ETF header bytes without deserializing the entire value.

| | |
|---|---|
| **Protocol command** | `GET key` |
| **Embedded API** | `FerricStore.get(key)` |
| **Return** | Bulk string, or `_` (null) if key does not exist |
| **Elixir return** | `{:ok, binary()}` or `{:ok, nil}` |
| **Status** | Supported |

### SET

Sets a string value with optional expiry and conditional flags.

| | |
|---|---|
| **Protocol command** | `SET key value [EX seconds \| PX milliseconds \| EXAT unix-sec \| PXAT unix-ms] [NX\|XX] [IFEQ value \| IFNE value] [GET] [KEEPTTL]` |
| **Embedded API** | `FerricStore.set(key, value, ttl: ms)` |
| **Return** | `+OK` on success, `_` (null) when NX/XX condition fails. With `GET`: returns old value or null. |
| **Elixir return** | `:ok` on success, `{:ok, nil}` when condition fails |

**Options:**
- `EX seconds` -- set expiry in seconds (must be > 0)
- `PX milliseconds` -- set expiry in milliseconds (must be > 0)
- `EXAT unix-sec` -- set absolute expiry as Unix timestamp in seconds
- `PXAT unix-ms` -- set absolute expiry as Unix timestamp in milliseconds
- `NX` -- only set if key does not exist
- `XX` -- only set if key already exists
- `IFEQ value` / `IFNE value` -- only set if the current string equals / differs from `value` (Redis 8.4; a missing key counts as different); inside MULTI they need cluster feature level 5
- `GET` -- return the old value stored at key (or null if key didn't exist)
- `KEEPTTL` -- retain the existing TTL on the key (cannot combine with EX/PX/EXAT/PXAT)

**Status:** Supported -- all SET options supported.

**FerricStore behavior:** Expiry is stored as an absolute HLC timestamp (`expire_at_ms`). Writes go through Raft group-commit -- the ETS keydir is updated immediately (sub-microsecond read visibility) while Bitcask persistence is batched.

### DEL

Deletes one or more keys. Handles both plain string keys and compound data structure keys (hash, list, set, zset) by cleaning up all sub-keys and type metadata.

| | |
|---|---|
| **Protocol command** | `DEL key [key ...]` |
| **Embedded API** | `FerricStore.del(key)` |
| **Return** | Integer -- number of keys deleted |
| **Elixir return** | `:ok` |
| **Status** | Supported |

### EXISTS

Returns the count of keys that exist. Checks both plain keys and compound data structure type metadata.

| | |
|---|---|
| **Protocol command** | `EXISTS key [key ...]` |
| **Embedded API** | `FerricStore.exists(key)` |
| **Return** | Integer -- count of existing keys (a key is counted once for each time it appears in the argument list) |
| **Elixir return** | `true` or `false` (single key) |
| **Status** | Supported |

### MGET

Returns values for multiple keys. Returns `nil` for keys that do not exist.

| | |
|---|---|
| **Protocol command** | `MGET key [key ...]` |
| **Embedded API** | `FerricStore.mget(keys)` |
| **Return** | Array of bulk strings / nulls |
| **Elixir return** | `{:ok, [binary() \| nil]}` |
| **Status** | Supported |

### MSET

Sets multiple key-value pairs atomically. Never fails (always overwrites).

| | |
|---|---|
| **Protocol command** | `MSET key value [key value ...]` |
| **Embedded API** | `FerricStore.mset(map)` |
| **Return** | `+OK` |
| **Elixir return** | `:ok` |
| **Status** | Supported |

**Validation:** Rejects empty keys and keys larger than 65,535 bytes.

**Atomicity:** Every key must hash to the same slot. A cross-slot request returns
`CROSSSLOT` before any mutation; an accepted request is applied as one replicated
state-machine command.

### MSETNX

Sets multiple keys only if NONE of the keys exist. Returns 0 if any key already exists (none are set).

| | |
|---|---|
| **Protocol command** | `MSETNX key value [key value ...]` |
| **Embedded API** | `FerricStore.msetnx(map)` |
| **Return** | Integer -- `1` (all set) or `0` (none set) |
| **Elixir return** | `{:ok, true}` or `{:ok, false}` |
| **Status** | Supported |

**Atomicity:** Every key must hash to the same slot. A cross-slot request returns
`CROSSSLOT` before checking or writing any key. The existence check and all
writes run in one replicated state-machine command.

### INCR / DECR / INCRBY / DECRBY

Atomically increment or decrement integer values. If the key does not exist, it is initialized to `0` before the operation.

| | |
|---|---|
| **Protocol command** | `INCR key`, `DECR key`, `INCRBY key increment`, `DECRBY key decrement` |
| **Embedded API** | `FerricStore.incr(key)`, `FerricStore.decr(key)`, `FerricStore.incr_by(key, n)`, `FerricStore.decr_by(key, n)` |
| **Return** | Integer -- the new value |
| **Elixir return** | `{:ok, integer()}` |
| **Status** | Supported |

**Error:** Returns `ERR value is not an integer or out of range` if the value is not a valid integer.

### INCRBYFLOAT

Atomically increment a value by a floating point amount. If the key does not exist, it is initialized to `0.0`. Rejects `inf` and `NaN`.

| | |
|---|---|
| **Protocol command** | `INCRBYFLOAT key increment` |
| **Embedded API** | `FerricStore.incr_by_float(key, delta)` |
| **Return** | Bulk string -- the new value as a string |
| **Elixir return** | `{:ok, binary()}` |
| **Status** | Supported |

### APPEND

Appends a value to an existing string. If the key does not exist, it is created with the given value.

| | |
|---|---|
| **Protocol command** | `APPEND key value` |
| **Embedded API** | `FerricStore.append(key, value)` |
| **Return** | Integer -- the new length in bytes |
| **Elixir return** | `{:ok, integer()}` |
| **Status** | Supported |

### STRLEN

Returns the byte length of the string stored at key. Returns `0` if the key does not exist.

| | |
|---|---|
| **Protocol command** | `STRLEN key` |
| **Embedded API** | `FerricStore.strlen(key)` |
| **Return** | Integer |
| **Elixir return** | `{:ok, integer()}` |
| **Status** | Supported |

### GETSET

Atomically sets a key and returns the old value. Prefer `SET ... GET` for new clients, but `GETSET` is still supported.

| | |
|---|---|
| **Protocol command** | `GETSET key value` |
| **Embedded API** | `FerricStore.getset(key, value)` |
| **Return** | Bulk string (old value) or null |
| **Elixir return** | `{:ok, binary() \| nil}` |
| **Status** | Supported |

### GETDEL

Atomically gets and deletes a key.

| | |
|---|---|
| **Protocol command** | `GETDEL key` |
| **Embedded API** | `FerricStore.getdel(key)` |
| **Return** | Bulk string or null |
| **Elixir return** | `{:ok, binary() \| nil}` |
| **Status** | Supported |

### GETEX

Gets a key and optionally updates its TTL.

| | |
|---|---|
| **Protocol command** | `GETEX key [EX seconds \| PX ms \| EXAT ts \| PXAT ms_ts \| PERSIST]` |
| **Embedded API** | `FerricStore.getex(key, ttl: ms)` |
| **Return** | Bulk string or null |
| **Elixir return** | `{:ok, binary() \| nil}` |
| **Status** | Supported -- all five TTL options supported |

### SETNX

Sets a key only if it does not already exist.

| | |
|---|---|
| **Protocol command** | `SETNX key value` |
| **Embedded API** | `FerricStore.setnx(key, value)` |
| **Return** | Integer -- `1` (set) or `0` (not set) |
| **Elixir return** | `{:ok, true}` or `{:ok, false}` |
| **Status** | Supported |

### SETEX / PSETEX

Sets a key with an expiry.

| | |
|---|---|
| **Protocol command** | `SETEX key seconds value`, `PSETEX key milliseconds value` |
| **Embedded API** | `FerricStore.setex(key, seconds, value)`, `FerricStore.psetex(key, ms, value)` |
| **Return** | `+OK` |
| **Elixir return** | `:ok` |
| **Status** | Supported. TTL must be > 0. |

### GETRANGE

Returns a substring of the string value by byte range. Supports negative indices (from end).

| | |
|---|---|
| **Protocol command** | `GETRANGE key start end` |
| **Embedded API** | `FerricStore.getrange(key, start, stop)` |
| **Return** | Bulk string (empty if key missing or range invalid) |
| **Elixir return** | `{:ok, binary()}` |
| **Status** | Supported |

### SETRANGE

Overwrites part of a string starting at the given byte offset. If the key does not exist, creates a zero-padded string.

| | |
|---|---|
| **Protocol command** | `SETRANGE key offset value` |
| **Embedded API** | `FerricStore.setrange(key, offset, value)` |
| **Return** | Integer -- the new string length |
| **Elixir return** | `{:ok, integer()}` |
| **Status** | Supported |

### LCS

The longest common subsequence of two strings (a missing key is an empty
string). LEN answers its length; IDX answers the matching ranges, from the
end, as `{"matches" => [[[a_start, a_end], [b_start, b_end]] ...], "len" =>
length}`, with MINMATCHLEN dropping shorter ranges and WITHMATCHLEN adding
each range's length. It takes O(len(a) * len(b)); strings whose lengths
multiply past 16,777,216 are refused. The keys must share a hash slot. Inside
MULTI it needs cluster feature level 12.

| | |
|---|---|
| **Protocol command** | `LCS key1 key2 [LEN] [IDX] [MINMATCHLEN len] [WITHMATCHLEN]` |
| **Return** | Bulk string, integer (LEN) or map (IDX) |
| **Status** | Supported |

---

## Hash Commands

Each hash field is stored as an individual compound key in the shared shard Bitcask: `H:user_key\0field_name -> value`. This allows individual field access without reading the entire hash. Type metadata is maintained by `TypeRegistry` -- using a hash command on a key that holds a different type returns `WRONGTYPE`.

### HSET

Sets one or more field-value pairs. Returns the number of NEW fields added (not updated).

| | |
|---|---|
| **Protocol command** | `HSET key field value [field value ...]` |
| **Embedded API** | `FerricStore.hset(key, map)` |
| **Return** | Integer -- count of new fields added |
| **Elixir return** | `:ok` |
| **Status** | Supported |

### HMSET

Sets one or more field-value pairs, as HSET does, and answers `OK`. Redis
deprecates it in favor of HSET; FerricStore serves it for older clients.
Inside MULTI it needs cluster feature level 12.

| | |
|---|---|
| **Protocol command** | `HMSET key field value [field value ...]` |
| **Return** | Simple string `OK` |
| **Status** | Supported |

### HGET

Returns the value of a single field.

| | |
|---|---|
| **Protocol command** | `HGET key field` |
| **Embedded API** | `FerricStore.hget(key, field)` |
| **Return** | Bulk string or null |
| **Elixir return** | `{:ok, binary() \| nil}` |
| **Status** | Supported |

### HDEL

Deletes one or more fields. Cleans up type metadata if the hash becomes empty.

| | |
|---|---|
| **Protocol command** | `HDEL key field [field ...]` |
| **Embedded API** | `FerricStore.hdel(key, fields)` |
| **Return** | Integer -- count of fields deleted |
| **Elixir return** | `{:ok, integer()}` |
| **Status** | Supported |

### HMGET

Returns values for multiple fields. Missing fields return null.

| | |
|---|---|
| **Protocol command** | `HMGET key field [field ...]` |
| **Embedded API** | `FerricStore.hmget(key, fields)` |
| **Return** | Array of bulk strings / nulls |
| **Elixir return** | `{:ok, [binary() \| nil]}` |
| **Status** | Supported |

### HGETALL

Returns all fields and values as a flat list: `[field1, value1, field2, value2, ...]`.

| | |
|---|---|
| **Protocol command** | `HGETALL key` |
| **Embedded API** | `FerricStore.hgetall(key)` |
| **Return** | Array (flat interleaved) or Map in native TCP mode |
| **Elixir return** | `{:ok, map()}` |
| **Status** | Supported |

### HEXISTS / HLEN / HKEYS / HVALS

| Command | Syntax | Return |
|---------|--------|--------|
| `HEXISTS` | `HEXISTS key field` | `1` if exists, `0` if not |
| `HLEN` | `HLEN key` | Integer -- field count |
| `HKEYS` | `HKEYS key` | Array of field names |
| `HVALS` | `HVALS key` | Array of values |

All return empty results (0, []) for non-existent keys. native TCP mode.

### HINCRBY / HINCRBYFLOAT

Atomically increment hash field values. If the field does not exist, it is initialized to `0`.

| | |
|---|---|
| **Protocol command** | `HINCRBY key field increment`, `HINCRBYFLOAT key field increment` |
| **Embedded API** | `FerricStore.hincrby(key, field, n)`, `FerricStore.hincrbyfloat(key, field, delta)` |
| **Return** | Integer (HINCRBY) or bulk string (HINCRBYFLOAT) |
| **Status** | Supported |

### HSETNX

Sets a field only if it does not exist.

| | |
|---|---|
| **Protocol command** | `HSETNX key field value` |
| **Return** | `1` (set) or `0` (not set) |
| **Status** | Supported |

### HSTRLEN

Returns the string length of a hash field value. Returns `0` for missing fields.

| | |
|---|---|
| **Protocol command** | `HSTRLEN key field` |
| **Return** | Integer |
| **Status** | Supported |

### HRANDFIELD

Returns random field(s). Negative count allows duplicates.

| | |
|---|---|
| **Protocol command** | `HRANDFIELD key [count [WITHVALUES]]` |
| **Return** | Bulk string (single), array (multiple) |
| **Status** | Supported. Negative count behavior allows repeated fields. |

### HSCAN

Cursor-based iteration over hash fields with optional pattern matching.

| | |
|---|---|
| **Protocol command** | `HSCAN key cursor [MATCH pattern] [COUNT count] [NOVALUES]` |
| **Return** | `[next_cursor, [field, value, ...]]`, or `[next_cursor, [field, ...]]` with NOVALUES |
| **Status** | The cursor is an opaque text: start with `0`, pass each reply's cursor back as it is, and stop at `0`. Default COUNT is 10. |

### Hash Field TTL

FerricStore supports per-field expiry on hash fields:

| Command | Syntax | Return |
|---------|--------|--------|
| `HEXPIRE` | `HEXPIRE key seconds [NX\|XX\|GT\|LT] FIELDS count field [field ...]` | List of `1` (set) / `2` (deleted: TTL 0) / `0` (condition not met) / `-2` (field missing) |
| `HTTL` | `HTTL key FIELDS count field [field ...]` | List of TTL seconds / `-1` (no expiry) / `-2` (missing) |
| `HPERSIST` | `HPERSIST key FIELDS count field [field ...]` | List of `1` (removed) / `-1` (no expiry) / `-2` (missing) |
| `HPEXPIRE` | `HPEXPIRE key ms [NX\|XX\|GT\|LT] FIELDS count field [field ...]` | Same as HEXPIRE but milliseconds |
| `HPTTL` | `HPTTL key FIELDS count field [field ...]` | Same as HTTL but milliseconds |
| `HEXPIRETIME` | `HEXPIRETIME key FIELDS count field [field ...]` | Absolute Unix timestamp (seconds) |
| `HEXPIREAT` | `HEXPIREAT key unix-seconds [NX\|XX\|GT\|LT] FIELDS count field [field ...]` | Same as HEXPIRE; a time already past deletes the field (`2`) |
| `HPEXPIREAT` | `HPEXPIREAT key unix-ms [NX\|XX\|GT\|LT] FIELDS count field [field ...]` | Same as HEXPIREAT but milliseconds |
| `HPEXPIRETIME` | `HPEXPIRETIME key FIELDS count field [field ...]` | Absolute Unix timestamp (milliseconds) |
| `HGETDEL` | `HGETDEL key FIELDS count field [field ...]` | List of values (nil for missing) |
| `HGETEX` | `HGETEX key [EX sec\|PX ms\|EXAT ts\|PXAT ms\|PERSIST] FIELDS count field [...]` | List of values; a TTL of 0 or a past time deletes the fields |
| `HSETEX` | `HSETEX key [FNX\|FXX] [EX sec\|PX ms\|EXAT ts\|PXAT ms\|KEEPTTL] FIELDS count field value [...]` | `1` when set, `0` when FNX/FXX refused; without an expiry option it clears the fields' TTL |
| `HSETEX` (FerricStore form) | `HSETEX key seconds field value [field value ...]` | Count of new fields |

Inside MULTI, HEXPIREAT, HPEXPIREAT and HPEXPIRETIME need cluster feature level 12.

**Status:** Supported for native TCP and embedded command handlers.

---

## List Commands

Lists are stored via `ListOps` using compound keys. Each element is individually addressable. Push operations notify any blocking waiters (`BLPOP`/`BRPOP`).

### LPUSH / RPUSH

Push one or more elements to the head or tail. Returns the new list length.

| | |
|---|---|
| **Protocol command** | `LPUSH key element [element ...]`, `RPUSH key element [element ...]` |
| **Embedded API** | `FerricStore.lpush(key, elements)`, `FerricStore.rpush(key, elements)` |
| **Return** | Integer -- new length |
| **Elixir return** | `{:ok, integer()}` |
| **Status** | Supported |

### LPOP / RPOP

Pop one or more elements from head or tail.

| | |
|---|---|
| **Protocol command** | `LPOP key [count]`, `RPOP key [count]` |
| **Embedded API** | `FerricStore.lpop(key)`, `FerricStore.rpop(key)` |
| **Return** | Bulk string (single pop), Array (counted pop), null (empty/missing) |
| **Elixir return** | `{:ok, binary() \| nil}` |
| **Status** | Supported. Count=0 returns empty list if key exists, nil if not. |

### LRANGE

Returns elements in the specified range. Supports negative indices.

| | |
|---|---|
| **Protocol command** | `LRANGE key start stop` |
| **Embedded API** | `FerricStore.lrange(key, start, stop)` |
| **Return** | Array of bulk strings |
| **Elixir return** | `{:ok, [binary()]}` |
| **Status** | Supported |

### LLEN / LINDEX / LSET / LREM / LTRIM / LPOS / LINSERT

| Command | Syntax | Return | Notes |
|---------|--------|--------|-------|
| `LLEN` | `LLEN key` | Integer | native TCP mode |
| `LINDEX` | `LINDEX key index` | Bulk string / null | Supports negative indices |
| `LSET` | `LSET key index element` | `+OK` or error | native TCP mode |
| `LREM` | `LREM key count element` | Integer (removed count) | count>0: head-to-tail, count<0: tail-to-head, count=0: all |
| `LTRIM` | `LTRIM key start stop` | `+OK` | native TCP mode |
| `LPOS` | `LPOS key element [RANK r] [COUNT c] [MAXLEN m]` | Integer / Array / null | RANK 0 is invalid |
| `LINSERT` | `LINSERT key BEFORE\|AFTER pivot element` | Integer (new length) / `-1` (pivot not found) | native TCP mode |

### LMOVE / RPOPLPUSH

Atomically pops from one list and pushes to another.

| | |
|---|---|
| **Protocol command** | `LMOVE source destination LEFT\|RIGHT LEFT\|RIGHT` |
| **Embedded API** | `FerricStore.lmove(src, dst, from, to)` |
| **Status** | Supported. `RPOPLPUSH` is an alias for `LMOVE source dest RIGHT LEFT`. |

### LPUSHX / RPUSHX

Push only if the list already exists. Returns 0 if the key does not exist.

| | |
|---|---|
| **Protocol command** | `LPUSHX key element [element ...]`, `RPUSHX key element [element ...]` |
| **Status** | Supported |

### LMPOP

Pops up to `count` elements (one by default) from the first of the keys that
holds a list with elements, and answers `[key, [element ...]]`, or nil when
none has. The keys must share a hash slot. Of several keys, which one has
elements is decided where the pops apply (from cluster feature level 12; one
key's pop is a single write already). Inside MULTI it needs level 12.

| | |
|---|---|
| **Protocol command** | `LMPOP numkeys key [key ...] LEFT\|RIGHT [COUNT count]` |
| **Return** | Array `[key, [element ...]]` or nil |
| **Status** | Supported |

### BLPOP / BRPOP / BLMOVE / BLMPOP

Blocking variants of pop/move. These are only available in native TCP mode -- not in embedded mode. When the list is empty, the connection blocks until an element is pushed or the timeout expires.

---

## Set Commands

Each set member is stored as a compound key `S:user_key\0member -> "1"`. This allows O(1) membership testing.

### SADD / SREM

| | |
|---|---|
| **Protocol command** | `SADD key member [member ...]`, `SREM key member [member ...]` |
| **Embedded API** | `FerricStore.sadd(key, members)`, `FerricStore.srem(key, members)` |
| **Return** | Integer -- count of members added/removed |
| **Elixir return** | `{:ok, integer()}` |
| **Status** | Supported. Type metadata cleaned up when set becomes empty. |

### SMEMBERS / SISMEMBER / SCARD

| Command | Syntax | Return |
|---------|--------|--------|
| `SMEMBERS` | `SMEMBERS key` | Array of members |
| `SISMEMBER` | `SISMEMBER key member` | `1` or `0` |
| `SCARD` | `SCARD key` | Integer -- set size |

All native TCP mode. Non-existent keys return empty/0.

### SRANDMEMBER / SPOP

| | |
|---|---|
| **Protocol command** | `SRANDMEMBER key [count]`, `SPOP key [count]` |
| **Status** | Supported. Negative count for `SRANDMEMBER` allows duplicates. `SPOP` removes the selected members; every replica removes the same ones, chosen from the entry's Raft position. From feature level 11 they are spread evenly over the set (below it, a set whose members share a prefix gave up its first members in order). |

### SDIFF / SINTER / SUNION

Set algebra operations across multiple keys.

| | |
|---|---|
| **Protocol command** | `SDIFF key [key ...]`, `SINTER key [key ...]`, `SUNION key [key ...]` |
| **Embedded API** | `FerricStore.sdiff(keys)`, `FerricStore.sinter(keys)`, `FerricStore.sunion(keys)` |
| **Return** | Array of members |
| **Status** | Supported. All keys are loaded into `MapSet` for computation. |

### SDIFFSTORE / SINTERSTORE / SUNIONSTORE

Store operations that compute set algebra and write the result to a destination key.

| | |
|---|---|
| **Protocol command** | `SDIFFSTORE dest key [key ...]`, `SINTERSTORE dest key [key ...]`, `SUNIONSTORE dest key [key ...]` |
| **Return** | Integer -- cardinality of the resulting set |
| **Status** | Supported. Destination is cleared and re-created. |

### SINTERCARD

Returns the cardinality of the intersection without creating a new set.

| | |
|---|---|
| **Protocol command** | `SINTERCARD numkeys key [key ...] [LIMIT limit]` |
| **Return** | Integer -- intersection cardinality (capped by LIMIT if provided) |
| **Status** | Supported |

### SMISMEMBER

Returns whether each member is a member of the set.

| | |
|---|---|
| **Protocol command** | `SMISMEMBER key member [member ...]` |
| **Return** | Array of `1` / `0` |
| **Status** | Supported |

### SMOVE

Atomically moves a member from source to destination set.

| | |
|---|---|
| **Protocol command** | `SMOVE source destination member` |
| **Return** | `1` (moved) or `0` (member not in source) |
| **Status** | Supported |

### SSCAN

Cursor-based iteration with optional MATCH and COUNT.

| | |
|---|---|
| **Protocol command** | `SSCAN key cursor [MATCH pattern] [COUNT count]` |
| **Status** | The cursor is an opaque text, as for `HSCAN`. Default COUNT is 10. |

---

## Sorted Set Commands

Each sorted set member is stored as `Z:user_key\0member -> score_string`. Scores are float64 strings. For range queries, all members are loaded and sorted in memory -- adequate for typical cache workloads.

### ZADD

Adds members with scores. Supports all FerricStore modifier flags.

| | |
|---|---|
| **Protocol command** | `ZADD key [NX\|XX] [GT\|LT] [CH] [INCR] score member [score member ...]` |
| **Embedded API** | `FerricStore.zadd(key, [{score, member}, ...])` |
| **Return** | Integer -- count of elements added (or added+changed with CH) |
| **Elixir return** | `{:ok, integer()}` |

**Options:**
- `NX` -- only add new elements, don't update existing
- `XX` -- only update existing elements, don't add new
- `GT` -- only update when new score > current score
- `LT` -- only update when new score < current score
- `CH` -- return count of added + changed (instead of just added)
- `INCR` -- add the score to the member's, as ZINCRBY does (one pair only); answers the new score, or nil when NX, XX, GT or LT refuses it

**Status:** Supported.

### ZSCORE / ZMSCORE

| | |
|---|---|
| **Protocol command** | `ZSCORE key member`, `ZMSCORE key member [member ...]` |
| **Return** | Bulk string (score) or null |
| **Status** | Supported |

### ZRANK / ZREVRANK

Returns zero-based rank of a member.

| | |
|---|---|
| **Protocol command** | `ZRANK key member`, `ZREVRANK key member` |
| **Return** | Integer or null (member not found) |
| **Status** | Supported |

### ZRANGE / ZREVRANGE

Range query by index, score or member, with optional WITHSCORES.

| | |
|---|---|
| **Protocol command** | `ZRANGE key start stop [BYSCORE \| BYLEX] [REV] [LIMIT offset count] [WITHSCORES]`, `ZREVRANGE key start stop [WITHSCORES]` |
| **Embedded API** | `FerricStore.zrange(key, start, stop, withscores: bool)` |
| **Return** | Array of members, or interleaved `[member, score, ...]` with WITHSCORES |
| **Status** | Supported as in Redis 6.2+, including `(` exclusive score bounds and BYLEX's `[`/`(`/`-`/`+` bounds (WITHSCORES is refused with BYLEX). BYLEX reads every member. Inside MULTI, BYLEX needs cluster feature level 5, and the BYSCORE and REV forms are refused (use `ZRANGEBYSCORE`/`ZREVRANGEBYSCORE`/`ZREVRANGE`). |

### ZRANGEBYSCORE / ZREVRANGEBYSCORE

Range by score with optional WITHSCORES and LIMIT.

| | |
|---|---|
| **Protocol command** | `ZRANGEBYSCORE key min max [WITHSCORES] [LIMIT offset count]` |
| **Supported bounds** | Numeric, `-inf`, `+inf`, `(exclusive` prefix |
| **Status** | Supported. Negative LIMIT count means "all remaining". |

### ZCOUNT

Count members with scores in the given range.

| | |
|---|---|
| **Protocol command** | `ZCOUNT key min max` |
| **Status** | Supported. Supports `-inf`, `+inf`, and `(exclusive`. |

### ZINCRBY

Increment the score of a member. Creates the member if it does not exist.

| | |
|---|---|
| **Protocol command** | `ZINCRBY key increment member` |
| **Return** | Bulk string -- the new score |
| **Status** | Supported |

### ZPOPMIN / ZPOPMAX

Pop the lowest/highest scored members.

| | |
|---|---|
| **Protocol command** | `ZPOPMIN key [count]`, `ZPOPMAX key [count]` |
| **Return** | Array of `[member, score, ...]` |
| **Status** | Supported. Cleans up type metadata when empty. |

### ZRANDMEMBER / ZSCAN / ZCARD / ZREM

| Command | Status |
|---------|-------------|
| `ZRANDMEMBER key [count [WITHSCORES]]` | Supported. Negative count allows duplicates. |
| `ZSCAN key cursor [MATCH pattern] [COUNT count]` | Supported. The cursor is an opaque text, as for `HSCAN`. Default COUNT is 10. |
| `ZCARD key` | Supported |
| `ZREM key member [member ...]` | Supported |

### ZUNION / ZINTER / ZDIFF and their STORE forms

Sorted-set algebra over sorted sets and sets (a set's members score 1; a
missing key is empty).

| | |
|---|---|
| **Protocol command** | `ZUNION numkeys key [key ...] [WEIGHTS weight ...] [AGGREGATE SUM\|MIN\|MAX] [WITHSCORES]`, `ZINTER` (same), `ZDIFF numkeys key [key ...] [WITHSCORES]`; `ZUNIONSTORE dest numkeys key [key ...] [WEIGHTS ...] [AGGREGATE ...]`, `ZINTERSTORE` (same), `ZDIFFSTORE dest numkeys key [key ...]` |
| **Embedded API** | `FerricStore.zunion(keys, opts)`, `zinter/2`, `zdiff/2`, `zunionstore(dest, keys, opts)`, `zinterstore/3`, `zdiffstore/2` (`weights:`, `aggregate:`, `withscores:`) |
| **Return** | Read forms: members by score (with scores for WITHSCORES); STORE forms: integer, the stored member count |
| **Status** | Supported. A STORE replaces its destination, whatever its type, and deletes it for an empty result. Keys must share a slot on a cluster. A score past the largest double is refused (`ERR resulting score is not a number (NaN)`). From feature level 10 a STORE runs as a one-command transaction (computed where it is written), and MULTI takes these commands. |

### ZINTERCARD / ZRANGESTORE

| | |
|---|---|
| **Protocol command** | `ZINTERCARD numkeys key [key ...] [LIMIT limit]`, `ZRANGESTORE dst src min max [BYSCORE\|BYLEX] [REV] [LIMIT offset count]` |
| **Embedded API** | `FerricStore.zintercard(keys, limit: n)`, `FerricStore.zrangestore(dst, src, start, stop, by: :score \| :lex, rev: true, limit: {offset, count})` |
| **Return** | Integer: the intersection's size (up to LIMIT), or the stored member count |
| **Status** | Supported. ZRANGESTORE selects as ZRANGE does and refuses WITHSCORES. From feature level 10 ZRANGESTORE runs as a one-command transaction, and MULTI takes both. |

### ZRANGEBYLEX / ZREVRANGEBYLEX / ZLEXCOUNT

| | |
|---|---|
| **Protocol command** | `ZRANGEBYLEX key min max [LIMIT offset count]`, `ZREVRANGEBYLEX key max min [LIMIT offset count]`, `ZLEXCOUNT key min max` |
| **Embedded API** | `FerricStore.zrangebylex(key, min, max, limit: {offset, count})`, `zrevrangebylex/4`, `zlexcount/3` |
| **Return** | Members in member order; ZLEXCOUNT an integer |
| **Status** | Supported, with Redis's bounds (`-`, `+`, `[a`, `(a`). Meant for members that share one score. Inside MULTI from feature level 10. |

### ZREMRANGEBYRANK / ZREMRANGEBYSCORE / ZREMRANGEBYLEX / ZMPOP

| | |
|---|---|
| **Protocol command** | `ZREMRANGEBYRANK key start stop`, `ZREMRANGEBYSCORE key min max`, `ZREMRANGEBYLEX key min max`, `ZMPOP numkeys key [key ...] MIN\|MAX [COUNT count]` |
| **Embedded API** | `FerricStore.zremrangebyrank/3`, `zremrangebyscore/3`, `zremrangebylex/3`, `zmpop(keys, :min \| :max, count: n)` |
| **Return** | Integer (members removed); ZMPOP `[key, [[member, score], ...]]` or nil |
| **Status** | Supported. From feature level 10 each runs as a one-command transaction (decided where it is written), and MULTI takes them. |

### BZPOPMIN / BZPOPMAX / BZMPOP

| | |
|---|---|
| **Protocol command** | `BZPOPMIN key [key ...] timeout`, `BZPOPMAX key [key ...] timeout`, `BZMPOP timeout numkeys key [key ...] MIN\|MAX [COUNT count]` |
| **Return** | BZPOPMIN/BZPOPMAX `[key, member, score]`; BZMPOP `[key, [[member, score], ...]]`; nil on timeout |
| **Status** | Supported by native TCP and as one isolated transport-gateway request; not in embedded mode or inside MULTI. They pop at once from the first key with members, or wait until a write gives one members (on every node, whichever writes it). Waiters are served in arrival order. |

---

## Stream Commands

Stream entries are stored as compound keys `X:{stream_key}\0{ms}-{seq}` with field-value pairs serialized as ETF. Stream metadata (length, first/last ID, sequence counters) is tracked in an ETS table for fast access. Stream IDs use a Hybrid Logical Clock (HLC) for monotonicity, even when the wall clock jumps backward.

### XADD

Adds an entry to a stream with optional trimming and NOMKSTREAM.

| | |
|---|---|
| **Protocol command** | `XADD key [NOMKSTREAM] [MAXLEN\|MINID [=\|~] threshold] *\|ID field value [field value ...]` |
| **Embedded API** | `FerricStore.xadd(key, fields)` |
| **Return** | Bulk string -- the generated entry ID |
| **Elixir return** | `{:ok, binary()}` |

**ID generation:** `*` auto-generates using HLC. Explicit IDs must be strictly greater than the last entry. As in Redis, `ms` alone means `ms-0`, and `ms-*` auto-assigns the sequence within that millisecond.

**Status:** Supported, including NOMKSTREAM and trim options.

For auto-ID producer group commit, `FerricStore.xadd_many([{key, fields}, ...])`
returns one `{:ok, id}` or error per item in input order. It emits one Raft/WAL
entry per touched shard. This is a FerricStore batch API rather than a Redis
wire command, and it is not an all-or-nothing cross-shard transaction.

### XLEN / XRANGE / XREVRANGE

| Command | Syntax | Return | Notes |
|---------|--------|--------|-------|
| `XLEN` | `XLEN key` | Integer | From ETS metadata, O(1) |
| `XRANGE` | `XRANGE key start end [COUNT count]` | Array of entries | `-` = min, `+` = max |
| `XREVRANGE` | `XREVRANGE key end start [COUNT count]` | Array (reversed) | native TCP mode |

### XREAD

Reads entries from one or more streams. Supports BLOCK for waiting on new data.

| | |
|---|---|
| **Protocol command** | `XREAD [COUNT count] [BLOCK ms] STREAMS key [key ...] id [id ...]` |
| **Special IDs** | `$` = only new entries from now on; `0` = all entries |
| **BLOCK behavior** | In TCP mode, the connection registers as a stream waiter and is notified by XADD. In embedded mode, BLOCK is not supported. |
| **Status** | Supported in TCP mode. BLOCK 0 = infinite wait. |

### XTRIM / XDEL

| Command | Syntax | Return | Notes |
|---------|--------|--------|-------|
| `XTRIM` | `XTRIM key MAXLEN\|MINID [=\|~] threshold` | Integer (entries deleted) | `~` is accepted but exact trim is always applied |
| `XDEL` | `XDEL key id [id ...]` | Integer (entries deleted) | Metadata rebuilt after deletion |

### XINFO STREAM

Returns stream metadata as a map.

| | |
|---|---|
| **Protocol command** | `XINFO STREAM key` |
| **Return** | Map with `length`, `first-entry`, `last-entry`, `last-generated-id`, `groups` |
| **Status** | Subset of FerricStore XINFO. FULL option not yet supported. |

### Consumer groups

| Command | Syntax | Notes |
|---------|--------|-------|
| `XGROUP CREATE` | `XGROUP CREATE key group id [MKSTREAM]` | `$` for new-only, `0` for all |
| `XREADGROUP` | `XREADGROUP GROUP group consumer [COUNT count] STREAMS key [key ...] id [id ...]` | `>` for new messages, `0` for pending |
| `XACK` | `XACK key group id [id ...]` | Returns count acknowledged |
| `XPENDING` | `XPENDING key group [[IDLE min-idle-time] start end count [consumer]]` | Summary `[count, first, last, [[consumer, "count"], ...]]`, or `[id, consumer, idle ms, deliveries]` per entry |
| `XINFO GROUPS` | `XINFO GROUPS key` | A map per group: `name`, `consumers`, `pending`, `last-delivered-id`; `entries-read` and `lag` are nil (not tracked) |
| `XINFO CONSUMERS` | `XINFO CONSUMERS key group` | A map per consumer: `name`, `pending`, `idle`, `inactive` (both since its last delivery) |
| `XCLAIM` | `XCLAIM key group consumer min-idle-time id [id ...] [IDLE ms] [TIME unix-ms] [RETRYCOUNT count] [FORCE] [JUSTID] [LASTID id]` | Claimed entries, or IDs with JUSTID (which counts no delivery). An entry the stream no longer holds leaves the pending list instead |
| `XAUTOCLAIM` | `XAUTOCLAIM key group consumer min-idle-time start [COUNT count] [JUSTID]` | `[next start, claimed, deleted IDs]`; looks at up to 10 entries per one it claims |
| `XGROUP DESTROY` | `XGROUP DESTROY key group` | 1, or 0 for no such group. A missing stream is an error. Needs feature level 11, as do the three below |
| `XGROUP CREATECONSUMER` | `XGROUP CREATECONSUMER key group consumer` | 1, or 0 when it exists |
| `XGROUP DELCONSUMER` | `XGROUP DELCONSUMER key group consumer` | The consumer's pending entries, which leave the pending list |
| `XGROUP SETID` | `XGROUP SETID key group id\|$ [ENTRIESREAD n]` | `ENTRIESREAD` is accepted and not tracked |
| `XSETID` | `XSETID key last-id [ENTRIESADDED n] [MAXDELETEDID id]` | Never below the stream's last entry; the options are accepted and not tracked |

A group's last-delivered ID, consumers and pending entries are stored with the stream and replicated with it; a node keeps a cache of them. XCLAIM, XAUTOCLAIM, XSETID and the XGROUP subcommands other than CREATE are replicated stream operations older releases do not have, so they run from feature level 11 (below it they answer `ERR ... needs cluster feature level 11`). Like every stream command, XPENDING, XCLAIM, XAUTOCLAIM and XSETID are refused inside MULTI. XAUTOCLAIM's COUNT is bounded by one entry's member bound (`:compound_member_apply_budget`, 4,096 by default) over 10. Replies give entries in FerricStore's flat form, `[id, field, value, ...]`, as XRANGE does.

---

## Key/Generic Commands

### TYPE

Returns the type of a key as a simple string.

| | |
|---|---|
| **Protocol command** | `TYPE key` |
| **Return** | Simple string: `string`, `hash`, `list`, `set`, `zset`, `stream`, or `none` |
| **Status** | Supported |

### TOUCH

Counts the given keys that exist, as EXISTS does (a key given twice counts
twice). A key's access time is tracked per node as it is read. Inside MULTI it
needs cluster feature level 12.

| | |
|---|---|
| **Protocol command** | `TOUCH key [key ...]` |
| **Return** | Integer |
| **Status** | Supported |

### SORT / SORT_RO

Sorts the elements of a list, set or sorted set: as numbers (an element that
is not one answers `ERR One or more scores can't be converted into double`),
or as strings with ALPHA; DESC reverses, and ties sort by the element. BY
sorts by weights read from keys named by a pattern (`weight_*`, or
`hash_*->field` for a hash field; a missing weight counts as 0), and a BY
pattern without `*` keeps a list's or sorted set's own order. GET answers
values named by patterns instead of the elements (`#` is the element; a
missing value is nil). LIMIT offset count takes a range of the result.

As in Redis Cluster, a BY or GET pattern is taken only when the keys it names
share the sorted key's hash slot (a `{tag}` before any wildcard), else `ERR BY
option of SORT denied in Cluster mode ...`; and since those keys cannot be
checked in advance, only a user with read access to every key may use one.

SORT ... STORE replaces the destination (same slot) with the result as a
list, or deletes it when the result is empty, and answers the count; a
missing GET value is stored as an empty string. STORE needs cluster feature
level 12, where the read and the write run as one-command transaction.
SORT_RO refuses STORE. Inside MULTI both need level 12.

| | |
|---|---|
| **Protocol command** | `SORT key [BY pattern] [LIMIT offset count] [GET pattern [GET pattern ...]] [ASC\|DESC] [ALPHA] [STORE destination]` |
| **Return** | Array, or integer with STORE |
| **Status** | Supported |

### RENAME / RENAMENX / COPY

| Command | Syntax | Return | Notes |
|---------|--------|--------|-------|
| `RENAME` | `RENAME key newkey` | `+OK`, or `ERR no such key` | Copies value+TTL, deletes old |
| `RENAMENX` | `RENAMENX key newkey` | `1` (renamed) or `0` (dest exists), or `ERR no such key` | Same key returns 0 |
| `COPY` | `COPY source dest [REPLACE]` | `1` (copied), or `0` (no such source, or dest exists without REPLACE) | REPLACE overwrites existing dest |

**Note:** These move or copy any type, with its TTL. Both keys must hash to the same slot, on a single server too: give them the same `{tag}`, as in `{user:42}:draft` and `{user:42}:live`. Otherwise they answer `CROSSSLOT`. One command moves at most the per-command member bound (4,096 by default); from feature level 11 RENAME, RENAMENX and COPY move up to 100,000 members and 64 MiB, and are refused whole past that.

### SCAN

Cursor-based key iteration with optional MATCH pattern, COUNT hint, and TYPE filter.

| | |
|---|---|
| **Protocol command** | `SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]` |
| **Return** | `[next_cursor, [key, ...]]` |

**FerricStore behavior:** The cursor is an opaque text: `"0"` starts from the beginning, each reply's cursor asks for the next page, and `"0"` in a reply is the end. A page can be empty before that. The prefix index is used for `prefix:*` patterns for O(matching) performance. Internal compound keys (H:, S:, Z:, T:, VM:, V:) are filtered out.

### RANDOMKEY / DBSIZE / KEYS

| Command | Syntax | Return |
|---------|--------|--------|
| `RANDOMKEY` | `RANDOMKEY` | Random key or null |
| `DBSIZE` | `DBSIZE` | Integer -- key count (excludes internal keys) |
| `KEYS` | `KEYS pattern` | Array of matching keys. Uses prefix index for `prefix:*` patterns. |

### EXPIRE / PEXPIRE / EXPIREAT / PEXPIREAT / TTL / PTTL / PERSIST

| Command | Syntax | Return |
|---------|--------|--------|
| `EXPIRE` | `EXPIRE key seconds` | `1` (set) or `0` (key missing) |
| `PEXPIRE` | `PEXPIRE key ms` | `1` or `0` |
| `EXPIREAT` | `EXPIREAT key unix-ts` | `1` or `0` |
| `PEXPIREAT` | `PEXPIREAT key unix-ts-ms` | `1` or `0` |
| `TTL` | `TTL key` | Seconds remaining, `-1` (no expiry), `-2` (missing) |
| `PTTL` | `PTTL key` | Milliseconds remaining, `-1`, `-2` |
| `PERSIST` | `PERSIST key` | `1` (removed), `0` (no expiry or missing) |
| `EXPIRETIME` | `EXPIRETIME key` | Absolute Unix timestamp (seconds), `-1`, `-2` |
| `PEXPIRETIME` | `PEXPIRETIME key` | Absolute Unix timestamp (ms), `-1`, `-2` |

All native TCP mode. Expiry uses HLC timestamps internally. TTL and
EXPIRETIME round to the nearest second, as Redis does. On the durable Raft
path, EXPIRE and its variants answer an error on a Bloom, Cuckoo,
Count-Min or Top-K key (their expiry cannot change in place there yet).

### OBJECT

| Subcommand | Return | Notes |
|------------|--------|-------|
| `OBJECT ENCODING key` | Type-specific encoding | Returns `"embstr"` (strings <= 44 bytes), `"raw"` (longer strings), `"hashtable"` (hashes), `"quicklist"` (lists), `"skiplist"` (sorted sets), `"stream"` (streams) |
| `OBJECT HELP` | Array of help strings | native TCP mode format |
| `OBJECT FREQ key` | Integer (LFU counter) | Uses keydir LFU, not FerricStore logarithmic frequency |
| `OBJECT IDLETIME key` | Integer (idle seconds) | Derived from LFU last-decrement-time. Returns elapsed seconds since last access. |
| `OBJECT REFCOUNT key` | `1` | Always 1 |

On a missing key, every subcommand answers null, as Redis does.

### WAIT

| | |
|---|---|
| **Protocol command** | `WAIT numreplicas timeout` |
| **Return** | `0` (always) |
| **Status** | Stub -- no replica acknowledgement. Always returns immediately. |

---

## Bitmap Commands

Bitmap operations work at the bit level on string values. Bits are numbered MSB-first: bit 0 is the MSB of byte 0 (value 128). Write operations (SETBIT, BITOP) perform a read-modify-write cycle.

| Command | Syntax | Return | Status |
|---------|--------|--------|-------------|
| `SETBIT` | `SETBIT key offset value` | Integer (old bit value) | Supported |
| `GETBIT` | `GETBIT key offset` | Integer (0 or 1) | Supported |
| `BITCOUNT` | `BITCOUNT key [start end [BYTE\|BIT]]` | Integer (count of set bits) | Supported including BYTE/BIT mode |
| `BITPOS` | `BITPOS key bit [start [end [BYTE\|BIT]]]` | Integer (position or -1) | Supported |
| `BITOP` | `BITOP AND\|OR\|XOR\|NOT destkey key [key ...]` | Integer (dest string length) | Supported |
| `BITFIELD` | `BITFIELD key [GET type offset] [SET type offset value] [INCRBY type offset increment] [OVERFLOW WRAP\|SAT\|FAIL] ...` | Array: per GET the field, per SET the old value, per INCRBY the new one (nil when OVERFLOW FAIL refused it) | Supported; SET and INCRBY need cluster feature level 12 |
| `BITFIELD_RO` | `BITFIELD_RO key [GET type offset ...]` | Array of fields | Supported |

BITFIELD types are `i1`..`i64` and `u1`..`u63`; an offset `#N` is N fields of
the type. Its SET and INCRBY run as one compound entry from cluster feature
level 12, keeping the key's TTL, and are refused below it; inside MULTI both
commands need level 12.

---

## HyperLogLog Commands

HyperLogLog sketches are stored as 16,384-byte binary values (plain strings in Bitcask). No special type metadata.

| Command | Syntax | Return | Status |
|---------|--------|--------|-------------|
| `PFADD` | `PFADD key element [element ...]` | `1` (modified) or `0` | Supported |
| `PFCOUNT` | `PFCOUNT key [key ...]` | Integer (estimated cardinality) | Multi-key merges in memory without writing |
| `PFMERGE` | `PFMERGE destkey sourcekey [sourcekey ...]` | `+OK` | Supported. Takes max across registers. |

---

## Bloom Filter Commands

Backed by mmap NIF resources. Each filter is a memory-mapped file at `data_dir/prob/shard_N/KEY.bloom`. Handles are cached in per-shard ETS tables.

| Command | Syntax | Return | Notes |
|---------|--------|--------|-------|
| `BF.RESERVE` | `BF.RESERVE key error_rate capacity` | `+OK` or error | error_rate: (0,1), capacity: positive int |
| `BF.ADD` | `BF.ADD key element` | `1` (added) or `0` | Auto-creates with defaults (0.01, 100) |
| `BF.MADD` | `BF.MADD key element [element ...]` | Array of 1/0 | Auto-creates |
| `BF.INSERT` | `BF.INSERT key [CAPACITY c] [ERROR e] [EXPANSION x] [NOCREATE] [NONSCALING] ITEMS item [item ...]` | Array of 1/0 | A missing filter is reserved with CAPACITY and ERROR (defaults 100, 0.01), or refused with `ERR not found` under NOCREATE; EXPANSION and NONSCALING are taken and change nothing |
| `BF.EXISTS` | `BF.EXISTS key element` | `1` (may exist) or `0` | Returns 0 for non-existent keys |
| `BF.MEXISTS` | `BF.MEXISTS key element [element ...]` | Array of 1/0 | Returns all 0s for non-existent keys |
| `BF.CARD` | `BF.CARD key` | Integer | Items added count |
| `BF.INFO` | `BF.INFO key` | Array: Capacity, Size, filters, items, expansion, error rate, hashes, bits | |

**Status:** Uses FerricStoreBloom module syntax. Optimal sizing uses `m = -n*ln(p) / (ln(2))^2`. No scaling/expansion support (single filter).

**A lost file.** Each Bloom, Cuckoo, Count-Min and Top-K key keeps its data in
a file on every replica. If one node loses a key's file (a disk fault, a file
removed by hand), that key is damaged on that node only: its writes there
answer `ERR bloom filter file is missing on this node; it is copied back from a
replica that has it` (or the cuckoo, count-min or top-k form), its reads answer
`ERR ... file is missing`, and RENAME and COPY carry the damage to the new key.
The rest of the shard keeps applying and the node restarts normally.

The node then copies the file back from a replica that still has it: when a
command finds it missing, and at startup for every key whose file is gone. The
copy is the file exactly as of a point in the shard's log, so no write is lost
or counted twice, and the key answers normally again within seconds. This
needs cluster feature level 12. If no replica has the file, the key stays
damaged; DEL heals it (create it again afterwards), as does a snapshot install.
`FERRICSTORE.DOCTOR CHECK SCOPE PROB_FILES` lists the keys whose file this node
lacks. FerricStore never rebuilds a file empty, which would silently forget its
members.

---

## Cuckoo Filter Commands

Backed by mmap NIF resources at `data_dir/prob/shard_N/KEY.cuckoo`. Supports deletion (unlike Bloom).

| Command | Syntax | Return | Notes |
|---------|--------|--------|-------|
| `CF.RESERVE` | `CF.RESERVE key capacity` | `+OK` or error | Bucket size: 4 |
| `CF.ADD` | `CF.ADD key element` | `1` or error (filter full) | Auto-creates with capacity 1024 |
| `CF.ADDNX` | `CF.ADDNX key element` | `1` (added), `0` (already exists), or error | |
| `CF.INSERT` | `CF.INSERT key [CAPACITY c] [NOCREATE] ITEMS item [item ...]` | Array: `1` added, `-1` filter full | A missing filter is created with CAPACITY (default 1024), or refused with `ERR not found` under NOCREATE |
| `CF.INSERTNX` | `CF.INSERTNX key [CAPACITY c] [NOCREATE] ITEMS item [item ...]` | Array: `1` added, `0` may exist, `-1` full | As CF.INSERT, adding with CF.ADDNX |
| `CF.DEL` | `CF.DEL key element` | `1` (deleted) or `0` (not found) | Deletes one occurrence |
| `CF.EXISTS` | `CF.EXISTS key element` | `1` or `0` | |
| `CF.MEXISTS` | `CF.MEXISTS key element [element ...]` | Array of 1/0 | |
| `CF.COUNT` | `CF.COUNT key element` | Integer (approximate count) | Fingerprint occurrences |
| `CF.INFO` | `CF.INFO key` | Array: Size, buckets, filters, items, deletes, bucket_size, fingerprint_size, max_kicks, expansion | |

**Status:** Uses FerricStoreBloom/Cuckoo module syntax.

---

## Count-Min Sketch Commands

Backed by mmap NIF resources at `data_dir/prob/shard_N/KEY.cms`.

| Command | Syntax | Return | Notes |
|---------|--------|--------|-------|
| `CMS.INITBYDIM` | `CMS.INITBYDIM key width depth` | `+OK` | width and depth must be > 0 |
| `CMS.INITBYPROB` | `CMS.INITBYPROB key error probability` | `+OK` | width = ceil(e/error), depth = ceil(ln(1/prob)) |
| `CMS.INCRBY` | `CMS.INCRBY key item count [item count ...]` | Array of counts | Each count >= 1 |
| `CMS.QUERY` | `CMS.QUERY key item [item ...]` | Array of estimated counts | |
| `CMS.MERGE` | `CMS.MERGE dst numkeys key [key ...] [WEIGHTS w ...]` | `+OK` | All sources must have same width/depth. Creates dst if missing. |
| `CMS.INFO` | `CMS.INFO key` | `[width, W, depth, D, count, C]` | |

**Status:** Uses FerricStoreBloom CMS module syntax.

---

## TopK Commands

Backed by mmap NIF resources at `prob/shard_N/KEY.topk`. Uses Count-Min Sketch internally with a Heavy Keeper algorithm.

| Command | Syntax | Return | Notes |
|---------|--------|--------|-------|
| `TOPK.RESERVE` | `TOPK.RESERVE key k [width depth]` | `+OK` | Defaults: width=64·k (256 to 16,384), depth=7. A Count-Min sketch; Redis's HeavyKeeper `decay` is not accepted |
| `TOPK.ADD` | `TOPK.ADD key element [element ...]` | Array (evicted items or nil) | |
| `TOPK.INCRBY` | `TOPK.INCRBY key element count [element count ...]` | Array (evicted items or nil) | |
| `TOPK.QUERY` | `TOPK.QUERY key element [element ...]` | Array of 1/0 | |
| `TOPK.LIST` | `TOPK.LIST key [WITHCOUNT]` | Array of items (or interleaved items+counts) | |
| `TOPK.INFO` | `TOPK.INFO key` | `[k, K, width, W, depth, D]` | |

**Status:** Uses FerricStoreBloom TopK module syntax.

---

## TDigest Commands

T-digests provide accurate rank-based statistics (quantiles, CDF, trimmed means) with bounded memory and high accuracy at the tails (P99, P99.9). Stored as tagged tuples `{:tdigest, centroids, metadata}` in Bitcask.

| Command | Syntax | Return | Notes |
|---------|--------|--------|-------|
| `TDIGEST.CREATE` | `TDIGEST.CREATE key [COMPRESSION c]` | `+OK` | Default compression: 100 |
| `TDIGEST.ADD` | `TDIGEST.ADD key value [value ...]` | `+OK` | Accepts floats and integers |
| `TDIGEST.RESET` | `TDIGEST.RESET key` | `+OK` | Clears data, preserves compression |
| `TDIGEST.QUANTILE` | `TDIGEST.QUANTILE key q [q ...]` | Array of float strings | q must be in [0, 1] |
| `TDIGEST.CDF` | `TDIGEST.CDF key value [value ...]` | Array of float strings | CDF at each value |
| `TDIGEST.RANK` | `TDIGEST.RANK key value [value ...]` | Array of integers | Estimated rank |
| `TDIGEST.REVRANK` | `TDIGEST.REVRANK key value [value ...]` | Array of integers | Reverse rank |
| `TDIGEST.BYRANK` | `TDIGEST.BYRANK key rank [rank ...]` | Array of float strings | Value at rank |
| `TDIGEST.BYREVRANK` | `TDIGEST.BYREVRANK key rank [rank ...]` | Array of float strings | Value at reverse rank |
| `TDIGEST.TRIMMED_MEAN` | `TDIGEST.TRIMMED_MEAN key lo hi` | Float string | lo must be < hi |
| `TDIGEST.MIN` | `TDIGEST.MIN key` | Float string or `"nan"` | |
| `TDIGEST.MAX` | `TDIGEST.MAX key` | Float string or `"nan"` | |
| `TDIGEST.INFO` | `TDIGEST.INFO key` | Array: Compression, Capacity, Merged/Unmerged nodes, weights, total_compressions, Memory usage | |
| `TDIGEST.MERGE` | `TDIGEST.MERGE dest numkeys key [key ...] [COMPRESSION c] [OVERRIDE]` | `+OK` | OVERRIDE replaces dest; without it, merges into existing |

**Status:** Uses FerricStoreBloom TDigest module syntax.

---

## Geo Commands

Geo is implemented on top of Sorted Sets. Members are stored with 52-bit interleaved geohash scores (26 bits per axis, ~0.6mm precision), matching FerricStore's encoding. No new data structure is needed.

| Command | Syntax | Return | Notes |
|---------|--------|--------|-------|
| `GEOADD` | `GEOADD key [NX\|XX] [CH] lon lat member [...]` | Integer (added) | Same flags as ZADD |
| `GEOPOS` | `GEOPOS key member [member ...]` | Array of `[lon, lat]` or null | |
| `GEODIST` | `GEODIST key member1 member2 [M\|KM\|FT\|MI]` | Bulk string (distance) or null | Default unit: meters |
| `GEOHASH` | `GEOHASH key member [member ...]` | Array of 11-char base32 strings | Standard geohash alphabet |
| `GEOSEARCH` | `GEOSEARCH key FROMLONLAT lon lat\|FROMMEMBER member BYRADIUS radius unit\|BYBOX w h unit [ASC\|DESC] [COUNT count [ANY]] [WITHCOORD] [WITHDIST] [WITHHASH]` | Array | Full FerricStore GEOSEARCH syntax |
| `GEOSEARCHSTORE` | `GEOSEARCHSTORE dest source [GEOSEARCH opts] [STOREDIST]` | Integer (stored count) | |

**Status:** Supported including all GEOSEARCH options.

---

## FerricStore-Native Commands

These commands extend beyond the FerricStore command set with operations not available in standard FerricStore.

### CAS (Compare-and-Swap)

Atomically sets a key only if its current value matches the expected value. Routed directly through `Router.cas/4`.

| | |
|---|---|
| **Protocol command** | `CAS key expected new_value [EX seconds]` |
| **Embedded API** | `FerricStore.cas(key, expected, new_value)` |
| **Return** | `1` (swapped), `0` (value mismatch), null (key missing) |
| **Elixir return** | `{:ok, true}`, `{:ok, false}`, or `{:ok, nil}` |

### LOCK / UNLOCK / EXTEND

Distributed lock with owner identity and TTL. Routed through `Router.lock/3`, `Router.unlock/2`, `Router.extend/3`.

| Command | Syntax | Return |
|---------|--------|--------|
| `LOCK` | `LOCK key owner ttl_ms` | `+OK` (acquired) or `ERR` (already held) |
| `UNLOCK` | `UNLOCK key owner` | `1` (released) or `ERR` (wrong owner / not held) |
| `EXTEND` | `EXTEND key owner ttl_ms` | `1` (extended) or `ERR` (wrong owner / not held) |

### RATELIMIT.ADD

Sliding window rate limiter. Routed through `Router.ratelimit_add/4`.

| | |
|---|---|
| **Protocol command** | `RATELIMIT.ADD key window_ms max_count [count]` |
| **Embedded API** | `FerricStore.ratelimit_add(key, window_ms, max)` |
| **Return** | Array: `["allowed", count, remaining, ms until the window ends]`, or `["denied", count, remaining, retry_after_ms]` |
| **Default count** | 1 |

### FETCH_OR_COMPUTE

Cache-aside with stampede protection. The first caller to a missing key is designated the "computer" -- all concurrent callers block until the value is available.

| Command | Syntax | Return |
|---------|--------|--------|
| `FETCH_OR_COMPUTE` | `FETCH_OR_COMPUTE key ttl_ms [hint]` | `["hit", value]` or `["compute", hint, token]` |
| `FETCH_OR_COMPUTE_RESULT` | `FETCH_OR_COMPUTE_RESULT key token value ttl_ms` | `+OK` |
| `FETCH_OR_COMPUTE_ERROR` | `FETCH_OR_COMPUTE_ERROR key token message` | `+OK` |

### FERRICSTORE.KEY_INFO

Returns diagnostic metadata about a key.

| | |
|---|---|
| **Protocol command** | `FERRICSTORE.KEY_INFO key` |
| **Return** | Array: `[type, T, value_size, N, ttl_ms, N, hot_cache_status, hot\|cold, last_write_shard, N]` |

### FERRICSTORE.HOTNESS

Counts reads served from memory (hot) and from disk (cold), in all and for the
key prefixes with the most cold reads. A prefix is the part before the first `:`.

| | |
|---|---|
| **Protocol command** | `FERRICSTORE.HOTNESS [TOP n] [WINDOW seconds]` |
| **Return** | Flat array of names and values: `hot_reads`, `cold_reads`, `hot_read_pct`, `cold_reads_per_second`, `top_n`, then `prefix`, `hot`, `cold`, `cold_pct` for each prefix |

The counts are those since the start of the server or `CONFIG RESETSTAT`. With
`WINDOW` they are those of about the last seconds, and `window_seconds` says how
many they really span: the server remembers its counters every ten seconds (every
minute beyond the last two) for an hour.

```text
> FERRICSTORE.HOTNESS TOP 1 WINDOW 60
hot_reads 1200 cold_reads 45 hot_read_pct 96.39 cold_reads_per_second 0.70
top_n 1 window_seconds 64 prefix user hot 1000 cold 40 cold_pct 3.85
```

### FERRICSTORE.DOCTOR

Runs bounded operator diagnostics and safe background repair jobs. This is an
admin command intended for production debugging and dashboard actions. Inline
`CHECK` reads bounded metadata only; expensive checks or repairs should be run
with `START` so the client connection is not held.

| | |
|---|---|
| **Protocol command** | `FERRICSTORE.DOCTOR <subcommand> [args...]` |
| **Embedded API** | Internal command surface only |
| **Return** | Map with `status`, `checks`, `job_id`, or `jobs` depending on subcommand |
| **ACL** | `@admin`; repair jobs are also `@dangerous` |
| **Dashboard** | `/dashboard/doctor` |

Supported scopes:

| Scope | What It Checks |
|-------|----------------|
| `BITCASK` | Keydir availability, keydir binary bytes, data file count, and data bytes per shard |
| `BLOB_REFS` | Large-value blob segment metadata and protected blob refs |
| `FLOW_LMDB` | Flow LMDB projection health, pending ops, oldest pending age, replay-safe lag, and degraded shards |
| `PROB_FILES` | Bloom, Cuckoo, Count-Min and Top-K keys whose file this node lost (up to 100 listed per shard). It scans every type marker, so `ALL` leaves it out; run it with `START CHECK SCOPE PROB_FILES` on a large keyspace |
| `ALL` | `BITCASK`, `BLOB_REFS` and `FLOW_LMDB` |

Subcommands:

| Command | Purpose |
|---------|---------|
| `FERRICSTORE.DOCTOR CHECK [SCOPE scope]` | Run a bounded inline check. Omitting `SCOPE` checks all scopes. |
| `FERRICSTORE.DOCTOR CHECK SCOPES n scope...` | Run a bounded inline check for specific scopes. |
| `FERRICSTORE.DOCTOR START CHECK [SCOPE scope]` | Start the same check as a background job and return `job_id`. |
| `FERRICSTORE.DOCTOR START REPAIR PROJECTIONS SCOPE FLOW_LMDB` | Flush and reconcile the Flow LMDB cold projection from durable Flow records. |
| `FERRICSTORE.DOCTOR STATUS job_id` | Return one background job. |
| `FERRICSTORE.DOCTOR LIST` | Return known doctor jobs, newest first. |
| `FERRICSTORE.DOCTOR CANCEL job_id` | Cancel a running background job. |

Examples:

```bash
FERRICSTORE.DOCTOR CHECK
FERRICSTORE.DOCTOR CHECK SCOPE FLOW_LMDB
FERRICSTORE.DOCTOR START CHECK SCOPE BITCASK
FERRICSTORE.DOCTOR START REPAIR PROJECTIONS SCOPE FLOW_LMDB
FERRICSTORE.DOCTOR STATUS doctor-1-123
FERRICSTORE.DOCTOR LIST
```

Repair notes:

- `START REPAIR PROJECTIONS SCOPE FLOW_LMDB` repairs the cold/query projection
  only. It does not mutate hot Flow indexes or rewrite user state.
- Flow command durability does not depend on LMDB projection being current; the
  durable source of truth remains FerricStore-managed Raft segment/apply-projection
  storage.
- Use this repair when `FLOW_LMDB` reports degraded shards or projection lag that
  does not drain after the underlying disk/LMDB issue is fixed.

---

## Server Commands

### TIME

The answering node's clock: Unix seconds and the microseconds into that
second, as two bulk strings. Not taken inside MULTI.

| | |
|---|---|
| **Protocol command** | `TIME` |
| **Return** | Array of two bulk strings |
| **Status** | Supported |

### LATENCY

The latency monitor and latency histograms, as Redis keeps them, for the
node that answers. With `CONFIG SET latency-monitor-threshold <ms>` above 0
(0, off, is the default), a command that ran at least that long adds a
sample to the `command` event (one per second, its worst; the latest 160
kept). With `CONFIG SET latency-tracking yes` every command counts into its
histogram of power-of-two microsecond buckets; FerricStore keeps it off by
default (Redis keeps it on), so commands do not pay for it.

| Subcommand | Return |
|------------|--------|
| `LATENCY LATEST` | `[[event, unix-seconds, latest-ms, max-ms], ...]` |
| `LATENCY HISTORY event` | `[[unix-seconds, ms], ...]`, oldest first |
| `LATENCY RESET [event ...]` | Integer: events reset (all without arguments) |
| `LATENCY GRAPH event` | A text graph of the event's samples |
| `LATENCY DOCTOR` | A text report |
| `LATENCY HISTOGRAM [command ...]` | `{command => {"calls" => n, "histogram_usec" => {bucket => cumulative count}}}` |
| `LATENCY HELP` | Help lines |

### PING / ECHO

| Command | Syntax | Return |
|---------|--------|--------|
| `PING` | `PING [message]` | `+PONG` (no args), or bulk string (with message) |
| `ECHO` | `ECHO message` | Bulk string |

### INFO

Returns server information. Supports sections: `server`, `clients`, `memory`, `keyspace`, `stats`, `persistence`, `replication`, `cpu`, `namespace_config`, `raft`, `bitcask`, `ferricstore`, `keydir_analysis`. Use `all` or `everything` for all sections.

| | |
|---|---|
| **Protocol command** | `INFO [section]` |
| **FerricStore sections** | `raft` (per-shard role/term/commit), `bitcask` (per-shard file counts/sizes), `ferricstore` (raft committed, hot cache evictions), `keydir_analysis` (per-prefix key breakdown), `namespace_config` (group-commit settings) |

The `server` section reports FerricStore version and native protocol metadata.

### CONFIG

| Subcommand | Syntax | Notes |
|------------|--------|-------|
| `CONFIG GET` | `CONFIG GET pattern` | Glob pattern matching |
| `CONFIG SET` | `CONFIG SET key value` | Changes logged to audit log |
| `CONFIG SET LOCAL` | `CONFIG SET LOCAL key value` | Node-local config override |
| `CONFIG GET LOCAL` | `CONFIG GET LOCAL key` | Read node-local config |
| `CONFIG RESETSTAT` | `CONFIG RESETSTAT` | Resets stats + slowlog |
| `CONFIG REWRITE` | `CONFIG REWRITE` | Persists config changes |

### SLOWLOG

| Subcommand | Syntax | Return |
|------------|--------|--------|
| `SLOWLOG GET` | `SLOWLOG GET [count]` | Array of `[id, timestamp_us, duration_us, command]` |
| `SLOWLOG LEN` | `SLOWLOG LEN` | Integer |
| `SLOWLOG RESET` | `SLOWLOG RESET` | `+OK` |

### COMMAND

| Subcommand | Syntax | Return |
|------------|--------|--------|
| `COMMAND` | `COMMAND` | Array of command info tuples |
| `COMMAND COUNT` | `COMMAND COUNT` | Integer |
| `COMMAND LIST` | `COMMAND LIST` | Array of command names |
| `COMMAND INFO` | `COMMAND INFO name [name ...]` | Array of info tuples (null for unknown) |
| `COMMAND DOCS` | `COMMAND DOCS name [name ...]` | Interleaved `[name, [summary]]` |
| `COMMAND GETKEYS` | `COMMAND GETKEYS cmd [args ...]` | Array of key arguments |

### CLIENT

Handled via `dispatch_client/3` with per-connection state:

| Subcommand | Syntax | Return |
|------------|--------|--------|
| `CLIENT ID` | `CLIENT ID` | Integer (connection ID) |
| `CLIENT SETNAME` | `CLIENT SETNAME name` | `+OK` |
| `CLIENT GETNAME` | `CLIENT GETNAME` | Bulk string or null |
| `CLIENT INFO` | `CLIENT INFO` | Info string for current connection |
| `CLIENT LIST` | `CLIENT LIST [TYPE type]` | Info string for all connections |
| `CLIENT TRACKING` | `CLIENT TRACKING ON\|OFF [REDIRECT id] [PREFIX ...] [BCAST] [OPTIN] [OPTOUT] [NOLOOP]` | `+OK` |
| `CLIENT CACHING` | `CLIENT CACHING YES\|NO` | `+OK` |
| `CLIENT TRACKINGINFO` | `CLIENT TRACKINGINFO` | Tracking configuration |
| `CLIENT GETREDIR` | `CLIENT GETREDIR` | Integer (redirect target or 0) |

### Other Server Commands

| Command | Syntax | Return | Notes |
|---------|--------|--------|-------|
| `FLUSHDB` | `FLUSHDB [ASYNC\|SYNC]` | `+OK` | Both modes execute synchronously |
| `FLUSHALL` | `FLUSHALL [ASYNC\|SYNC]` | `+OK` | Alias for FLUSHDB |
| `SELECT` | `SELECT db` | Error | Single-database only |
| `SAVE` | `SAVE` | `+OK` | No-op (Bitcask is always persisted) |
| `BGSAVE` | `BGSAVE` | `+Background saving started` | No-op |
| `LASTSAVE` | `LASTSAVE` | Integer (current timestamp) | |
| `LOLWUT` | `LOLWUT [VERSION v]` | ASCII art | FerricStore branding |
| `DEBUG SLEEP` | `DEBUG SLEEP seconds` | `+OK` | Testing only. Logged to audit log. |
| `MODULE LIST` | `MODULE LIST` | Empty array | Modules not supported |
| `WAITAOF` | `WAITAOF numlocal numreplicas timeout` | `[0, 0]` | Stub |
| `MEMORY USAGE` | `MEMORY USAGE key [SAMPLES count]` | Integer (estimated bytes) | A hash, list, set, sorted set or stream is estimated from its member count and its first `count` members (default 5, 0 for all), as in Redis |

---

## Transaction Commands

| Command | Syntax | Description |
|---------|--------|-------------|
| `MULTI` | `MULTI` | Start a transaction. Subsequent commands are queued (return `+QUEUED`). |
| `EXEC` | `EXEC` | Execute all queued commands atomically. Returns array of results. Returns null if WATCH detected a change. |
| `DISCARD` | `DISCARD` | Discard queued commands, exit MULTI state. |
| `WATCH` | `WATCH key [key ...]` | Watch keys for changes. If any watched key is modified before EXEC, the transaction is aborted. |
| `UNWATCH` | `UNWATCH` | Stop watching all keys. |

Transactions work at the connection level. WATCH implements optimistic locking -- if a watched key is modified by another connection between WATCH and EXEC, EXEC returns null (transaction aborted).

---

## Pub/Sub Commands

| Command | Syntax | Return |
|---------|--------|--------|
| `SUBSCRIBE` | `SUBSCRIBE channel [channel ...]` | Push messages: `[subscribe, channel, count]` |
| `UNSUBSCRIBE` | `UNSUBSCRIBE [channel ...]` | Push messages: `[unsubscribe, channel, count]` |
| `PSUBSCRIBE` | `PSUBSCRIBE pattern [pattern ...]` | Push messages: `[psubscribe, pattern, count]` |
| `PUNSUBSCRIBE` | `PUNSUBSCRIBE [pattern ...]` | Push messages: `[punsubscribe, pattern, count]` |
| `PUBLISH` | `PUBLISH channel message` | Integer (subscribers on this node that received; subscribers on other nodes receive it too) |
| `PUBSUB CHANNELS` | `PUBSUB CHANNELS [pattern]` | Array of active channels |
| `PUBSUB NUMSUB` | `PUBSUB NUMSUB [channel ...]` | Array of `[channel, count, ...]` |
| `PUBSUB NUMPAT` | `PUBSUB NUMPAT` | Integer (pattern subscriptions) |
| `SSUBSCRIBE` | `SSUBSCRIBE shardchannel [shardchannel ...]` | Push messages: `[ssubscribe, shardchannel, count]`; the count is of shard channels only |
| `SUNSUBSCRIBE` | `SUNSUBSCRIBE [shardchannel ...]` | Push messages: `[sunsubscribe, shardchannel, count]` |
| `SPUBLISH` | `SPUBLISH shardchannel message` | Integer (shard subscribers on this node that received; shard subscribers on other nodes receive it too) |
| `PUBSUB SHARDCHANNELS` | `PUBSUB SHARDCHANNELS [pattern]` | Array of active shard channels |
| `PUBSUB SHARDNUMSUB` | `PUBSUB SHARDNUMSUB [shardchannel ...]` | Array of `[shardchannel, count, ...]` |

Shard channels are a namespace of their own, as in Redis 7: PUBLISH never
reaches an SSUBSCRIBE subscriber, SPUBLISH never reaches a SUBSCRIBE or
PSUBSCRIBE subscriber, and PUBSUB CHANNELS and NUMSUB leave shard channels out.
A shard message arrives as a `PUBSUB_MESSAGE` event of kind `smessage`.

Redis Cluster sends a shard message only to the nodes that serve the channel's
slot, and answers MOVED to a subscriber on any other node. FerricStore clients
may subscribe on any node, so every node delivers shard messages, as it does
PUBLISH. The commands are there for Redis compatibility; they don't cut cluster
traffic.

---

## ACL Commands

| Command | Syntax | Description |
|---------|--------|-------------|
| `ACL SETUSER` | `ACL SETUSER username [rule ...]` | Create/update user |
| `ACL DELUSER` | `ACL DELUSER username [username ...]` | Delete user(s) |
| `ACL GETUSER` | `ACL GETUSER username` | Get user info |
| `ACL LIST` | `ACL LIST` | List all users |
| `ACL WHOAMI` | `ACL WHOAMI` | Current user |
| `ACL SAVE` | `ACL SAVE` | Persist ACL to file |
| `ACL LOAD` | `ACL LOAD` | Load ACL from file |
| `ACL CAT` | `ACL CAT [category]` | Category names, or the commands in a category |
| `ACL GENPASS` | `ACL GENPASS [bits]` | A random password: hex of `bits` (default 256) strong random bits |
| `ACL LOG` | `ACL LOG [count \| RESET]` | This node's latest ACL denials and failed AUTHs, newest first (count, reason, context, object, username, age-seconds, client-info, entry-id, timestamps); repeats within 60 s count on one entry; keeps 128 |
| `ACL DRYRUN` | `ACL DRYRUN username command [arg ...]` | `OK`, or why the user may not run the command or touch a key, without running it |
| `AUTH` | `AUTH [username] password` | Authenticate connection |

---

## FerricStore Command Notes

1. **Single database** -- `SELECT` returns an error. FerricStore is single-database.
2. **Native TCP mode** -- clients start with `HELLO`/`STARTUP` on the native control lane.
3. **No Lua scripting** -- `EVAL`/`EVALSHA` are not implemented. Use CAS, LOCK, and FETCH_OR_COMPUTE for atomic operations.
4. **No blocking commands in embedded mode** -- `BLPOP`, `BRPOP`, `BLMOVE`, `BLMPOP`, `BZPOPMIN`, `BZPOPMAX`, `BZMPOP`, `XREAD BLOCK`, and `XREADGROUP BLOCK` require native TCP or one isolated transport-gateway request. A gateway request owns its waiter until completion, caller cancellation, or its absolute deadline.
5. **Probabilistic structures are built-in** -- available without an external module. BF, CF, CMS, TopK, TDigest are all native.
6. **CAS is a native command** -- available as a direct compare-and-swap command. WATCH/MULTI/EXEC is also supported.
8. **FETCH_OR_COMPUTE** -- built-in cache stampede protection.
9. **Group commit** -- writes are batched for higher throughput. Individual write latency includes the batch window (default 1ms). Use hash tags `{tag}` to colocate related keys on the same shard for maximum batching -- see [Best Practices](best-practices.md).
10. **HLC timestamps** -- expiry uses Hybrid Logical Clock timestamps instead of wall-clock time. Monotonic even during clock skew.
11. **Compound key storage** -- hash fields, set members, and zset members are stored as individual Bitcask entries with structured key prefixes, enabling O(1) field-level access without deserializing the entire data structure.
12. **SCAN cursor** -- an opaque text that holds a key position, where Redis has a number. Pass it back as it is.
13. **OBJECT ENCODING** -- returns type-specific encodings (`"embstr"`, `"raw"`, `"hashtable"`, `"quicklist"`, `"skiplist"`, `"stream"`) and does not expose implementation-specific internal encodings such as `ziplist`, `listpack`, or `intset`.
14. **INFO sections** -- includes FerricStore-specific sections: `raft`, `bitcask`, `ferricstore`, `keydir_analysis`, `namespace_config`.
