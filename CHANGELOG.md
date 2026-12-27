# Changelog

All notable changes to FerricStore will be documented here.

## Unreleased

- A crash of the process that writes Flow history could stop all shards of a
  node. When it restarted, it took a Flow's state for corrupt if the index store
  had no current copy of it yet, or if the Flow had just been deleted. It then
  failed to start again and again, until the node gave up. It now reads the
  state from the replication log.
- A nearly full disk refuses every write that stores data, as it did strings:
  hashes, lists, sets, sorted sets, streams, counters, and the commands that
  store a result under another key. They were accepted, and could fill the disk
  to its last byte. So were `SET` inside a `MULTI`, and in some pipelines.
  Deletes, removals, expiries and stream acknowledgements go on, so the disk can
  be emptied; `TDIGEST.RESET` was refused among them. The guide lists both
  ([configuration](guides/configuration.md#which-writes-a-full-disk-refuses)).
- A Flow that runs can finish on a node with a nearly full disk or memory. Its
  approvals, budgets, limits, circuits and effects were refused there with
  `ERR disk pressure` or `KEYDIR_FULL`.
- `FLOW.START_AND_CLAIM` and `FLOW.RUN_STEPS_MANY` refuse a new Flow with
  `BUSY FerricStore overloaded` where `FLOW.CREATE` does. They went on creating
  Flows on a nearly full disk or memory; only a pipeline of
  `FLOW.START_AND_CLAIM` was refused.
- A shard takes writes again by itself after a write to its disk failed, once
  the disk works. One that got only `SET`s stayed blocked, as only another write
  that succeeded ended it.
- A Bloom filter, Cuckoo filter or Count-Min sketch can be created again after
  `DEL`. `BF.RESERVE`, `CF.RESERVE`, `CMS.INITBYDIM` and `CMS.INITBYPROB`
  answered that it exists while its file was still on disk. For the same reason
  `BF.INSERT` made it again without the given options, and `BF.INSERT` and
  `CF.INSERT` did so with `NOCREATE`.
- Deleting or overwriting a Bloom filter, Cuckoo filter, Count-Min sketch or
  Top-K list gives back the disk space of its file at once. Below feature level
  6 the file stayed until the node restarted.

## 0.12.28 - 2026-12-27

- A large disk that other programs fill no longer stops FerricStore. New Flows
  were refused once the disk was 82% full, and string writes at 90%, with
  hundreds of GiB free: `BUSY ... reason=disk_pressure`. On a disk over 64 GiB
  the limits now go by FerricStore's own data and the free space. New Flows are
  still refused under 11.5 GiB free and string writes under 6.4 GiB, and nothing
  changes for a disk FerricStore fills itself, or one of 64 GiB or less.
  `:operational_disk_ratio_max_bytes` moves these limits. The guide now
  explains them
  ([configuration](guides/configuration.md#when-the-disk-or-the-machines-memory-fills-up)).
- The newest event of a Flow could stay out of `FLOW.HISTORY` until the shard's
  next write or consistent read. It could happen on a server with less than
  about 2.4 GB of memory for FerricStore, and on any server right after a burst
  that filled the history queue. No event was lost.

## 0.12.27 - 2026-12-26

- The Hex package holds its Erlang sources. Without them, embedded FerricStore
  from Hex did not start (`:log_module module is not loaded:
  :ferricstore_waraft_spike_segment_log`); every package since 0.4.0 lacks
  them. The container image was not affected. The package also compiles its
  native code from source again, for platforms without a prebuilt binary.

Feature level 13 is new. The entries marked with it need
`CLUSTER.FEATURES.RAISE 13` once every node runs this release
([Upgrading a Cluster](guides/deployment.md#upgrading-a-cluster)).

Flow claims and limits:

- A running limit (`limits: %{"running" => 10}` in a Flow policy) lets as many
  Flows run as it says. A claim spent places before it knew how many Flows it
  would get, and the ones left over, those of a refused claim and those of
  another shard's lease stayed taken until the lease ended, so workers were
  refused with places free. Places other shards hold and do not use are given
  to whoever asks from level 13.
- A claim that already took some Flows returns them when a later part of it is
  refused or its outcome is unknown. They ran until their lease ended, and no
  worker knew of them. Under a running limit an unknown outcome is still
  reported, as that part may have taken places.
- A claim whose lease ends before the claim itself is done returns each Flow
  once, with the lease that counts. It returned the same Flow several times.
- A waiting claim (`FLOW.CLAIM_DUE ... BLOCK`) wakes for every way a Flow gets
  ready: transitions, signals, rewinds, pipelines, spawned children, a parent
  whose last child ended, and a lease that ran out. Only creates, retries and
  `RUN_AT` woke it before; with `BLOCK 0` it could wait without end.
- Claims that wait behind a FIFO line or a full limit look again every 100 ms,
  one of them at a time, where each had retried hundreds of times a second.
- A governance refusal, such as `GOVERNANCE_LIMIT_EXCEEDED`, no longer has the
  keys `code`, `retryable` and `safe_to_retry` twice in its reply. SDKs refused
  to decode it and reported a broken connection.

Flow commands:

- `FLOW.SIGNAL` with `IF_STATE` and no `TRANSITION_TO` is refused for a Flow in
  another state, also behind other signals of one pipeline. The condition was
  ignored. In a cluster this needs level 13.
- A repeated signal with the same `IDEMPOTENCY_KEY` answers OK again at every
  feature level.
- `VALUE_MAX_BYTES` works in `FLOW.GET` and `FLOW.CLAIM_DUE`: a named value over
  it is left out, and the reply names it in `value_omitted` with its size in
  `value_sizes`. The option was ignored, and unknown in the text form.
- `FLOW.POLICY.SET` takes `retention_ttl_ms` and `history_max_events` beside
  `retention`, and refuses a name that no policy has and
  `history_hot_max_events`, which is internal. Such names were dropped in
  silence, and the native `retention`, `governance` and `version` fields were
  refused.
- An approval that nobody decided in time reads as `expired`, in the lists and
  counts too, and keeps the time it expired at when somebody decides it late. It
  stayed `pending`.
- A parent that spawns children with `WAIT none` can be claimed in its `SUCCESS`
  state (level 13). It had no due time, so no worker got it.
- A finished group of children cancels its own remaining children only, not
  those of the parent's other groups (level 13).
- A spawn that ends its own parent tells the grandparent and cancels the
  children of the parent's earlier spawns.
- A child that ends after its parent leaves the parent as it ended (level 13).
  It moved a completed parent back to its waiting state.
- `FLOW.SPAWN_CHILDREN` refuses `running` as a state for the parent, as every
  other command does.

Other commands:

- `XREAD BLOCK` from `$` returns the entry that ends its wait. It read `$` again
  after the entry arrived, and waited on.
- `XRANGE`, `XREVRANGE` and `XREAD` no longer return the entries of a stream that
  expired. Until the clean-up removed them they came back, also in a new
  stream under the same key.
- `ACL SETUSER` and `ACL LOAD` answer before they close the connections whose
  rights changed. A client that changed its own rights lost the reply. What
  such a connection had sent and the server had not started runs with the new
  rights, or not at all.
- `LOCK`, `EXTEND`, `RATELIMIT.ADD`, `FETCH_OR_COMPUTE` and the other typed
  native commands read numbers sent as text (`"1000"`), as `EXPIRE` does.
- `FERRICSTORE.HOTNESS WINDOW <seconds>` counts the reads of about the last
  seconds and says how many in `window_seconds`. It answered the counts since
  the start whatever the window.
- `CMS.MERGE` and the other `CMS` commands name a missing sketch (`ERR CMS: key
  does not exist`) where they answered `enoent` or a width mismatch, and
  `FETCH_OR_COMPUTE` says that a value was not computed in time.

## 0.12.26 - 2026-12-23

- Over HTTP in MessagePack, a batch command that refuses one of its items, such
  as an independent `FLOW.CREATE_MANY` with a duplicate or a `FLOW.COMPLETE_MANY`
  with a stale lease, no longer answers HTTP 500 with an empty body although the
  other items were applied. The refused item is `["error", "<message>"]` in its
  position, as it was in binary-safe JSON. Plain JSON answers the same; it
  reported such a result as a `binary_reply` error.
- Invocation calls to HTTP targets use Mint 1.12.1 and HPAX 1.1.1, with fixes
  for eight advisories. The most severe, CVE-2026-144982, let a server pass the
  hostname check with a certificate that the trust store itself holds as an
  end-entity certificate. Plug, an optional dependency, moves to 1.21.0.

## 0.12.25 - 2026-12-05

- `FLOW.FORK` copies a Flow as it stood at one of its history events into up to
  100 isolated runs of a fork group's arm, leaving the source untouched
  ([Flow fork](docs/flow-fork.md)). A fork has the type
  `<type>#fork:<group>:<arm>`, lives in the partition `__flow_fork__:<group>`
  and starts from the event's state, priority, payload, named values,
  attributes and state metadata, with copied values, a copy of the source
  type's policy and a TTL (default seven days). Claims of the source type never
  see forks; `FLOW.CLAIM_DUE ... FORK_GROUP <group> ARM <arm>` claims one arm.
  `FLOW.FORK.GET` summarizes a group by arm and `FLOW.FORK.CANCEL` closes it.
  Forks are written as ordinary creates, so they need no feature level.
  Native opcodes 0x0259-0x025B. Users can no longer create runs in a
  `__flow_fork__:` partition or of a type containing `#fork:`.

## 0.12.24 - 2026-12-04

- A node whose startup reconciliation deletes Flow states and projects live
  ones on the same composite query counter in one LMDB batch now starts. Each
  deletion built its counter updates from a fresh cache, and the live rows
  began another, so two operations on one counter compared against the stored
  value instead of the pending one; the batch failed with `compare_failed` and
  startup refused the shard with `flow_lmdb_reconcile_unhealthy`. One composite
  projection cache now carries across every deletion and the live rows of a
  batch; the compare guards and the final health check are unchanged.

- Apply drops the apply-projection cache entries of the keys an entry
  overwrites in one call per entry. Each overwritten key took the cache lock
  and updated its counters on its own, and on a standalone node every Flow
  write overwrites cached keys: about 54k lock rounds a second on the Python
  SDK queue benchmark. With it, throughput rose from about 20.0k to 21.6k
  Flows/s and server CPU fell from 555 to 511 ms per 1,000 Flows (100k Flows,
  16 shards, Apple M4 Max, level 12).

## 0.12.23 - 2026-11-20

- A native client that spreads requests over many lanes no longer runs the
  server out of lanes. A connection kept a lane process, and a slot of the
  server-wide lane budget (`native_max_global_lanes`, 32 per scheduler), for
  every lane id it had used until it closed; the Python SDK spreads requests
  over 32 lanes on each connection, so one queue benchmark client with 48
  connections hit the budget after about 250k Flows, and further requests got
  `ERR native global lane limit exceeded`. Lanes idle for
  `native_lane_idle_ms` (5 s) now stop, and when the budget is full a
  connection stops its own idle lanes before refusing a new one.

## 0.12.22 - 2026-11-20

- Flow commands use about half the server CPU per Flow. Since 0.8.0, encoding
  and decoding Flow records and planning claims ran on dirty CPU schedulers,
  and moving each call to a dirty scheduler and back cost more than the work
  itself. These calls run on normal schedulers again; inputs too large to
  finish well inside a millisecond still go to a dirty scheduler. On the
  Python SDK queue benchmark (100k Flows, 16 shards, one client, Apple M4 Max)
  server CPU fell from about 1.09 s to 0.55 s per 1,000 Flows and throughput
  rose from about 11.4k to 17.2k Flows/s.

- The Flow LMDB writer catches up after a burst in about half the CPU. When a
  shard's projection was rebuilt (as it is after terminal writes), each
  completed Flow pruned from memory checked on its own that its source row was
  on disk, which read and decoded the Raft command's whole batch once per Flow.
  The rows of each rebuild chunk are now checked together, reading each batch
  once. On the Python SDK queue benchmark (100k Flows, 16 shards, Apple M4 Max)
  the work after the run fell from about 186 to 78 CPU seconds.

- A claim without a partition key on an empty queue costs about a third of the
  server CPU it did. Each priority the claim tries (2, 1 and 0 when none is
  given) checked every shard's index on its own; one check per shard now covers
  all of them, and the shard's partition tags are computed once instead of on
  every check. With 16 workers polling an empty queue on a 16-shard node, the
  server spent about 4.6 ms of CPU per claim (34 ms at feature level 0, where
  the check also reads the cold due rows); now about 1.5 ms (10 ms).

- New native connections succeed while the server is saturated. HELLO, PING,
  QUIT, GOAWAY, STARTUP and WINDOW_UPDATE took a slot of the server-wide
  execution budget without waiting, and under load lanes queue for those slots,
  so every handshake got `ERR native global execution limit exceeded` for as
  long as the load lasted. With four Python SDK queue benchmark clients started
  together, a third of each client's producer connections failed this way.
  These frames now skip the execution budget; other control commands, such as
  AUTH and OPTIONS, still take a slot.

- Plug is 1.20.4, the fix for EEF-CVE-2026-120287 (GHSA-qj4r-jh2r-rw3f, the
  multipart `:length` limit). FerricStore does not parse multipart bodies, so
  it was not affected; the update keeps dependency audits clean.

## 0.12.21 - 2026-11-14

- A text `FLOW.GET`, `FLOW.CLAIM_DUE` or `FLOW.RECLAIM` (as sent over HTTP or
  RESP) with more than one `VALUE name` option returns every named value. Each
  `VALUE` became its own option and only the first was read, so a read of
  `VALUE tenant VALUE rows` returned `tenant` alone.

## 0.12.20 - 2026-11-13

- A text Flow item command (`FLOW.SPAWN_CHILDREN`, `FLOW.CREATE_MANY`, and the
  `*_MANY` terminal commands, as sent over HTTP) no longer fails when an option
  value is spelled `items`. The parser ended the options at the first token
  spelled `ITEMS`, so `GROUP items` or `TYPE items` lost its value and the
  command failed with `ERR unsupported command AST`. `ITEMS` now ends the
  options only where an option name is expected.

- A malformed text Flow item command returns the parser's error, such as
  `ERR syntax error` for an unknown option or an incomplete item, instead of
  `ERR unsupported command AST`. An incomplete `FLOW.SPAWN_CHILDREN` or
  `FLOW.CREATE_MANY` item list no longer raises in the command handler.

- Deleting members of a hash, set or sorted set past the promotion threshold
  (100 entries by default), or deleting the whole key, no longer leaves the
  members' keys in the shard's WARaft storage process. The keys were marked
  deleted for the reads of a transaction, but outside one nothing cleared the
  marks: they stayed until a transaction next ran on the shard, and the
  memory grew with every such delete. A sorted-set write on the shard went
  through all of them for each member while the set was below the threshold;
  after a 100,000-field hash was deleted, a 250-member ZADD took 4.4 s
  instead of 60 ms, and on a slow runner it timed out.

- The Flow LMDB writer persists its replay-safe index once for all the
  requests waiting for it, instead of once per request. A shard can ask once
  per Raft entry, and each persist syncs the marker file twice, so under a
  burst of writes the writer fell behind and kept the disk syncing for
  seconds after the burst ended.

- A process killed while it started the WARaft backend no longer leaves the
  startup write fence up. The fence is cleared when the start returns, and a
  killed process never returns, so every write was refused as
  `:backend_unavailable` until the backend was next started. The fence now
  belongs to the starting process and drops when it dies.

## 0.12.19 - 2026-11-08

- History a Flow history projector held when it was killed outright is no
  longer lost for good. A killed projector runs no shutdown code, so the
  history it had not written yet went with it, and only Raft can write it
  again, by replaying the commands on the next start. But once newer history
  on the shard was written, it counted as durable past the lost history, and
  the next start did not replay that far back. The projector that takes over
  now sees what its predecessor took with it and keeps history on the shard
  from counting as durable past it until the node restarts, logging an error
  that says so; meanwhile consistent history reads on the shard fail and its
  Raft log is not trimmed. The projector also gets 120 s instead of 5 s to
  stop, so a supervisor stopping it mid-flush no longer kills it.

- Consistent history reads no longer fail for good after a Flow history
  projector is killed between syncing a batch to the history log and
  publishing it. A projector killed outright runs no shutdown code; its
  successor recovered the batch from the log, but did not know the log
  covered the batch's Raft index. Once WARaft asked for that index, every
  projector flush, and so every `FLOW.HISTORY` with `consistent_projection`,
  failed with "flow history projection unavailable" until newer history
  reached the shard or the node restarted. The projector now marks how far
  the log goes as soon as a batch is synced, and a successor that recovered
  counts it as flushed.

- Retention no longer removes a terminal Flow while some of its history
  waits in the history projector's overflow queue. History goes there while
  the projector's queue is full or the projector restarts, and retention
  waited only for the queue. It removed the history it could see, and the
  rest landed later for a Flow that no longer existed: a Flow created later
  under the same ID listed those events before its own.

- History that retention removed no longer comes back after a restart.
  Startup recovery reads the active history log file again (up to 128 MiB
  by default) and indexes every entry in it, and retention removed a Flow's
  history entries only from the indexes. A restart indexed them again: a
  Flow created later under the same ID listed the old Flow's events before
  its own, and the entries stayed in the indexes for good. Retention now
  writes tombstones for them to the history log, through the history
  projector.

- `FLOW.INFO` and `FLOW.STATS` no longer keep counting a terminal Flow after
  retention removes it. A terminal Flow keeps its state, parent, root and
  correlation index entries in memory after its record moves to LMDB, so
  lists without `include_cold` keep listing it, but retention cleanup left
  those entries behind. Lists skipped the missing Flow, while the counts
  stayed inflated and the in-memory indexes grew with every Flow retention
  removed.

- A Flow history projector that stops or crashes no longer loses the history
  it has not written yet. Events wait in the projector for up to its flush
  interval (1 s by default), and a restart, such as the shard supervisor's
  after repeated shard crashes, dropped them for good: the Flow's state was
  right but its history missed those events, since applying a command again
  over the state it already left writes no history. The projector now hands
  them to its successor through the overflow queue, which outlives it.

- A Flow rewound out of a terminal state and claimed again before the LMDB
  writer flushed no longer stays counted in that terminal state. A claim
  queues only a query-row projection, and the writer, keeping one projection
  per Flow in a flush, kept the claim's and dropped the rewind's full
  projection, which deletes the terminal row. `FLOW.INFO` with
  `consistent_projection` or `include_cold` then counted the Flow in both
  its new state and the old terminal one. The writer now projects the kept
  projection in full when it replaces a full one.

- A node that lost a large Bloom, Cuckoo, Count-Min or Top-K file gets it
  back. A replica asked for its copy while it was still copying the file
  aside answered that it had applied the repair without one, because its
  check for the copy ran before it waited for that apply to finish. When
  every replica was still copying, which a file of a few megabytes made
  likely, the node concluded no copy existed and the key stayed damaged on
  it. The replica now looks for its copy again after the apply finishes.

## 0.12.18 - 2026-11-07

- The HTTP server takes Cowboy and Cowlib fixes for three security
  advisories, pinned to their upstream commits until Hex releases include
  them: EEF-CVE-2026-115701 (HIGH), where Cowboy buffered pipelined HTTP/1.1
  data without bound while a request ran, so one client could exhaust the
  server's memory; EEF-CVE-2026-43966, response splitting through non-VCHAR
  bytes in structured headers; and EEF-CVE-2026-113431 (HIGH), HPACK
  amplification through an unbounded decoded HTTP/2 header list.

- Below feature level 8, a hibernating Flow no longer leaves the LMDB writer
  failing every flush with `compare_failed` on its `flow-active-by-state`
  row. Parking a Flow compares that row with the value apply read in LMDB,
  but a dirty-projection reconcile that runs before the writer flushes the
  park rewrites it in the hot form, since the Flow's keydir row stays until
  the park is written. The compare could then never pass, so each retry
  failed the same way and the shard's mirror stayed degraded. Any Flow that
  is written again while parked could hit it, for example by a signal. The
  writer now compares against the row as it finds it and removes the active
  rows that row lists, after checking that they belong to the same Flow.

- Reconciling a shard's LMDB projection works for Flows whose state key is
  longer than 256 bytes (an id over 204 bytes). Index reverse rows keep a
  state key raw up to 256 bytes and a digest beyond that, and two rebuild
  steps read the owner back out of the reverse key: the FIFO lane rebuild
  then failed with `fifo_lane_reverse_owner_mismatch`, and the stale
  terminal cleanup with `terminal_state_key_mismatch`. Either marked the
  reconcile unhealthy, so after completing such a Flow every flush failed
  and the shard's mirror stayed degraded. The FIFO lane owner is now rebuilt
  from its lane entry and the terminal owner from its terminal index entry,
  each checked against the reverse key; a terminal row whose owner cannot be
  found is left alone.

- Flow names a create, claim or transition writes are limited: a type up to
  128 bytes, a state up to 64 (as state metadata already required), a
  worker up to 256, a correlation id up to 256 and a child group id up to
  128. A longer one is rejected with `ERR flow <field> is longer than <n>
  bytes`. They are kept in the record, index keys and history. Commands
  that only read or match a name, such as a claim's type and state filter,
  still take longer ones, so Flows stored with them keep working.

- New Flows take partition keys of up to 256 bytes, rejecting a longer one
  with `ERR flow partition_key is longer than 256 bytes`. A partition key is
  stored in the record and in every index entry that leads with it. Spawned
  children may still inherit a parent's longer partition key, and Flows
  stored under one keep working.

- New Flows take ids of up to 256 bytes. `FLOW.CREATE`, `FLOW.CREATE_MANY`,
  `FLOW.START_AND_CLAIM` and spawned children reject a longer id with `ERR
  flow id is longer than 256 bytes`, before anything is written; before, an
  id could be as long as a key (about 64 KB). An id is part of every key and
  index row a Flow owns: with 5,000 Flows on one shard, 1 KB ids took 12 KB of
  BEAM memory and 57 KB of LMDB per Flow against 4.8 KB and 27 KB at 256
  bytes, 17 KB ids paused creates under the default memory budget after about
  1,800 Flows, and 64 KB ids timed out claims. Flows stored with longer ids
  keep working, and every other command still takes their ids.

- Reconciling a shard's LMDB projection from its keydir is about twice as
  fast. Each commit took the state rows of one 64-row keydir page, about 11
  Flows, since a Flow owns several keydir rows; and each commit read every
  raft frame its Flows came from, so in hash order one 500-Flow
  FLOW.CREATE_MANY frame was read again for almost every Flow in it. State
  rows are now collected into a window of up to 4,096 rows (8 MiB), sorted
  by source location and committed 64 at a time. With 100k Flows on one
  shard, the reconcile after a burst took 104 s instead of 238 s.

- After a burst of Flow writes that filled the LMDB writer's queue, the
  writer replays the shard's keydir once instead of once per batch of
  notifications. Every refused batch marks the shard dirty and notifies the
  writer, and those notifications queue up behind the replay. Each one then
  set the dirty flag again, even though the replay had already covered it
  and cleared its marker, so the writer replayed the whole shard again.
  With 30k Flows created on one shard and the queue capped at 20k ops, the
  writer replayed the shard three times and drained after 189 s; it now
  replays once and drains after 62 s. A notification whose marker is gone
  is now ignored.

- Query index backfill projects 256 records per LMDB commit instead of 64.
  A commit costs about 10 ms plus about 0.12 ms per record, so 64-record
  pages spent most of their write time on the commit itself. Over 100k
  existing Flows on one shard, backfill took 32 s instead of 43 s, and the
  five built-in indexes went from building to active in 60 s instead of
  70 s.

- A query index build no longer stalls on Flows with long ids. After
  projecting a page, the build re-reads its records from primary storage in
  one shard read, which takes at most 1 MiB of keys, so a page whose state
  keys added up to more (64 Flows with ids of about 17 KB) failed with `ERR
  invalid shard batch read request` and was retried forever. The page is
  now verified in as many reads as those limits need.

- A burst of Flow writes no longer leaves Flows out of the LMDB projection
  until the node restarts. When the LMDB writer's queue was full, the Raft
  apply path marked the shard's mirror degraded and dropped the projection,
  and nothing repaired it: after 100k FLOW.CREATE_MANY flows in 500-flow
  batches on one shard, 11-13k flows (whole batches) had no query row,
  catalog entry or index entries, reads that check the mirror answered `ERR
  flow LMDB mirror degraded`, and query index builds completed without
  them. The apply path now also marks the shard's projection dirty, so the
  writer reconciles it from the keydir once it catches up, which clears the
  degraded flag. In that run, all 100k flows were projected after the
  writer drained.

- An index build step now takes pages for up to 50 ms
  (`step_budget_ms`) before it checkpoints and pauses, instead of one page
  per step: each step pays a journal fsync and a 10 ms pause, which were
  most of a build's time. A step ends early where the registry needs a
  checkpoint of its own (a new phase or definition), and a page that fails
  after others succeeded ends the step at the last good page. Retirement and
  staging cleanup work the same way. Over 100k existing Flows on one shard,
  the built-in indexes went from building to active in 65 s instead of
  140 s.

- Query indexes build over existing Flows about 15 times faster. Each build
  step paid an LMDB commit, a journaled checkpoint and a 10 ms pause for a
  page of 8 records (3 in the first validation pass), because pages were
  sized as if every record were 1 MiB with 128 index entries per definition.
  Pages now hold up to 256 records (64 while projecting) within the same
  8 MiB budget, counted on the bytes actually read, and a page that does not
  fit is retried at half the size. Over 20k existing Flows, the five built-in
  indexes went from building to active in 30 s instead of 470 s. Retiring an
  index deletes up to 256 rows per step instead of 8.

- The Flow LMDB writer catches up after a burst about three times faster and
  holds less memory while it does. Reading a spilled apply-projection row
  decoded its command's whole batch, and the writer read a backlog key by
  key, so a 500-flow FLOW.CREATE_MANY batch was decoded about 1,500 times;
  each writer pass now decodes a batch once. After 100k flows created in
  500-flow batches, the backlog drained in 39 s instead of 114 s.

- Apply-projection cache spills write whole Raft indexes in chunks of up to
  16,384 rows (`:waraft_apply_projection_spill_chunk_entries`) instead of
  copying half the cache at once: the spill task peaked at about 10 MB
  instead of 64-76 MB in the same burst.

- `bench/flow_memory_bench.exs` measures Flow memory per flow and the peaks
  of create, claim and complete.

## 0.12.17 - 2026-11-01

- A node that lost a Bloom, Cuckoo, Count-Min or Top-K key's file now copies
  it back from a replica that still has it (`Ferricstore.ProbRepair`), when a
  command finds it missing and at startup. The repair is one replicated
  entry: each replica that has the file copies it aside as of that entry, and
  the node that lost it installs such a copy as it applies the same entry, so
  no write is missed or counted twice. Only node-local files change; it needs
  cluster feature level 12. The write error for such a key now reads `ERR
  <type> file is missing on this node; it is copied back from a replica that
  has it`.

- New commands: SSUBSCRIBE, SUNSUBSCRIBE, SPUBLISH, PUBSUB SHARDCHANNELS and
  PUBSUB SHARDNUMSUB. Shard channels are their own namespace, as in Redis 7:
  PUBLISH, PSUBSCRIBE patterns, PUBSUB CHANNELS and NUMSUB never meet them,
  and SSUBSCRIBE acknowledgements count shard channels only. A shard message
  is pushed as a `PUBSUB_MESSAGE` event of kind `smessage`. Every node
  delivers it, as for PUBLISH, since FerricStore clients may subscribe on any
  node; a member on an older release drops relayed shard messages, and has
  no shard subscribers to give them to.

- A Bloom, Cuckoo, Count-Min or Top-K key whose file one node lost (a disk
  fault, a file removed by hand) stopped that node's apply for the whole
  shard at the key's next write, and the node then refused to start the
  shard: replay hit the same write again. The key is now damaged on that node
  only: its writes and reads there answer `ERR ... file is missing on this
  node`, RENAME and COPY carry the damage, the shard keeps applying and
  starts, and DEL (or a snapshot install) heals it. `FERRICSTORE.DOCTOR CHECK
  SCOPE PROB_FILES` lists damaged keys. The file is never rebuilt empty,
  which would silently forget its members.

- New command: LATENCY (LATEST, HISTORY, RESET, GRAPH, DOCTOR, HISTOGRAM,
  HELP), with the `latency-monitor-threshold` (milliseconds, 0 = off) and
  `latency-tracking` (default `no`, unlike Redis, so commands do not pay for
  it) CONFIG parameters.

- New ACL subcommands: ACL CAT, GENPASS, LOG and DRYRUN, as Redis answers
  them. ACL LOG keeps this node's latest 128 ACL denials and failed AUTHs
  (always on, unlike the audit log), counting repeats within 60 seconds on
  one entry.

- New commands: BF.INSERT, CF.INSERT and CF.INSERTNX, as RedisBloom answers
  them: a missing filter is created with CAPACITY (and ERROR) or, under
  NOCREATE, refused with `ERR not found`; a full cuckoo filter answers -1 for
  the items it could not take.

- New commands: BITFIELD and BITFIELD_RO (GET, SET, INCRBY, OVERFLOW
  WRAP/SAT/FAIL on i1..i64 and u1..u63 fields), as Redis answers them.
  BITFIELD's writes read and write the string in one compound entry from
  cluster feature level 12, and are refused below it.

- New commands: SORT and SORT_RO, with BY, LIMIT, GET, ASC/DESC, ALPHA and
  (SORT) STORE, as Redis in cluster mode answers them: BY and GET patterns
  must name keys in the sorted key's slot, and need read access to every key.
  STORE needs cluster feature level 12, where it runs as one-command
  transaction; inside MULTI both need level 12.

- New command: LCS, the longest common subsequence of two strings, with LEN,
  IDX, MINMATCHLEN and WITHMATCHLEN as Redis answers them. Strings whose
  lengths multiply past 16,777,216 are refused. Inside MULTI it needs cluster
  feature level 12.

- New command: LMPOP, the non-blocking BLMPOP. Of several keys it picks the
  first with elements where the pops apply (one-command transaction, from
  cluster feature level 12); inside MULTI it needs level 12.

- New commands: HEXPIREAT and HPEXPIREAT set hash field expiries at a Unix
  time (with NX, XX, GT or LT, as HEXPIRE), and HPEXPIRETIME answers them in
  milliseconds. Inside MULTI they need cluster feature level 12.

- New commands: HMSET (HSET answering `OK`, for older clients), TOUCH and
  TIME. Inside MULTI, HMSET and TOUCH need cluster feature level 12, as older
  releases do not have them; TIME is not taken there.

- EXPIRE, PEXPIRE, EXPIREAT, PEXPIREAT and PERSIST on a hash, list, set,
  sorted set or stream, and EXPIRE with NX, XX, GT or LT on any key, ran as
  one-command transactions, whose journal cost 20-40 ms on macOS even for a
  one-field hash (0.4 ms on a string). From feature level 12 they run as one
  compound command entry: EXPIRE on a hash fell from 20 to 0.3 ms, on a list
  from 23 to 0.4 ms. The entry keeps level 11's bounds (100,000 members,
  64 MiB) and checks them before reading a member's value. Upgrading: raise
  the cluster to level 12 once every node runs this release.

- LINDEX, LSET and LRANGE in the middle of a list stepped through the
  member catalog one search at a time to reach the position. They now read
  it in chunks: on 20,000 elements LINDEX fell from 8.3 to 2.3 ms, LSET from
  9.3 to 3.5 ms and LRANGE from 8.3 to 2.5 ms. SRANDMEMBER and HRANDFIELD
  read their picked position the same way. Like Redis, a middle position
  still costs one step per element before it.

- Stream consumer groups had no way to inspect or recover pending entries:
  a consumer that stopped held its entries for good. XPENDING (summary and
  range forms, IDLE), XINFO GROUPS and XINFO CONSUMERS now read a group's
  pending entries and consumers, and XCLAIM (IDLE, TIME, RETRYCOUNT, FORCE,
  JUSTID, LASTID), XAUTOCLAIM, XGROUP DESTROY, CREATECONSUMER, DELCONSUMER
  and SETID, and XSETID change them, as Redis 7 answers them. The writes
  are replicated stream operations older releases do not have, so they run
  from feature level 11. A pending entry claimed again keeps its delivery
  count. XGROUP and XSETID fire Redis's keyspace events (XGROUP CREATE fired
  none), and unknown XGROUP and XINFO subcommands answer as Redis does.
  Like the other stream commands they are refused inside MULTI.

- SRANDMEMBER, HRANDFIELD and ZRANDMEMBER read every member to pick one.
  On the instance they now take the collection's count and read the picked
  position: on 20,000 members SRANDMEMBER fell from 25.9 to 4.9 ms,
  HRANDFIELD from 24.5 to 4.2 ms, and ZRANDMEMBER from 3.3 ms to 83 us
  (a sorted set stored as a tree answers a position in O(log N)); with a
  count of up to 8, ZRANDMEMBER fell from 3.1 ms to 0.23 ms. A count on a
  set or hash still reads the collection once, as each position walks a
  quarter of it on average.

- A transaction's writes woke no blocked client. An LPUSH, RPUSH, LPUSHX,
  RPUSHX or LMOVE inside MULTI left a BLPOP, BRPOP, BLMOVE or BLMPOP waiting
  for that list, and from feature level 10, where ZUNIONSTORE, ZINTERSTORE,
  ZDIFFSTORE and ZRANGESTORE run as one-command transactions, they no longer
  woke BZPOPMIN, BZPOPMAX or BZMPOP (0.12.16). A transaction now wakes the
  waiters of what it pushed or added once it is published, on every node, as
  a single write does.
- Upgrading: raise the cluster to feature level 11 once every node runs this
  release. One replicated entry applies at most 4,096 members by default
  (`:compound_member_apply_budget`) and reads at most 8 MiB, and commands
  whose members come from stored data were refused past that: RENAME,
  RENAMENX and COPY of a larger hash, list, set or sorted set, EXPIRE,
  PEXPIRE, EXPIREAT, PEXPIREAT and PERSIST on one (a TTL is kept on every
  member), ZREMRANGEBY* removing more, and the STORE forms writing more.
  From level 11 they apply with the largest bounds, 100,000 members and
  64 MiB, and past those answer `ERR too many members in one command (the
  limit is 100000)` instead of an internal reason. SUNIONSTORE, SINTERSTORE
  and SDIFFSTORE also run as one-command transactions there, so the shard
  computes them from what it has applied.
- DEL, UNLINK and SET over a hash, list, set or sorted set of more than
  4,096 members were refused (`compound_delete_budget_exceeded`): a large
  collection could be neither deleted nor overwritten. From feature level 11
  they remove every member, a page of the member bound at a time, in one
  replicated entry, whatever the size.

- SPOP on the instance took a set's first members in order whenever its
  members shared a prefix (`m1`..`m200`: always `m1`), not random ones. The
  pick read a hash of the entry's Raft index as a member name, which such
  members all sort after or before. From feature level 11 it draws distinct
  ranks from that index, so members are picked evenly and every replica
  still removes the same ones. Finding a drawn rank steps through the set's
  member index up to it, so a pop grows with the set's size.

## 0.12.16 - 2026-10-31

- ZUNION, ZINTER, ZDIFF, ZUNIONSTORE, ZINTERSTORE, ZDIFFSTORE, ZINTERCARD and
  ZRANGESTORE, as Redis answers them (WEIGHTS, AGGREGATE, WITHSCORES, LIMIT;
  sets count as sorted sets of score 1), with `FerricStore.zunion/2`,
  `zinter/2`, `zdiff/2`, `zunionstore/3`, `zinterstore/3`, `zdiffstore/2`,
  `zintercard/2` and `zrangestore/5`. They read and write sorted sets stored
  as trees (level 9). A score past the largest double is refused, as ZINCRBY
  refuses one.
- ZRANGEBYLEX, ZREVRANGEBYLEX, ZLEXCOUNT, ZREMRANGEBYRANK, ZREMRANGEBYSCORE,
  ZREMRANGEBYLEX and ZMPOP, as Redis answers them, with
  `FerricStore.zrangebylex/4`, `zrevrangebylex/4`, `zlexcount/3`,
  `zremrangebyrank/3`, `zremrangebyscore/3`, `zremrangebylex/3` and `zmpop/3`.
  They work on sorted sets stored as trees (level 9).
- BZPOPMIN, BZPOPMAX and BZMPOP over native TCP and the transport gateway:
  they pop at once from the first sorted set with members, or wait until a
  write gives one members. Every node's state machine (and WARaft's
  projection) wakes the waiters on its node when it applies a sorted-set
  member write, as list pushes do, so a waiter on any node is served.
- Upgrading: feature level 10 lets MULTI queue these commands, which older
  releases do not have, and runs the ones that write (the STORE forms,
  ZRANGESTORE, ZREMRANGEBY* and ZMPOP) as one-command transactions, so the
  shard decides from what it has applied. Below it they read on the node the
  client is connected to, which may lag the latest write. Raise to 10 once
  every node runs this release.
- Reads of a sorted set stored as a tree (feature level 9) decoded every page
  they touched into separate keys and values to look at one entry. They now
  search each page in place. On Linux, ZSCORE fell from 23 to 15 µs and ZRANK
  from 42 to 18 µs on a 5,000-member set.
- On macOS, opening a file without following symlinks walked its path one
  directory at a time, about 50 µs for a data file. On macOS 11 and later it
  now takes two calls (`O_NOFOLLOW_ANY` below the first component), about
  14 µs. Linux already did it in one call.
- The Flow query index backfills and the policy catalog backfill read every
  Flow of a shard, and each Flow they read from disk was cached again in
  memory. A backfill therefore undid hibernation and memory pressure for the
  whole shard. They now leave the records they read on disk. This was also
  why `FlowHibernationClaimClusterTest` failed now and then.
- `MEMORY USAGE` returned nil for a hash, list, set, sorted set or stream.
  It now estimates one from its member count and its first members
  (`SAMPLES`, default 5, 0 for all), as Redis does.

## 0.12.15 - 2026-10-27

- Upgrading: raise the cluster to feature level 9 once every node runs this
  release. ZRANK, ZREVRANK and ZRANGE by index walked a sorted set from its
  start, about 0.6 µs per member (4 ms for the last of 7,200 members, and
  O(N²) to page through a set by position). From level 9 a sorted set past
  the promotion threshold lives in its own counted, copy-on-write B+tree
  file: every sorted-set read and write is O(log N), the set keeps no member
  in memory, and nothing is rebuilt after a restart. A set promoted before
  the raise moves on its first write after it. See
  `docs/sorted-set-tree-design.md`.
- The Flow history log was one file per shard that only grew (2.3 GB on a
  copy of Inspeactor's data), and every start digested all of it to check its
  recovery checkpoint. The history projector now starts a new file once the
  active one reaches 128 MB (`:flow_history_log_max_bytes`), recovery replays
  the files in order, and the checkpoint moves to each new file, so a start
  digests at most one file.
- Closed history files are reclaimed. Every ten minutes
  (`:flow_history_merge_interval_ms`, 0 turns it off) the projector merges a
  closed file whose live records fill at most half of it into new files that
  take its place, moving each LMDB index row, value locator and hot keydir row
  to the copy by compare-and-swap, and deletes a closed file nothing points
  at, after a minute's grace for readers. Files from the recovery
  checkpoint's on are never touched.
- `volatile_lru` and `allkeys_lru` eviction kept recently used keys and
  dropped stale ones for a while after the access clock wrapped. A key's last
  access is stored as 16-bit minutes, which wrap every 65,536 minutes (about
  45 days), and eviction ordered keys by that stamp, so just after a wrap a
  key used before it looked newer than one used a moment ago. Eviction now
  orders keys by how long each has been idle.
- Retention cleanup on a shard whose Flow LMDB mirror was missing reported
  more work on every pass without removing anything, so a caller following
  its continuation never finished and the shard's expired Flows waited
  behind it. Retention removes a terminal Flow only after reading its whole
  history from the mirror; a shard without one now defers its terminal
  cleanup, as it already did while mirror writes were pending.
- A Flow LMDB mirror could go on writing to files a WARaft snapshot install
  had moved away. The install moves a shard's data directory into a backup
  and puts the snapshot's in its place; a read that reopened the mirror
  between the install's release and the move cached the environment of the
  moved files, and every later mirror read and write for that shard used the
  backup while the live directory stayed empty. Each new shard installs an
  empty snapshot when it first starts, so this could happen on a fresh node
  too. A cached environment is now reused only while its path still names the
  directory it was opened in; otherwise the path opens the directory there
  now, and fails while a call still holds the moved one instead of serving
  it.
- A stop no longer turns into a crash for a busy shard. WARaft kills a
  storage process whose close runs past 30 s, and close could wait longer
  than that for Flow history and cache compaction (10 s per history shard,
  10 s more for the replay cursor, up to 30 s for a compaction). Those waits
  now share one budget, `:waraft_storage_close_budget_ms` (default 20 s). A
  close that leaves replay to the next start logs the shard and the position
  replay starts from.

## 0.12.14 - 2026-10-26

- A start after a stop or crash that left a Flow's retention delete
  unflushed to the LMDB mirror refused to open the shard
  (`flow_lmdb_reconcile_unhealthy`, `cold_read_errors: 1`). Replaying the
  delete recreates its tombstone keydir row, and the startup check of terminal
  Flows read that row as a record, found no source and failed. It now reads a
  tombstone as a deleted Flow. Seen on 0.12.12 after a stop whose shard close
  ran into the 30 s shutdown limit.

## 0.12.13 - 2026-10-26

- Upgrading: raise the cluster to feature level 8 once every node runs this
  release (see "Upgrading a Cluster" in the deployment guide). Until then
  claims and hibernation work as in 0.12.12. Raising to 8 brings back, on
  each shard, the Flows hibernated before it; a shard reads each one's record
  once while it applies the raise.
- A Flow due more than the hot window away (five minutes by default) is
  hibernated: once the LMDB mirror holds it, its record leaves memory. A
  claim that finds too few hot Flows promotes the due hibernated ones, but a
  claim without a partition key (the default) matched no partition there, so
  a hibernated Flow created without a partition key was never claimed by one
  and stayed queued past its run time. From feature level 7 such a claim
  promotes and claims the automatic partitions' Flows, as its hot scan
  already did; raise the level once every node runs this release.
- Replicas could claim different Flows. Each node hibernated a Flow on its
  own schedule, once its own LMDB writer had flushed it, by removing the
  Flow's keydir row and index entries, and a restart rebuilt them from that
  node's mirror. A claim took the Flows still indexed first and promoted the
  rest from the node-local mirror, so a node whose writer was behind, or that
  had restarted, claimed a different Flow than the others: in a 3-node test
  two nodes claimed one Flow and the third, the leader, claimed and returned
  another. From feature level 8 hibernation drops only the record's cached
  value; the keydir row and index entries stay, a claim reads a hibernated
  record from disk, and apply no longer reads the mirror's cold rows (claims
  also stop scanning them in the apply loop). Raising the level brings back
  the Flows hibernated before it. A hibernated Flow now keeps about 1 KB of
  memory for its keydir row and index entries.

## 0.12.12 - 2026-10-26

- Upgrading: the first start deletes the WARaft snapshots earlier releases
  left in each shard's partition directory, which on a copy of Inspeactor's
  data freed 11 GB of 20.6 GB. The stop before the upgrade still runs the
  old release and snapshots every shard, so give it time (it took 126 s on
  that copy) or it is killed and the first start recovers as after a crash.
  Give containers about two minutes to stop from now on: see "Give the
  Container Time to Stop" in the deployment guide.
- A graceful stop snapshotted every WARaft shard before closing it. A
  snapshot copies the whole shard, so a stop took minutes on large data (126 s
  on a 20 GB copy of Inspeactor's data; Docker's default 10 s grace period
  killed it partway, so every stop there was a crash restart), and each stop
  left a full copy of every shard on disk, two per shard once WARaft's
  retention applied (11 GB of that copy's 20.6 GB). Nothing reads those
  copies at startup. A stop no longer snapshots: each shard's storage already
  flushes and syncs itself as it closes, and that copy now stops in 17 s.
  The stop snapshot also compacted the apply-projection log; log trims still
  compact it, as they did between stops.
- Snapshots left in the WARaft partition directories (`snapshot.<index>.<term>`)
  stayed on disk for good: WARaft prunes them only when it takes a new one,
  and keeps two. Startup now removes them before any shard starts, while no
  transfer can be reading them. On the copy of Inspeactor's data that removed
  32 snapshots and freed 11 GB of its 20.6 GB.

## 0.12.11 - 2026-10-26

- Upgrading: needs wa_raft 0.1.4 (`ferricstore_waraft` on Hex). The first
  start deletes the Raft log segments earlier releases left below each
  shard's trim floor, and a shard whose log had stopped trimming trims it
  with its first writes. On a copy of Inspeactor's data that freed 4.25 GB
  and took startup from about 5 minutes to under 2.
- A Raft log trim only raised the log's logical floor: the segment files
  below it stayed on disk for good, so a shard kept every entry it ever
  wrote (Inspeactor's shard 13 still had its segments from September, about
  1 GB below its floor, and 7.3 GB of segments across its shards). A trim now
  deletes the segments wholly below the floor with their offset indexes, and
  opening a log deletes the ones earlier releases left.
- A shard's Raft log could stop trimming for good and grow without bound:
  once a Flow was deleted before the trim that passed its value, every trim
  stopped with `{:segment_value_pin_missing_live_value, ...}` (Inspeactor's
  shard 5 log reached 1.39 million entries). Deleting a value removes its
  LMDB locator but leaves its pin, and the trim kept any such pin whose
  source still held the value, which an untrimmed log always does. A trim
  now releases the pin of a deleted value and drops its bytes; no read
  reaches a value without a locator or a keydir row. 0.12.10's fix covered
  only pins whose source no longer held the value.
- After a crash (an OOM kill, say), startup wrote an LMDB locator and a pin
  for every Flow value still in the apply-projection log. Values deleted
  since came back as orphan locators, values already moved to a history file
  were pointed at the log again, and the pins kept all of them on disk for
  good; a deleted Flow's pin then stopped trims as above. Startup no longer
  writes them. Orphans left by earlier restarts stay until their key is
  written again.
- A log trim deferred until a projection checkpoint was ready, or done only
  up to an older checkpoint, counted as a full trim, so the next trim came
  only a full rotation interval later (50,000 entries by default) or at a
  restart. With wa_raft 0.1.4 the segment log reports how far it trimmed, and
  the rest is tried again once `waraft_segment_projection_trim_retry_ms`
  (default 1,000) has passed.

- The Flow LMDB mirror fell further behind as the apply-projection cache grew:
  each value it mirrored looked up its cache entries by scanning the whole
  cache. After 10k Flow creates its writers took 11 s, then 21 s to catch up
  (44 s on Linux), and FLOW.RETENTION_CLEANUP, which waits for them, timed
  out. The cache is now ordered, so a lookup reads only its own entries
  (1.3-2.9 s for the same creates).
- FLOW.RETENTION_CLEANUP answered a failed flush of Flow storage with the raw
  internal reason; it now answers "ERR flow retention cleanup could not flush
  Flow storage (...); retry later".
- A Flow removed by retention cleanup was still returned by FLOW.GET, listed
  and counted as existing until the node's LMDB writer caught up, and a create
  of the same id was refused ("ERR flow already exists"). In a cluster that
  create applied on nodes whose writer had caught up and was refused on the
  others, so the replicas disagreed for good. A deleted Flow's state now
  leaves a tombstone that hides its LMDB copy until the writer has removed it.

## 0.12.10 - 2026-10-25

- Upgrading: the entries below that say "from cluster feature level 6" take
  effect once you raise the cluster to level 6
  (`FerricStore.raise_cluster_feature_level(6)` or `CLUSTER.FEATURES.RAISE 6`)
  after every node runs 0.12.10; until then those commands behave as in
  0.12.9, and a node can still roll back to 0.12.9.
- Members added to a hash, set, sorted set, list or stream after EXPIRE were
  stored without the key's TTL (a key's TTL is stored on each member), so
  when it passed the key was gone (EXISTS 0, TYPE none) while HGETALL,
  SMEMBERS, ZRANGE, LRANGE and XLEN still returned the late members, the
  sweep never removed them, and a later write to the key brought them back.
  A ZADD or ZINCRBY of an existing member, and any list write (a push, pop,
  LSET, LINSERT or LMOVE), also dropped the TTL from what it rewrote. From
  cluster feature level 6 (new in this release) such writes take the key's
  TTL. Raise the level once every node runs this release; members written
  before it keep the rows they have.
- INCR, INCRBY, DECR, DECRBY and HINCRBY accepted stored values Redis does
  not read as integers ("05", "+5", "-0", "00") and incremented them. From
  cluster feature level 6 they answer "ERR value is not an integer or out of
  range" (HINCRBY: "ERR hash value is not an integer"), as Redis does.
- TDIGEST.CREATE, ADD, RESET and MERGE sent through different nodes lost each
  other's values (and two CREATEs could both succeed): each read the digest
  and wrote it back under a node-local latch. From cluster feature level 6
  each runs as one replicated entry, and MULTI accepts TDIGEST commands.
- TDIGEST replies (MIN, MAX, QUANTILE, CDF, BYRANK, TRIMMED_MEAN, INFO) failed
  with an internal error for values from about 1e252 up, answered "0.0" for
  values below 1e-17, and gave others with noise digits
  ("123.45600000000000304"). They now give the shortest text that reads back
  as the value ("1.0e300", "1.0e-300", "123.456"); values such as "45.0" and
  "2.5" read as before.
- DEL and UNLINK sent through different nodes could each count the same key
  (a DEL used as a claim had more than one winner): DEL read whether the key
  existed and then deleted it. From cluster feature level 6 each key is
  deleted by one replicated entry that decides whether it existed.
- PUBLISH through one node reached only the subscribers connected to that
  node. A publish now reaches subscribers on every node of the cluster, once
  each; as in Redis Cluster, it answers the number of subscribers on the node
  that ran it. Keyspace notifications reach every node the same way.
- A Flow claim blocked on one node was woken only by Flows written through
  that node: a claim waiting for a Flow written through another node slept
  until its block ended, and a native claim subscription could wait for good.
  The writing node now wakes blocked claims on every node.
- A write that timed out reached native and HTTP clients as the text
  `{:timeout, :unknown_outcome}`. It now reads "ERR write timed out and may or
  may not have applied; read before retrying".
- A shard whose log held a Flow value pin with no locator left (the value
  deleted since, as by retention) could never trim its log again: each trim
  stopped with `{:segment_value_pin_missing_live_value, ...}` and the log kept
  growing. Startup recovery re-pins every value an apply-projection batch
  wrote, deleted values among them. Such a pin is now released when its source
  does not hold the value either, so no read could reach it; a pin whose
  source still holds the value, or whose locator points at a source without
  it, still stops the trim.

- ZINCRBY on a new key (at every cluster feature level) and ZADD with NX,
  XX, GT or LT on a new key (below level 4) claim the sorted set's type
  marker and then write the member as a separate replicated write. When that
  write timed out they deleted the marker even if the write had committed,
  leaving the member without one (ZSCORE answered while EXISTS said 0), and
  a ZADD XX that added nothing deleted a marker another client had just added
  members under. On the instance the marker now goes only when the write did
  not time out and the set is still empty.
- LPUSH and RPUSH on a new key (at every cluster feature level) and GEOADD
  with NX, XX or CH on a new key (below level 4) deleted the type marker they
  had claimed when the element write timed out, even if it had committed: the
  list's elements were left without a marker (LRANGE answered while EXISTS
  said 0) and a GEOADD's member could not be read back. The marker now stays
  unless the write failed outright and the key is still empty.

## 0.12.9 - 2026-10-25

- A node that last stopped on a release before 0.12.7 could not start again
  once a shard held a promoted collection (a hash, set or sorted set past the
  promotion threshold): neither on its own release nor on 0.12.7 or 0.12.8.
  It stopped at start with "failed to rebuild logical key index on shard N:
  :invalid_type_metadata_values". Those releases wrote a shard's shutdown
  hint from its keydir, so the hint for log file 0 also listed the promoted
  collection's rows, whose dedicated file is numbered 0 too, and the next
  start read them from the shared log. Hint metadata is now version 2, and a
  start reads only version 2 hints: the first start after an upgrade reads
  the log files once instead. See the deployment guide for starting a node
  that is stuck on such a hint.
- Below cluster feature level 4, HDEL and HGETDEL delete the fields and then,
  when the hash is left empty, its type marker, as two replicated writes.
  When the marker delete failed, they wrote the deleted fields back. After a
  timeout, whose write may have committed, that left the fields under a
  deleted marker (EXISTS 0 while HGET still answered), and a value another
  client wrote in between was overwritten with the old one. When both writes
  failed, the reply was an internal term
  (`{:hash_delete_rollback_failed, ...}`). The fields now stay deleted and the
  marker delete's error is the reply.
- An HSET the instance cannot send as one replicated entry (a value past the
  blob threshold, or HSETNX below cluster feature level 4) claims a new
  hash's type marker and then writes the fields. When the field write failed
  it deleted the marker, even after a timeout whose write may have committed,
  or when another client had written fields under the marker in between:
  those fields were left without one (EXISTS 0, TYPE none, while HGET
  answered). The marker now goes only when the write failed outright and the
  hash is still empty.
- An idempotent Flow create retried after its reply was lost answered "ERR
  flow idempotency conflict" once a worker had claimed or finished the Flow:
  the retry was compared with the Flow's current state, not the one it was
  created in. A job outbox that retries an enqueue until it succeeds kept
  retrying a job that had already run. A retry of a Flow that has moved on is
  now compared with what no later command changes (type, partition, lineage,
  correlation ID, and the created payload while it is still in place), and
  answers the Flow. A batch with new items, a spawn, or a cross-shard
  transaction keeps the earlier comparison, since its answer decides what
  else is written.

## 0.12.8 - 2026-10-25

- A trim that rebuilt the segment projection itself (past the deferral
  bound) repointed a key only if its cached value and expiry were unchanged
  since it was read, so a key MemoryGuard evicted, or that an EXPIRE reached,
  while the projection was written kept pointing at the log the trim dropped
  or at a projection record that now held another key. Its value could no
  longer be read, and every later trim failed with
  `segment_projection_missing_live_value`, retried on each new entry while
  the log grew. The rebuild now follows a key's location, as checkpoint
  adoption already did.
- WARaft retries a failed log trim with every batch it applies, from the
  Raft server, so a synchronous projection rebuild that failed reran its
  whole keydir scan, cold reads included, for each batch while nothing had
  changed its outcome, stalling the shard's writes behind it. After a
  failed rebuild, trims now defer for a second, doubling while rebuilds keep
  failing, up to `waraft_segment_projection_trim_rebuild_backoff_max_ms`
  (default 60000; 0 retries at once). A restart already repairs a key left
  pointing at a replaced projection record, since recovery reloads the keydir
  from the current projection.
- A blocking Flow claim (`block_ms`) is woken by the node that wrote the
  flow, so in a cluster a flow created through another node left it asleep
  for the whole block, after which it answered nothing although the flow had
  been ready. It now claims once more when the block ends. (Waking it as
  soon as the flow is written, from every node's apply as list waiters now
  are, is still to do.)
- A blocked BLPOP, BRPOP, BLMOVE or BLMPOP was woken only by a push made
  through its own node, so in a cluster a push through another node left it
  waiting until its timeout (for good, with timeout 0) while the list held
  the element. LMOVE and RPOPLPUSH woke no waiter on their destination at
  all. Each node's state machine now wakes its own waiters when it applies
  a push or a move, once the entry is published.
- A MULTI/EXEC whose Raft write timed out or whose call exited answered
  "transaction raft unavailable", as if nothing had applied, though the
  entry may have committed. It now answers "transaction outcome unknown".
  Commands that run as a one-command transaction (since #92) no longer fall
  back to their own path then, which could apply them twice (BITOP XOR into
  one of its sources would undo itself); they answer as a timed-out write.
- The embedded `sunionstore/2`, `sinterstore/2`, `sdiffstore/2` and `bitop/3`
  still read a destination that is also a source and wrote it back, undoing
  writes in between (SADD racing `sunionstore(k, [k, other])` kept 261 of
  401 members, SETBIT racing `bitop(:or, k, [k, other])` 1 of 401 bits).
  They now run as the gateways do, in one transaction entry.
- SCAN and RANDOMKEY returned the invocation definition catalog
  (`f:{f}:invocation:definitions:1`, an internal hash clients are refused
  access to) and DBSIZE counted it, while KEYS left it out. Internal
  collections stay in the key index, where exports find them, and SCAN,
  RANDOMKEY and DBSIZE now leave them out.
- EXPIRE, PEXPIRE, EXPIREAT and PEXPIREAT with NX, XX, GT or LT decided from
  the TTL they read, under a key latch that only holds against clients on
  the same node: sent from every node of a cluster at once, EXPIRE NX had a
  winner on each node, each replacing the TTL the last one set. On the
  default instance from feature level 5 the decision now runs as a
  one-command transaction where the write applies.
- GEOSEARCHSTORE into its own source read the source and wrote the matches
  back over it, undoing a GEOADD in between (GEOADDs racing repeated
  `GEOSEARCHSTORE k k ...` kept 187 of 401 members). On one shard of the
  default instance it now runs there as a one-command transaction, from
  feature level 5 (below it a transaction searches with the older Earth
  radius).
- Changing the expiry of a list, hash, set or sorted set (EXPIRE, PEXPIRE,
  EXPIREAT, PEXPIREAT, PERSIST) read every member and wrote them all back
  with the new expiry, so members changed or added in between were undone:
  HINCRBY racing EXPIRE kept 64 of 400 increments and RPUSH racing EXPIRE
  left 9 of 401 elements. On the default instance the change now runs as a
  one-command transaction that the shard applies with nothing in between.
- HEXPIRE, HPEXPIRE, HPERSIST and HGETEX with an expiry or PERSIST read each
  field and wrote it back with its new expiry, so a write to the field in
  between was undone: HINCRBY racing HEXPIRE on one field kept 22 of 400
  increments. On the default instance
  they now run as a one-command transaction the shard applies with nothing in
  between (a conditional HEXPIRE, a TTL of 0 and HGETEX do so from feature
  level 5, the level at which a transaction applies them as the gateways
  do).
- A TTL written inside a transaction (MULTI, `FerricStore.Tx`), or carried
  by RENAME, COPY or a SET over a promoted collection, was never removed by
  the active expiry sweep, only when the key was read: those writes reach the
  keydir through a publication step that did not count them in the shard's
  expiry tracker, and the sweep skips a shard whose tracker counts nothing.
  They now count like any other write.
- SUNIONSTORE, SINTERSTORE, SDIFFSTORE and BITOP into a key that is also one
  of their sources read it and wrote it back, undoing writes to it in between
  (SADD racing `SUNIONSTORE k k other` lost a third of its members, SETBIT
  racing `BITOP OR k k other` nearly all its bits). On one shard of the
  default instance they now run as a one-command transaction (BITOP from
  feature level 5, below which a transaction keeps an empty result).
- PFMERGE read the destination's sketch and wrote it back merged, so a PFADD
  to the destination in between was undone (PFADDs racing repeated PFMERGEs
  into one key left a count of 2 for 801 elements); `FerricStore.pfmerge/2`
  did the same. With every key on one shard of the default instance it now
  runs as a one-command transaction from feature level 5 (below it a
  transaction drops the sketch's TTL, so PFMERGE keeps its old path).
- EXPIRE, PEXPIRE, EXPIREAT, PEXPIREAT and PERSIST on a string read its value
  and wrote it back with the new expiry, so a write in between was undone:
  INCR racing EXPIRE on one key, the usual rate-limiter pattern, kept 5 of
  400 increments. On the gateways and through `FerricStore.expire/2`,
  `persist/1`, `expireat/2` and `pexpireat/2` the expiry now changes in one
  replicated entry that keeps the current value.
- Concurrent SETBIT on one key through the gateways lost bits: each command
  read the whole value, changed one bit and wrote the value back, so clients
  setting different bits overwrote each other's (16 clients setting 640
  distinct bits left 40). SETBIT now changes the bit in one replicated entry,
  as `FerricStore.setbit/3` already did.
- At feature level 4 the gateways run HDEL and HSETNX as one replicated
  entry, but `FerricStore.hdel/2` and `FerricStore.hsetnx/3` kept reading
  and then writing: concurrent `hdel` calls of one field each answered
  `{:ok, 1}`, and `hsetnx` could answer `{:ok, true}` and overwrite a field
  a concurrent HSET had just created. They now take the same single-entry
  path.
- SMOVE racing SPOP or SREM on the same member could hand that member out
  twice: SMOVE read the source, a concurrent SPOP took the member, and SMOVE
  still added it to the destination, where a later SPOP returned it again.
  With both keys on one shard SMOVE now removes the member from the source
  in one atomic step that reports whether it was still there, and adds it to
  the destination only then.
- `SET key value KEEPTTL` (and `FerricStore.set/3` with `keepttl: true`) over
  a list, hash, set or sorted set that had a TTL replaced it with a string
  without a TTL; the key now keeps its TTL, as in Redis. Inside MULTI the old
  behavior stays, since the transaction is applied on every replica.
- When one shard's Raft log process restarted, every shard lost its segment
  log memory stats, and an append on another shard at that moment could fail
  after it was synced and be rolled back, answering the write with an error.
  The shared stats table was owned by whichever shard process created it
  first; it now has its own owner in the application, with an heir, like
  FerricStore's other shared tables.
- Adding a node to a single-node cluster while a shard was taking writes could
  put the membership change and a batch of writes at the same Raft log index,
  and whichever finished last overwrote the other in the log. With
  `ferricstore_waraft` 0.1.3 the shard first finishes and commits the batch
  being written, then appends the change; if that write is still running
  after 5 seconds the change fails with `async_append_in_flight`, leaves the
  membership as it was, and can be retried. Also from 0.1.3: a shard's Raft
  server that crashed rolling back a failed write restarts at once instead of
  5 seconds later.
- A durable write spends less time around its fsync. Before each append the
  WARaft segment log stats its directory, poison marker, segment and offset
  index in one call (new NIF `fs_lstat_many/1`) instead of six separate
  stats, takes the open segment's end from that stat instead of seeking, and
  no longer converts file times nothing reads; the storage apply keeps its
  shard paths instead of rebuilding them for every write. On Linux (Docker
  VM, medians of interleaved runs) the work around each write's fsync fell
  from about 200 to 143 µs, and throughput rose 22% with 64 concurrent writers
  and 9% with 256. The live symlink, replaced-file and poison-marker checks
  are unchanged.
- A Flow signal retried with the same idempotency key and the same content
  was applied again: it added a version and a history event, and a retried
  signal that had already moved the Flow (`transition_to`) answered "ERR flow
  state mismatch". From feature level 5 such a retry answers OK and changes
  nothing; a reused key with different content is still refused.
- A shard whose leader dies takes writes again about 2 s later instead of
  5.6-6.1 s (3-node test): elections now default to 1,500-3,000 ms timeouts
  (`:waraft_election_timeout_ms` and `:waraft_election_timeout_ms_max`, were
  5,000 and 7,500) with wa_raft's pre-vote on (new setting
  `:waraft_election_pre_vote`, also the `election_pre_vote` start option). A
  node that lost contact asks whether it could win before it raises its term,
  and a follower agrees only once it has itself missed the leader for the
  minimum timeout, so a node that stalled or was cut off cannot unseat a
  leader the others follow. Clusters with slow shared disks or replicas across
  regions can raise both timeouts. This needs `ferricstore_waraft` 0.1.2:
  with 0.1.1 and pre-vote on, a single-node shard whose Raft server restarted
  never elected itself again.
- A WARaft shard whose storage blocked itself after a failed apply (it then
  refuses every apply until restarted) only emitted telemetry; it now also
  logs an error naming the shard, the position, the operation and the cause.
- A capped Flow value read (FLOW.GET with a payload cap, history listings)
  loaded a large blob-backed payload in full once the history projector had
  moved it, only to report its size; it now takes the size from the blob's
  file ref, as it does for a payload still in the keydir.
- A Flow value that the history projector had moved to its history log and
  that could not be read there was answered as missing: no payload on
  FLOW.GET, nil from FLOW.VALUE.MGET. It is now reported as a storage read
  failure (`payload_error`, "ERR storage read failed"), as an unreadable
  value still in the keydir is.
- Flow values the history projector has moved to its history log are read in
  one call per log for a batch (value MGET, claim and history hydration,
  export) instead of opening the log once per value: 2,000 such payloads
  read in batches of 100 took 83 µs each, now 7 µs.
- A Flow export left out any value, signal row or owned row it could not
  read, and still reported success, so the restored run came back without
  it (a shared value or governance row that could not be read crashed the
  export instead). The export now fails, naming the run and the read error.
- A Flow rewind looked its target event up in the node's own history, which
  the history projector writes and trims outside Raft. A rewind to an event
  just written failed where the projector had not caught up yet, and a
  rewind to an event past the history cap still applied where the projector
  had not trimmed it, so replicas could disagree. From feature level 5 the
  rewind reads its target before it is proposed and carries it; apply
  restores only events within the record's history cap.
- An idempotent Flow create retried with a payload could be refused as an
  idempotency conflict. Once a node's history projector has projected a
  Flow value it removes the value's keydir row and the shard's LMDB mirror
  locates it, and the retry's payload check read only the keydir. A single
  create returned a false conflict; a batch (create_many, spawn) holding such
  a retry was refused whole on nodes whose projector had caught up and
  applied on nodes whose projector lagged. A rewind that restarted a
  record's retention also skipped such values, so they could expire before
  their record. Apply now reads a record's values through the mirror too, as
  Flow reads do: for a retry alone at any level, and from feature level 5
  where the answer decides what else is written (a batch with new records, a
  cross-shard transaction, a rewind's value refresh).
- A Flow signal's idempotency digest and a child group's request hash are
  stored and compared on every replica, and were computed with
  `term_to_binary`, whose output changes between OTP releases (OTP 26
  changed how atoms encode; maps of more than 32 keys follow an internal
  hash). During a rolling OTP upgrade, a retried signal or spawn could be
  accepted on some replicas and refused as a conflict on others. From
  feature level 5 they use FerricStore's own encoding, which no release
  changes; digests stored before still match their retries.
- A Flow schedule whose fire failed part-way, as when the shard's leader
  changed or a write timed out, stayed claimed for the whole 30 s lease, so
  it did not fire again until the lease expired. It is now handed back at
  once and the next scheduler poll fires it (under the same target id, so
  nothing is created twice). Refusals with an error message keep the lease
  as their backoff. In a 3-node test with leadership moving every 300 ms, an
  every-400 ms schedule fired 12 times in 14 s instead of 2.
- A read of a hash field, set member or sorted-set member whose cold value
  could not be read where the keydir pointed retried the row, and when that
  retry met the clock-drift guard (the node's clock ahead of wall time and
  the row now carrying a TTL) the read raised CaseClauseError instead of
  answering the drift failure. It now answers it.
- A single command past the per-command apply bound (4,096 members by
  default), such as RPUSH, HDEL, HEXPIRE, HPEXPIRE, HGETDEL, HGETEX or HSETEX
  with more elements or fields than that, answered the internal reason
  `:compound_member_apply_budget_exceeded`. It now answers
  `ERR too many members in one command (the limit is 4096)`, over the native
  protocol and HTTP alike.
- On Linux with the io_uring writer, a failed `io_uring_enter` (any error
  but EINTR, including the transient EAGAIN and EBUSY) returned with the
  write still queued in the ring, or still in flight when the call returned
  early. The next write submitted the queued one after its buffer was freed,
  and a rollback could truncate under a write still landing, so stale or
  garbage bytes could reach the log. Transient errors are now retried, a
  write is never left in flight, and writes the kernel never took are
  dropped with the ring.
- An apply that stopped (its process killed) after staging Flow history in
  the history projector's overflow queue, but before committing it, left a
  row that every later overflow entry waited behind until the node
  restarted: that history was not written, and the shard's durable position
  stopped at it. The apply runs again and stages the history anew, so a row
  whose writer is gone is now dropped.
- Under a steady stream of Flow writes the shard's replay position never
  advanced: it waited until the history of the newest write was projected,
  and every write added newer history. A crash then replayed everything since
  the stream began, a membership change waited for it until it timed out,
  and every write asked the projector to catch up. The position now advances
  in steps to the last one whose history is written, asking the projector
  at most every 100 ms instead of on every write; in a single-node test,
  Flow create throughput rose about 3.5 times. Between those steps, the
  durable position a membership change waits for follows the projector
  within about 100 ms instead of the persist cadence (1,024 entries).
- In a cluster, a node restarted after a crash could permanently lose the
  history of the Flow writes it applied just before stopping, and keep those
  Flows only in its cold LMDB mirror. On restart a node re-applies the log
  after its saved replay position, and the mirror already held what those
  writes produced, so each replayed create and transition took the Flow for
  an existing one, was refused and wrote no history. Entries the node may
  have applied before the restart now see only what came before them, as
  single-node recovery already did.
- With more Flow history waiting than the history projector's queue holds,
  a request to make a write's history durable could be answered while that
  history still sat in the overflow queue. The shard's replay position, and
  with it a checkpoint or a membership change, could then pass history that
  was never written, and a crash lost it. The projector now never reports
  history past the oldest entry still waiting, and keeps such a request
  open until the waiting entries are written.
- After a crash, a node could permanently lose Flow history events while the
  Flow's state survived. A restart replays the log only after the shard's
  latest projection checkpoint, and a checkpoint was taken at the newest
  applied write even when the background projector had not written that
  write's history yet. A checkpoint now waits for that history before it
  counts, and a log trim that has to rebuild the projection itself defers
  until the history is written.
- A membership change (any WARaft config entry) saved the shard's replay
  position at once, past earlier writes whose Flow history was still being
  projected in the background. A crash before that projection finished lost
  those events: on restart the node replayed only what came after the config
  entry. The config entry now waits for those projections like any other
  write, so a membership change reports success only once they are durable.
- A node that stopped while saving its Flow query index registry could fail
  to start ("invalid_query_index_registry_journal: non_monotonic_checkpoint")
  or silently undo a validation restart. Saving writes the registry snapshot
  before it empties the progress journal, and a restart in between replayed
  journal events the snapshot already held. Each journal event now names the
  snapshot it follows, and replay skips events of an older one.
- In a cluster, every node read a running Flow's remaining history and
  proposed the same release of values its trimmed history no longer referred
  to, so each release ran once per node and was applied on every node once
  per proposal. Only the shard's leader releases now.
- In a cluster, every node woke a schedule queued behind a target that just
  finished: each read the target's state through the log and proposed the
  same schedule update. Only the leader of the target's shard wakes it now.
- In a cluster, a watched transaction (WATCH ... MULTI ... EXEC) could commit
  on the leader while the other replicas skipped it, leaving them permanently
  different. Every replica checks the WATCH tokens against its own storage,
  and the tokens came from node-local details: a promoted hash, set or sorted
  set's per-node revision counter, and the storage location a node changes
  when it trims its log. From feature level 5, WATCH records a write version
  for each watched key in replicated state, every write to the key raises it,
  and EXEC compares the versions, so every replica reaches the same decision.
  As in Redis, a command that changes nothing (SET NX of an existing key, SADD
  of an existing member, a failed CAS) leaves watchers alone. A WATCH older
  than an hour now aborts its EXEC. Below level 5 WATCH behaves as before.
- Flow history ordered the events a Flow wrote in one millisecond by their
  ids' text, so `1000-10` came before `1000-9`. Whenever a Flow's version
  crossed 9 to 10, 99 to 100 and so on within one millisecond, history
  listings put events out of order; `from_event`/`to_event` ranges, the
  latest-N read and history pages, FQL's included, returned the wrong events
  (a range such as `1000-9`..`1000-10` was refused); and `history_max_events`
  trimming, including a rebuilt LMDB projection, deleted that millisecond's
  newest events instead of its oldest. History is now ordered by millisecond,
  then version, in memory, in LMDB reads and in every trim, with no change to
  stored data. The history trim and duplicate retry check that run as a
  replica applies a command switch to this order once the cluster is raised
  to feature level 5.
- With keyspace notifications enabled (`notify-keyspace-events`), a batch of
  two or more SETs on one shard sent through the HTTP API wrote the keys but
  published no `__keyspace@0__`/`__keyevent@0__` notifications: the batch
  took a combined put that skips them. Native compact pipelines (the SDKs'
  batched SET, stream append and other compact forms) skipped them the same
  way. Both now run command by command while notifications are on.
- Keyspace notifications now fire for BLPOP, BRPOP and BLMPOP (`lpop`/`rpop`
  on the key they served), BLMOVE and RPOPLPUSH (`lmove`, as LMOVE). These
  commands published nothing before. LMOVE from an empty source no longer
  publishes `lmove` for keys it did not change.
- Keyspace notifications now fire for the hash field commands HSETEX (`hset`),
  HGETDEL (`hdel`), HEXPIRE and HPEXPIRE (`hexpire`, or `hdel` when a TTL of
  0 deleted a field) and HPERSIST (`hpersist`), each only when it changed a
  field. They published nothing before. HGETEX still publishes nothing.

- Security: `-@dangerous` did not remove ACL SETUSER, DELUSER, GETUSER, LIST,
  LOAD, SAVE and LOG, nor SAVE, BGSAVE, LASTSAVE, SLOWLOG, INFO or CLIENT
  LIST/PAUSE/UNPAUSE/NO-EVICT, all of which Redis puts in `@dangerous`. A user
  set up as `+@all -@dangerous` could run ACL SETUSER and create or upgrade a
  user to full access, and read password hashes with ACL GETUSER. These
  commands are now in `@dangerous`. SETUSER expands a category when it runs,
  so a user created with `-@dangerous` before this release keeps its old
  command set: apply `ACL SETUSER <user> -@dangerous` again (or recreate the
  user) to drop them.

- ACL SETUSER and ACL files refused the `reset` modifier, and ACL SETUSER
  refused `nocommands` (ACL files accepted it), both of which Redis accepts:
  `ACL SETUSER alice reset on >pw ~app:* +@read` answered a syntax error.
  `reset` now returns the user to its state right after creation before the
  rules after it apply, and `nocommands` is `-@all`.

- A MULTI that deleted a promoted hash, set or sorted set and then wrote the
  key again (`DEL h` then `HSET h f v`) stored the new type and members in
  the collection's dedicated file, which the transaction's cleanup deleted
  right after. The values stayed readable from memory, but once memory
  pressure evicted them every command on the key answered "ERR storage read
  failed" until a restart replayed the log. Writes after the delete now go
  to the shard's shared log.

- A cluster replica running in interactive mode (as under `mix run` or
  `iex -S mix`; releases load every module at boot) could stop applying a
  shard ("storage blocked: invalid_preencoded_command") on the first
  replicated command carrying an atom it had not seen, such as
  FLOW.SPAWN_CHILDREN with `on_parent_closed: :abandon_children`. The startup
  atom preload read each module's atom table but not its literal table,
  where the compiler keeps atoms used only inside literal terms. It now loads
  each module, as a release does at boot.

- In a cluster, deleting a promoted hash, set or sorted set could leave a
  replica holding its promotion marker and dedicated file when memory
  pressure had evicted that replica's copy of the marker: the replica took
  the fast segment-projection path, which saw no live marker, and deleted the
  members as an ordinary collection's. That replica then routed the key
  differently from the others. An evicted marker now sends the write to the
  state machine, which reads the marker back and cleans up as the other
  replicas do.

- FLOW.LIST of a terminal state (completed, failed, cancelled) without
  `include_cold`, and the by-parent, by-root and by-correlation lineage
  lists, dropped a terminal flow that had attributes or indexed state
  metadata once the LMDB writer had projected it, while the same flow without
  attributes stayed listed. FLOW.GET and FLOW.STATS still found it. Terminal
  flows stay in the hot indexes after an LMDB flush, as the release that kept
  them hot intended; the prune that took such flows out of them now leaves
  their entries in place and only drops their keydir row.

- A Flow LMDB mirror reconcile reported the mirror unhealthy
  (`flow_lmdb_reconcile_unhealthy`, one cold read error) when a terminal flow's
  state was evicted from memory while its newest copy was still in the WARaft
  apply projection: the stale-terminal cleanup read the state without the
  shard's context, which such a read needs. FLOW.HISTORY calls that waited on
  the reconcile failed, and the callers that require a healthy reconcile
  (flow transfer, and the full reconcile at startup after an interrupted LMDB
  flush) could fail too. The cleanup now reads with the shard's context.

- Every command on a promoted hash, set or sorted set (HGET, HLEN, SISMEMBER,
  ZRANGE, DEL and the rest) answered "ERR storage read failed" once memory
  pressure had evicted both the collection's promotion marker and the member
  rows it read: an evicted marker read as "not promoted", so the member was
  read from the shard's shared log at its dedicated file's offset. An evicted
  marker is now read back from disk before the collection is routed.

- A write to a promoted hash, set or sorted set stopped a shard's
  writes (the client saw a timeout and the shard's storage process
  restarted) after memory pressure had evicted the collection's promotion
  marker from memory: the write read the evicted marker back from disk with
  the wrong shard context and crashed. Each node evicts on its own, so this
  hit nodes independently. The marker is now read back as any evicted value.

- ACL key (`~`, `%R~`, `%W~`) and channel (`&`) patterns matched differently
  from Redis, which matches them as it matches KEYS: a backslash stood for
  itself instead of making the next byte literal (`~foo\*` allowed `foo\x`
  and not `foo*`), a backslash inside a class kept its regular-expression
  meaning (`~key[\d]` allowed `key1` to `key9`), `*` and `?` did not match a
  newline, a pattern also matched its key followed by a newline, and classes
  differed as KEYS's did. Patterns are now compiled from Redis's rules.
- KEYS, SCAN MATCH, the collection SCANs, PSUBSCRIBE and CONFIG GET matched
  character classes differently from Redis: a range written high to low
  (`[z-a]`) matched only its three bytes, `[!a]` was negated (Redis negates
  only with `^`), `[a-]` matched `-` instead of ranging to `]`, and a class
  with no closing `]` matched nothing. Classes now match as Redis's do, and
  PubSub indexes such patterns by the same rule.
- HLEN, SCARD, ZCARD and other member counts answered "ERR storage read
  failed" when more than 4,096 members of the collection had expired by
  their own TTL (HEXPIRE and the like) since the last count: the member index
  cleans up a bounded number of them per count and failed past it. The count
  now counts the keydir rows instead, as it does before the index is ready.
  Inside a replicated entry this applies from feature level 5.
- A shard could fail to start ("validate_prob_files failed ...
  invalid_prob_type_catalog_entry") when a hash, list, set, sorted set or
  probabilistic key had expired and its type marker was recovered from a
  sealed segment's hint file: hint recovery leaves values on disk, only live
  type markers are read back, and the sidecar check took the unread marker for
  a corrupt one. An expired unread marker is now skipped, and a live one keeps
  any sidecar its key has.
- ZRANGEBYSCORE, ZREVRANGEBYSCORE and ZRANGE BYSCORE answered too few
  members, often none, when a member was scored -0.0 and a bound was 0
  (`(0` going up, or `0` going down): the ranged score index took -0.0 for a
  score other than 0, so the range stopped at that member. -0.0 now ties with
  0, as in Redis.
- Compaction dropped an expired record that was still its key's newest, so an
  older value of the key in a lower segment came back after a restart (expiry
  drops the keydir row without a tombstone and relies on that record). Such a
  record is now resolved as a tombstone is: compaction keeps it while a lower
  segment holds a live value of the key.
- A key whose newest value expired and was then read or swept could come back
  with an older value after a restart. Expiry drops the key's keydir row
  without a tombstone, and the hint file written for the active segment at
  shutdown was built from the keydir, so it left out the expired record that
  masked the older value in a lower segment. The shutdown hint is now built
  from the segment's log, as rotation builds hints.
- Batched reads of large cold values (Flow value hydration through
  `Router.batch_get_with_file_refs`) answered `nil`, as for a missing key, when
  a value's on-disk record failed validation where it lay (a corrupted
  record). They now answer the storage read failure, as GET does; a record
  moved by compaction is still followed to its new place.
- FLOW.CLAIM_DUE and the batch Flow writes (COMPLETE_MANY, FAIL_MANY,
  CANCEL_MANY, RETRY_MANY, TRANSITION_MANY and pipelined batches) went on
  past a state record write apply refused, for instance over a corrupt type
  catalog row: they wrote the entry's history and moved its indexes, so a
  Flow after the refused one kept its old state record, and answered OK. At
  feature level 5 the entry fails with the error, as the single-Flow commands
  do; below it the older result is kept. Outside a WARaft apply (shards
  without Raft) the write raised CaseClauseError instead; it now answers the
  error.
- A Flow closed by COMPLETE_MANY, FAIL_MANY, CANCEL_MANY, an independent
  (pipelined) batch or a cross-shard terminal kept the indexed attribute names
  it had, while FLOW.COMPLETE, FLOW.FAIL and FLOW.CANCEL index it under the
  type's current policy. An indexed attribute such a batch merged into a Flow
  created without attributes was not found by broad attribute search. At
  feature level 5 batches index as the single-Flow commands do; below it the
  older record is written.
- SET NX and SET XX applied in the same Raft entry as an earlier write to the
  key missed that write when its value was not cached (over the 64 KiB hot
  cache, a blob or a cold write): NX wrote over it and XX skipped. Concurrent
  clients' commands share an entry, so two `SET k <large value> NX` could both
  succeed. At feature level 5 the staged write counts; below it the older
  result is kept.
- INCR, INCRBY, DECR and DECRBY inside MULTI stored a result outside the
  64-bit range (9223372036854775807 + 1 answered 9223372036854775808). At
  feature level 5 they answer "ERR increment or decrement would overflow" and
  leave the value, as outside a transaction; below it the older write is kept.
- MSET, MSETNX and compound batch writes (hash, set and sorted set members) on
  a key whose FETCH_OR_COMPUTE lease the cluster clock and wall clock disagree
  on raised in apply (stopping the shard, and again on
  every replay of the entry); they now answer the drift error as other writes
  do.
- SRANDMEMBER and SPOP with arguments after the count answer Redis's
  "ERR syntax error" instead of the arity error.
- Native EXEC answered INCR, INCRBY, DECR and DECRBY inside MULTI with
  `["ok", n]` instead of `n`; it now answers the integer, as Redis does.
- RANDOMKEY with arguments (and other generic commands parsed with the wrong
  argument count) answered "ERR unsupported generic command AST"; they now
  answer Redis's "ERR wrong number of arguments for '<command>' command".
- GEO argument errors use Redis's texts: GEOADD prints an invalid pair with
  six decimals and answers "ERR syntax error" for XX with NX; GEOSEARCH
  answers "ERR COUNT must be > 0" and "ERR radius cannot be negative". A zero
  radius is still refused (Redis accepts it).
- LPOS COUNT/MAXLEN and SINTERCARD LIMIT below zero answer Redis's
  "ERR <option> can't be negative".
- Answer Redis's texts "ERR decrement would overflow" (DECRBY of
  -9223372036854775808, refused before reading the key; inside MULTI only at
  feature level 5, since older releases apply it) and "ERR hash value is not a
  float" (HINCRBYFLOAT on a non-float field).
- Answer Redis's "NOGROUP No such key '<key>' or consumer group '<group>'
  in XREADGROUP with GROUP option" from XREADGROUP without the group.
- Answer Redis's errors for BITPOS with a bit other than 0 or 1 ("The bit
  argument must be 1 or 0."), SETBIT and GETBIT with a bad offset or bit
  ("bit offset is not an integer or out of range", "bit is not an integer
  or out of range"; the native protocol answered an internal "unsupported
  bitmap command AST"), and a SCAN, HSCAN, SSCAN or ZSCAN COUNT below 1
  ("syntax error").
- Support SET's IFEQ and IFNE options (Redis 8.4): set only when the
  current value equals, or differs from, the given one (a missing key
  counts as different), with NX, XX, GET and the expiry options. On the
  instance an existing key changes through CAS against the value just read,
  so concurrent writers see one outcome. Inside MULTI they are queued only
  at cluster feature level 5.
- Refuse EXPIRE, PEXPIRE, EXPIREAT and PEXPIREAT (and PERSIST of one with a
  TTL) on a Bloom, Cuckoo, Count-Min or Top-K key on the durable Raft path
  (the default instance): they rewrote its metadata as a plain string,
  which deleted the structure's data and left a string behind. A
  standalone instance kept the structure and still takes the expiry. They answer an error until the expiry can change in
  place. A MULTI transaction below cluster feature level 5 keeps the old
  behavior, as older replicas do. The embedded `FerricStore.expire/2` and
  `FerricStore.persist/1` refuse too (they went through a store without the
  level-5 write flag, as did the other embedded compound commands).
- Keep a t-digest's TTL through TDIGEST.ADD, TDIGEST.RESET and TDIGEST.MERGE;
  they rewrote it without one, so the key no longer expired.
- Support `ZRANGE ... BYLEX` (with REV and LIMIT), as Redis does: it
  answered "ERR ZRANGE BYLEX is not supported". It reads every member of
  the set. Inside MULTI it is queued only at cluster feature level 5.
- Answer no members for a negative LIMIT offset in ZRANGEBYSCORE,
  ZREVRANGEBYSCORE and ZRANGE BYSCORE, as Redis does (it answered "syntax
  error"), and Redis's "value is out of range, must be positive" for a
  ZPOPMIN or ZPOPMAX count that is negative or no integer.
- Keep a HyperLogLog's TTL through PFADD and PFMERGE, as Redis does; they
  rewrote the sketch without it, so the key no longer expired. The state
  machine applies them, so the TTL is kept once cluster feature level 5 is
  active.
- Answer Redis's errors for LPOP or RPOP with a negative count ("value is
  out of range, must be positive", checked before the key's type) and
  BLMPOP with a numkeys or COUNT below 1 ("numkeys should be greater than
  0", "count should be greater than 0").
- Answer nil from OBJECT ENCODING, FREQ, IDLETIME and REFCOUNT on a missing
  key, as Redis does; they answered "ERR no such key".
- Answer SET's "ERR invalid expire time in 'set' command" for EX 0, PX -1 or
  EXAT 0, as Redis does; it answered "syntax error".
- Support HSCAN's NOVALUES option (Redis 7.4), which answers the fields
  without their values; it answered a syntax error.
- Answer Redis's errors for an EXPIRE, PEXPIRE, EXPIREAT or PEXPIREAT time
  that does not fit ("invalid expire time in 'expire' command"), SINTERCARD
  0 ("numkeys should be greater than 0"), SPOP with a negative count ("value
  is out of range, must be positive"; it answered an internal "unsupported
  set command AST" over the native protocol) and SET NX XX ("syntax error").
- Check the key's type before INCRBYFLOAT's increment, as Redis does: a bad
  increment on a key of another type answers WRONGTYPE.
- Support `ZADD ... INCR`, alone or with NX, XX, GT and LT, as Redis does:
  it answers the new score, or nil when a condition refuses it. With a
  condition it runs as one replicated entry at cluster feature level 5, and
  inside MULTI it is queued only at that level. ZADD's option errors now use
  Redis's texts ("GT, LT, and/or NX ...", "syntax error" for an odd count).
- Read stream IDs as Redis does. In XADD, `5` means 5-0 (it took the next
  sequence, as `5-*` does in Redis, which FerricStore refused) and `5-*`
  takes the next sequence; XDEL matches `5` and `05-01` to 5-0 and 5-1 (it
  matched only the exact text). `XADD key NOMKSTREAM ...` on a key of
  another type answers WRONGTYPE instead of nil.
- Measure GEO distances with Redis's Earth radius (6372797.560856 m, not
  6371000 m), so GEODIST and GEOSEARCH's WITHDIST and radius agree with
  Redis (Palermo to Catania was 47 m short). Distances keep four decimals
  ("0.0000", not "0.0"), and GEOPOS and WITHCOORD answer coordinates at full
  precision instead of rounded to four decimals (about 11 m). Inside MULTI,
  GEOSEARCHSTORE keeps the old radius below cluster feature level 5.
- Answer -1 from BITPOS on an existing empty string in every form, as Redis
  does; `BITPOS key 0` answered 0, as for a missing key.
- Look GETEX's key up before checking its expiry value, as Redis does: a
  missing key answers nil and another type WRONGTYPE (`GETEX missing EX 0`
  answered "invalid expire time"), and an expiry out of range answers "ERR
  invalid expire time in 'getex' command". SETRANGE checks the key's type
  before the resulting size, with Redis's "(proto-max-bulk-len)" text.
- Answer Redis's argument errors from HTTL, HPTTL, HPERSIST, HEXPIRETIME and
  HGETDEL, after the type check, and accept a lowercase `fields` in every
  command path (the command handlers refused it).
- Support HSETEX's Redis 8 form, `HSETEX key [FNX|FXX] [EX|PX|EXAT|PXAT|
  KEEPTTL] FIELDS n field value...`, next to FerricStore's own
  `HSETEX key seconds field value...`. At cluster feature level 5 it reads,
  decides and writes as one replicated entry, so concurrent FNX or FXX
  writers see one outcome. HGETEX now takes its options in any order, deletes
  the fields for a TTL of 0 or a past time (answering their values, as Redis
  does; it refused 0), and answers Redis's argument errors after the type
  check. Inside MULTI, HSETEX's Redis form and HGETEX with a TTL of 0 are
  queued only at level 5.
- Answer `BITPOS missing 0 start end BIT` with 0, as every other BITPOS form
  of a missing key already did; it answered -1.
- Round TTL and EXPIRETIME to the nearest second, and HTTL and HEXPIRETIME
  up, as Redis does. They truncated, so `SET k v EX 10` followed by `TTL k`
  answered 9 where Redis answers 10.
- Support HEXPIRE and HPEXPIRE as Redis 8 does: NX, XX, GT and LT (anywhere
  after the TTL), a TTL of 0 deleting the field (answering 2, and deleting
  the hash once empty), repeated fields applied in order, WRONGTYPE before
  argument errors, and Redis's error texts and latest expiry (70368744177663
  ms, in 4199). A TTL of 0 answered an error and the conditions a syntax
  error. Inside MULTI the new forms are queued only at cluster feature
  level 5.
- Stamp the dashboard's circuit open/close and approval decisions with the
  store's clock. They used the wall clock, which the cluster's hybrid clock
  can run ahead of, so closing a circuit or deciding an approval right after
  it changed could be refused with "now_ms cannot precede updated_at_ms".
- Answer `[]` from GEOSEARCH FROMMEMBER on a missing key, and empty
  GEOSEARCHSTORE's destination (answering 0) for a missing source, as Redis
  does; both answered "could not decode requested zset member". Inside MULTI
  the GEOSEARCHSTORE change applies at cluster feature level 5.
- Accept `PFMERGE dest` with no source, as Redis does (it creates an empty
  sketch when dest is missing); it answered an arity error. Inside MULTI it
  is queued only at cluster feature level 5. A string that is not a sketch
  now answers Redis's "WRONGTYPE Key is not a valid HyperLogLog string
  value." from PFADD, PFCOUNT and PFMERGE.
- Delete BITOP's destination when the result is empty (every source missing
  or empty), as Redis does; it stored an empty string, so `GET` answered ""
  and `DEL` 1. Inside MULTI this applies at cluster feature level 5.
- Remove a list that RPOPLPUSH, LMOVE or their blocking forms emptied. Its
  type stayed behind, so `DEL key` answered 1, KEYS listed it, and a later
  write of another type could be refused until TYPE or EXISTS cleared it.
- Support `ZRANK` and `ZREVRANK` with `WITHSCORE` (Redis 7.2), which answer
  the rank and the score; they answered an arity error. Inside MULTI they
  are queued only at cluster feature level 5, new in this release
  (`CLUSTER.FEATURES.RAISE 5` once every node runs it), as older releases do
  not parse them.
- Read XRANGE and XREVRANGE bounds as Redis does: `-` and `+` in either
  position, `(` for an exclusive bound, and an end without a sequence
  spanning its whole millisecond (`XRANGE key 1 1` includes `1-1`). These
  answered "Invalid stream ID" or missed entries. `COUNT 0` answers nil for
  a stream, and `XADD key 0-0` is refused before the key is looked at.
- Report a bad score bound or option of ZRANGEBYSCORE, ZREVRANGEBYSCORE,
  ZCOUNT and ZRANGE BYSCORE before a wrong key type, as Redis does ("ERR min
  or max is not a float" rather than WRONGTYPE).
- Answer an empty array for a ZRANGE or ZREVRANGE rank range whose negative
  stop falls before the first member (`ZRANGE key -5 -4` on three members),
  as Redis does; it answered the first member.
- Check SMOVE's destination type whenever the source set exists: SMOVE of a
  member the source lacks answered 0 even when the destination held a
  string or hash, where Redis answers WRONGTYPE. A missing source still
  answers 0.
- Refuse `COPY key key` with Redis's "ERR source and destination objects are
  the same", whether or not the key exists; it answered 0, or 1 and rewrote
  the key with `REPLACE`.
- Answer -1 from `BITPOS key 0 start` when the start lies past the value, as
  Redis does; it answered the value's length in bits, as if the search had
  run off the end. A search that starts inside the value without an end
  still counts the value as padded with zeros.
- Clamp a GETRANGE end that falls before the start of the value to its first
  byte, as Redis does: `GETRANGE` of "hello" `0 -10` answers "h", not "".
  Two negative indexes with the start after the end (`-10 -20`) answer "".
- Answer `LPOP key 1` and `RPOP key 1` with a one-element array, as Redis
  does for any count; they answered the element by itself. `LPOS` with
  `COUNT` answers an empty array for a missing key instead of nil.
- Accept ZRANGE's Redis 6.2 forms: `BYSCORE` (with `(` exclusive bounds and
  `LIMIT offset count`), `REV` for ranks and scores, in any order with
  `WITHSCORES`. They answered a syntax or arity error; only the rank form
  worked. `LIMIT` without `BYSCORE` or `BYLEX` answers Redis's error. Inside
  MULTI the BYSCORE and REV forms are refused (EXEC answers an error and
  runs nothing); use ZRANGEBYSCORE or ZREVRANGE there.
- Answer sorted set scores as Redis does: "1" instead of "1.0", "3.14"
  instead of "3.14000000000000012", "1e+20" and "1.5e-7" for very large and
  small ones. ZSCORE, ZMSCORE, ZINCRBY, ZPOPMIN, ZPOPMAX, ZSCAN and
  WITHSCORES replies (also over the native protocol) disagreed with each
  other and with Redis. Stored scores are unchanged.

## 0.12.7 - 2026-10-21

- Stop syncing a large collection's file on every write. A hash, set or
  sorted set over 100 members lives in its own file, and WARaft fsynced that
  file once per write, so writes to it ran at a fraction of the speed of small
  collections: on macOS, 181 sequential SADDs a second instead of 582, 204
  instead of about 5,000 with 20 clients, and 21 ten-member SREMs a second
  instead of 371. They now run at 695, 1,797 and 208. The Raft log already
  holds every acknowledged write, so the storage now syncs the files it wrote
  before it persists its replay position, and a projection checkpoint or log
  trim syncs them first too; recovery therefore always replays the log from
  before any write that may not have reached disk. A marker made durable
  before the first unsynced write makes a node that stopped before syncing
  sync every dedicated file before it replays.
- Stop refusing logins that arrive together. The authentication limiter
  counted a login still checking its password as a failed attempt, so a
  connection pool opening more than 10 connections at once from one address
  (or for one user from anywhere) had the extra logins refused for a minute:
  native AUTH answered "too many authentication attempts; retry after 60000
  ms" and HTTP answered 429 with `Retry-After: 60`. Such a login now waits
  (up to 5 seconds) for the checks ahead of it and is refused only if they
  fail and use up the budget. Ten failed attempts a minute per address and
  per user are still the limit, and an attempt waiting its turn never checks
  a password early.
- Check an HTTP client's password once per address. Each new HTTP connection
  ran its own password check (PBKDF2, about 50 ms), even when the same
  credentials had just been checked for another connection from the same
  address. Connections presenting the same credentials from one address now
  share one check and each still gets a session carrying its own peer; a
  password or ACL change still forces every connection to authenticate again.
- Refuse keys over the 65,535-byte key size limit for hash, set, sorted set,
  list and stream writes through the TCP and HTTP gateways, as SET already
  did ("ERR key too large"); HSET, SADD, ZADD, RPUSH and XADD accepted them.
- Over HTTP, answer `deadline_exceeded` (with a message, not safe to retry)
  for a blocking command (BLPOP, XREAD BLOCK) that the request deadline cut
  off. It answered `{"code": "error", "message": "FerricStore command
  failed"}`.
- Answer Redis's arity error for a data command with too few or too many
  arguments through the TCP and HTTP gateways. SETEX and PSETEX with two
  arguments answered "unsupported command AST", BITOP and UNLINK with too
  few "unsupported bitmap/generic command AST", and HSCAN, HTTL, HPERSIST,
  HPTTL, HEXPIRETIME and HGETDEL "unsupported hash command AST".
- Name the bad argument when a governance call (`FerricStore.flow_effect_*`,
  `flow_approval_*`, `flow_circuit_*`, `flow_budget_*`, `flow_limit_*`,
  `flow_governance_ledger`) gets a wrong id, scope, effect key, reservation
  id or amount; every such call answered that its opts must be a keyword
  list. LPOS RANK 0 also answers Redis's wording ("use negative", not "use
  NEGATIVE").
- Keep MULTI transactions applying alike on old and new nodes during an
  upgrade. Inside MULTI, EXPIRE, PEXPIRE, EXPIREAT and PEXPIREAT with several
  flags, BITCOUNT ranges and BITPOS run in the state machine on every
  replica, and releases before this one raise on or answer them differently:
  a v0.12.6 replica aborted the whole transaction (so it skipped the
  transaction's writes) where this release applied it. MULTI now refuses
  these forms while queueing until cluster feature level 4 is active.
- Size TOPK.RESERVE's sketch for k when no width is given: 64 counters a row
  per tracked item (256 to 16,384) instead of 8. Redis's default width suits
  its HeavyKeeper sketch; FerricStore's Count-Min sketch that narrow put
  light items ahead of the real heavy hitters (a 10-item list of a skewed
  stream held 2 of the 10) and overstated counts several times (an item seen
  4 times reported 104). `FerricStore.topk_reserve/2` uses the same width.
  Explicit `width depth` are kept; existing trackers keep their size.
- Publish keyspace notifications again. `CONFIG SET notify-keyspace-events`
  was accepted, but nothing published since the RESP protocol was removed.
  Commands from native and HTTP clients, typed native operations, MULTI and
  pipelines now publish `__keyspace@0__:<key>` and `__keyevent@0__:<event>`
  messages as Redis does, skipping commands that failed or changed nothing
  (including a SET that NX or XX kept from writing). While notifications are
  on, the native batched write paths stand aside so every write notifies.
- Refuse a command with the wrong number of arguments while native MULTI
  queues it, as Redis does, so EXEC then answers EXECABORT and runs nothing.
  `MULTI`, `SET k v`, `GET` (no key), `EXEC` ran the SET and failed the GET;
  a GET without a key was also reported as not supported inside
  transactions. Errors Redis reports while running a command, such as an odd
  number of HSET field/value arguments, still come back from EXEC.
- At cluster feature level 4, run HDEL, HSETNX, HGETDEL, and ZADD and GEOADD
  with options, as one replicated entry each, in which the state machine
  reads, decides and writes. Concurrent clients then see one outcome: 20
  concurrent `HDEL key f` answered 1 to all 20, and ZADD CH counted one
  change for every client; the per-node latch these commands used did not
  cover clients on other nodes. Below level 4 they keep their previous paths.
- Answer INCRBYFLOAT and HINCRBYFLOAT in plain decimals, as Redis does:
  "5200" instead of "5.2e3", "0.00000015" instead of "1.5e-7", and "3" from
  HINCRBYFLOAT instead of "3.0". At cluster feature level 4 the stored value
  takes the same form; before it, values keep the form every release stores
  ("3.0", "5.2e3"), which INCR and HINCRBY refuse.
- Add cluster feature level 4: the state machine checks the key's type when
  it writes hash, set or sorted set members, as ZINCRBY always has, creating
  the type for a missing key and refusing a string with WRONGTYPE. HINCRBY,
  HINCRBYFLOAT, HSETNX, HSETEX, ZADD and GEOADD with options and SMOVE check
  the type before they write, so a SET landing in between left the members
  hidden under the string, to come back when the key was recreated (30 of 30
  races). Raise it with `CLUSTER.FEATURES.RAISE 4` once every node runs this
  release; until then these commands behave as before, so a mixed-version
  cluster applies every write the same way on every node.
- Keep a promoted sorted set's ranges and count current. Writes to a sorted
  set with more than 100 members go to its own file, so an entry that wrote
  only there left no shared-log rows, and the score index updates it queued
  were dropped instead of applied. Once the index was ready (for a set created
  by the native protocol's pipelined ZADD), ZRANGE and ZCARD missed members
  added in batches and kept members removed in batches.
- Keep a sorted set's ranges and count right after writes from different
  paths. A sorted set created by the native protocol's pipelined ZADD, which
  writes through the state machine's single-member entry, gets a ready score
  index; ZADD with several members, ZREM with several members, DEL and SET
  then applied through the WARaft segment projection, which passed the state
  machine's table names and so never updated that index. ZRANGE and ZCARD
  missed the added members, kept the removed ones, and after DEL or SET
  returned the old members under a recreated key. The projection now updates
  the same index.
- Keep COPY and RENAME of large collections from stopping a shard. The
  transaction store's member budget was never reset between key-lifecycle
  entries, so after a few COPY/RENAME pairs of 300-member collections one
  threw past apply; the shard's storage process exited, writes to the shard
  timed out for several seconds, and the command reported an unknown outcome
  before applying on replay. Each entry now gets its own budget, as MULTI
  transactions do, and a command that exceeds it alone answers an error
  instead of stopping the shard.
- Make SETRANGE with an empty value change nothing and answer the current
  length, as Redis does, through the TCP and HTTP gateways and
  `FerricStore.setrange/3`. It zero-padded the string out to the offset, or
  created a key of zero bytes when the key was missing. Inside MULTI/EXEC the
  command keeps its previous behavior, because the state machine applies it
  there and every release must apply a transaction the same way.
- Refuse a CLUSTER.PROMOTE, CLUSTER.DEMOTE, CLUSTER.JOIN or CLUSTER.FAILOVER
  target, and a Raft membership change, whose name is not a distributed node
  (`name@host`). `CLUSTER.PROMOTE k` committed `k` into every shard's Raft
  membership; each shard's storage then failed to persist the config, on
  every replay as well, so all shards stopped serving and stayed down. The
  name is now checked before any change is proposed.
- Answer the integer error for a non-integer index in `FerricStore.getrange/3`
  and a non-integer or negative offset in `FerricStore.getbit/2`. They
  answered "wrong number of arguments for 'set' command" and "unsupported
  bitmap command AST".
- Make SADD, SREM, ZREM and HSET, and ZADD and GEOADD without options, count
  each member once under concurrency, through the TCP and HTTP gateways and
  `FerricStore.sadd/2`, `srem/2`, `zadd/2`, `zrem/2` and `hset/2`. They read
  the members and wrote them in separate entries, so 20 concurrent
  `SADD key m` all answered 1, which breaks deduplication that processes an
  item only when SADD returns 1, and a SET landing between the type check and
  the write left the members hidden under the string, to come back when the
  key was recreated (29 of 30 races for multi-member SADD, HSET and ZADD).
  Each member now goes through the state machine's single-member entries,
  which every release since v0.12.0 applies: they check the key's type and
  report whether their member changed, in replicated batches of up to 128.
  A run of them on a collection with its own file (over 100 members) is
  appended in one batch, as before. Options (NX, XX, GT, LT, CH), HINCRBY,
  HSETNX, HSETEX and SMOVE keep the previous path.
- Answer a typed native HSET whose field name or value is a map or a list
  with a bad-request error. It raised while turning the field into a string,
  so the client got an internal server error and the server logged a stack
  trace for each such request.
- Reject a Bloom or Cuckoo filter element that is not a string in
  `FerricStore.bf_add/2`, `bf_madd/2`, `cf_add/2`, `cf_addnx/2` and
  `cf_del/2` instead of crashing the shard. The element reached the
  replicated log unchecked and the filter NIF raised while the entry was
  applied, so the shard's storage process crash-looped. The state machine
  now rejects those entries before touching the filter file.
- Reject a sorted set member that is not a string in `FerricStore.zincrby/3`
  instead of crashing the shard. The member reached the replicated log
  unchecked and raised while the entry was applied, so the shard's storage
  process crash-looped and stopped serving. The router now checks the
  member, field and increment of ZINCRBY, HINCRBY and HINCRBYFLOAT, and the
  state machine rejects the entries that used to raise.
- Check the key's type in `FerricStore.hincrby/3` and
  `FerricStore.hincrbyfloat/3`. They wrote the field without recording or
  checking the type: on a new key TYPE answered "none" and EXISTS false while
  HGETALL returned the field, and on a string or set key they hid a field
  that a later hash on the key brought back after DEL. They now answer
  WRONGTYPE for another type and make a new key a hash, as HINCRBY and
  HINCRBYFLOAT do.
- Answer WRONGTYPE for PFADD on a hash, set, sorted set or list key instead
  of crashing the shard. The write's type check ran in the state machine with
  a store it could not use there and raised, so the shard's storage process
  crash-looped and stopped serving. `FerricStore.pfadd/2` already hit this,
  and the gateway PFADD reached it after it moved to the atomic write in this
  release. PFMERGE gets the same check in the state machine, for a
  destination that changes type between the caller's read and the write.
- Discard a native MULTI transaction when one of its commands is rejected
  while queuing. An unknown command, a command that failed to parse, or one
  the user's ACL denies answered with an error but left the transaction open,
  so EXEC committed the commands queued around it; EXEC now answers EXECABORT
  and applies none of them, as Redis does and as FerricStore already did for
  commands not allowed inside a transaction.
- Keep `FerricStore.flow_purge_orphans/1` from treating a Flow as orphaned when
  the read of its projection frame timed out or ran over its byte budget. Any
  failed read counted as a lost frame, so a purge on a busy node could delete
  a Flow that still reads back; the policy catalog backfill already told
  these apart.
- Make HINCRBY, HINCRBYFLOAT, ZINCRBY and PFADD atomic through the TCP and HTTP
  gateways. Their command handlers read the current value and wrote the new
  one from the client's process, so concurrent clients lost updates: 200
  concurrent HINCRBY increments of one field left 27 over HTTP, and PFADD lost
  elements. On the instance they now use the state machine's atomic
  operations, which the embedded API already used; inside MULTI/EXEC the
  handlers still run in the state machine. HINCRBYFLOAT now stores and returns
  the shortest form ("10.6", not "10.59999999999999968"), as the embedded API
  did.
- Make SPOP, ZPOPMIN, ZPOPMAX, LMOVE and RPOPLPUSH atomic through the TCP and
  HTTP gateways. Their handlers read the members to take and removed them in
  later writes, so concurrent clients popped the same members (40 concurrent
  ZPOPMIN returned 2 distinct members) and concurrent LMOVE lost elements
  (40 moves left 1 in the destination). On the instance they now use the
  state machine's atomic pop and the router's single-entry list move.
- Make the embedded `FerricStore.lmove/4` atomic and serialize
  `FerricStore.hsetnx/3`. `lmove/4` moved through separate reads and writes,
  so 40 concurrent moves left 1 element in the destination and lost the rest,
  and every concurrent `hsetnx/3` on one field reported a win.
- Serialize HSETNX, HGETDEL, SMOVE, ZADD or GEOADD with NX, XX, GT or LT, and
  EXPIRE/PEXPIRE/EXPIREAT/PEXPIREAT with a flag, per key through the TCP and
  HTTP gateways. They read the key and decided the write in the client's
  process, so every concurrent HSETNX, ZADD NX, SMOVE or EXPIRE NX on one key
  reported a win (20 of 20), HGETDEL handed one field to every client, and
  concurrent ZADD GT could leave a lower score; they now run under the node's
  key latch, as the TDIGEST read-modify-writes already do.
- Write PFADD, SPOP, ZPOPMIN and ZPOPMAX for a custom embedded instance to that
  instance. `Router.pfadd/3`, `spop/3`, `zpopmin/3` and `zpopmax/3` sent every
  instance's command down the default instance's forced quorum path, so they
  read and wrote the default instance's shard of the same index.
- Accept combined EXPIRE, PEXPIRE, EXPIREAT and PEXPIREAT flags as Redis 7
  does: XX joins GT or LT, while NX with another flag, or GT with LT, answers
  Redis's incompatibility error. A second flag answered "wrong number of
  arguments". A non-integer time with a flag now answers the integer error
  on the TCP and HTTP path instead of "unsupported expiry command AST".
- Fix BITCOUNT and BITPOS ranges through the TCP and HTTP gateways. The native
  command parser built a BITCOUNT range shape no handler accepted, so
  `BITCOUNT key 0 -1` answered "ERR unsupported command AST", the BIT form and
  `BITCOUNT key start` answered "ERR internal server error", and BITPOS with
  a BIT or BYTE mode answered "wrong number of arguments". Both commands now
  use the bitmap handler's argument checks. ZRANGE and ZREVRANGE with a
  non-integer start or stop now answer "ERR value is not an integer or out
  of range" instead of an empty list or an internal error.
- Keep the dashboard's run pages working when a run or schedule time is past
  year 9999. The store accepts any integer run time, and the new compact rows
  and schedule times raised on such a value, so one such run broke the Due
  and Runs pages for every viewer; they now show "-".
- Order journal events from the same millisecond by sequence number. Event
  IDs were compared as text, so with ten or more events in one millisecond
  the journal listed them out of order with wrong "from" states, and the
  Lifecycle strip could repeat a state.
- Reject a negative or non-integer offset in the embedded `FerricStore.setrange/3`
  with "ERR offset is out of range". The call skipped the offset check that
  the SETRANGE command has, so the bad offset reached the replicated log and
  raised while the shard applied it; the shard's storage process crashed
  until the node shut down, and replaying the entry crashed it again. The
  state machine now also returns an error for a bad SETRANGE or SETBIT offset
  instead of raising.
- Reject a non-integer index or count in the embedded `FerricStore.lset/3` and
  `FerricStore.lrem/3`, and a non-string element in `FerricStore.pfadd/2`. Like
  the SETRANGE offset, these reached the replicated log unchecked and raised
  while the shard applied them, crashing it until the node shut down. The
  state machine now also rejects malformed list writes and PFADD elements
  instead of raising.
- Reject a malformed window, limit or count in the embedded
  `FerricStore.ratelimit_add/4` with the RATELIMIT.ADD command's bounds. A
  float or string window reached the replicated log and raised while the
  shard applied it, with the same node shutdown; the state machine now also
  rejects such an entry instead of raising.
- Reject a TTL that is not a positive integer in the embedded
  `FerricStore.lock/3`, `FerricStore.extend/3` and `FerricStore.cas/4`, with
  the LOCK, EXTEND and CAS commands' bound. A float TTL became a float expiry
  that the shard's logical key index rejected while applying the write, with
  the same storage crash and node shutdown; the state machine now also
  rejects a non-integer lock or CAS expiry before writing.
- Answer a failed typed RATELIMIT.ADD request on the native protocol with an
  error. The opcode wrapped every result as a success, so an error such as an
  out-of-range window reached the client as a successful reply carrying the
  error tuple.
- Reject a TTL in the embedded `FerricStore.setex/3` and `FerricStore.psetex/3`
  that puts the expiry past the int64 range, with "ERR value is not an integer
  or out of range", as the SETEX and PSETEX commands and `FerricStore.pexpire/2`
  already do. They stored the expiry unbounded, so TTL then reported values no
  int64 client can read.
- Answer an HTTP command batch whose JSON reply holds bytes that are not
  UTF-8 with a `binary_reply` error for that command. JSON encoding raised
  instead, so the client got HTTP 500 for a batch that had already run,
  inviting a retry of every command in it, and the bytes were logged.
- Store an HTTP invocation target's response that is neither JSON nor UTF-8
  as `{"status": ..., "bytes_base64": ...}`. It was stored as raw bytes, and
  reading that invocation or its result then failed with HTTP 500.
- Redesign the dashboard shell. The sidebar has 18 destinations in
  always-open sections instead of about 30 links in collapsible groups; lower-use
  pages are tabs of their destination. Every page shares one header with its
  section, title, purpose, instance and live status. A single palette, Geist
  type, sentence-case labels and calmer tables, buttons and links replace the
  older mixed styles.
- Redesign the dashboard overview: what needs attention (or one Healthy line),
  four headline cards with live commands per second, workflow states as one bar
  with the busiest types, shards as a grid, and small storage, keydir, client
  and slow-command cards. The live overview payload no longer has a `top_bar`
  component.
- Redesign the dashboard Failures page. Expired leases are grouped by type and
  partition, largest first; each group opens to its runs and a confirmed
  reclaim limited to its own type and partition. The general reclaim form is
  folded under "Reclaim by type and partition", and failed or out-of-retry runs
  use compact rows.
- Compact the dashboard's recent run rows to two short lines, and style the run
  status badges, which rendered as plain text.
- Redesign the dashboard Consensus and Doctor pages. Consensus leads with one
  status line (shards without a leader, unreadable or more than 100 entries
  behind are named), summary cards and a tile per shard, with the full table
  folded away. Doctor leads with one status line and named check rows, and
  folds the CLI reference away.
- Redesign the dashboard's workflow detail, Schedules and Keys pages. A run's
  page is titled by its ID and shows a Lifecycle strip of the states it
  entered, each linking to its journal entry, with an expired lease as the
  current step. Schedules read as cadence and relative next and last runs,
  with Run now and Pause on the row and Edit and Delete under More. The two
  key searches are one row each, with a prompt instead of an empty table.
- Say that the overview's workflow numbers and the Failures badge come from
  the overview's small sample.
- Finish the dashboard pass: workflow pages share one scope row (run lookup and
  scope, with the repeated route links removed and the header tabs carrying the
  scope), running and due rows are compact, and every page gets 14 px body
  text, smaller disclosure titles and summary cards that show words such as
  Unavailable as words. Table scroll boxes now contain positioned labels, which
  made Workers scroll sideways on phones.
- Redesign the remaining workflow pages. Runs, Due and Workers open with a
  status line saying what needs attention (each kind of problem counted
  separately, never summed) with a link to Failures. Runs gets a state split
  bar and a six-column states table. Due rows lead with how overdue a run is.
  Worker rows show leases as bars with the expired share. Signals offers its
  opt-in history scan as one click, Lineage offers recent runs to start
  from, and empty sections across these pages are short prompts instead of
  empty tables.
- Show signed-in users the query prompt (for example "Enter a partition
  key") instead of "0 visible row(s)" before a query has run.
- Redesign the Settings pages. Policies states a shared policy once and
  trims its table to nine columns, with an Edit column that no longer
  clips Max active. Governance leads with open circuits and waiting
  approvals over a compact count strip. Retention says whether the sample
  has anything to clean up, with every cleanup safeguard unchanged. The
  shared row filter control is laid out as one aligned row.
- Redesign the Data pages. Storage, Merges, Prefixes, Read path, Commands,
  Streams and Pub/Sub each open with a status line, and summary counts
  become one compact connected strip. Shard sizes, prefix shares and cold
  read shares are drawn as bars. When nothing has merged, the per-shard
  merge table folds away, as does the command reference. Empty bounded
  tables are one-line prompts, and their row filter appears with their rows.
- Redesign the Cluster and Admin pages. Clients warns about blocked
  connections, Slow log names its worst command, and Security says whether
  access is protected, with the accounts list first, account creation
  folded below it and the route reference folded away. Config states how
  many parameters there are and trims its table to four columns with a row
  filter, and Capabilities names what is unsupported.
- Make the dashboard's status lines say no more than their data supports.
  - A failed Governance load reads as unavailable, not as unused.
  - Partial Runs results never show a healthy line.
  - Lists capped when collected (Due's scheduled runs, Prefixes, Slow log)
    report their full counts or say what they show.
  - Clients counts blocked clients instead of the keys they wait on.
  - Policies compares state overrides before calling a policy shared.
  - Access-filtered empty states say "visible".
  - Sampled hot reads are labelled estimates.

## 0.12.6 - 2026-10-19

- Start when a Flow's LMDB row points at a segment-projection frame a rewrite
  has since repacked. 0.12.4 let startup go on when such an owner read back as
  `:query_storage_inconsistent` (its old frame now holds another key); the old
  offset can also land inside a frame or past its end, which read as
  `:query_storage_unavailable` and still refused to start. A graceful restart
  of the Inspeactor data could do this. Since 0.12.5 a Flow whose record sits
  on the projection stays in the keydir, so an owner missing from it whose row
  names a projection frame has lost its record whatever its read fails with:
  its cleanup members are kept but not registered. Rows pointing anywhere else
  still fail closed, and the startup error now names the owner.
- Finish the Flow policy catalog backfill when a registered Flow has lost its
  state record. The backfill read "registry present, state in neither the
  keydir nor LMDB" as a projection still on its way and retried it every minute
  for good, so a shard holding such a Flow never finished; it now flushes the
  shard's LMDB writer, reads again, and skips the Flow, counting it in
  `[:ferricstore, :flow, :policy_migration, :orphaned_states]` and in one warning
  per finished run. A Flow missing from the keydir whose LMDB row names a
  segment-projection frame that no longer reads back counts as having lost its
  record too.
- Remove the policy backfill staging of earlier runs when a new run starts. A run
  that never finished kept its staged copy of the keydir in LMDB, and each new run
  staged another.
- `FerricStore.flow_purge_orphans/1` lists Flows whose state record is gone and,
  with `dry_run: false`, removes what they left (registry marker, retention guard,
  catalog entry, values, history, query index rows, and retention cleanup members
  startup left unregistered), releasing their shared value references. Retention
  starts from the state record, so it never reached them.
  Purging needs cluster feature level 3 (new; raise it with
  `CLUSTER.FEATURES.RAISE 3` once every node runs this release).

## 0.12.5 - 2026-10-19

- Stop losing the record of a Flow whose state sits on the segment projection.
  The projection's frame numbers are positions that every rewrite renumbers,
  and a rewrite keeps only keydir rows. Terminal prune, hibernation eviction
  and the LMDB rebuilder's terminal prune could drop such a Flow's keydir row
  and leave LMDB pointing at a frame number, so the next rewrite (a checkpoint,
  or the rebuild at a trim or shutdown) discarded the record. This happened
  after a restart, when the LMDB writer replays Flows whose rows were loaded
  from the projection; it is how the 0.12.4 startup failure came about. Such a
  Flow now stays in the keydir and is not hibernated.
- Repair a QueryRow left on a renumbered projection frame. A read of such a
  Flow returned `:query_storage_inconsistent`; the repair now takes the
  record's current frame from the keydir, checks that the frame holds it, and
  moves the row there.

## 0.12.4 - 2026-10-18

- Start when a Flow's stored state record can no longer be read back. A
  segment-projection rewrite (checkpoint adoption, or the rebuild at a trim or
  shutdown) keeps only keydir-backed values, so a finished Flow whose state
  lived only in LMDB could lose its record, and the startup rebuild of the
  retention cleanup index then refused to start the whole store with
  `:query_storage_inconsistent`. Members of such an owner are now kept but not
  registered, so nothing is released on its behalf, and reported with a
  warning and `[:ferricstore, :flow, :shared_ref_backfill,
  :cleanup_owner_unreadable]`. Reads of that Flow still fail closed.
- Stop the QueryRow locator repair from moving a row onto another key's
  record. Segment-projection frame numbers are positions in the current log
  and every rewrite renumbers them; the repair now uses a projection frame
  only after reading it and finding the row's key and checksum there.

## 0.12.3 - 2026-10-18

- Give schedules held back by overlap the short history too. A schedule whose
  previous target never finishes (`overlap_policy: :queue_after_previous` or
  `:skip`) does not fire again: each due time it records the overlap and
  rewrites its record, about every 30 seconds with the default retry. Only a
  fire carried the 100-event history window, so a schedule created with a
  longer one kept it and kept every version, and its keydir grew without bound
  even at feature level 2. Overlap, skip and manual fires now carry the window
  as well, and the background worker then releases the values and members the
  trimmed history held. The change needs no new feature level: on a cluster
  already at level 2 it takes effect as each node is upgraded.

## 0.12.2 - 2026-10-18

- Stop Flows that never finish, such as schedules, from growing the keydir
  without bound. Every change to a Flow's payload, result or error writes the
  value under a new version, with a retention cleanup member (a hot keydir row)
  for it. Members were removed only when a finished Flow was pruned, so each
  schedule fire added one for good, until the memory guard refused new Flows.
  - At cluster feature level 2 (raise it with `CLUSTER.FEATURES.RAISE 2` once
    every node runs this release), a background worker deletes the values that
    a running Flow's remaining history and its record no longer refer to,
    together with their members. Flows keeping more than 1,000 history events
    keep their values.
  - At level 2, a rewind to an event whose values were deleted fails with
    `ERR flow rewind target event not found`, as for a trimmed event.
  - A schedule's own Flow keeps 100 history events
    (`:flow_schedule_history_max_events`). At level 2, a schedule created with
    a longer history takes the shorter one on its next fire, and the worker
    then deletes the values and members the trimmed history held.
- Fix a rewind to an event recorded while the Flow was claimed crashing the
  shard's storage process. The rewound record was running with no lease owner,
  and building its worker index key raised inside Raft apply. Such a rewind now
  fails with `ERR flow running state is only entered by FLOW.CLAIM_DUE`, and a
  running record without a lease owner fails validation instead of raising.

## 0.12.1 - 2026-10-17

- Stop WARaft log trims from stalling writes. Every 50k entries a trim rewrote
  each live key into the segment projection inside the Raft commit path, so
  write pauses grew with the dataset (several seconds at a few hundred thousand
  keys per shard, past the 10 s write timeout around a million keys).
  - Background checkpoints now cut a consistent snapshot by copying the keydir
    while storage briefly holds its applies. Before, a checkpoint was discarded
    whenever a write landed during its scan, so it never succeeded under
    sustained writes.
  - A finished checkpoint adopts itself in the background: it is renamed into
    place as the projection and the keydir rows below its position are
    repointed at it. A trim then only drops the log behind it, so the work left
    in the Raft commit path (value pins and apply-projection compaction) no
    longer grows with the number of keys.
  - Without a usable checkpoint a trim is deferred (the log keeps its entries)
    and asks for one. A trim may also adopt a checkpoint that covers only part
    of the request. Past
    `:waraft_segment_projection_trim_max_deferred_entries` entries behind the
    log floor (default 1,000,000; 0 never defers) a trim rebuilds the
    projection synchronously as before.
  - A checkpoint fills its location table from the verify pass of its own
    write instead of reading its projection back a third time.
  - Checkpoints that find every node-wide slot taken get one in the order they
    asked, so no shard is starved. The number of slots is
    `:waraft_segment_projection_checkpoint_concurrency` (default: a quarter of
    the schedulers, at least 1).
  - In a 256-writer unique-key run on 4 shards that reached 4.3M keys, the worst
    write pause dropped from more than 10 s to under 0.4 s, with no timeouts.
- Fix lost writes during WARaft log trims. Repointing a keydir row at the
  projection read the row and wrote it back in two steps while storage kept
  applying writes, so a write to the same key in between was overwritten until
  restart. The compare and the replace are now one atomic step.
- Warm cold reads of WARaft-backed keys. Warming built a match spec that ETS
  rejects for WARaft locations, so these keys were read from disk every time.

## 0.12.0 - 2026-10-16

- Upgrading from 0.11.x: upgrade nodes one at a time. Existing data
  directories stay in data format 1 and keep working. A new, empty data
  directory is created in format 2 unless `config :ferricstore, :data_format, 1`
  is set, and a node in another format cannot join a cluster, so set it on
  nodes you add to an existing format 1 cluster. To move a cluster to format 2,
  export it and restore it into a new cluster (see "Moving Data to Format 2" in
  the deployment guide). Once every node runs 0.12.0, raise the cluster feature
  level to 1 to turn on feature-gated behavior.
- Update the WARaft dependency (`ferricstore_waraft`) to 0.1.1. A replica now
  grants a vote only after its term and vote are durably on disk (fsynced
  before the rename, and the directory after it), so a crash cannot let it
  vote twice in one term; a disabled replica keeps retrying to persist its
  disable reason instead of coming back enabled after a restart; and a leader's
  commit batch deadline survives heartbeat rescheduling.
- New data directories use 128-bit Flow key digests (22 characters instead of
  43), about 1.7 KB less disk and 360 B less keydir memory per flow. They also
  store each Flow record's sidecar (child groups, attributes, value refs,
  sequence numbers) as a compact Erlang term instead of JSON: about a third
  smaller and 3.5 times faster to decode, which takes about 9% off a claim's
  CPU. Their Raft log entries replace repeated atoms and the default apply
  context with short dictionary references: Flow log entries are about 40%
  smaller, which shrinks the in-memory log window, replication traffic and log
  disk. Existing
  data directories keep full digests (data format 1) and run unchanged; every
  member of a cluster must use the same data format.
- `FerricStore.export/2` and `FerricStore.restore/2` copy a store's keys (every
  type, with expiry) and its Flow data (runs
  with values and history, shared values, policies and governance state:
  circuits, budgets, limits, approvals, effects, ledgers) through a file into an
  empty store, writing the target's data format; this is how a format 1 cluster
  moves to format 2.
- Custom (embedded, non-Raft) instances now apply every write to a Bloom or
  cuckoo filter, count-min sketch or top-k. Every write after the first on a key
  reused the first one's mutation token and was answered from its receipt
  without being applied, and alternating BF.ADD and BF.MADD paused the shard's
  writes. The default (Raft) instance was not affected.
- A shard whose Flow LMDB flush failed leaves the degraded state on its own once
  a retry succeeds and a reconcile finds it healthy. Before, it stayed degraded
  (and refused Flow queries and history reads) until a doctor repair, restart
  or FLUSHDB.
- A corrupt Flow policy row no longer stops a node from starting. Startup
  recovery logs it, emits `[:ferricstore, :flow, :lmdb_rebuild,
  :corrupt_policy_skipped]` and drops its LMDB copy; reads and commands for that
  type still fail with `ERR flow policy is corrupt`.
- Add cluster feature levels. New replicated behavior stays off until
  `FerricStore.raise_cluster_feature_level/1` raises the level after a rolling
  upgrade; the raise requires every member to support the level, levels never
  go down, and nodes below the active level cannot join. Level 1 is the first
  level; see the deployment guide. `CLUSTER.FEATURES` and
  `CLUSTER.FEATURES.RAISE <level>` (native opcodes 0x0311 and 0x0312) do the
  same from a client.
- At feature level 1, `flow_policy_set(type, replace: true, ...)` repairs a corrupt
  Flow policy row (unreadable or stored under another type) on every shard,
  at a generation above any the type used before.
- Node-local locks (standalone cross-shard transaction journal, segment and
  index markers, Flow promotion, segment projection) retry a busy lock within
  1-8 ms instead of `:global`'s random 0.25-8 s backoff. 48 concurrent journal
  operations took 1.1-2.3 s against 0.25 s run one by one; they now take about
  0.26-0.29 s.
- LFU counters now increment like Redis's `LFULogIncr`: the odds shrink with the
  counter above its initial value of 5, so the first read of a new key always
  counts. Previously a new key needed about 51 counted reads (about 5,100 reads
  at the default 1-in-100 read sampling) to rank above keys never read, so
  eviction could not tell moderately read keys from unread ones. `OBJECT FREQ`
  values grow faster as a result.
- Fix a Flow LMDB writer stall. When a Flow due more than the hibernation hot
  window ahead was parked and then changed state (completed, cancelled, fired)
  before the writer flushed, the batch compared the Flow's active-index reverse
  row against LMDB instead of the value the batch had just written. Every retry
  failed with `compare_failed`, so that shard's Flow LMDB projection stopped
  advancing (degraded mirror; schedule lists and Flow queries reported the
  catalog unavailable) until restart.
- A failed Flow LMDB clear (FLUSHDB) now names the step that failed (opening
  the environment, beginning the write transaction, clearing, or committing)
  instead of only the OS error, such as `Invalid argument (os error 22)`.
- One Flow whose projection cannot be written because of its own data (an
  undecodable record, a corrupt or conflicting LMDB row of its own) no longer
  stops every later Flow LMDB write on its shard. The writer narrows the failed
  batch down to that Flow, holds its projection and its hot-record cleanup, and
  writes everything else. The held projection is retried with backoff and
  released once it writes, for example after the record is repaired or
  deleted. While anything is held the shard's mirror stays degraded (queries
  that need a complete mirror still refuse), the replay-safe index does not
  advance, and LMDB writer flushes return
  `{:error, {:flow_projection_quarantined, count}}`. Failures that would hit
  every Flow alike (I/O, a full or busy LMDB, a source not yet readable) still
  hold the whole batch as before.

## 0.11.24 - 2026-10-06

- Update Mint to 1.10.2 to address the newly published HTTP response-framing and
  HTTP/2 memory-limit advisories, and retain strict native checks on Rust 1.99.
- Retire temporary WARaft rewrite offsets and metadata when directories are
  removed or replaced, and periodically reclaim indexes for already-abandoned
  rewrite directories. Protect live writers, preserve rollback sidecar trust,
  and invalidate stale readers without deleting authoritative records.
- Fence promoted reads across durable publication, failed mutations, transactions
  and restart. Use one atomic WARaft operation for eligible single-field HSETs
  with exact insertion counts, and bound explicit HSET append groups. Automatic
  synchronous coalescing is opt-in and remains disabled by default.
- Release the shared LMDB flush permit while waiting for missing versioned Flow
  sources, bound reconciliation pages to query admission limits, and coalesce
  handled history requests while retaining sync-before-watermark barriers.
- Preserve immutable value locators across read-side LFU/cache updates during
  compaction, and remove old log files in durably synced numeric order so partial
  cleanup cannot resurrect deleted fields.
- Clean up orphan authentication, asynchronous await, LMDB permit and blocking
  list waiters on caller death/restart. Preserve FIFO list wake-up chains and
  absolute deadlines, and charge retained native fragment/frame metadata to
  inbound admission.
- Respect validated startup storage-call budgets, release prepared storage when
  its caller exits, and omit only LMDB's runtime coordination lock from durable
  snapshot payloads. Keep data files and recovery validation intact.
- Reduce unrelated file-server queueing with raw local metadata reads, bound
  heartbeat term folds at the durable log tail, and buffer CRC-verified sparse
  offset fallback scans. Recover lost WAL memory-boundary metadata without
  shared file-server directory queueing, preserving ordinal/type/CRC checks.
  Retain workload-specific latency tradeoffs and existing
  durability policy; this release does not claim to resolve every long snapshot
  handoff timeout.

## 0.11.23 - 2026-09-27

- Shorten crash restart by buffering validated Flow-history tail scans only at
  startup, preopening independent Raft storage shards within memory-aware
  limits, and admitting up to three concurrent startup LMDB rebuilds. Normal
  LMDB flush admission returns to one worker after startup.
- Batch recovery-only Flow value-pin writes and shared-ref cleanup index inserts;
  reuse only page-local, exactly matching hot owner records. WAL frames,
  references, and derived history boundaries remain validated.
- Prove empty cold-due windows during WAL replay with bounded LMDB reads and
  transaction checks, falling back to the original scan on uncertainty.
  Serialize and validate background projection checkpoints without treating
  them as a crash-recovery shortcut.

## 0.11.22 - 2026-09-24

- Bound WARaft offset memory with derived, validated disk indexes and bounded
  read-ahead; replay Flow history after a verified durable checkpoint and fold
  only the segment-log tail following a validated projection when possible.
- Prevent orphaned or unrelated cold-due rows from producing empty replicated
  schedule claims. Repeated unchanged schedule overlaps back off to 30 seconds,
  preserve the queued due occurrence, and wake early on target completion.
- Keep the legacy policy-catalog projection warning visible while backing off
  repeated unsuccessful shard retries, and arm Bitcask shard drain timers only
  when direct writes actually remain pending.

## 0.11.21 - 2026-09-22

- Hardened standalone transaction recovery around partial or corrupt journals,
  append and fsync failures, and restart ordering. Ambiguous recovery now fails
  closed and retains a durable write fence until recovery completes.
- Serialized standalone shard commits through one FIFO sequence across direct
  and conditional write paths, preserving conflicting-write order while
  allowing unrelated keys to continue. Cross-shard compensation failures remain
  fenced until the owning recovery completes.

## 0.11.20 - 2026-09-20

- Harden Flow value-pin trimming after the runtime incident: stale relocated
  pins are removed per entry with atomic current-locator guards, preserving
  unrelated entries in the same pin batch. True missing value sources and
  malformed locators remain fail-closed. No corruption or data loss was
  demonstrated, and the warning should not be treated as the cause of every
  timeout.

## 0.11.19 - 2026-09-19

- Schedule resolved nonterminal child joins at their resolution time so parents
  can be claimed again, including custom successor states and cross-shard joins.
  Terminal successors remain outside the due index; retry attempts are unchanged.
- Preserve full record and job-map responses when native compact claim codecs
  are negotiated. Explicit compact job responses retain their existing format
  and fast path; full records no longer lose metadata or selected values.
- Accept `FLOW.REWIND REASON` through the generic command parser and persist the
  supplied reason with its history reference, including large binary reasons.
  Unsupported external `REASON_REF` inputs remain rejected.
- Existing parents already stalled with a missing due time are not automatically
  repaired. This patch does not add a startup scan or modify historical records.
- Route compound-key expiry through the logical parent shard and expire opaque
  fetch-or-compute outcomes on their supplied owner shard. Stale snapshots no
  longer reject unrelated expiry entries; renewed generations remain protected.
- Retry bounded Flow projection batches when their source changes during a
  durability read, including newer records and deletion markers. Missing current
  sources and exhausted retries still fail closed instead of reporting healthy.
- Compare terminal keydir rows exactly before pruning, preserving concurrent
  replacements and accounting only for the bytes actually removed.
- Serialize terminal and hibernation hot-index cleanup with the existing
  per-shard publication epoch. Disk reads remain outside the critical section,
  and delayed cleanup rechecks its source before deleting rows or indexes.
- Match delayed terminal cleanup to the Flow incarnation, not just its version,
  and require source-based cleanup to match its durable query projection. Reusing
  an expired Flow ID no longer lets old cleanup remove the replacement.
- Ignore read-side LFU counter changes during validated terminal and hibernation
  cleanup while retaining all source identity checks, so reads cannot prevent
  eligible hot records and indexes from being removed.

## 0.11.18 - 2026-09-13

- Hardened restart recovery for active Bitcask and blob segments: repair only
  unambiguous incomplete tails, preserve corrupt or ambiguous data, reject torn
  sealed segments, and invalidate stale append offsets after writer failure.
- Reconciled durable Flow state and history deletions with their derived LMDB
  indexes, rebuilt policy mirrors after projection failure, and recovered
  promoted collection metadata from WARaft-backed locations.
- Removed per-append global-term replacement from the Raft configuration miss
  cache and skipped provably empty scheduler claims without Raft writes. The
  empty check is bounded, single-node only, and falls back on uncertain state.
- Replaced recurring disk-capacity subprocesses with native sampling and avoided
  unnecessary host-memory detection when explicit limits are configured. Memory
  protection thresholds, polling intervals, and query admission are unchanged.
- Isolated development worktrees with checkout-local storage and OS-assigned
  listener ports; local launchers now print their actual endpoints.
- No client wire-format or SDK API changes are required for this patch.

## 0.11.17 - 2026-09-12

- Fixed WARaft segment recovery so replayed Flow commands cannot observe LMDB,
  keydir, value, retention, or hibernation state written by the same or a later
  Raft command. This preserves strict log ordering when the latest QueryRow is
  expired or its payload has already been compacted.
- Kept live reads unchanged, filtered recovery metadata before hydration or
  disk I/O, and used compact QueryRow references for recovery presence checks.
- Classified Flow query admission saturation as retryable busy work with a
  bounded retry hint, allowing clients to back off without raising concurrency
  or memory limits.

## 0.11.16 - 2026-09-12

- Fixed WARaft restart recovery when a live Flow QueryRow still points at a
  stale physical frame for a later version while an earlier command is being
  replayed. Recovery now compare-and-swap repairs the locator and retries the
  authoritative read within the existing deadline and memory bounds.
- Kept ordinary query reads unchanged, limited repair work for partial misses
  to only the missing rows, preserved validated expired-row recovery, and kept
  unresolved live rows fail-closed.

## 0.11.15 - 2026-09-11

- Redesigned the OSS dashboard around operational workflow investigation,
  including scoped query controls, projections and exports, schedule and
  governance actions, lineage, recovery evidence, freshness indicators, and
  protected-mode ACL enforcement.
- Fixed restart recovery for expired Flow QueryRows whose authoritative WAL
  source has already retired, while keeping live rows fail-closed, preserving
  scoped retention identity, and serializing startup reconciliation through the
  per-shard LMDB permit.
- Made apply-projection compaction use one expiry cutoff across retention and
  relocation, and made every shard and WARaft startup caller fail closed when
  LMDB reconciliation cannot complete.
- Hardened workflow mutation, schedule, circuit, stream waiter, Pub/Sub, and
  observability paths used by the dashboard, with expanded integration and
  browser-level regression coverage.
- Corrected retention-sweeper timing and compaction-start failure handling so
  short terminal TTLs remain deterministic and cleanup retries stay bounded.
- Serialized promoted compound routing through durable publication, rechecked
  deferred candidates against the exact indexed cardinality, and made exact
  prefix, batch, and collection deletion retire promotion metadata and storage.
  Contended post-commit retirement now defers through the bounded retry queue
  instead of blocking or terminating the shard.

## 0.11.14 - 2026-08-29

- Made the core Hex package dependency graph publishable while retaining
  `libcluster` 3.5.0 by moving the upstream Consul adapter into a release-only
  umbrella support application.
- Corrected Consul and etcd discovery to use each adapter's actual strategy
  module and option contract, including healthy Consul service lookup and
  normalized etcd endpoints and key directories.
- Added a required CI gate that builds and unpacks the core Hex package before
  a release tag can be merged.

## 0.11.13 - 2026-08-28

- Upgraded the supported runtime baseline to Elixir 1.20.4, Erlang/OTP 29.0.5,
  and Rust 1.98.0 across local tooling, CI, release images, and deployment
  examples.
- Updated Hex and Cargo dependencies, including Rustler 0.38 and
  RustlerPrecompiled 0.9, while retaining strict compiler, security, and
  allocation gates.
- Fixed strict-compiler findings and cross-test runtime-state restoration
  without weakening correctness assertions, performance thresholds, retry
  budgets, or timeouts.

## 0.11.12 - 2026-08-26

- Accelerated eligible homogeneous command-gateway GET batches and ordered
  same-shard SET batches while retaining ACL, internal-key, resource-limit,
  response-limit, deadline, and positional error semantics.
- Reduced FerricFlow query and write-path allocation and LMDB lookup overhead
  without allowing read-side storage creation.
- Added Java SDK compatibility coverage for native TCP/TLS and authenticated
  HTTP/HTTPS on Java 17 and Java 21.

## 0.11.11 - 2026-08-23

- Added the HTTP/HTTPS command and invocation application to the OSS umbrella
  and release, disabled by default and backed directly by the shared
  authentication and command gateways.
- Added TLS 1.2/1.3 listener configuration, bounded protocol controls,
  invocation target protections, architecture enforcement, real ACL gateway
  tests, and Python SDK TLS integration coverage.

## 0.11.10 - 2026-08-23

- Added caller-owned, deadline-bounded blocking list and Stream execution to
  the transport-neutral command gateway. Ordered pipelines may contain
  blocking commands, while independent requests are never coalesced across a
  blocking wait; cancellation releases waiters and resource-budget leases.
- Reconciled transient WARaft participant/member configuration timeouts during
  node joins instead of rolling back already-converged shards, preventing
  partial three-node membership after a slow cluster start.
- Contained malformed and invalid UTF-8 gateway command names as typed request
  errors before command planning or execution.

## 0.11.9 - 2026-08-22

- Added structured native descriptors to the transport-neutral command gateway
  so in-process HTTP transports can execute the complete stateless Flow command
  surface through canonical parsing, ACL, routing, deadline, and resource paths.
- Validated the HTTP-enabled Go, Python, Elixir, and TypeScript SDK release
  lines while retaining FerricStore 0.11.4 as the native compatibility floor.

## 0.11.8 - 2026-08-22

- Preserved durable terminal QueryRows when late query-only projection work
  observes a hot source that was intentionally pruned after projection. The
  atomic terminal reverse marker now distinguishes retained terminal state
  from a real deletion, while normal source-deletion cleanup remains intact.
- Made fixed-index FQL terminal reads synchronize pending cold projection work
  before answering, eliminating read-after-write omissions across completed,
  failed, and cancelled records, including equal-timestamp transitions.

## 0.11.7 - 2026-08-22

- Added transport-neutral authentication and command gateways so trusted
  in-process protocol adapters can reuse the same ACL, command preparation,
  resource-budget, deadline, and ordered batch-execution contracts as the
  native TCP server without a loopback network hop.
- Revalidated prepared command batches immediately before execution, retained
  bounded resource accounting across shared gateway calls, and added direct
  gateway coverage for structured native commands and ACL-sensitive keys.
- Allowed structured `FLOW.QUERY` requests through the shared gateway while
  preserving command discovery, authorization, bounded planning, diagnostics,
  and native execution semantics for HTTP and future transports.

## 0.11.6 - 2026-08-19

- Added a single-task AWS ECS/Fargate OSS deployment profile with private
  networking, a native TCP load balancer, encrypted task-local ephemeral
  storage, isolated readiness checks, serialized task replacement, CloudWatch
  Logs, ECS Exec, and
  explicit data-loss and security guidance. The profile has no S3, DynamoDB,
  EFS, EBS, clustering, or autoscaling dependencies.
- Added a three-node AWS ECS/Fargate cluster profile that emulates stable
  StatefulSet slots with three desired-count-one services, Cloud Map identities,
  fixed and private Erlang distribution ports, periodic DNS reconnects,
  three-AZ placement, task-local Raft replicas, liveness-safe ECS health, and a
  one-node-at-a-time rollout guarded by local recovery position. A blank-disk
  replacement integration test covers task IP/disk replacement. The support
  contract permits one replica loss and explicitly rejects simultaneous
  multi-replica replacement without an external durable recovery source.
- Release node identity now selects long-name Erlang distribution for Fargate
  DNS names and short-name distribution for single-label Docker/Compose hosts,
  preserving cluster discovery compatibility in both environments.

## 0.11.5 - 2026-08-03

- Added compact native Pub/Sub publish pipeline mode 35 and negotiated
  `pubsub_batch_v1` delivery. Eligible homogeneous publish batches reuse
  exact-channel routing, bounded pattern matches, subscriber admission, and
  shared response encoding while preserving publish order, per-item subscriber
  counts, ACL/resource policy, response-size limits, and the legacy one-event
  framing for clients that do not negotiate batching.
- Hardened Pub/Sub activity-log generation resets, capability renegotiation for
  existing subscriptions, bounded outbound admission, slow-consumer eviction,
  and fast-consumer isolation. The retained fanout-8 TCP gate measured 413,811
  publishes/s with one publisher and 430,637 publishes/s with four publishers,
  corresponding to 3.31M and 3.45M validated deliveries/s.
- Made cold Flow reads and derived-state flushes isolation-safe, and saturated
  terminal schedule-retention deadlines at the maximum exact timestamp so
  valid high timestamps cannot corrupt the durable history log.

- Added deterministic atomic Stream append plans, same-stream and grouped
  multi-topic `XADD_MANY`, compact native producer mode 34, post-WAL bulk
  catalog/cache publication, and reproducible single-topic, partitioned,
  same-shard multi-topic, and concurrent TCP benchmarks. The optimized path
  retains Redis Stream ordering/type semantics and publishes no derived state
  before the durable Raft projection succeeds.
- Reduced Stream fixed costs across both write and range paths: grouped topics
  stage their validated projections in one pending-write update; new topics
  validate an already-observed type marker once; physical Stream keys are
  escaped once per plan; idle legacy-index and blocking-waiter tables are
  skipped; and range catalogs combine ordered traversal with lookup using
  prepared physical prefixes. The mixed-topic producer now routes and groups in
  one pass, native compact Stream producers use that same path, generated IDs
  share the owning durable-key binary, and exact common range rows are assembled
  directly. Paired local gates improved 64-topic staging by about 27%, reduced a
  64-entry append plan's median by about 25%, and improved `XRANGE COUNT 10`
  request throughput by about 80% from the initial baseline while retaining the
  same WAL, persisted ETF, reply order, promotion fallback, and cache publication
  contracts.

## 0.11.4 - 2026-07-28

- Added the complete durable schedule recurrence contract, including canonical
  creation time, interval period, cron expression, timezone, overlap policy,
  and optional queue-after-previous retry configuration in create, get, list,
  fire, and scheduler responses.
- Made schedule catalog maintenance and due execution bounded, restart-safe,
  and deterministic while preserving interval catch-up, overlap, and terminal
  lifecycle correctness.
- Added protected-mode HTTP bootstrap, login, signed revocable sessions, and
  ACL-scoped account management to the OSS dashboard. Browser forms retain
  strict origin and CSRF validation, login throttling, audit records, and
  immediate session revocation after credential, state, rule, or user changes.
- Hardened prepared Flow command discovery and mutation metadata so parsing,
  ACL scope, routing, and apply-time footprints remain consistent without
  adding work to query or ordinary KV hot paths.

## 0.11.3 - 2026-07-27

- Centralized the compact FQL1 result quality vocabulary and made response
  emission fail closed for non-canonical cursor, quality, usage, count, or page
  relationships. Valid result bytes and the negotiated wire contract remain
  unchanged, with no added work on the query execution hot path.

## 0.11.2 - 2026-07-26

- Fixed `EXPLAIN ANALYZE` for clients that negotiate compact FQL results by
  reading execution usage directly from the already-validated prepared
  response without copying or re-encoding its payload.

## 0.11.1 - 2026-07-26

- Reduced native-order QueryRow page latency by reading composite entries and their metadata rows in one scope-bound LMDB snapshot. The operator keeps independent scan/value byte ceilings, conservative covered-ID and QueryRow-reference admission, exact memory accounting, a shared versioned compact-key contract, and a bounded two-stage fallback when a fused page cannot be reserved; final paired storage runs improved p50 by 6.0-48.5%, while the end-to-end 25-row query improved about 2% beyond the prepared-prefix path.
- Reduced QueryRow and compact-result codec work without changing persisted or wire bytes. QueryRows parse their state identity once, construct the final row once, and validate skipped metadata without materializing it; prepared query decode plans retain only dynamic fields used by indexes, filters, ordering, or projection. Negotiated compact results are encoded and sized once before native framing. Metadata-heavy 100-row selective decode improved about 50% with about 38% less allocation, and exact-field decode remained about 19% faster with about 11% less allocation than materializing the full attribute section.
- Kept failed local transactional read-modify-write operations from touching LFU metadata and skipped the redundant LFU update before successful replacement writes.
- Made a history projector that restarts with unresolved Raft work rescan its durable fsynced log before serving reads, without adding recovery scans to normal startup or work to the query hot path.
- Retried compact query projection when a concurrent Raft update replaces its prepared source before durability, while continuing to fail closed when the live keydir still references a genuinely missing source frame.
- Batched page-bounded approval-catalog repair removals instead of issuing up to 128 single-member writes per step, and revalidated removed memberships so concurrent approval creation or a transient validation error cannot leave a valid record uncataloged.

## 0.11.0 - 2026-07-26

- Replaced the beta Flow LMDB full-record projection with one deterministic compact QueryRow per current state. QueryRows contain bounded query-visible metadata and a checked physical locator; the append-only WARaft or Bitcask log remains the only authoritative full record, and composite indexes never duplicate payloads or physical offsets.
- Added metadata-row and composite-covering execution for built-in fields plus bounded `attribute.*` and `state_meta.*` values. Eligible projections, counts, and bare run collection records perform no authoritative-log reads. Point, fixed, history, lineage, and internal payload-dependent paths retain byte-, memory-, concurrency-, and deadline-bounded grouped reads with identity, version, expiry, size, and checksum validation.
- Centralized physical relocation in QueryRow with compare-and-swap journal recovery, including live and snapshot catalogs, stale-locator repair, and one bounded retry for a compaction race. Apply-projection retention now spills large rewrite sets to a durable temporary catalog instead of retaining unbounded record values in memory.
- Replaced redundant projection discovery with an exact shared SourceCatalog and resumable rebuild/backfill paths. Projection writes publish locators only after the source frame is durable, and index migration, validation, retirement, expiry, restart, and pressure handling retain bounded replay-safe behavior.
- Expanded EXPLAIN and index status with projection coverage source, hydration requirements and estimated bytes, residual predicates, dynamic covering fields, codec formats, build/validation/retirement progress, and statistics freshness.
- Cut over the beta derived-state formats to catalog version `4`, built-in generation `2`, registry snapshot version `2`, and cold-park version `2`. There is no old-format decoder or dual write; operators must perform the documented offline derived-query rebuild while preserving authoritative WARaft/Bitcask logs.
- Added pooled vector reads for all WARaft record sources, strict caller deadlines while compaction owns the storage latch, corruption and resource ceilings at every codec/read boundary, and Linux io_uring parity coverage with the portable grouped-pread fallback.
- Added result-equivalence, restart, compaction-race, malformed-input, memory-pressure, soak, and storage-layout benchmarks. At 10,000 records the compact projection reduced physical LMDB bytes by about 23.0% for sparse, 35.5% for typical, and 6.0% for metadata-heavy records; covered 100-row projections measured about 5-10x faster than authoritative hydration; a paired 25-row state/time bare-page benchmark measured 1.43x higher p50 throughput than authoritative fallback; and spilled retention reduced peak memory by 62.9% in the 10,000-record fixture.

## 0.10.3 - 2026-07-24

- Added bounded, source-specific FQL1 result fields after `RETURN RECORD` and `RETURN RECORDS`, including whole or leaf metadata maps, sparse binary result rows, canonical cursor binding, and `plan.projection` EXPLAIN output. Projection is applied after authoritative validation and reduces result memory/encoding/transfer work without weakening scan, hydration, ACL, or budget checks.
- Added the explicitly negotiated `flow_query_result_v1` native response codec for `FLOW.QUERY` record pages and counts, using fixed metadata, row-presence bitmaps, and typed field values while retaining lossless typed-value fallback for EXPLAIN, errors, and unknown result shapes. Clients name supported compact codecs in `HELLO` or `STARTUP`, preventing broad compact-response opt-in from enabling unknown future tags.
- Removed the full-record intermediate from explicit fixed-index projections after a benchmark showed about 4x higher projection throughput and 2.9x lower allocation, while retaining authoritative ordering, cursor, integrity, and memory-budget checks.
- Added a byte-for-byte compact-result golden corpus for server and SDK conformance, made the native NIF ABI derive the release version from the umbrella project, and allowed clients to ignore well-formed unknown future response codecs without weakening duplicate-opcode validation.
- Kept native responses uncompressed when an established connection state omits optional compact-codec negotiation, while retaining fail-closed selection for malformed or unsupported codec declarations.
- Made completed query-index validation restart-safe before atomic activation, allowing the lifecycle worker to resume a durably validated build without exposing it early or rejecting the registry snapshot.

## 0.10.2 - 2026-07-23

- Made the native topology and event-subscription control commands individually grantable through ACLs and the connection category, enabling least-privilege topology-aware SDK sessions without broad command permissions.

## 0.10.1 - 2026-07-23

- Fixed the standalone container build to package the OSS query-index catalog required during startup.
- Fixed LMDB reconciliation to preserve valid cold terminal projections, remove stale reverse rows, rebuild exact terminal counts in bounded pages, and serialize writers with reconciliation per shard without blocking independent shards.
- Added native-port startup smoke tests for every CI image and each release architecture before publishing a multi-arch manifest.

## 0.10.0 - 2026-07-23

- Added the complete cost-aware `FLOW.QUERY` planner, composite index lifecycle, bounded executor, statistics, actionable diagnostics, index management, and `EXPLAIN`/`EXPLAIN ANALYZE` UX to OSS; Enterprise consumes the same implementation and contracts.
- Removed the beta wire commands `FLOW.LIST`, `FLOW.SEARCH`, `FLOW.TERMINALS`, `FLOW.FAILURES`, `FLOW.STUCK`, `FLOW.BY_PARENT`, `FLOW.BY_ROOT`, and `FLOW.BY_CORRELATION`; clients must use `FLOW.QUERY` and negotiate its advertised shapes.
- Unified point, history, lineage, fixed-index, composite, and count plans under `ferric.flow.query.result/v1` and `ferric.flow.explain/v1`, with one edition-neutral capability manifest containing every executable shape.
- Added memory-weighted query admission, pressure-aware index backfill, aggregate native merge limits, batched selected-plan statistics probes, exact one-pass response accounting, and resumable bounded-prefix LMDB hydration.
- Bounded fixed-index fallback candidate hydration to one maximum result page plus look-ahead, and kept namespace quota accounting distinct from Flow secondary indexes.
- Isolated query-only LMDB projection from scheduler and terminal lifecycle indexes, and bound MemoryGuard pressure publication to the supervised default guard so auxiliary guards cannot alter production admission state.
- Added lossless unsigned 64-bit native values for query catalog versions, registry epochs, and lifecycle counters while retaining the existing signed integer tag for ordinary command values.
- Added the `ferric.flow.query.indexes/v1` index-status contract to query capability negotiation so clients reject incompatible management responses during `HELLO` instead of after a query.

## 0.9.1 - 2026-07-19

- Advertised and accepted `expected_generation` and `replace` in typed-native `FLOW.POLICY.SET`, aligning native SDK policy CAS and replacement with the embedded and textual command paths.

## 0.9.0 - 2026-07-19

- Added durable per-state FIFO/parallel Flow execution, with exact partition-lane ordering across hibernation and restart, plus `mode :fifo | :parallel` declarations in the Elixir workflow DSL.
- Made direct Flow policy updates merge atomically by default with replicated generation compare-and-swap; set/get responses now expose `generation`, while workflow `install_policy/1` replaces its declaration snapshot by default.
- Changed workflow-derived composite partition keys to collision-free length-prefixed encoding. Explicit partition keys are unchanged.
- Fixed LMDB startup recovery to fall back to synchronous keydir reconciliation when an active Flow projection is invalid, and to rebuild the durable active projection before serving claims.

## 0.8.0 - 2026-07-18

- Default governance effect lookups to the Flow ID auto-partition when no explicit partition is provided.
- Added type-level and per-Flow `max_active_ms` limits with durable timeout failure history, cold-record enforcement, and parent/child coordination.
- Exposed maximum active runtime through embedded, native TCP, workflow, and dashboard policy surfaces, including an `infinity` override.
- Made Flow timeout sweeping instance-scoped and surfaced active timeout candidates and counts in retention maintenance views.
- Hardened native and health-server request handling with bounded decode/output work, HTTP framing and deadlines, CSRF/session checks, login throttling, and dashboard ACL redaction.
- Reserved internal Flow storage keys across public command, pipeline, transaction, embedded, and dashboard paths, and made shared-reference/retention backfills bounded, resumable, and fail-closed across destructive resets.
- Made Flow policy fan-out failure-atomic with bounded deterministic hot-record reindexing, repaired WARaft cold-row compensation, and routed ACL mutations through replicated invalidating paths with bounded protected-mode and load checks.
- Added monotonic internal Flow policy generations and command-captured policy snapshots so policy-sensitive work remains deterministic across independently ordered Raft groups without replacing public policy versions.
- Replaced synchronous Flow policy reindex scans with a durable exact-type catalog, bounded resumable catalog backfill, and replicated migration plans whose explicit candidates are safe to replay on every replica.
- Added a shared prepared-command contract for parsing, ACL keys, routing keys, and read/write footprints, and moved Flow apply limits into a compact replicated context persisted with WARaft recovery metadata.
- Canonicalized the beta-only Flow command, projection outbox, and dirty-marker contracts and removed obsolete compatibility paths.
- Fenced direct LMDB enqueues, outbox rows, and reconciliation markers by writer generation so destructive resets and snapshots cannot publish stale projection work.
- Made WARaft projection recovery authoritative, fenced client writes during restart recovery, hardened promotion recovery and compaction resource release, and prevented deleted projected values from being resurrected.
- Made expiry, scheduling, history, replay, and maintenance decisions deterministic from replicated command time and HLC state.
- Bounded batch, transaction, frame, response, allocation, fan-out, reindex, and cleanup work while preserving targeted hot paths and projection batching.
- Hardened ACL, protected-mode, TLS, path, corruption, admission, rate-governance, and global-concurrency enforcement to fail closed.

## 0.7.5 - 2026-07-08

- Added dashboard views for Flow details, capabilities, messaging, streams, Pub/Sub, and security state.
- Added bounded stream and Pub/Sub activity logs with ACL-filtered dashboard live payloads.
- Expanded health endpoint routing, dashboard access checks, and observability coverage.

## 0.7.4 - 2026-07-07

- Fixed lagged LMDB terminal Flow cleanup so stale cold keydir rows are pruned only after durable projection while startup rebuild remains non-destructive.
- Preserved LFU Flow state version wrappers during hotness updates for cold Flow rows.
- Added FIFO Flow coverage for partition-wide claims, explicit partition lists, batched claims, expired lease reclaim, state transitions, restart replay ordering, RESP command dispatch, and native opcode execution.

## 0.7.3 - 2026-07-07

- Added native `FLOW.POLICY.SET` support for indexed Flow attributes.
- Added native and `COMMAND_EXEC` coverage for `FLOW.SEARCH` attribute and state metadata queries.
- Rejected state-scoped indexed Flow policy options that are type-level only.
- Updated native protocol and command guides for newer Flow opcodes and `FLOW.SEARCH`.

## 0.7.2 - 2026-07-06

- Removed the embedded Elixir SDK app from this repository; the Elixir SDK now lives in the standalone SDK repository.
- Added `FLOW.SEARCH` support to the native `COMMAND_EXEC` parser and dispatcher.
- Hardened namespace-scope enforcement for `FLOW.SEARCH` over raw and typed native commands.

## 0.7.1 - 2026-07-05

- Added native `FLOW.SEARCH` support for indexed per-state metadata queries.
- Exposed Flow `state_meta`, `indexed_state_meta`, and `FLOW.SEARCH` through the embedded Elixir SDK.
- Added SDK and server coverage for state metadata indexing/search and HA topology refresh after node restart/rejoin.

## 0.7.0 - 2026-07-04

- Added HA-aware native route metadata for `HELLO`, `ROUTE`, `ROUTE_BATCH`, and `SHARDS`, including advertised native endpoints and leader hints.
- Added the embedded Elixir native SDK with topology-aware routing, keyed KV helpers, Flow helpers, and admin/governance helpers.
- Hardened SDK rerouting so automatic replay is limited to connection-open/send failures and explicit native `REROUTE`; post-send close/timeout results are surfaced to callers as unknown outcomes.
- Added SDK durability coverage for routed leader loss, no-quorum failures, and topology refresh recovery.
- Exposed state metadata in the governance dashboard and Flow detail views using bounded indexed `state_meta` queries.
- Hardened native route/governance ACL checks and expanded CI coverage for SDK and durability routing paths.

## 0.6.0 - 2026-07-01

- Added bounded per-state Flow metadata with durable record/history encoding.
- Added one policy-controlled indexed state metadata key per Flow type for indexed search.
- Added automatic backfill and stale index cleanup when a Flow type changes its indexed state metadata key.
- Added native command support for `STATE_META` mutation options and `INDEXED_STATE_META` Flow policy configuration.
- Added LMDB projection, rebuild, and retention cleanup coverage for indexed state metadata rows.
- Exposed Flow policy and retention cleanup functions through embedded `use FerricStore` instances.

## 0.5.6 - 2026-06-29

- Added trusted native request context for extension command execution.
- Gated native `request_context` acceptance behind trusted native users so arbitrary clients cannot spoof control-plane authority.
- Propagated trusted request context from typed pipelines into nested `COMMAND_EXEC` extension commands.
- Added `FERRICSTORE_NATIVE_TRUSTED_REQUEST_CONTEXT_USERS` for production configuration.

## 0.5.4 - 2026-06-27

- Added the command extension interface for optional command providers.
- Exposed extension commands through native command execution, catalog metadata, and ACL categories.
- Hardened built-in command precedence so extension metadata cannot shadow core routing, key metadata, or ACL access classes.
- Stabilized embedded ACL regression tests by explicitly waiting for the shared default write path.

## 0.5.3 - 2026-06-23

- Updated public docs for the Ferric native TCP protocol architecture after RESP removal.
- Removed stale Redis/RESP protocol wording from public docs and dashboard copy.
- Replaced obsolete RESP benchmark helpers with native-protocol benchmark guidance.
- Fixed `INFO server` fields to report FerricStore/native protocol names without the legacy `tcp_port` fallback.
- Aligned the shard active-file fallback default with the 8 GiB runtime default.
