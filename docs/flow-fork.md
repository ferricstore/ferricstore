# Flow fork

`FLOW.FORK` copies a Flow as it stood at one of its history events into new,
isolated runs. The source run is not changed. `FLOW.REWIND` moves a run back in
place; a fork leaves the run where it is and starts copies beside it.

Use it to run one saved step again under different code: fork the step five
times for version A and five times for version B, let workers of each version
claim only their own arm, and compare the outcomes with one read.

```text
FLOW.FORK page-1270 TO_EVENT 1764885720000-42 GROUP bench-lettering ARM a COUNT 5
          PARTITION realm-7 TTL_MS 604800000 ATTRIBUTE code v41

FLOW.CLAIM_DUE comic_page STATE lettering FORK_GROUP bench-lettering ARM a
               WORKER bench-v41 LEASE_MS 900000

FLOW.FORK.GET bench-lettering
FLOW.FORK.CANCEL bench-lettering
```

## What a fork holds

A fork starts from the target event's state, priority, payload, named values,
attributes and the metadata of that state. Its attempts start at zero and it
has no lease. Three attributes record where it came from: `fork.source` (the
source id), `fork.event` (the event) and `fork.arm`.

The payload and the named values the source owned are copied into the fork, so
the source's retention never removes a value a fork still reads, and a fork's
cleanup never touches the source. A value the source was given by reference
(an external `PAYLOAD_REF` or value ref) stays a reference.

## Where forks live

| | |
|---|---|
| Id | `<source id>~<group>~<arm>~<index>`, index from 0 |
| Type | `<source type>#fork:<group>:<arm>` |
| Partition | `__flow_fork__:<group>` |
| Correlation id | the group |

Claims, `FLOW.STATS`, `FLOW.INFO` and lists of the source type never see a
fork, because a fork has its own type. This holds for every partition filter,
including `PARTITION ANY`. A claim with `FORK_GROUP <group> ARM <arm>` (native:
`fork_group`, `fork_arm`) claims only that arm: the server rewrites the claim's
type to the arm's type and its partition to the group's. Claimed forks carry
their partition, so complete, transition, retry and fail work as for any run.

The fork type runs under a copy of the source type's policy: retries, indexed
attributes, retention and governance. The copy is made when an arm is first
forked, and again if the source type's policy changed since.

Users cannot create runs in a fork partition or of a type containing `#fork:`.
A fork's worker may spawn children into the fork's partition.

## Options

| Option | Default | |
|---|---|---|
| `TO_EVENT` | required | The history event to fork from. |
| `GROUP` | required | 1-64 bytes of letters, digits, `.`, `_`, `-`. |
| `ARM` | required | 1-32 bytes, same characters. |
| `COUNT` | 1 | 1-100 forks. |
| `PARTITION` | | The source's partition key. |
| `EXPECTED_VERSION` | | Refuse unless the source is at this version. |
| `RUN_AT` | now | When the forks become due. |
| `TTL_MS` | 7 days | Bounds each fork's active life (`max_active_ms`) and how long it is kept once terminal. |
| `ATTRIBUTE k v` | | Merged over the event's attributes; `fork.*` names are reserved. |

The reply holds `ids`, `type`, `partition_key`, `group`, `arm`, `source_id` and
`event_id`.

## Retries and growth

Fork ids are derived from the source, group, arm and index, and the creates
are idempotent: retrying a fork creates nothing new, and a larger `COUNT` adds
the missing indexes. A fork of another event into ids that already exist is
refused; use another group or arm.

## What is refused

* an event outside the source's `history_max_events`, or not in its history;
* a claim event (state `running`): fork the event before the claim;
* a terminal event;
* a source that is itself a fork;
* an event whose values the source's retention already released.

## Reading and closing a group

`FLOW.FORK.GET <group>` returns each arm's type, its counts by state and its
runs (id, state, version, attempts, updated time). `FLOW.FORK.CANCEL <group>
[REASON r]` cancels every run of the group that is not terminal and returns the
cancelled ids, the number already terminal and any failures.

## Side effects

The engine only isolates what it stores. A worker that claims forks runs the
same code as a live worker, so it must keep its side effects out of the live
system: write to a sandbox, not to the live run's rows or files, and create any
children in the fork's partition.

## Replication

A fork is read on the node that serves the command (the source record, the
history entry after this node's history projector has written everything it
applied, and the values) and written as ordinary creates. No replicated command
changes, so forks need no feature level.
