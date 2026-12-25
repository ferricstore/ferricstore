defmodule FerricStore.API.Flow do
  @moduledoc false

  alias Ferricstore.Flow.Governance.Args

  defp default_ctx do
    FerricStore.Instance.get(:default)
  end

  @doc """
  Creates a durable Flow record.

  Required option: `:type`.
  Common options: `:state`, `:payload`, `:run_at_ms`, `:priority`, and
  `:max_active_ms`. The maximum active runtime is measured from creation and
  must be between `1` and `31_536_000_000` milliseconds. Use `:infinity` to
  opt one Flow out of a type-level maximum.
  When `:payload` is provided, Flow stores the value internally and returns a
  generated `:payload_ref`.
  """
  @spec flow_create(binary(), keyword()) :: {:ok, map()} | {:error, binary()}
  def flow_create(id, opts) when is_binary(id) and is_list(opts) do
    Ferricstore.Flow.UserValue.validate_opts!(opts)
    Ferricstore.Flow.create(default_ctx(), id, opts)
  end

  def flow_create(id, _opts) when not is_binary(id),
    do: {:error, "ERR flow id must be a non-empty string"}

  def flow_create(_id, _opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc """
  Stores a reusable Flow value and returns a `:ref` that can be passed as
  `:payload_ref` to Flow create/transition commands.
  """
  @spec flow_value_put(term(), keyword()) :: {:ok, map()} | {:error, binary()}
  def flow_value_put(value, opts \\ [])

  def flow_value_put(value, opts) when is_list(opts) do
    Ferricstore.Flow.UserValue.validate_value!(value, :value)
    Ferricstore.Flow.value_put(default_ctx(), value, opts)
  end

  def flow_value_put(_value, _opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc """
  Reads reusable Flow values by reference, preserving request order.
  """
  @spec flow_value_mget([binary()], keyword()) :: {:ok, [term()]} | {:error, binary()}
  def flow_value_mget(refs, opts \\ [])

  def flow_value_mget(refs, opts) when is_list(refs) and is_list(opts) do
    Ferricstore.Flow.value_mget(default_ctx(), refs, opts)
  end

  def flow_value_mget(_refs, opts) when not is_list(opts),
    do: {:error, "ERR flow opts must be a keyword list"}

  def flow_value_mget(_refs, _opts), do: {:error, "ERR flow refs must be a list"}

  @doc """
  Records an external Flow signal and optionally attaches named values or moves
  the Flow through a guarded state transition.
  """
  @spec flow_signal(binary(), keyword()) :: :ok | {:error, binary()}
  def flow_signal(id, opts) when is_binary(id) and is_list(opts) do
    Ferricstore.Flow.UserValue.validate_opts!(opts)
    Ferricstore.Flow.signal(default_ctx(), id, opts)
  end

  def flow_signal(id, _opts) when not is_binary(id),
    do: {:error, "ERR flow id must be a non-empty string"}

  def flow_signal(_id, _opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc """
  Creates a durable batch of Flow records.

  When `partition_key` is set, the batch is all-or-nothing because every item
  routes to the same shard. When `partition_key` is `nil`, each item must carry
  `:partition_key`; items are grouped by shard and each shard group is atomic.
  Required option: `:type`.
  """
  @spec flow_create_many(binary() | nil, list(), keyword()) :: {:ok, [map()]} | {:error, binary()}
  def flow_create_many(partition_key, items, opts \\ [])

  def flow_create_many(partition_key, items, opts) when is_list(items) and is_list(opts) do
    Ferricstore.Flow.UserValue.validate_opts!(opts)
    Ferricstore.Flow.UserValue.validate_items!(items)
    Ferricstore.Flow.create_many(default_ctx(), partition_key, items, opts)
  end

  def flow_create_many(_partition_key, _items, _opts),
    do: {:error, "ERR flow opts must be a keyword list"}

  @doc """
  Atomically creates child Flow records under `parent_id`.

  The command requires a single `partition_key`, so parent and children are
  coordinated by one shard. `wait: :none` advances the parent immediately to
  `exhaust_to.success`; `wait: :all` keeps the parent in `wait_state` until all
  direct children are terminal.
  """
  @spec flow_spawn_children(binary(), list(), keyword()) :: {:ok, map()} | {:error, binary()}
  def flow_spawn_children(parent_id, children, opts \\ [])

  def flow_spawn_children(parent_id, children, opts)
      when is_binary(parent_id) and is_list(children) and is_list(opts) do
    Ferricstore.Flow.UserValue.validate_opts!(opts)
    Ferricstore.Flow.UserValue.validate_items!(children)
    Ferricstore.Flow.spawn_children(default_ctx(), parent_id, children, opts)
  end

  def flow_spawn_children(parent_id, _children, _opts) when not is_binary(parent_id),
    do: {:error, "ERR flow id must be a non-empty string"}

  def flow_spawn_children(_parent_id, children, _opts) when not is_list(children),
    do: {:error, "ERR flow children must be a non-empty list"}

  def flow_spawn_children(_parent_id, _children, _opts),
    do: {:error, "ERR flow opts must be a keyword list"}

  @doc """
  Returns the latest Flow state record for `id`.

  By default this returns metadata and value references only. Pass `full: true`
  or `payload: true` to hydrate the current payload/result/error values from
  internal storage up to `:payload_max_bytes`, capped by the
  `:flow_payload_return_max_bytes` application limit (64 KiB by default). Larger values return
  `:payload_omitted`/`:result_omitted`/`:error_omitted` with the stored size.

  `:values` adds the named values: `true` for all of them, or a list of names.
  They come whole unless `:value_max_bytes` limits them. A value over the limit
  is left out of `:values`; its name is in `:value_omitted`, and its stored size
  in `:value_sizes`.

      FerricStore.flow_get("order-1", values: ["invoice"], value_max_bytes: 4_096)
      #=> {:ok, %{value_omitted: %{"invoice" => true}, value_sizes: %{"invoice" => 81_920}, ...}}
  """
  @spec flow_get(binary(), keyword()) :: {:ok, map() | nil} | {:error, binary()}
  def flow_get(id, opts \\ [])

  def flow_get(id, opts) when is_binary(id) and is_list(opts) do
    Ferricstore.Flow.get(default_ctx(), id, opts)
  end

  def flow_get(id, _opts) when not is_binary(id),
    do: {:error, "ERR flow id must be a non-empty string"}

  def flow_get(_id, _opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc """
  Executes an FQL1 query through the configured Flow query engine.

  Named parameters remain typed and are bound before routing or execution.
  """
  @spec flow_query(binary(), map()) :: {:ok, term()} | {:error, term()}
  def flow_query(query, params \\ %{})

  def flow_query(query, params) when is_binary(query) and is_map(params) do
    Ferricstore.Flow.Query.execute_reference(default_ctx(), "FQL1", query, params)
  end

  def flow_query(query, _params) when not is_binary(query),
    do: {:error, :invalid_query_text}

  def flow_query(_query, _params), do: {:error, :invalid_parameters}

  @doc """
  Stores retry/backpressure and lifecycle policy defaults for a Flow type.

  Updates patch the current policy by default, including nested state settings.
  Pass `replace: true` for a full replacement, or `expected_generation: n` for
  compare-and-swap. Successful set/get responses include the replicated,
  monotonic `:generation`.

  `:max_active_ms` is type-level and applies to newly created Flows. A create
  option overrides it for one Flow; `:infinity` disables the type default for
  that Flow. Command-local retry policy still wins over retry defaults.

  A stored policy that is corrupt (unreadable, or stored under another type)
  fails reads with `ERR flow policy is corrupt`. Once the cluster feature level
  is at least 1 (`FerricStore.raise_cluster_feature_level/1`), `replace: true`
  overwrites it with a policy built only from the given options, at a
  generation above any the type used before, and also replaces corrupt copies
  on other shards. Without `replace: true`, or before the level is raised, the
  set fails with `ERR corrupt flow policy high-water` as before.
  """
  @spec flow_policy_set(binary(), keyword()) :: {:ok, map()} | {:error, binary()}
  def flow_policy_set(type, opts) when is_binary(type) and is_list(opts) do
    Ferricstore.Flow.policy_set(default_ctx(), type, opts)
  end

  def flow_policy_set(type, _opts) when not is_binary(type),
    do: {:error, "ERR flow type must be a non-empty string"}

  def flow_policy_set(_type, _opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc """
  Returns effective retry/backpressure policy for a Flow type or state,
  including its replicated monotonic `:generation`.
  """
  @spec flow_policy_get(binary(), keyword()) :: {:ok, map()} | {:error, binary()}
  def flow_policy_get(type, opts \\ [])

  def flow_policy_get(type, opts) when is_binary(type) and is_list(opts) do
    Ferricstore.Flow.policy_get(default_ctx(), type, opts)
  end

  def flow_policy_get(type, _opts) when not is_binary(type),
    do: {:error, "ERR flow type must be a non-empty string"}

  def flow_policy_get(_type, _opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc """
  Claims due Flow records for a type.

  Required option: `:worker`.
  Common options: `:state`, `:lease_ms`, `:limit`, `:priority`, `:now_ms`.
  Claimed records include payload values by default using the same
  `:payload_max_bytes` cap as `flow_get/2`; pass `payload: false` to return only
  metadata and references. Payload fetch failures or missing payload refs do not
  roll back the claim.
  """
  @spec flow_claim_due(binary(), keyword()) :: {:ok, [map()]} | {:error, binary()}
  def flow_claim_due(type, opts) when is_binary(type) and is_list(opts) do
    Ferricstore.Flow.claim_due(default_ctx(), type, opts)
  end

  def flow_claim_due(type, _opts) when not is_binary(type),
    do: {:error, "ERR flow type must be a non-empty string"}

  def flow_claim_due(_type, _opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc """
  Reclaims expired running Flow leases for a type.

  This is equivalent to `flow_claim_due(type, state: "running", ...)` and keeps
  lease fencing/atomicity identical to normal claims.
  """
  @spec flow_reclaim(binary(), keyword()) :: {:ok, [map()]} | {:error, binary()}
  def flow_reclaim(type, opts) when is_binary(type) and is_list(opts) do
    Ferricstore.Flow.reclaim(default_ctx(), type, opts)
  end

  def flow_reclaim(type, _opts) when not is_binary(type),
    do: {:error, "ERR flow type must be a non-empty string"}

  def flow_reclaim(_type, _opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc "Extends a running Flow lease when `lease_token` and `fencing_token` match."
  @spec flow_extend_lease(binary(), binary(), keyword()) ::
          :ok | {:ok, map()} | {:error, binary()}
  def flow_extend_lease(id, lease_token, opts \\ [])

  def flow_extend_lease(id, lease_token, opts)
      when is_binary(id) and is_binary(lease_token) and is_list(opts) do
    Ferricstore.Flow.extend_lease(default_ctx(), id, lease_token, opts)
  end

  def flow_extend_lease(id, _lease_token, _opts) when not is_binary(id),
    do: {:error, "ERR flow id must be a non-empty string"}

  def flow_extend_lease(_id, lease_token, _opts) when not is_binary(lease_token),
    do: {:error, "ERR flow lease_token must be a string"}

  def flow_extend_lease(_id, _lease_token, _opts),
    do: {:error, "ERR flow opts must be a keyword list"}

  @doc "Completes a claimed Flow record when `lease_token` matches."
  @spec flow_complete(binary(), binary(), keyword()) :: {:ok, map()} | {:error, binary()}
  def flow_complete(id, lease_token, opts \\ [])

  def flow_complete(id, lease_token, opts)
      when is_binary(id) and is_binary(lease_token) and is_list(opts) do
    Ferricstore.Flow.UserValue.validate_opts!(opts)
    Ferricstore.Flow.complete(default_ctx(), id, lease_token, opts)
  end

  def flow_complete(id, _lease_token, _opts) when not is_binary(id),
    do: {:error, "ERR flow id must be a non-empty string"}

  def flow_complete(_id, lease_token, _opts) when not is_binary(lease_token),
    do: {:error, "ERR flow lease_token must be a string"}

  def flow_complete(_id, _lease_token, _opts),
    do: {:error, "ERR flow opts must be a keyword list"}

  @doc """
  Completes a batch of claimed Flow records.

  When `partition_key` is set, the batch is all-or-nothing because every item
  routes to the same shard. When `partition_key` is `nil`, each item must carry
  `:partition_key`; items are grouped by shard and each shard group is atomic.
  Each item must provide `:id`, `:lease_token`, and `:fencing_token`.
  """
  @spec flow_complete_many(binary() | nil, list(), keyword()) ::
          {:ok, [map()]} | {:error, binary()}
  def flow_complete_many(partition_key, items, opts \\ [])

  def flow_complete_many(partition_key, items, opts) when is_list(items) and is_list(opts) do
    Ferricstore.Flow.UserValue.validate_opts!(opts)
    Ferricstore.Flow.UserValue.validate_items!(items)
    Ferricstore.Flow.complete_many(default_ctx(), partition_key, items, opts)
  end

  def flow_complete_many(_partition_key, _items, _opts),
    do: {:error, "ERR flow opts must be a keyword list"}

  @doc """
  Runs deterministic in-process Flow step chains and completes them.

  This is for no-external-IO workflow segments where the states can be advanced
  durably inside one shard-local Raft apply. Each item may be an id, `%{id: id}`,
  or `%{id: id, partition_key: partition_key}`. Missing partitions use the same
  deterministic auto partitioning as normal Flow creation.
  """
  @spec flow_run_steps_many(list(), keyword()) :: :ok | {:ok, list()} | {:error, binary()}
  def flow_run_steps_many(items, opts \\ [])

  def flow_run_steps_many(items, opts) when is_list(items) and is_list(opts) do
    Ferricstore.Flow.UserValue.validate_opts!(opts)
    Ferricstore.Flow.UserValue.validate_items!(items)
    Ferricstore.Flow.run_steps_many(default_ctx(), items, opts)
  end

  def flow_run_steps_many(_items, _opts),
    do: {:error, "ERR flow opts must be a keyword list"}

  @doc "Moves a Flow record from one state to another, optionally guarded by a lease token."
  @spec flow_transition(binary(), binary(), binary(), keyword()) ::
          {:ok, map()} | {:error, binary()}
  def flow_transition(id, from_state, to_state, opts \\ [])

  def flow_transition(id, from_state, to_state, opts)
      when is_binary(id) and is_binary(from_state) and is_binary(to_state) and is_list(opts) do
    Ferricstore.Flow.UserValue.validate_opts!(opts)
    Ferricstore.Flow.transition(default_ctx(), id, from_state, to_state, opts)
  end

  def flow_transition(id, _from_state, _to_state, _opts) when not is_binary(id),
    do: {:error, "ERR flow id must be a non-empty string"}

  def flow_transition(_id, from_state, _to_state, _opts) when not is_binary(from_state),
    do: {:error, "ERR flow from must be a non-empty string"}

  def flow_transition(_id, _from_state, to_state, _opts) when not is_binary(to_state),
    do: {:error, "ERR flow to must be a non-empty string"}

  def flow_transition(_id, _from_state, _to_state, _opts),
    do: {:error, "ERR flow opts must be a keyword list"}

  @doc """
  Creates a durable Flow schedule.

  Supported schedule kinds:

    * `kind: :one_shot, at_ms: ts`
    * `kind: :delay, delay_ms: ms`
    * `kind: :interval, every_ms: ms, start_at_ms: ts`
    * `kind: :cron, cron: "*/5 * * * *", start_at_ms: ts`

  Cron is minute-granularity and defaults to UTC. Pass `timezone: "IANA/Zone"`
  for wall-clock cron matching with DST handling. Recurring schedules can also
  set `:overlap_policy` to `:allow`, `:skip`, `:queue_after_previous`, or
  `:fail_schedule`.

  Interval schedules use `catchup_policy: :fire_once` by default. If an
  interval is overdue by one or more complete periods, recovery creates one
  target, records the additional elapsed periods as coalesced, and sets
  `next_run_at_ms` to one full interval after the recovery time. This bounded
  calculation is constant-time and does not replay missed periods as a burst.
  Catch-up governs scheduler downtime; `:overlap_policy` separately governs
  what happens when the previously created target is still active.

  `:target` is a Flow create option list containing at least `:type`. Recurring
  targets reject a fixed `:id`; set `:id_prefix`, or omit it to use the
  schedule id as the generated target prefix. Keep schedule definitions small;
  large target values should be stored with `flow_value_put/2` and referenced
  with `:payload_ref` or `:value_refs`.

  Bounded catch-up applies only to intervals. An overdue cron schedule advances
  one matching occurrence per successful automatic fire.
  """
  @spec flow_schedule_create(binary(), keyword()) :: {:ok, map()} | {:error, binary()}
  def flow_schedule_create(id, opts) when is_binary(id) and is_list(opts) do
    Ferricstore.Flow.UserValue.validate_opts!(Keyword.get(opts, :target, []))

    Ferricstore.Flow.Schedule.create(default_ctx(), id, opts)
  end

  def flow_schedule_create(id, _opts) when not is_binary(id),
    do: {:error, "ERR flow schedule id must be a non-empty string"}

  def flow_schedule_create(_id, _opts),
    do: {:error, "ERR flow schedule opts must be a keyword list"}

  @doc """
  Returns a durable Flow schedule by id.

  The returned map includes the complete recurrence configuration. In
  particular, `:created_at_ms`, `:every_ms`, `:cron`, and
  `:overlap_retry_ms` are always present; fields that do not apply to the
  schedule kind are `nil`.
  """
  @spec flow_schedule_get(binary(), keyword()) :: {:ok, map() | nil} | {:error, binary()}
  def flow_schedule_get(id, opts \\ [])

  def flow_schedule_get(id, opts) when is_binary(id) and is_list(opts) do
    Ferricstore.Flow.Schedule.get(default_ctx(), id, opts)
  end

  def flow_schedule_get(id, _opts) when not is_binary(id),
    do: {:error, "ERR flow schedule id must be a non-empty string"}

  def flow_schedule_get(_id, _opts),
    do: {:error, "ERR flow schedule opts must be a keyword list"}

  @doc """
  Fires one active schedule immediately.

  This is intended for admin/debug/backfill flows. Pass `:fire_at_ms` to make a
  manual fire use a specific logical occurrence time; otherwise `:now_ms` is
  used.
  """
  @spec flow_schedule_fire(binary(), keyword()) :: {:ok, map()} | {:error, binary()}
  def flow_schedule_fire(id, opts \\ [])

  def flow_schedule_fire(id, opts) when is_binary(id) and is_list(opts) do
    Ferricstore.Flow.Schedule.fire(default_ctx(), id, opts)
  end

  def flow_schedule_fire(id, _opts) when not is_binary(id),
    do: {:error, "ERR flow schedule id must be a non-empty string"}

  def flow_schedule_fire(_id, _opts),
    do: {:error, "ERR flow schedule opts must be a keyword list"}

  @doc "Pauses an active durable Flow schedule."
  @spec flow_schedule_pause(binary(), keyword()) :: {:ok, map()} | {:error, binary()}
  def flow_schedule_pause(id, opts \\ [])

  def flow_schedule_pause(id, opts) when is_binary(id) and is_list(opts) do
    Ferricstore.Flow.Schedule.pause(default_ctx(), id, opts)
  end

  def flow_schedule_pause(id, _opts) when not is_binary(id),
    do: {:error, "ERR flow schedule id must be a non-empty string"}

  def flow_schedule_pause(_id, _opts),
    do: {:error, "ERR flow schedule opts must be a keyword list"}

  @doc "Resumes a paused durable Flow schedule."
  @spec flow_schedule_resume(binary(), keyword()) :: {:ok, map()} | {:error, binary()}
  def flow_schedule_resume(id, opts \\ [])

  def flow_schedule_resume(id, opts) when is_binary(id) and is_list(opts) do
    Ferricstore.Flow.Schedule.resume(default_ctx(), id, opts)
  end

  def flow_schedule_resume(id, _opts) when not is_binary(id),
    do: {:error, "ERR flow schedule id must be a non-empty string"}

  def flow_schedule_resume(_id, _opts),
    do: {:error, "ERR flow schedule opts must be a keyword list"}

  @doc """
  Lists durable Flow schedules.

  Results default to active schedules ordered by `{next_run_at_ms, id}`.
  Terminal schedules with no next run sort last. Pass `rev: true` to reverse
  the order and `state: :all` to include every schedule state. Supported
  filters are `:kind`, `:target_type`, `:timezone`, `:from_ms`, and `:to_ms`.
  `:count` defaults to 100 and is capped at 1,000.

  Listing scans the durable exact-type catalog in bounded pages, applies
  filters before retaining the requested top results, and hydrates only those
  retained records. It does not impose a total candidate ceiling.
  """
  @spec flow_schedule_list(keyword()) :: {:ok, [map()]} | {:error, binary()}
  def flow_schedule_list(opts \\ [])

  def flow_schedule_list(opts) when is_list(opts) do
    Ferricstore.Flow.Schedule.list(default_ctx(), opts)
  end

  def flow_schedule_list(_opts),
    do: {:error, "ERR flow schedule opts must be a keyword list"}

  @doc "Cancels a durable Flow schedule."
  @spec flow_schedule_delete(binary(), keyword()) :: :ok | {:error, binary()}
  def flow_schedule_delete(id, opts \\ [])

  def flow_schedule_delete(id, opts) when is_binary(id) and is_list(opts) do
    Ferricstore.Flow.Schedule.delete(default_ctx(), id, opts)
  end

  def flow_schedule_delete(id, _opts) when not is_binary(id),
    do: {:error, "ERR flow schedule id must be a non-empty string"}

  def flow_schedule_delete(_id, _opts),
    do: {:error, "ERR flow schedule opts must be a keyword list"}

  @doc false
  @spec flow_schedule_fire_due(keyword()) :: {:ok, map()} | {:error, binary()}
  def flow_schedule_fire_due(opts \\ [])

  def flow_schedule_fire_due(opts) when is_list(opts) do
    Ferricstore.Flow.Schedule.fire_due(default_ctx(), opts)
  end

  def flow_schedule_fire_due(_opts),
    do: {:error, "ERR flow schedule opts must be a keyword list"}

  @doc """
  Creates a Flow and immediately leases its first logical step to a worker.

  This is the "start execution now" primitive for step-style workflows. It
  creates the record in physical `"running"` state, stores `initial_state` as
  `:run_state`, and returns the fresh running record with `:lease_token` and
  `:fencing_token`.
  """
  @spec flow_start_and_claim(binary(), binary(), binary(), keyword()) ::
          {:ok, map()} | {:error, binary()}
  def flow_start_and_claim(id, type, initial_state, opts \\ [])

  def flow_start_and_claim(id, type, initial_state, opts)
      when is_binary(id) and is_binary(type) and is_binary(initial_state) and is_list(opts) do
    Ferricstore.Flow.UserValue.validate_opts!(opts)
    Ferricstore.Flow.start_and_claim(default_ctx(), id, type, initial_state, opts)
  end

  def flow_start_and_claim(id, _type, _initial_state, _opts) when not is_binary(id),
    do: {:error, "ERR flow id must be a non-empty string"}

  def flow_start_and_claim(_id, type, _initial_state, _opts) when not is_binary(type),
    do: {:error, "ERR flow type must be a non-empty string"}

  def flow_start_and_claim(_id, _type, initial_state, _opts)
      when not is_binary(initial_state),
      do: {:error, "ERR flow state must be a non-empty string"}

  def flow_start_and_claim(_id, _type, _initial_state, _opts),
    do: {:error, "ERR flow opts must be a keyword list"}

  @doc """
  Advances a claimed Flow to the next logical step and keeps execution leased
  to the same worker.

  Unlike `flow_transition/4`, this returns the fresh running Flow record because
  the caller needs the new `:lease_token` and `:fencing_token` for the next
  step. On handler failure, call `flow_retry/3` with that fresh lease instead.
  """
  @spec flow_step_continue(binary(), binary(), binary(), binary(), keyword()) ::
          {:ok, map()} | {:error, binary()}
  def flow_step_continue(id, lease_token, from_state, to_state, opts \\ [])

  def flow_step_continue(id, lease_token, from_state, to_state, opts)
      when is_binary(id) and is_binary(lease_token) and is_binary(from_state) and
             is_binary(to_state) and is_list(opts) do
    Ferricstore.Flow.UserValue.validate_opts!(opts)
    Ferricstore.Flow.step_continue(default_ctx(), id, lease_token, from_state, to_state, opts)
  end

  def flow_step_continue(id, _lease_token, _from_state, _to_state, _opts) when not is_binary(id),
    do: {:error, "ERR flow id must be a non-empty string"}

  def flow_step_continue(_id, lease_token, _from_state, _to_state, _opts)
      when not is_binary(lease_token),
      do: {:error, "ERR flow lease_token must be a string"}

  def flow_step_continue(_id, _lease_token, from_state, _to_state, _opts)
      when not is_binary(from_state),
      do: {:error, "ERR flow from must be a non-empty string"}

  def flow_step_continue(_id, _lease_token, _from_state, to_state, _opts)
      when not is_binary(to_state),
      do: {:error, "ERR flow to must be a non-empty string"}

  def flow_step_continue(_id, _lease_token, _from_state, _to_state, _opts),
    do: {:error, "ERR flow opts must be a keyword list"}

  @doc """
  Moves a batch of Flow records from one state to another.

  When `partition_key` is set, the batch is all-or-nothing because every item
  routes to the same shard. When `partition_key` is `nil`, each item must carry
  `:partition_key`; items are grouped by shard and each shard group is atomic.
  Each item must provide `:id` and `:fencing_token`; `:lease_token` is optional.
  """
  @spec flow_transition_many(binary() | nil, binary(), binary(), list(), keyword()) ::
          {:ok, [map()]} | {:error, binary()}
  def flow_transition_many(partition_key, from_state, to_state, items, opts \\ [])

  def flow_transition_many(partition_key, from_state, to_state, items, opts)
      when is_binary(from_state) and is_binary(to_state) and is_list(items) and is_list(opts) do
    Ferricstore.Flow.UserValue.validate_opts!(opts)
    Ferricstore.Flow.UserValue.validate_items!(items)

    Ferricstore.Flow.transition_many(
      default_ctx(),
      partition_key,
      from_state,
      to_state,
      items,
      opts
    )
  end

  def flow_transition_many(_partition_key, from_state, _to_state, _items, _opts)
      when not is_binary(from_state),
      do: {:error, "ERR flow from must be a non-empty string"}

  def flow_transition_many(_partition_key, _from_state, to_state, _items, _opts)
      when not is_binary(to_state),
      do: {:error, "ERR flow to must be a non-empty string"}

  def flow_transition_many(_partition_key, _from_state, _to_state, _items, _opts),
    do: {:error, "ERR flow opts must be a keyword list"}

  @doc """
  Clears a claim and reschedules a Flow record when `lease_token` matches.

  `:error` stores a retry error value. Optional `:payload` replaces the current
  payload; omitting `:payload` preserves the payload currently stored on the
  Flow record.
  """
  @spec flow_retry(binary(), binary(), keyword()) :: {:ok, map()} | {:error, binary()}
  def flow_retry(id, lease_token, opts)
      when is_binary(id) and is_binary(lease_token) and is_list(opts) do
    Ferricstore.Flow.UserValue.validate_opts!(opts)
    Ferricstore.Flow.retry(default_ctx(), id, lease_token, opts)
  end

  def flow_retry(id, _lease_token, _opts) when not is_binary(id),
    do: {:error, "ERR flow id must be a non-empty string"}

  def flow_retry(_id, lease_token, _opts) when not is_binary(lease_token),
    do: {:error, "ERR flow lease_token must be a string"}

  def flow_retry(_id, _lease_token, _opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc """
  Clears claims and reschedules a batch of Flow records.

  When `partition_key` is set, the batch is all-or-nothing because every item
  routes to the same shard. When `partition_key` is `nil`, each item must carry
  `:partition_key`; items are grouped by shard and each shard group is atomic.
  Each item must provide `:id`, `:lease_token`, and `:fencing_token`.
  """
  @spec flow_retry_many(binary() | nil, list(), keyword()) :: {:ok, [map()]} | {:error, binary()}
  def flow_retry_many(partition_key, items, opts \\ [])

  def flow_retry_many(partition_key, items, opts) when is_list(items) and is_list(opts) do
    Ferricstore.Flow.UserValue.validate_opts!(opts)
    Ferricstore.Flow.UserValue.validate_items!(items)
    Ferricstore.Flow.retry_many(default_ctx(), partition_key, items, opts)
  end

  def flow_retry_many(_partition_key, _items, _opts),
    do: {:error, "ERR flow opts must be a keyword list"}

  @doc "Fails a running Flow record when `lease_token` matches."
  @spec flow_fail(binary(), binary(), keyword()) :: {:ok, map()} | {:error, binary()}
  def flow_fail(id, lease_token, opts \\ [])

  def flow_fail(id, lease_token, opts)
      when is_binary(id) and is_binary(lease_token) and is_list(opts) do
    Ferricstore.Flow.UserValue.validate_opts!(opts)
    Ferricstore.Flow.fail(default_ctx(), id, lease_token, opts)
  end

  def flow_fail(id, _lease_token, _opts) when not is_binary(id),
    do: {:error, "ERR flow id must be a non-empty string"}

  def flow_fail(_id, lease_token, _opts) when not is_binary(lease_token),
    do: {:error, "ERR flow lease_token must be a string"}

  def flow_fail(_id, _lease_token, _opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc """
  Fails a batch of running Flow records.

  When `partition_key` is set, the batch is all-or-nothing because every item
  routes to the same shard. When `partition_key` is `nil`, each item must carry
  `:partition_key`; items are grouped by shard and each shard group is atomic.
  Each item must provide `:id`, `:lease_token`, and `:fencing_token`.
  """
  @spec flow_fail_many(binary() | nil, list(), keyword()) :: {:ok, [map()]} | {:error, binary()}
  def flow_fail_many(partition_key, items, opts \\ [])

  def flow_fail_many(partition_key, items, opts) when is_list(items) and is_list(opts) do
    Ferricstore.Flow.UserValue.validate_opts!(opts)
    Ferricstore.Flow.UserValue.validate_items!(items)
    Ferricstore.Flow.fail_many(default_ctx(), partition_key, items, opts)
  end

  def flow_fail_many(_partition_key, _items, _opts),
    do: {:error, "ERR flow opts must be a keyword list"}

  @doc "Cancels a Flow record, optionally guarded by a lease token."
  @spec flow_cancel(binary(), keyword()) :: {:ok, map()} | {:error, binary()}
  def flow_cancel(id, opts \\ [])

  def flow_cancel(id, opts) when is_binary(id) and is_list(opts) do
    Ferricstore.Flow.UserValue.validate_opts!(opts)
    Ferricstore.Flow.cancel(default_ctx(), id, opts)
  end

  def flow_cancel(id, _opts) when not is_binary(id),
    do: {:error, "ERR flow id must be a non-empty string"}

  def flow_cancel(_id, _opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc """
  Cancels a batch of Flow records.

  When `partition_key` is set, the batch is all-or-nothing because every item
  routes to the same shard. When `partition_key` is `nil`, each item must carry
  `:partition_key`; items are grouped by shard and each shard group is atomic.
  Each item must provide `:id` and `:fencing_token`; `:lease_token` is optional.
  """
  @spec flow_cancel_many(binary() | nil, list(), keyword()) :: {:ok, [map()]} | {:error, binary()}
  def flow_cancel_many(partition_key, items, opts \\ [])

  def flow_cancel_many(partition_key, items, opts) when is_list(items) and is_list(opts) do
    Ferricstore.Flow.UserValue.validate_opts!(opts)
    Ferricstore.Flow.UserValue.validate_items!(items)
    Ferricstore.Flow.cancel_many(default_ctx(), partition_key, items, opts)
  end

  def flow_cancel_many(_partition_key, _items, _opts),
    do: {:error, "ERR flow opts must be a keyword list"}

  @doc """
  Fails active Flows whose `max_active_ms` deadline elapsed, then removes
  expired terminal Flow state, history rows, and generated value payload keys.

  This is a bounded cleanup pass; pass `limit: n` to share a per-shard work
  budget between active timeouts and expired terminal cleanup. The result's
  `:active_timeouts` count reports Flows transitioned to `failed`. When
  `:more?` is true, pass the opaque `:continuation` token to the next call.
  """
  @spec flow_retention_cleanup(keyword()) :: {:ok, map()} | {:error, binary()}
  def flow_retention_cleanup(opts \\ [])

  def flow_retention_cleanup(opts) when is_list(opts) do
    Ferricstore.Flow.retention_cleanup(default_ctx(), opts)
  end

  def flow_retention_cleanup(_opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc """
  Finds Flows whose state record is gone while their registry marker stays,
  and with `dry_run: false` removes what they left behind.

  Retention starts from a Flow's state record, so a Flow that lost it keeps its
  registry marker, retention guard, type catalog entry and values for good.
  Such a Flow cannot be read back. The default dry run only lists them
  (`:orphans`, with the keys each one left). Purging needs cluster feature level
  3 (`raise_cluster_feature_level/1`), goes through Raft, and checks each Flow
  again on apply: one whose retention guard changed since it was found is left
  (`:skipped`). Pass `shards: [index]` to limit the pass.
  """
  @spec flow_purge_orphans(keyword()) :: {:ok, map()} | {:error, term()}
  def flow_purge_orphans(opts \\ [])

  def flow_purge_orphans(opts) when is_list(opts),
    do: Ferricstore.Flow.OrphanPurge.purge(default_ctx(), opts)

  def flow_purge_orphans(_opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc "Rewinds a Flow record to a previous history event without rewriting history."
  @spec flow_rewind(binary(), keyword()) :: {:ok, map()} | {:error, binary()}
  def flow_rewind(id, opts) when is_binary(id) and is_list(opts) do
    Ferricstore.Flow.rewind(default_ctx(), id, opts)
  end

  def flow_rewind(id, _opts) when not is_binary(id),
    do: {:error, "ERR flow id must be a non-empty string"}

  def flow_rewind(_id, _opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc """
  Copies a Flow as it stood at history event `:to_event` into `:count` isolated
  fork runs of `:group`'s `:arm`, leaving the source untouched.

  Forks have the type `<type>#fork:<group>:<arm>` and live in the partition
  `__flow_fork__:<group>`, so claims, stats and lists of the source type never
  see them. Claim them with `flow_claim_due(type, fork_group: group, fork_arm:
  arm, ...)`. Returns the fork ids, type and partition.
  """
  @spec flow_fork(binary(), keyword()) :: {:ok, map()} | {:error, binary()}
  def flow_fork(id, opts) when is_binary(id) and is_list(opts) do
    Ferricstore.Flow.fork(default_ctx(), id, opts)
  end

  def flow_fork(id, _opts) when not is_binary(id),
    do: {:error, "ERR flow id must be a non-empty string"}

  def flow_fork(_id, _opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc "Summarizes a fork group's runs by arm: type, counts by state and runs."
  @spec flow_fork_get(binary(), keyword()) :: {:ok, map()} | {:error, binary()}
  def flow_fork_get(group, opts \\ []), do: Ferricstore.Flow.fork_get(default_ctx(), group, opts)

  @doc "Cancels a fork group's runs that are not terminal."
  @spec flow_fork_cancel(binary(), keyword()) :: {:ok, map()} | {:error, binary()}
  def flow_fork_cancel(group, opts \\ []),
    do: Ferricstore.Flow.fork_cancel(default_ctx(), group, opts)

  @doc "Lists Flow records for `type` from the state index."
  @spec flow_list(binary(), keyword()) :: {:ok, [map()]} | {:error, binary()}
  def flow_list(type, opts \\ [])

  def flow_list(type, opts) when is_binary(type) and is_list(opts) do
    Ferricstore.Flow.list(default_ctx(), type, opts)
  end

  def flow_list(type, _opts) when not is_binary(type),
    do: {:error, "ERR flow type must be a non-empty string"}

  def flow_list(_type, _opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc """
  Searches Flow records by policy-indexed attributes across optional `:type` and `:state` filters.

  Broad search uses the projected indexes configured by `flow_policy_set/2` `:indexed_attributes`.
  When `:type` is supplied, every queried attribute key must be indexed by that type policy or the
  call fails clearly. Use `flow_list/2` with a concrete type/state when you want to filter by normal
  non-indexed attributes.

  Changing `:indexed_attributes` is future-only for broad indexes: newly created or later-updated
  records receive the new broad indexes. Existing records remain exact-queryable by `flow_list/2`
  until a future explicit reprojection/reindex command is added.
  """
  @spec flow_search(keyword()) :: {:ok, [map()]} | {:error, binary()}
  def flow_search(opts \\ [])

  def flow_search(opts) when is_list(opts) do
    Ferricstore.Flow.search(default_ctx(), opts)
  end

  def flow_search(_opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc "Lists policy-indexed Flow attribute keys for `type` and `:state`."
  @spec flow_attributes(binary(), keyword()) :: {:ok, [map()]} | {:error, binary()}
  def flow_attributes(type, opts \\ [])

  def flow_attributes(type, opts) when is_binary(type) and is_list(opts) do
    Ferricstore.Flow.attributes(default_ctx(), type, opts)
  end

  def flow_attributes(type, _opts) when not is_binary(type),
    do: {:error, "ERR flow type must be a non-empty string"}

  def flow_attributes(_type, _opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc "Lists top projected values for a policy-indexed Flow attribute."
  @spec flow_attribute_values(binary(), binary(), keyword()) ::
          {:ok, [map()]} | {:error, binary()}
  def flow_attribute_values(type, attr_name, opts \\ [])

  def flow_attribute_values(type, attr_name, opts) when is_binary(type) and is_list(opts) do
    Ferricstore.Flow.attribute_values(default_ctx(), type, attr_name, opts)
  end

  def flow_attribute_values(type, _attr_name, _opts) when not is_binary(type),
    do: {:error, "ERR flow type must be a non-empty string"}

  def flow_attribute_values(_type, _attr_name, _opts),
    do: {:error, "ERR flow opts must be a keyword list"}

  @doc "Reserves a governed side effect for the current leased Flow worker."
  @spec flow_effect_reserve(binary(), binary(), binary(), keyword()) ::
          {:ok, map()} | {:error, binary() | map()}
  def flow_effect_reserve(id, effect_key, effect_type, opts \\ [])

  def flow_effect_reserve(id, effect_key, effect_type, opts)
      when is_binary(id) and is_binary(effect_key) and is_binary(effect_type) and is_list(opts) do
    Ferricstore.Flow.effect_reserve(default_ctx(), id, effect_key, effect_type, opts)
  end

  def flow_effect_reserve(id, effect_key, effect_type, _opts),
    do:
      Args.error("effect", [
        {:id, id, :string},
        {:effect_key, effect_key, :string},
        {:effect_type, effect_type, :string}
      ])

  @doc "Marks a governed side effect as confirmed."
  @spec flow_effect_confirm(binary(), binary(), keyword()) ::
          {:ok, map()} | {:error, binary() | map()}
  def flow_effect_confirm(id, effect_key, opts \\ [])

  def flow_effect_confirm(id, effect_key, opts)
      when is_binary(id) and is_binary(effect_key) and is_list(opts) do
    Ferricstore.Flow.effect_confirm(default_ctx(), id, effect_key, opts)
  end

  def flow_effect_confirm(id, effect_key, _opts),
    do: Args.error("effect", [{:id, id, :string}, {:effect_key, effect_key, :string}])

  @doc "Marks a governed side effect as failed."
  @spec flow_effect_fail(binary(), binary(), keyword()) ::
          {:ok, map()} | {:error, binary() | map()}
  def flow_effect_fail(id, effect_key, opts \\ [])

  def flow_effect_fail(id, effect_key, opts)
      when is_binary(id) and is_binary(effect_key) and is_list(opts) do
    Ferricstore.Flow.effect_fail(default_ctx(), id, effect_key, opts)
  end

  def flow_effect_fail(id, effect_key, _opts),
    do: Args.error("effect", [{:id, id, :string}, {:effect_key, effect_key, :string}])

  @doc "Marks a governed side effect as compensated."
  @spec flow_effect_compensate(binary(), binary(), keyword()) ::
          {:ok, map()} | {:error, binary() | map()}
  def flow_effect_compensate(id, effect_key, opts \\ [])

  def flow_effect_compensate(id, effect_key, opts)
      when is_binary(id) and is_binary(effect_key) and is_list(opts) do
    Ferricstore.Flow.effect_compensate(default_ctx(), id, effect_key, opts)
  end

  def flow_effect_compensate(id, effect_key, _opts),
    do: Args.error("effect", [{:id, id, :string}, {:effect_key, effect_key, :string}])

  @doc "Fetches a governed side-effect record."
  @spec flow_effect_get(binary(), binary(), keyword()) :: {:ok, map() | nil} | {:error, binary()}
  def flow_effect_get(id, effect_key, opts \\ [])

  def flow_effect_get(id, effect_key, opts)
      when is_binary(id) and is_binary(effect_key) and is_list(opts) do
    Ferricstore.Flow.effect_get(default_ctx(), id, effect_key, opts)
  end

  def flow_effect_get(id, effect_key, _opts),
    do: Args.error("effect", [{:id, id, :string}, {:effect_key, effect_key, :string}])

  @doc "Returns per-flow governance ledger events."
  @spec flow_governance_ledger(binary(), keyword()) :: {:ok, [map()]} | {:error, binary()}
  def flow_governance_ledger(id, opts \\ [])

  def flow_governance_ledger(id, opts) when is_binary(id) and is_list(opts) do
    Ferricstore.Flow.governance_ledger(default_ctx(), id, opts)
  end

  def flow_governance_ledger(id, _opts),
    do: Args.error("governance ledger", [{:id, id, :string}])

  @doc "Creates a durable Flow approval request."
  @spec flow_approval_request(binary(), keyword()) :: {:ok, map()} | {:error, binary() | map()}
  def flow_approval_request(id, opts \\ [])

  def flow_approval_request(id, opts) when is_binary(id) and is_list(opts) do
    Ferricstore.Flow.approval_request(default_ctx(), id, opts)
  end

  def flow_approval_request(id, _opts),
    do: Args.error("approval", [{:id, id, :non_empty_string}])

  @doc "Approves a durable Flow approval request."
  @spec flow_approval_approve(binary(), keyword()) :: {:ok, map()} | {:error, binary() | map()}
  def flow_approval_approve(id, opts \\ [])

  def flow_approval_approve(id, opts) when is_binary(id) and is_list(opts) do
    Ferricstore.Flow.approval_approve(default_ctx(), id, opts)
  end

  def flow_approval_approve(id, _opts),
    do: Args.error("approval", [{:id, id, :non_empty_string}])

  @doc "Rejects a durable Flow approval request."
  @spec flow_approval_reject(binary(), keyword()) :: {:ok, map()} | {:error, binary() | map()}
  def flow_approval_reject(id, opts \\ [])

  def flow_approval_reject(id, opts) when is_binary(id) and is_list(opts) do
    Ferricstore.Flow.approval_reject(default_ctx(), id, opts)
  end

  def flow_approval_reject(id, _opts),
    do: Args.error("approval", [{:id, id, :non_empty_string}])

  @doc "Fetches a durable Flow approval request."
  @spec flow_approval_get(binary(), keyword()) :: {:ok, map() | nil} | {:error, binary()}
  def flow_approval_get(id, opts \\ [])

  def flow_approval_get(id, opts) when is_binary(id) and is_list(opts) do
    Ferricstore.Flow.approval_get(default_ctx(), id, opts)
  end

  def flow_approval_get(id, _opts),
    do: Args.error("approval", [{:id, id, :non_empty_string}])

  @doc "Lists durable Flow approval requests for dashboard/admin use."
  @spec flow_approval_list(keyword()) :: {:ok, [map()]} | {:error, binary()}
  def flow_approval_list(opts \\ [])

  def flow_approval_list(opts) when is_list(opts) do
    Ferricstore.Flow.approval_list(default_ctx(), opts)
  end

  def flow_approval_list(_opts),
    do: {:error, "ERR flow approval opts must be a keyword list"}

  @doc "Returns a bounded governance overview for approvals, budgets, limits, and circuits."
  @spec flow_governance_overview(keyword()) :: {:ok, map()} | {:error, binary()}
  def flow_governance_overview(opts \\ [])

  def flow_governance_overview(opts) when is_list(opts) do
    Ferricstore.Flow.governance_overview(default_ctx(), opts)
  end

  def flow_governance_overview(_opts),
    do: {:error, "ERR flow governance opts must be a keyword list"}

  @doc "Opens a durable Flow governance circuit."
  @spec flow_circuit_open(binary(), keyword()) :: {:ok, map()} | {:error, binary()}
  def flow_circuit_open(scope, opts \\ [])

  def flow_circuit_open(scope, opts) when is_binary(scope) and is_list(opts) do
    Ferricstore.Flow.circuit_open(default_ctx(), scope, opts)
  end

  def flow_circuit_open(scope, _opts),
    do: Args.error("circuit", [{:scope, scope, :non_empty_string}])

  @doc "Closes a durable Flow governance circuit."
  @spec flow_circuit_close(binary(), keyword()) :: {:ok, map()} | {:error, binary()}
  def flow_circuit_close(scope, opts \\ [])

  def flow_circuit_close(scope, opts) when is_binary(scope) and is_list(opts) do
    Ferricstore.Flow.circuit_close(default_ctx(), scope, opts)
  end

  def flow_circuit_close(scope, _opts),
    do: Args.error("circuit", [{:scope, scope, :non_empty_string}])

  @doc "Fetches a durable Flow governance circuit."
  @spec flow_circuit_get(binary(), keyword()) :: {:ok, map() | nil} | {:error, binary()}
  def flow_circuit_get(scope, opts \\ [])

  def flow_circuit_get(scope, opts) when is_binary(scope) and is_list(opts) do
    Ferricstore.Flow.circuit_get(default_ctx(), scope, opts)
  end

  def flow_circuit_get(scope, _opts),
    do: Args.error("circuit", [{:scope, scope, :non_empty_string}])

  @doc "Lists durable Flow governance circuits for dashboard/admin use."
  @spec flow_circuit_list(keyword()) :: {:ok, [map()]} | {:error, binary()}
  def flow_circuit_list(opts \\ [])

  def flow_circuit_list(opts) when is_list(opts) do
    Ferricstore.Flow.circuit_list(default_ctx(), opts)
  end

  def flow_circuit_list(_opts),
    do: {:error, "ERR flow circuit opts must be a keyword list"}

  @doc "Reserves units from a durable Flow governance budget."
  @spec flow_budget_reserve(binary(), pos_integer(), keyword()) ::
          {:ok, map()} | {:error, binary() | map()}
  def flow_budget_reserve(scope, amount, opts \\ [])

  def flow_budget_reserve(scope, amount, opts)
      when is_binary(scope) and is_integer(amount) and is_list(opts) do
    Ferricstore.Flow.budget_reserve(default_ctx(), scope, amount, opts)
  end

  def flow_budget_reserve(scope, amount, _opts),
    do:
      Args.error("budget", [
        {:scope, scope, :non_empty_string},
        {:amount, amount, :positive_integer}
      ])

  @doc "Commits actual usage for a prior durable Flow governance budget reservation."
  @spec flow_budget_commit(binary(), binary(), non_neg_integer(), keyword()) ::
          {:ok, map()} | {:error, binary() | map()}
  def flow_budget_commit(scope, reservation_id, actual_amount, opts \\ [])

  def flow_budget_commit(scope, reservation_id, actual_amount, opts)
      when is_binary(scope) and is_binary(reservation_id) and is_integer(actual_amount) and
             is_list(opts) do
    Ferricstore.Flow.budget_commit(default_ctx(), scope, reservation_id, actual_amount, opts)
  end

  def flow_budget_commit(scope, reservation_id, actual_amount, _opts),
    do:
      Args.error("budget commit", [
        {:scope, scope, :non_empty_string},
        {:reservation_id, reservation_id, :non_empty_string},
        {:actual_amount, actual_amount, :non_negative_integer}
      ])

  @doc "Releases an unused durable Flow governance budget reservation."
  @spec flow_budget_release(binary(), binary(), keyword()) ::
          {:ok, map()} | {:error, binary() | map()}
  def flow_budget_release(scope, reservation_id, opts \\ [])

  def flow_budget_release(scope, reservation_id, opts)
      when is_binary(scope) and is_binary(reservation_id) and is_list(opts) do
    Ferricstore.Flow.budget_release(default_ctx(), scope, reservation_id, opts)
  end

  def flow_budget_release(scope, reservation_id, _opts),
    do:
      Args.error("budget release", [
        {:scope, scope, :non_empty_string},
        {:reservation_id, reservation_id, :non_empty_string}
      ])

  @doc "Fetches a durable Flow governance budget."
  @spec flow_budget_get(binary(), keyword()) :: {:ok, map() | nil} | {:error, binary()}
  def flow_budget_get(scope, opts \\ [])

  def flow_budget_get(scope, opts) when is_binary(scope) and is_list(opts) do
    Ferricstore.Flow.budget_get(default_ctx(), scope, opts)
  end

  def flow_budget_get(scope, _opts),
    do: Args.error("budget", [{:scope, scope, :non_empty_string}])

  @doc "Lists durable Flow governance budgets for dashboard/admin use."
  @spec flow_budget_list(keyword()) :: {:ok, [map()]} | {:error, binary()}
  def flow_budget_list(opts \\ [])

  def flow_budget_list(opts) when is_list(opts) do
    Ferricstore.Flow.budget_list(default_ctx(), opts)
  end

  def flow_budget_list(_opts),
    do: {:error, "ERR flow budget opts must be a keyword list"}

  @doc "Leases credits from a durable Flow governance limit."
  @spec flow_limit_lease(binary(), keyword()) :: {:ok, map()} | {:error, binary() | map()}
  def flow_limit_lease(scope, opts \\ [])

  def flow_limit_lease(scope, opts) when is_binary(scope) and is_list(opts) do
    Ferricstore.Flow.limit_lease(default_ctx(), scope, opts)
  end

  def flow_limit_lease(scope, _opts),
    do: Args.error("limit", [{:scope, scope, :non_empty_string}])

  @doc """
  Spends credits from a durable Flow governance limit lease.

  An unknown write outcome returns `FLOW_LIMIT_SPEND_UNKNOWN_OUTCOME` with the
  exact reservation IDs. Release those IDs before retrying the spend.
  """
  @spec flow_limit_spend(binary(), keyword()) :: {:ok, map()} | {:error, binary() | map()}
  def flow_limit_spend(scope, opts \\ [])

  def flow_limit_spend(scope, opts) when is_binary(scope) and is_list(opts) do
    Ferricstore.Flow.limit_spend(default_ctx(), scope, opts)
  end

  def flow_limit_spend(scope, _opts),
    do: Args.error("limit", [{:scope, scope, :non_empty_string}])

  @doc "Releases the exact reservation IDs from a durable Flow governance limit lease."
  @spec flow_limit_release(binary(), keyword()) :: {:ok, map()} | {:error, binary()}
  def flow_limit_release(scope, opts \\ [])

  def flow_limit_release(scope, opts) when is_binary(scope) and is_list(opts) do
    Ferricstore.Flow.limit_release(default_ctx(), scope, opts)
  end

  def flow_limit_release(scope, _opts),
    do: Args.error("limit", [{:scope, scope, :non_empty_string}])

  @doc "Fetches a durable Flow governance limit."
  @spec flow_limit_get(binary(), keyword()) :: {:ok, map() | nil} | {:error, binary()}
  def flow_limit_get(scope, opts \\ [])

  def flow_limit_get(scope, opts) when is_binary(scope) and is_list(opts) do
    Ferricstore.Flow.limit_get(default_ctx(), scope, opts)
  end

  def flow_limit_get(scope, _opts),
    do: Args.error("limit", [{:scope, scope, :non_empty_string}])

  @doc "Lists durable Flow governance limits for dashboard/admin use."
  @spec flow_limit_list(keyword()) :: {:ok, [map()]} | {:error, binary()}
  def flow_limit_list(opts \\ [])

  def flow_limit_list(opts) when is_list(opts) do
    Ferricstore.Flow.limit_list(default_ctx(), opts)
  end

  def flow_limit_list(_opts),
    do: {:error, "ERR flow limit opts must be a keyword list"}

  @doc "Returns bounded Flow stats for `type`, `:state`, and optional `:attributes` filters."
  @spec flow_stats(binary(), keyword()) :: {:ok, map()} | {:error, binary()}
  def flow_stats(type, opts \\ [])

  def flow_stats(type, opts) when is_binary(type) and is_list(opts) do
    Ferricstore.Flow.stats(default_ctx(), type, opts)
  end

  def flow_stats(type, _opts) when not is_binary(type),
    do: {:error, "ERR flow type must be a non-empty string"}

  def flow_stats(_type, _opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc "Lists terminal Flow records for `type`, optionally bounded by terminal update time."
  @spec flow_terminals(binary(), keyword()) :: {:ok, [map()]} | {:error, binary()}
  def flow_terminals(type, opts \\ [])

  def flow_terminals(type, opts) when is_binary(type) and is_list(opts) do
    Ferricstore.Flow.terminals(default_ctx(), type, opts)
  end

  def flow_terminals(type, _opts) when not is_binary(type),
    do: {:error, "ERR flow type must be a non-empty string"}

  def flow_terminals(_type, _opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc "Lists failed Flow records for `type`, optionally bounded by terminal update time."
  @spec flow_failures(binary(), keyword()) :: {:ok, [map()]} | {:error, binary()}
  def flow_failures(type, opts \\ [])

  def flow_failures(type, opts) when is_binary(type) and is_list(opts) do
    Ferricstore.Flow.failures(default_ctx(), type, opts)
  end

  def flow_failures(type, _opts) when not is_binary(type),
    do: {:error, "ERR flow type must be a non-empty string"}

  def flow_failures(_type, _opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc "Lists Flow records by parent flow id."
  @spec flow_by_parent(binary(), keyword()) :: {:ok, [map()]} | {:error, binary()}
  def flow_by_parent(parent_flow_id, opts \\ [])

  def flow_by_parent(parent_flow_id, opts) when is_binary(parent_flow_id) and is_list(opts) do
    Ferricstore.Flow.by_parent(default_ctx(), parent_flow_id, opts)
  end

  def flow_by_parent(parent_flow_id, _opts) when not is_binary(parent_flow_id),
    do: {:error, "ERR flow parent_flow_id must be a non-empty string"}

  def flow_by_parent(_parent_flow_id, _opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc "Lists Flow records by root flow id, including the root record when present."
  @spec flow_by_root(binary(), keyword()) :: {:ok, [map()]} | {:error, binary()}
  def flow_by_root(root_flow_id, opts \\ [])

  def flow_by_root(root_flow_id, opts) when is_binary(root_flow_id) and is_list(opts) do
    Ferricstore.Flow.by_root(default_ctx(), root_flow_id, opts)
  end

  def flow_by_root(root_flow_id, _opts) when not is_binary(root_flow_id),
    do: {:error, "ERR flow root_flow_id must be a non-empty string"}

  def flow_by_root(_root_flow_id, _opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc "Lists Flow records by correlation id."
  @spec flow_by_correlation(binary(), keyword()) :: {:ok, [map()]} | {:error, binary()}
  def flow_by_correlation(correlation_id, opts \\ [])

  def flow_by_correlation(correlation_id, opts)
      when is_binary(correlation_id) and is_list(opts) do
    Ferricstore.Flow.by_correlation(default_ctx(), correlation_id, opts)
  end

  def flow_by_correlation(correlation_id, _opts) when not is_binary(correlation_id),
    do: {:error, "ERR flow correlation_id must be a non-empty string"}

  def flow_by_correlation(_correlation_id, _opts),
    do: {:error, "ERR flow opts must be a keyword list"}

  @doc "Returns Flow index counters for `type`."
  @spec flow_info(binary(), keyword()) :: {:ok, map()} | {:error, binary()}
  def flow_info(type, opts \\ [])

  def flow_info(type, opts) when is_binary(type) and is_list(opts) do
    Ferricstore.Flow.info(default_ctx(), type, opts)
  end

  def flow_info(type, _opts) when not is_binary(type),
    do: {:error, "ERR flow type must be a non-empty string"}

  def flow_info(_type, _opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc "Lists running Flow records with expired lease deadlines."
  @spec flow_stuck(binary(), keyword()) :: {:ok, [map()]} | {:error, binary()}
  def flow_stuck(type, opts \\ [])

  def flow_stuck(type, opts) when is_binary(type) and is_list(opts) do
    Ferricstore.Flow.stuck(default_ctx(), type, opts)
  end

  def flow_stuck(type, _opts) when not is_binary(type),
    do: {:error, "ERR flow type must be a non-empty string"}

  def flow_stuck(_type, _opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc """
  Returns Flow history events for `id`.

  Default reads include history projected into LMDB. Hot history is only a
  short-lived keydir cache while projection catches up.
  When async history is enabled, reads flush the async projection by default.
  Pass `consistent_projection: false` to allow briefly stale history reads.

  History caps are set when the Flow is created. Defaults are
  `history_hot_max_events: 0` and `history_max_events: 100000`; hard caps are
  `10000` hot events and `1000000` total durable events.
  """
  @spec flow_history(binary(), keyword()) :: {:ok, [{binary(), map()}]} | {:error, binary()}
  def flow_history(id, opts \\ [])

  def flow_history(id, opts) when is_binary(id) and is_list(opts) do
    Ferricstore.Flow.history(default_ctx(), id, opts)
  end

  def flow_history(id, _opts) when not is_binary(id),
    do: {:error, "ERR flow id must be a non-empty string"}

  def flow_history(_id, _opts), do: {:error, "ERR flow opts must be a keyword list"}
end
