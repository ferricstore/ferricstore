defmodule Ferricstore.Flow do
  @moduledoc false

  alias Ferricstore.CommandTime
  alias Ferricstore.Cluster.Relay
  alias Ferricstore.Flow.ClaimWaiters
  alias Ferricstore.Flow.Codec
  alias Ferricstore.Flow.PayloadReturn
  alias Ferricstore.Flow.RecordProjection
  alias Ferricstore.Flow.ScopeBinding
  alias Ferricstore.Flow.Telemetry, as: FlowTelemetry
  alias Ferricstore.Store.Router

  @default_priority 0
  @claim_waiter_min_wake_budget_per_ready_bucket 8

  def create(ctx, id, opts) when is_binary(id) and is_list(opts) do
    started = flow_start_time()

    result =
      with {:ok, attrs} <- Ferricstore.Flow.MutationAttrs.create_attrs(id, opts),
           {:ok, attrs} <- ScopeBinding.bind_mutation(ctx, :create, attrs) do
        ctx
        |> Router.flow_create(attrs)
        |> maybe_notify_claim_waiters(attrs, :state)
      end

    FlowTelemetry.observe(:create, started, result, %{
      flow_id: id,
      flow_type: Keyword.get(opts, :type),
      _count: 1
    })
  end

  @doc false
  def create_internal(ctx, id, opts) when is_binary(id) and is_list(opts) do
    create(ctx, id, Ferricstore.Flow.Internal.put(opts))
  end

  def start_and_claim(ctx, id, type, initial_state, opts)
      when is_binary(id) and is_binary(type) and is_binary(initial_state) and is_list(opts) do
    started = flow_start_time()

    result =
      with {:ok, return_mode} <- start_and_claim_return_mode(opts),
           {:ok, attrs} <-
             Ferricstore.Flow.MutationAttrs.start_and_claim_attrs(
               id,
               type,
               initial_state,
               opts
             ),
           {:ok, attrs} <- ScopeBinding.bind_mutation(ctx, :start_and_claim, attrs) do
        Router.flow_start_and_claim(ctx, attrs)
        |> maybe_return_start_and_claim(ctx, return_mode)
      end

    FlowTelemetry.observe(:start_and_claim, started, result, %{
      flow_id: id,
      flow_type: type,
      from_state: initial_state,
      _count: 1
    })
  end

  def start_and_claim(_ctx, _id, _type, _initial_state, _opts),
    do: {:error, "ERR flow opts must be a keyword list"}

  @doc false
  def run_steps_many(_ctx, [], _opts), do: :ok

  def run_steps_many(ctx, items, opts) when is_list(items) and is_list(opts) do
    started = flow_start_time()

    result =
      with {:ok, attrs_list} <- run_steps_many_attrs(items, opts),
           {:ok, attrs_list} <- ScopeBinding.bind_mutations(ctx, :run_steps_many, attrs_list) do
        Router.flow_run_steps_many(ctx, attrs_list)
      end

    FlowTelemetry.observe(:run_steps_many, started, result, %{
      flow_id: nil,
      flow_type: Keyword.get(opts, :type),
      _count: length(items)
    })
  end

  def run_steps_many(_ctx, _items, _opts),
    do: {:error, "ERR flow run_steps_many opts must be a keyword list"}

  defp run_steps_many_attrs(items, opts) do
    with :ok <- Ferricstore.Flow.MutationAttrs.validate_many_item_count(items),
         {:ok, type} <- run_steps_many_type(opts),
         {:ok, worker} <- run_steps_many_worker(opts),
         {:ok, states} <- run_steps_many_states(opts, length(items)),
         {:ok, lease_ms} <- run_steps_many_pos_integer(opts, :lease_ms, 30_000),
         {:ok, now_ms} <- run_steps_many_now_ms(opts) do
      base_start_opts =
        [
          worker: worker,
          lease_ms: lease_ms,
          now_ms: now_ms
        ]
        |> run_steps_many_maybe_put(:payload, Keyword.get(opts, :payload))
        |> run_steps_many_maybe_put(:retention_ttl_ms, Keyword.get(opts, :retention_ttl_ms))

      result = Keyword.get(opts, :result)
      step_count = length(states)
      final_run_state = List.last(states)

      items
      |> Enum.reduce_while({:ok, []}, fn item, {:ok, acc} ->
        with {:ok, id, partition_key} <- run_steps_many_item(item),
             start_opts <- Keyword.put(base_start_opts, :partition_key, partition_key),
             {:ok, attrs} <-
               Ferricstore.Flow.MutationAttrs.start_and_claim_attrs(
                 id,
                 type,
                 hd(states),
                 start_opts
               ) do
          attrs =
            attrs
            |> Map.put(:step_states, states)
            |> Map.put(:step_count, step_count)
            |> Map.put(:final_run_state, final_run_state)
            |> Map.put(:step_now_ms, now_ms)
            |> run_steps_many_maybe_put_attr(:result, result)

          {:cont, {:ok, [attrs | acc]}}
        else
          {:error, _reason} = error -> {:halt, error}
        end
      end)
      |> case do
        {:ok, attrs_list} -> {:ok, Enum.reverse(attrs_list)}
        {:error, _reason} = error -> error
      end
    end
  end

  defp run_steps_many_item(%{id: id} = item) when is_binary(id) and id != "" do
    partition_key = Map.get(item, :partition_key) || Ferricstore.Flow.Keys.auto_partition_key(id)
    {:ok, id, partition_key}
  end

  defp run_steps_many_item(%{"id" => id} = item) when is_binary(id) and id != "" do
    partition_key = Map.get(item, "partition_key") || Ferricstore.Flow.Keys.auto_partition_key(id)
    {:ok, id, partition_key}
  end

  defp run_steps_many_item(id) when is_binary(id) and id != "" do
    {:ok, id, Ferricstore.Flow.Keys.auto_partition_key(id)}
  end

  defp run_steps_many_item(_item), do: {:error, "ERR flow id must be a non-empty string"}

  defp run_steps_many_type(opts) do
    case Keyword.fetch(opts, :type) do
      {:ok, type} when is_binary(type) and type != "" -> {:ok, type}
      _ -> {:error, "ERR flow type must be a non-empty string"}
    end
  end

  defp run_steps_many_worker(opts) do
    case Keyword.fetch(opts, :worker) do
      {:ok, worker} when is_binary(worker) and worker != "" ->
        with :ok <- Ferricstore.Flow.MutationAttrs.validate_new_worker(worker, opts),
             do: {:ok, worker}

      _ ->
        {:error, "ERR flow worker must be a non-empty string"}
    end
  end

  defp run_steps_many_states(opts, item_count) do
    cond do
      is_list(Keyword.get(opts, :states)) ->
        states = Keyword.fetch!(opts, :states)

        with [_ | _] <- states,
             :ok <- validate_run_steps_many_work(item_count, length(states)),
             true <- Enum.all?(states, &(is_binary(&1) and &1 != "")) do
          {:ok, states}
        else
          [] -> {:error, "ERR flow states must be a non-empty list of strings"}
          false -> {:error, "ERR flow states must be a non-empty list of strings"}
          {:error, _reason} = error -> error
        end

      true ->
        with {:ok, steps} <- run_steps_many_pos_integer(opts, :steps, 1),
             :ok <- validate_run_steps_many_work(item_count, steps) do
          {:ok, Enum.map(1..steps, &("step_" <> Integer.to_string(&1)))}
        end
    end
  end

  defp run_steps_many_now_ms(opts) do
    case Keyword.fetch(opts, :now_ms) do
      {:ok, now_ms} when is_integer(now_ms) and now_ms >= 0 -> {:ok, now_ms}
      :error -> {:ok, now_ms()}
      _ -> {:error, "ERR flow now_ms must be a non-negative integer"}
    end
  end

  defp validate_run_steps_many_work(item_count, step_count) do
    max = Ferricstore.Flow.MutationAttrs.flow_max_batch_items()

    if item_count <= div(max, step_count) do
      :ok
    else
      {:error, "ERR flow run step operation count exceeds maximum #{max}"}
    end
  end

  defp run_steps_many_pos_integer(opts, key, default) do
    case Keyword.fetch(opts, key) do
      {:ok, value} when is_integer(value) and value > 0 -> {:ok, value}
      :error -> {:ok, default}
      _ -> {:error, "ERR flow #{key} must be a positive integer"}
    end
  end

  defp run_steps_many_maybe_put(opts, _key, nil), do: opts
  defp run_steps_many_maybe_put(opts, key, value), do: Keyword.put(opts, key, value)

  defp run_steps_many_maybe_put_attr(attrs, _key, nil), do: attrs
  defp run_steps_many_maybe_put_attr(attrs, key, value), do: Map.put(attrs, key, value)

  defp start_and_claim_return_mode(opts) do
    case Keyword.get(opts, :return, :record) do
      value when value in [nil, :record, :records, :full] ->
        {:ok, :record}

      value when value in [:jobs_compact, :job_compact] ->
        {:ok, :jobs_compact}

      value when is_binary(value) ->
        parse_start_and_claim_return_string(value)

      _ ->
        {:error, "ERR flow start_and_claim return must be record or jobs_compact"}
    end
  end

  defp parse_start_and_claim_return_string(value) do
    case String.upcase(value) do
      "RECORD" -> {:ok, :record}
      "RECORDS" -> {:ok, :record}
      "FULL" -> {:ok, :record}
      "JOBS_COMPACT" -> {:ok, :jobs_compact}
      "JOB_COMPACT" -> {:ok, :jobs_compact}
      _ -> {:error, "ERR flow start_and_claim return must be record or jobs_compact"}
    end
  end

  defp maybe_return_start_and_claim({:ok, record}, _ctx, :record),
    do: {:ok, RecordProjection.public(record)}

  defp maybe_return_start_and_claim({:ok, record}, ctx, :jobs_compact) do
    [job] = Ferricstore.Flow.ClaimDueAPI.return_records(ctx, [record], nil, :jobs_compact, [])
    {:ok, job}
  end

  defp maybe_return_start_and_claim(result, _ctx, _return_mode), do: result

  defdelegate value_put(ctx, value, opts \\ []), to: Ferricstore.Flow.ValueStore
  defdelegate value_mget(ctx, refs, opts \\ []), to: Ferricstore.Flow.ValueStore

  defdelegate effect_reserve(ctx, id, effect_key, effect_type, opts \\ []),
    to: Ferricstore.Flow.Governance.Effect,
    as: :reserve

  defdelegate effect_confirm(ctx, id, effect_key, opts \\ []),
    to: Ferricstore.Flow.Governance.Effect,
    as: :confirm

  defdelegate effect_fail(ctx, id, effect_key, opts \\ []),
    to: Ferricstore.Flow.Governance.Effect,
    as: :fail

  defdelegate effect_compensate(ctx, id, effect_key, opts \\ []),
    to: Ferricstore.Flow.Governance.Effect,
    as: :compensate

  defdelegate effect_get(ctx, id, effect_key, opts \\ []),
    to: Ferricstore.Flow.Governance.Effect,
    as: :get

  defdelegate governance_ledger(ctx, id, opts \\ []),
    to: Ferricstore.Flow.Governance.Ledger,
    as: :list

  defdelegate approval_request(ctx, id, opts \\ []),
    to: Ferricstore.Flow.Governance.ApprovalStore,
    as: :request

  defdelegate approval_approve(ctx, id, opts \\ []),
    to: Ferricstore.Flow.Governance.ApprovalStore,
    as: :approve

  defdelegate approval_reject(ctx, id, opts \\ []),
    to: Ferricstore.Flow.Governance.ApprovalStore,
    as: :reject

  defdelegate approval_get(ctx, id, opts \\ []),
    to: Ferricstore.Flow.Governance.ApprovalStore,
    as: :get

  defdelegate approval_list(ctx, opts \\ []),
    to: Ferricstore.Flow.Governance.ApprovalStore,
    as: :list

  defdelegate governance_overview(ctx, opts \\ []),
    to: Ferricstore.Flow.Governance.Admin,
    as: :overview

  defdelegate circuit_open(ctx, scope, opts \\ []),
    to: Ferricstore.Flow.Governance.CircuitStore,
    as: :open

  defdelegate circuit_close(ctx, scope, opts \\ []),
    to: Ferricstore.Flow.Governance.CircuitStore,
    as: :close

  defdelegate circuit_get(ctx, scope, opts \\ []),
    to: Ferricstore.Flow.Governance.CircuitStore,
    as: :get

  defdelegate circuit_list(ctx, opts \\ []),
    to: Ferricstore.Flow.Governance.CircuitStore,
    as: :list

  defdelegate budget_reserve(ctx, scope, amount, opts \\ []),
    to: Ferricstore.Flow.Governance.BudgetStore,
    as: :reserve

  defdelegate budget_commit(ctx, scope, reservation_id, actual_amount, opts \\ []),
    to: Ferricstore.Flow.Governance.BudgetStore,
    as: :commit

  defdelegate budget_release(ctx, scope, reservation_id, opts \\ []),
    to: Ferricstore.Flow.Governance.BudgetStore,
    as: :release

  defdelegate budget_get(ctx, scope, opts \\ []),
    to: Ferricstore.Flow.Governance.BudgetStore,
    as: :get

  defdelegate budget_list(ctx, opts \\ []),
    to: Ferricstore.Flow.Governance.BudgetStore,
    as: :list

  defdelegate limit_lease(ctx, scope, opts \\ []),
    to: Ferricstore.Flow.Governance.LimitStore,
    as: :lease

  defdelegate limit_spend(ctx, scope, opts \\ []),
    to: Ferricstore.Flow.Governance.LimitStore,
    as: :spend

  defdelegate limit_release(ctx, scope, opts \\ []),
    to: Ferricstore.Flow.Governance.LimitStore,
    as: :release

  defdelegate limit_list(ctx, opts \\ []),
    to: Ferricstore.Flow.Governance.LimitStore,
    as: :list

  defdelegate limit_get(ctx, scope, opts \\ []),
    to: Ferricstore.Flow.Governance.LimitStore,
    as: :get

  defdelegate signal(ctx, id, opts), to: Ferricstore.Flow.Signal, as: :run

  @doc false
  def create_batch_independent(_ctx, []), do: []

  def create_batch_independent(ctx, creates) when is_list(creates) do
    started = flow_start_time()

    {valid, indexed_results} =
      creates
      |> Enum.with_index()
      |> Enum.reduce({[], %{}}, fn
        {{id, opts}, idx}, {valid_acc, result_acc} when is_binary(id) and is_list(opts) ->
          case Ferricstore.Flow.MutationAttrs.create_attrs(id, opts) do
            {:ok, attrs} -> {[{idx, attrs} | valid_acc], result_acc}
            {:error, _reason} = error -> {valid_acc, Map.put(result_acc, idx, error)}
          end

        {_bad, idx}, {valid_acc, result_acc} ->
          {valid_acc, Map.put(result_acc, idx, {:error, "ERR flow opts must be a keyword list"})}
      end)

    valid = Enum.reverse(valid)
    valid_attrs = Enum.map(valid, fn {_idx, attrs} -> attrs end)

    valid_results =
      case ScopeBinding.bind_mutations(ctx, :create_batch, valid_attrs) do
        {:ok, scoped_attrs} ->
          ctx
          |> Router.flow_create_batch(scoped_attrs)
          |> maybe_notify_claim_waiters(scoped_attrs, :state)

        {:error, _reason} = error ->
          List.duplicate(error, length(valid_attrs))
      end

    indexed_results =
      valid
      |> Enum.map(fn {idx, _attrs} -> idx end)
      |> Enum.zip(valid_results)
      |> Enum.reduce(indexed_results, fn {idx, result}, acc -> Map.put(acc, idx, result) end)

    results = for idx <- 0..(length(creates) - 1), do: Map.fetch!(indexed_results, idx)
    FlowTelemetry.observe_batch(:create, started, results)
    results
  end

  def create_batch_independent(_ctx, _creates),
    do: [{:error, "ERR flow opts must be a keyword list"}]

  def create_many(ctx, partition_key, items, opts)
      when is_list(items) and is_list(opts) do
    started = flow_start_time()

    result =
      with {:ok, partition_key} <- optional_partition_key(partition_key: partition_key),
           :ok <- validate_opts(opts, return: true),
           {:ok, return_mode} <- many_return_mode(opts),
           {:ok, independent?} <- optional_boolean(opts, :independent, false),
           :ok <- Ferricstore.Flow.MutationAttrs.validate_create_many_items(items),
           {:ok, attrs_list} <-
             Ferricstore.Flow.MutationAttrs.create_many_attrs(items, opts, partition_key),
           :ok <-
             Ferricstore.Flow.MutationAttrs.validate_unique_create_ids(attrs_list, independent?),
           {:ok, attrs_list} <- ScopeBinding.bind_mutations(ctx, :create_many, attrs_list),
           {:ok, partition_key} <-
             ScopeBinding.batch_partition_key(partition_key, attrs_list) do
        if independent? do
          result =
            if return_mode == :ok_on_success do
              Router.flow_create_pipeline_batch_ok_on_success(ctx, attrs_list)
            else
              Router.flow_create_many_independent(ctx, attrs_list)
            end

          result
          |> then(&{:ok, &1})
          |> maybe_notify_claim_waiters(attrs_list, :state)
        else
          ctx
          |> Router.flow_create_many(partition_key, attrs_list)
          |> maybe_notify_claim_waiters(attrs_list, :state)
        end
      end

    FlowTelemetry.observe(:create, started, result, %{
      flow_id: nil,
      flow_type: Keyword.get(opts, :type),
      _count: length(items)
    })
  end

  def create_many(_ctx, _partition_key, _items, _opts),
    do: {:error, "ERR flow opts must be a keyword list"}

  def spawn_children(ctx, parent_id, children, opts)
      when is_binary(parent_id) and is_list(children) and is_list(opts) do
    started = flow_start_time()

    result =
      with {:ok, attrs} <-
             Ferricstore.Flow.MutationAttrs.spawn_children_attrs(parent_id, children, opts),
           {:ok, attrs} <- ScopeBinding.bind_mutation(ctx, :spawn_children, attrs) do
        Router.flow_spawn_children(ctx, attrs)
      end

    FlowTelemetry.observe(:spawn_children, started, result, %{flow_id: parent_id, _count: 1})
  end

  def spawn_children(_ctx, parent_id, _children, _opts) when not is_binary(parent_id),
    do: {:error, "ERR flow id must be a non-empty string"}

  def spawn_children(_ctx, _parent_id, children, _opts) when not is_list(children),
    do: {:error, "ERR flow children must be a non-empty list"}

  def spawn_children(_ctx, _parent_id, _children, _opts),
    do: {:error, "ERR flow opts must be a keyword list"}

  def get(ctx, id, opts \\ []) when is_binary(id) and is_list(opts) do
    with :ok <- validate_id(id),
         :ok <- validate_opts(opts),
         :ok <- Ferricstore.Flow.Internal.reject_reserved_id(id, opts),
         {:ok, payload_return} <- PayloadReturn.options(opts, false),
         {:ok, named_values} <- named_value_return_opts(opts),
         {:ok, partition_key} <- optional_partition_key(opts),
         {:ok, physical_partition_key, expected_metadata} <-
           ScopeBinding.bind_read_partition(ctx, :runs, id, partition_key) do
      get_bound_record(
        ctx,
        id,
        physical_partition_key,
        expected_metadata,
        payload_return,
        named_values
      )
    end
  end

  @doc false
  def get_resolved(ctx, id, opts, expected_metadata)
      when is_binary(id) and is_list(opts) and is_map(expected_metadata) do
    with :ok <- validate_id(id),
         :ok <- validate_opts(opts),
         :ok <- Ferricstore.Flow.Internal.reject_reserved_id(id, opts),
         {:ok, payload_return} <- PayloadReturn.options(opts, false),
         {:ok, named_values} <- named_value_return_opts(opts),
         {:ok, partition_key} <- optional_partition_key(opts),
         {:ok, physical_partition_key, expected_metadata} <-
           ScopeBinding.bind_resolved_read_partition(id, partition_key, expected_metadata) do
      get_bound_record(
        ctx,
        id,
        physical_partition_key,
        expected_metadata,
        payload_return,
        named_values
      )
    end
  end

  def get_resolved(_ctx, _id, _opts, _expected_metadata),
    do: {:error, "ERR invalid Flow system metadata"}

  defp get_bound_record(
         ctx,
         id,
         physical_partition_key,
         expected_metadata,
         payload_return,
         named_values
       ) do
    with :ok <- validate_key_size(__MODULE__.Keys.state_key(id, physical_partition_key)) do
      case Router.flow_get_with_status(ctx, id, physical_partition_key) do
        nil ->
          {:ok, nil}

        value when is_binary(value) ->
          value
          |> safe_decode_record()
          |> ScopeBinding.verify_read_result(expected_metadata)
          |> then(&Ferricstore.Flow.ValueHydration.payload_result(ctx, &1, payload_return))
          |> Ferricstore.Flow.ValueHydration.named_value_result(ctx, named_values)
          |> Ferricstore.Flow.RecordProjection.public_result()

        {:error, _reason} = error ->
          error

        :unavailable ->
          {:error, "ERR storage read failed"}
      end
    end
  end

  defdelegate policy_set(ctx, type, opts), to: Ferricstore.Flow.Policy, as: :set
  defdelegate policy_get(ctx, type, opts \\ []), to: Ferricstore.Flow.Policy, as: :get

  defdelegate claim_due(ctx, type, opts), to: Ferricstore.Flow.ClaimDueAPI
  defdelegate reclaim(ctx, type, opts), to: Ferricstore.Flow.ClaimDueAPI

  @doc false
  def notify_claim_waiters_after_write(result, attrs, state_key) do
    maybe_notify_claim_waiters(result, attrs, state_key)
  end

  @doc false
  defdelegate claim_due_wait_registration(type, opts),
    to: Ferricstore.Flow.ClaimDueAPI,
    as: :wait_registration

  @doc false
  defdelegate claim_due_wait_keys(type, opts), to: Ferricstore.Flow.ClaimDueAPI, as: :wait_keys

  defp maybe_notify_claim_waiters(result, attrs, state_key) when is_map(attrs) do
    maybe_notify_claim_waiters(result, [attrs], state_key)
  end

  defp maybe_notify_claim_waiters({:ok, results} = result, attrs_list, state_key)
       when is_list(results) and is_list(attrs_list) do
    if claim_waiters_anywhere?(),
      do: notify_successful_claim_waiter_hints(results, attrs_list, state_key)

    result
  end

  defp maybe_notify_claim_waiters(results, attrs_list, state_key)
       when is_list(results) and is_list(attrs_list) do
    if claim_waiters_anywhere?(),
      do: notify_successful_claim_waiter_hints(results, attrs_list, state_key)

    results
  end

  defp maybe_notify_claim_waiters(result, attrs_list, state_key) when is_list(attrs_list) do
    if flow_write_succeeded?(result) and claim_waiters_anywhere?() do
      attrs_list
      |> Enum.reduce([], fn attrs, hints ->
        case claim_waiter_hint(attrs, state_key) do
          nil -> hints
          hint -> [hint | hints]
        end
      end)
      |> notify_claim_waiter_hints()
    end

    result
  end

  defp notify_successful_claim_waiter_hints(results, attrs_list, state_key) do
    case successful_claim_waiter_hints(results, attrs_list, state_key, []) do
      {:ok, hints} ->
        notify_claim_waiter_hints(hints)

      :mismatch ->
        0
    end
  end

  defp successful_claim_waiter_hints([], [], _state_key, hints), do: {:ok, hints}

  defp successful_claim_waiter_hints([result | results], [attrs | attrs_list], state_key, hints) do
    hints =
      if flow_write_succeeded?(result) do
        case claim_waiter_hint(attrs, state_key) do
          nil -> hints
          hint -> [hint | hints]
        end
      else
        hints
      end

    successful_claim_waiter_hints(results, attrs_list, state_key, hints)
  end

  defp successful_claim_waiter_hints(_results, _attrs_list, _state_key, _hints), do: :mismatch

  defp maybe_notify_retry_claim_waiters(result, ctx, attrs) when is_map(attrs) do
    if flow_write_succeeded?(result) and claim_waiters_anywhere?() do
      notify_claim_waiters_from_current_record(ctx, attrs)
    end

    result
  end

  defp maybe_notify_retry_claim_waiters(result, ctx, attrs_list) when is_list(attrs_list) do
    if flow_write_succeeded?(result) and claim_waiters_anywhere?() do
      Enum.each(attrs_list, &notify_claim_waiters_from_current_record(ctx, &1))
    end

    result
  end

  defp notify_claim_waiters_from_current_record(ctx, %{id: id} = attrs) when is_binary(id) do
    case Router.flow_get(ctx, id, Map.get(attrs, :partition_key)) do
      value when is_binary(value) ->
        case safe_decode_record(value) do
          {:ok, record} when is_map(record) -> notify_claim_waiters_for_record(record)
          _other -> :ok
        end

      _other ->
        :ok
    end
  end

  defp notify_claim_waiters_from_current_record(_ctx, _attrs), do: :ok

  defp notify_claim_waiters_for_record(
         %{type: type, state: state, next_run_at_ms: next_run_at_ms} = record
       )
       when is_binary(type) and is_binary(state) and is_integer(next_run_at_ms) do
    priority = Map.get(record, :priority, @default_priority)
    partition_key = Map.get(record, :partition_key)
    now = now_ms()

    hint =
      if next_run_at_ms <= now,
        do: {:ready, {type, state, priority, partition_key, 1}},
        else: {:scheduled, {type, state, priority, partition_key, next_run_at_ms, 1}}

    Relay.forward_claim_hints([hint])

    cond do
      next_run_at_ms <= now ->
        ClaimWaiters.notify_ready(type, state, priority, partition_key, 1)

      claim_waiters_waiting_for?(type, state, priority, partition_key) ->
        ClaimWaiters.schedule_ready(type, state, priority, partition_key, next_run_at_ms, 1)

      true ->
        :ok
    end
  end

  defp notify_claim_waiters_for_record(_record), do: :ok

  defp claim_waiters_waiting_for?(type, state, priority, partition_key) do
    type
    |> ClaimWaiters.ready_keys(state, priority, partition_key)
    |> Enum.any?(&ClaimWaiters.has_live_waiter?/1)
  end

  @doc false
  defdelegate schedule_claim_due_waiter_next_due(ctx, type, opts),
    to: Ferricstore.Flow.ClaimDueAPI,
    as: :schedule_next_due

  defp flow_write_succeeded?(:ok), do: true
  defp flow_write_succeeded?({:ok, _value}), do: true

  defp flow_write_succeeded?(results) when is_list(results),
    do: Enum.all?(results, &flow_write_succeeded?/1)

  defp flow_write_succeeded?(_result), do: false

  defp claim_waiter_hint(attrs, state_key) do
    type = Map.get(attrs, :type)
    state = claim_ready_state(attrs, state_key)
    priority = Map.get(attrs, :priority, @default_priority)
    partition_key = Map.get(attrs, :partition_key)
    limit = max(Map.get(attrs, :limit, 1), 1)

    if is_binary(type) do
      case Map.get(attrs, :run_at_ms) do
        run_at_ms when is_integer(run_at_ms) ->
          if run_at_ms <= (Map.get(attrs, :now_ms) || now_ms()) do
            {:ready, {type, state, priority, partition_key, limit}}
          else
            {:scheduled, {type, state, priority, partition_key, run_at_ms, limit}}
          end

        _run_at_ms ->
          {:ready, {type, state, priority, partition_key, limit}}
      end
    end
  end

  defp claim_ready_state(attrs, state_key) when is_atom(state_key), do: Map.get(attrs, state_key)
  defp claim_ready_state(_attrs, state), do: state

  # Blocked claims wait in each node's own registry, so the node that wrote a
  # Flow wakes its own and sends the wake-up to the other members
  # (`Ferricstore.Cluster.Relay`).
  defp claim_waiters_anywhere?, do: ClaimWaiters.any_waiters?() or Relay.peers() != []

  defp notify_claim_waiter_hints(hints) do
    Relay.forward_claim_hints(hints)
    notify_claim_waiter_hints_here(hints)
  end

  @doc false
  # Wakes this node's blocked claims for wake-ups another member relayed.
  @spec wake_relayed_claim_waiters(list()) :: non_neg_integer()
  def wake_relayed_claim_waiters(hints) when is_list(hints) do
    if ClaimWaiters.any_waiters?(),
      do: hints |> Enum.filter(&claim_waiter_hint?/1) |> notify_claim_waiter_hints_here(),
      else: 0
  end

  defp claim_waiter_hint?({:ready, {type, state, _priority, _partition_key, limit}}),
    do: is_binary(type) and is_binary(state) and is_integer(limit)

  defp claim_waiter_hint?({:scheduled, {type, state, _priority, _partition_key, run_at, limit}}),
    do: is_binary(type) and is_binary(state) and is_integer(run_at) and is_integer(limit)

  defp claim_waiter_hint?(_hint), do: false

  defp notify_claim_waiter_hints_here(hints) do
    {ready, scheduled} =
      Enum.reduce(hints, {[], %{}}, fn
        {:ready, hint}, {ready, scheduled} ->
          {[hint | ready], scheduled}

        {:scheduled, hint}, {ready, scheduled} ->
          {ready, Map.update(scheduled, hint, 1, &(&1 + 1))}
      end)

    notified =
      ClaimWaiters.notify_ready_many(ready, @claim_waiter_min_wake_budget_per_ready_bucket)

    Enum.each(scheduled, fn
      {{type, state, priority, partition_key, run_at_ms, limit}, occurrences} ->
        if claim_waiters_waiting_for?(type, state, priority, partition_key) do
          ClaimWaiters.schedule_ready(
            type,
            state,
            priority,
            partition_key,
            run_at_ms,
            limit * occurrences
          )
        end
    end)

    notified
  end

  def extend_lease(ctx, id, lease_token, opts \\ [])
      when is_binary(id) and is_binary(lease_token) and is_list(opts) do
    started = flow_start_time()

    result =
      with {:ok, return_mode, mutation_opts} <- extend_lease_return_mode(opts),
           {:ok, attrs} <-
             Ferricstore.Flow.MutationAttrs.extend_lease_attrs(id, lease_token, mutation_opts),
           {:ok, attrs} <- ScopeBinding.bind_mutation(ctx, :extend_lease, attrs),
           attrs = flow_stamp_governance_command_time(attrs),
           :ok <- maybe_renew_governance_limit(ctx, attrs) do
        ctx
        |> Router.flow_extend_lease(attrs)
        |> maybe_return_extend_lease(return_mode)
      end

    FlowTelemetry.observe(:extend_lease, started, result, %{flow_id: id, _count: 1})
  end

  def complete(ctx, id, lease_token, opts \\ [])
      when is_binary(id) and is_binary(lease_token) and is_list(opts) do
    started = flow_start_time()

    result =
      with {:ok, attrs} <- Ferricstore.Flow.MutationAttrs.complete_attrs(id, lease_token, opts),
           {:ok, attrs} <- ScopeBinding.bind_mutation(ctx, :complete, attrs) do
        Router.flow_complete(ctx, attrs)
      end
      |> normalize_committed_error()
      |> maybe_release_governance_limit(ctx, opts)

    FlowTelemetry.observe(:complete, started, result, %{flow_id: id, _count: 1})
  end

  def complete_many(ctx, partition_key, items, opts)
      when is_list(items) and is_list(opts) do
    started = flow_start_time()

    result =
      with {:ok, partition_key} <- optional_partition_key(partition_key: partition_key),
           :ok <- validate_opts(opts, return: true),
           {:ok, return_mode} <- many_return_mode(opts),
           {:ok, independent?} <- optional_boolean(opts, :independent, false),
           {:ok, terminal_local_only?} <- optional_boolean(opts, :terminal_local_only, false),
           :ok <- Ferricstore.Flow.MutationAttrs.validate_complete_many_items(items),
           {:ok, attrs_list} <-
             Ferricstore.Flow.MutationAttrs.complete_many_attrs(items, opts, partition_key),
           :ok <-
             Ferricstore.Flow.MutationAttrs.validate_unique_transition_ids(
               attrs_list,
               independent?
             ),
           {:ok, attrs_list} <- ScopeBinding.bind_mutations(ctx, :complete_many, attrs_list),
           {:ok, partition_key} <-
             ScopeBinding.batch_partition_key(partition_key, attrs_list) do
        complete_result =
          cond do
            independent? ->
              flow_terminal_many_independent(ctx, :complete, attrs_list)

            terminal_local_only? ->
              ctx
              |> Router.flow_complete_many_local(attrs_list)
              |> maybe_return_terminal_local_items(ctx, attrs_list, return_mode)

            true ->
              Router.flow_complete_many(ctx, partition_key, attrs_list)
          end

        complete_result
        |> maybe_release_many_governance_limit(ctx, opts, length(attrs_list))
        |> maybe_return_many_ok_on_success(return_mode)
      end

    FlowTelemetry.observe(:complete, started, result, %{flow_id: nil, _count: length(items)})
  end

  def complete_many(_ctx, _partition_key, _items, _opts),
    do: {:error, "ERR flow opts must be a keyword list"}

  defp normalize_committed_error({:ok, {:error, reason}}), do: {:error, reason}
  defp normalize_committed_error(result), do: result

  def transition(ctx, id, from_state, to_state, opts \\ [])
      when is_binary(id) and is_binary(from_state) and is_binary(to_state) and is_list(opts) do
    started = flow_start_time()

    result =
      with {:ok, attrs} <-
             Ferricstore.Flow.MutationAttrs.transition_attrs(id, from_state, to_state, opts),
           {:ok, attrs} <- ScopeBinding.bind_mutation(ctx, :transition, attrs) do
        ctx
        |> Router.flow_transition(attrs)
        |> maybe_notify_claim_waiters(attrs, :to_state)
      end

    FlowTelemetry.observe(:transition, started, result, %{
      flow_id: id,
      from_state: from_state,
      to_state: to_state,
      _count: 1
    })
  end

  def transition_many(ctx, partition_key, from_state, to_state, items, opts)
      when is_binary(from_state) and is_binary(to_state) and is_list(items) and is_list(opts) do
    started = flow_start_time()

    result =
      with {:ok, partition_key} <- optional_partition_key(partition_key: partition_key),
           :ok <- validate_opts(opts, return: true),
           {:ok, return_mode} <- many_return_mode(opts),
           {:ok, independent?} <- optional_boolean(opts, :independent, false),
           :ok <- Ferricstore.Flow.MutationAttrs.validate_transition_many_items(items),
           {:ok, attrs_list} <-
             Ferricstore.Flow.MutationAttrs.transition_many_attrs(
               items,
               opts,
               partition_key,
               from_state,
               to_state
             ),
           :ok <-
             Ferricstore.Flow.MutationAttrs.validate_unique_transition_ids(
               attrs_list,
               independent?
             ),
           {:ok, attrs_list} <- ScopeBinding.bind_mutations(ctx, :transition_many, attrs_list),
           {:ok, partition_key} <-
             ScopeBinding.batch_partition_key(partition_key, attrs_list) do
        transition_result =
          if independent? do
            ctx
            |> Router.flow_transition_batch(attrs_list)
            |> then(&{:ok, &1})
            |> maybe_notify_claim_waiters(attrs_list, :to_state)
          else
            ctx
            |> Router.flow_transition_many(partition_key, attrs_list)
            |> maybe_notify_claim_waiters(attrs_list, :to_state)
          end

        maybe_return_many_ok_on_success(transition_result, return_mode)
      end

    FlowTelemetry.observe(:transition, started, result, %{
      flow_id: nil,
      from_state: from_state,
      to_state: to_state,
      _count: length(items)
    })
  end

  def transition_many(_ctx, _partition_key, _from_state, _to_state, _items, _opts),
    do: {:error, "ERR flow opts must be a keyword list"}

  def step_continue(ctx, id, lease_token, from_state, to_state, opts \\ [])

  def step_continue(ctx, id, lease_token, from_state, to_state, opts)
      when is_binary(id) and is_binary(lease_token) and is_binary(from_state) and
             is_binary(to_state) and is_list(opts) do
    started = flow_start_time()

    result =
      with {:ok, return_mode} <- step_continue_return_mode(opts),
           {:ok, attrs} <-
             Ferricstore.Flow.MutationAttrs.step_continue_attrs(
               id,
               lease_token,
               from_state,
               to_state,
               opts
             ),
           {:ok, attrs} <- ScopeBinding.bind_mutation(ctx, :step_continue, attrs) do
        Router.flow_step_continue(ctx, attrs)
        |> maybe_return_step_continue(ctx, return_mode)
      end

    FlowTelemetry.observe(:step_continue, started, result, %{
      flow_id: id,
      from_state: from_state,
      to_state: to_state,
      _count: 1
    })
  end

  def step_continue(_ctx, _id, _lease_token, _from_state, _to_state, _opts),
    do: {:error, "ERR flow opts must be a keyword list"}

  defp step_continue_return_mode(opts) do
    case start_and_claim_return_mode(opts) do
      {:ok, mode} ->
        {:ok, mode}

      {:error, _reason} ->
        {:error, "ERR flow step_continue return must be record or jobs_compact"}
    end
  end

  defp maybe_return_step_continue({:ok, record}, _ctx, :record),
    do: {:ok, RecordProjection.public(record)}

  defp maybe_return_step_continue({:ok, record}, ctx, :jobs_compact) do
    [job] = Ferricstore.Flow.ClaimDueAPI.return_records(ctx, [record], nil, :jobs_compact, [])
    {:ok, job}
  end

  defp maybe_return_step_continue(result, _ctx, _return_mode), do: result

  @doc false
  def transition_batch_independent(_ctx, []), do: []

  def transition_batch_independent(ctx, transitions) when is_list(transitions) do
    started = flow_start_time()

    {valid, indexed_results} =
      transitions
      |> Enum.with_index()
      |> Enum.reduce({[], %{}}, fn
        {{id, from_state, to_state, opts}, idx}, {valid_acc, result_acc}
        when is_binary(id) and is_binary(from_state) and is_binary(to_state) and is_list(opts) ->
          case Ferricstore.Flow.MutationAttrs.transition_attrs(id, from_state, to_state, opts) do
            {:ok, attrs} -> {[{idx, attrs} | valid_acc], result_acc}
            {:error, _reason} = error -> {valid_acc, Map.put(result_acc, idx, error)}
          end

        {_bad, idx}, {valid_acc, result_acc} ->
          {valid_acc, Map.put(result_acc, idx, {:error, "ERR flow opts must be a keyword list"})}
      end)

    valid = Enum.reverse(valid)

    valid_results =
      valid
      |> Enum.map(fn {_idx, attrs} -> attrs end)
      |> then(fn attrs_list ->
        case ScopeBinding.bind_mutations(ctx, :transition_batch, attrs_list) do
          {:ok, scoped_attrs} -> Router.flow_transition_batch(ctx, scoped_attrs)
          {:error, _reason} = error -> List.duplicate(error, length(attrs_list))
        end
      end)

    indexed_results =
      valid
      |> Enum.map(fn {idx, _attrs} -> idx end)
      |> Enum.zip(valid_results)
      |> Enum.reduce(indexed_results, fn {idx, result}, acc -> Map.put(acc, idx, result) end)

    results = for idx <- 0..(length(transitions) - 1), do: Map.fetch!(indexed_results, idx)
    FlowTelemetry.observe_batch(:transition, started, results)
    results
  end

  def transition_batch_independent(_ctx, _transitions),
    do: [{:error, "ERR flow opts must be a keyword list"}]

  @doc false
  def pipeline_write_batch_independent(_ctx, []), do: []

  def pipeline_write_batch_independent(ctx, ops) when is_list(ops) do
    pipeline_write_batch_with(ctx, ops, &Router.flow_terminal_command_batch_independent/2)
  end

  def pipeline_write_batch_independent(_ctx, _ops),
    do: [{:error, "ERR flow opts must be a keyword list"}]

  @doc false
  def pipeline_write_batch_cross_shard_safe(_ctx, []), do: []

  def pipeline_write_batch_cross_shard_safe(ctx, ops) when is_list(ops) do
    pipeline_write_batch_with(ctx, ops, &Router.flow_terminal_command_batch/2)
  end

  def pipeline_write_batch_cross_shard_safe(_ctx, _ops),
    do: [{:error, "ERR flow opts must be a keyword list"}]

  defp pipeline_write_batch_with(ctx, ops, terminal_batch) do
    with {:ok, metadata} <- ScopeBinding.resolve_mutation(ctx, :pipeline_write_batch) do
      command_callbacks = %{
        create_attrs: fn id, opts ->
          id
          |> Ferricstore.Flow.MutationAttrs.create_attrs(opts)
          |> scope_pipeline_attrs(metadata)
        end,
        start_and_claim_attrs: fn id, type, state, opts ->
          id
          |> Ferricstore.Flow.MutationAttrs.start_and_claim_attrs(type, state, opts)
          |> scope_pipeline_attrs(metadata)
        end,
        transition_attrs: fn id, from_state, to_state, opts ->
          id
          |> Ferricstore.Flow.MutationAttrs.transition_attrs(from_state, to_state, opts)
          |> scope_pipeline_attrs(metadata)
        end,
        step_continue_attrs: fn id, lease_token, from_state, to_state, opts ->
          id
          |> Ferricstore.Flow.MutationAttrs.step_continue_attrs(
            lease_token,
            from_state,
            to_state,
            opts
          )
          |> scope_pipeline_attrs(metadata)
        end,
        named_value_attrs: fn value, opts ->
          value
          |> Ferricstore.Flow.ValueStore.named_value_attrs(opts)
          |> scope_pipeline_attrs(metadata)
        end,
        signal_attrs: fn id, opts ->
          id
          |> Ferricstore.Flow.Signal.attrs(opts)
          |> scope_pipeline_attrs(metadata)
        end,
        complete_attrs: fn id, lease_token, opts ->
          id
          |> Ferricstore.Flow.MutationAttrs.complete_attrs(lease_token, opts)
          |> scope_pipeline_attrs(metadata)
        end,
        retry_attrs: fn id, lease_token, opts ->
          id
          |> Ferricstore.Flow.MutationAttrs.retry_attrs(lease_token, opts)
          |> scope_pipeline_attrs(metadata)
        end,
        fail_attrs: fn id, lease_token, opts ->
          id
          |> Ferricstore.Flow.MutationAttrs.fail_attrs(lease_token, opts)
          |> scope_pipeline_attrs(metadata)
        end,
        cancel_attrs: fn id, opts ->
          id
          |> Ferricstore.Flow.MutationAttrs.cancel_attrs(opts)
          |> scope_pipeline_attrs(metadata)
        end,
        rewind_attrs: fn id, opts ->
          id
          |> Ferricstore.Flow.MutationAttrs.rewind_attrs(opts)
          |> scope_pipeline_attrs(metadata)
        end,
        terminal_batch: terminal_batch
      }

      results =
        Ferricstore.Flow.PipelineWrite.batch_independent(ctx, ops, %{
          start: &flow_start_time/0,
          command: fn op ->
            Ferricstore.Flow.PipelineWriteCommand.command(op, command_callbacks)
          end,
          notify: &maybe_notify_claim_waiters/3,
          observe: &FlowTelemetry.observe_batch/3,
          terminal_batch: terminal_batch
        })

      pipeline_write_return_results(ctx, ops, results)
    else
      {:error, _reason} = error -> List.duplicate(error, length(ops))
    end
  end

  defp scope_pipeline_attrs({:ok, attrs}, metadata),
    do: ScopeBinding.bind_resolved(attrs, metadata)

  defp scope_pipeline_attrs({:error, _reason} = error, _metadata), do: error

  defp pipeline_write_return_results(ctx, ops, results)
       when is_list(ops) and is_list(results) and length(ops) == length(results) do
    ops
    |> Enum.zip(results)
    |> Enum.map(fn {op, result} -> pipeline_write_return_result(ctx, op, result) end)
  end

  defp pipeline_write_return_results(_ctx, _ops, results), do: results

  defp pipeline_write_return_result(
         ctx,
         {:flow_start_and_claim, _id, _type, _initial_state, opts},
         {:ok, _record} = result
       ) do
    pipeline_start_and_claim_return_result(ctx, opts, result)
  end

  defp pipeline_write_return_result(
         ctx,
         {:start_and_claim, _id, _type, _initial_state, opts},
         {:ok, _record} = result
       ) do
    pipeline_start_and_claim_return_result(ctx, opts, result)
  end

  defp pipeline_write_return_result(
         ctx,
         {:flow_step_continue, _id, _lease_token, _from_state, _to_state, opts},
         {:ok, _record} = result
       ) do
    pipeline_step_continue_return_result(ctx, opts, result)
  end

  defp pipeline_write_return_result(
         ctx,
         {:step_continue, _id, _lease_token, _from_state, _to_state, opts},
         {:ok, _record} = result
       ) do
    pipeline_step_continue_return_result(ctx, opts, result)
  end

  defp pipeline_write_return_result(_ctx, _op, result), do: result

  defp pipeline_start_and_claim_return_result(ctx, opts, result) do
    case start_and_claim_return_mode(opts) do
      {:ok, :record} -> maybe_return_start_and_claim(result, ctx, :record)
      {:ok, :jobs_compact} -> maybe_return_start_and_claim(result, ctx, :jobs_compact)
      _ -> result
    end
  end

  defp pipeline_step_continue_return_result(ctx, opts, result) do
    case step_continue_return_mode(opts) do
      {:ok, :record} -> maybe_return_step_continue(result, ctx, :record)
      {:ok, :jobs_compact} -> maybe_return_step_continue(result, ctx, :jobs_compact)
      _ -> result
    end
  end

  @doc false
  def pipeline_claim_due_batch(_ctx, []), do: []

  def pipeline_claim_due_batch(ctx, ops) when is_list(ops) do
    started = flow_start_time()

    command_callbacks = %{
      optional_now_ms: &optional_now_ms/1,
      payload_return_opts: &PayloadReturn.options/2,
      named_value_return_opts: &named_value_return_opts/1
    }

    {results, stats} =
      ops
      |> Enum.map(&Ferricstore.Flow.PipelineClaimDueCommand.command(&1, command_callbacks))
      |> then(&Ferricstore.Flow.ClaimScope.bind_prepared_commands(ctx, &1))
      |> pipeline_claim_due_results(ctx, [], %{groups: 0, coalesced_calls: 0, batched_calls: 0})

    :telemetry.execute(
      [:ferricstore, :flow, :pipeline_claim_due_batch],
      Map.merge(stats, %{commands: length(ops), duration_us: flow_elapsed_us(started)}),
      %{source: :resp_pipeline}
    )

    results
  end

  def pipeline_claim_due_batch(_ctx, _ops),
    do: [{:error, "ERR flow opts must be a keyword list"}]

  @doc false
  def pipeline_read_batch(_ctx, []), do: []

  def pipeline_read_batch(ctx, ops) when is_list(ops) do
    ctx = Ferricstore.Flow.PipelineReadCommand.prepare_context(ctx, ops)

    Ferricstore.Flow.PipelineRead.batch(ctx, ops, %{
      start: &flow_start_time/0,
      command: &Ferricstore.Flow.PipelineReadCommand.command/2,
      batch_get: &Ferricstore.Store.Router.flow_batch_get/3,
      decode_get: &Ferricstore.Flow.PipelineReadCommand.decode_get/2,
      decode_get_meta: &Ferricstore.Flow.PipelineReadCommand.decode_get_meta/2,
      history_results: &Ferricstore.Flow.PipelineReadCommand.history_results/2,
      observe: &FlowTelemetry.observe_pipeline_read_batch/2
    })
  end

  def pipeline_read_batch(_ctx, _ops),
    do: [{:error, "ERR flow opts must be a keyword list"}]

  def retry(ctx, id, lease_token, opts)
      when is_binary(id) and is_binary(lease_token) and is_list(opts) do
    started = flow_start_time()

    result =
      with {:ok, attrs} <- Ferricstore.Flow.MutationAttrs.retry_attrs(id, lease_token, opts),
           {:ok, attrs} <- ScopeBinding.bind_mutation(ctx, :retry, attrs) do
        ctx
        |> Router.flow_retry(attrs)
        |> maybe_release_governance_limit(ctx, opts)
        |> maybe_notify_retry_claim_waiters(ctx, attrs)
      end

    FlowTelemetry.observe(:retry, started, result, %{flow_id: id, _count: 1})
  end

  @doc false
  def reschedule(ctx, id, lease_token, opts)
      when is_binary(id) and is_binary(lease_token) and is_list(opts) do
    started = flow_start_time()

    result =
      with {:ok, attrs} <- Ferricstore.Flow.MutationAttrs.reschedule_attrs(id, lease_token, opts),
           {:ok, attrs} <- ScopeBinding.bind_mutation(ctx, :reschedule, attrs) do
        ctx
        |> Router.flow_reschedule(attrs)
        |> maybe_notify_claim_waiters(attrs, :state)
      end

    FlowTelemetry.observe(:reschedule, started, result, %{flow_id: id, _count: 1})
  end

  def retry_many(ctx, partition_key, items, opts) when is_list(items) and is_list(opts) do
    started = flow_start_time()

    result =
      with {:ok, partition_key} <- optional_partition_key(partition_key: partition_key),
           :ok <- validate_opts(opts, return: true),
           {:ok, return_mode} <- many_return_mode(opts),
           {:ok, independent?} <- optional_boolean(opts, :independent, false),
           :ok <- Ferricstore.Flow.MutationAttrs.validate_retry_many_items(items),
           {:ok, attrs_list} <-
             Ferricstore.Flow.MutationAttrs.retry_many_attrs(items, opts, partition_key),
           :ok <-
             Ferricstore.Flow.MutationAttrs.validate_unique_transition_ids(
               attrs_list,
               independent?
             ),
           {:ok, attrs_list} <- ScopeBinding.bind_mutations(ctx, :retry_many, attrs_list),
           {:ok, partition_key} <-
             ScopeBinding.batch_partition_key(partition_key, attrs_list) do
        retry_result =
          if independent? do
            ctx
            |> flow_terminal_many_independent(:retry, attrs_list)
          else
            ctx
            |> Router.flow_retry_many(partition_key, attrs_list)
          end

        retry_result
        |> maybe_release_many_governance_limit(ctx, opts, length(attrs_list))
        |> maybe_notify_retry_claim_waiters(ctx, attrs_list)
        |> maybe_return_many_ok_on_success(return_mode)
      end

    FlowTelemetry.observe(:retry, started, result, %{flow_id: nil, _count: length(items)})
  end

  def retry_many(_ctx, _partition_key, _items, _opts),
    do: {:error, "ERR flow opts must be a keyword list"}

  def fail(ctx, id, lease_token, opts \\ [])
      when is_binary(id) and is_binary(lease_token) and is_list(opts) do
    started = flow_start_time()

    result =
      with {:ok, attrs} <- Ferricstore.Flow.MutationAttrs.fail_attrs(id, lease_token, opts),
           {:ok, attrs} <- ScopeBinding.bind_mutation(ctx, :fail, attrs) do
        Router.flow_fail(ctx, attrs)
      end
      |> maybe_release_governance_limit(ctx, opts)

    FlowTelemetry.observe(:fail, started, result, %{flow_id: id, _count: 1})
  end

  def fail_many(ctx, partition_key, items, opts) when is_list(items) and is_list(opts) do
    started = flow_start_time()

    result =
      with {:ok, partition_key} <- optional_partition_key(partition_key: partition_key),
           :ok <- validate_opts(opts, return: true),
           {:ok, return_mode} <- many_return_mode(opts),
           {:ok, independent?} <- optional_boolean(opts, :independent, false),
           :ok <- Ferricstore.Flow.MutationAttrs.validate_fail_many_items(items),
           {:ok, attrs_list} <-
             Ferricstore.Flow.MutationAttrs.fail_many_attrs(items, opts, partition_key),
           :ok <-
             Ferricstore.Flow.MutationAttrs.validate_unique_transition_ids(
               attrs_list,
               independent?
             ),
           {:ok, attrs_list} <- ScopeBinding.bind_mutations(ctx, :fail_many, attrs_list),
           {:ok, partition_key} <-
             ScopeBinding.batch_partition_key(partition_key, attrs_list) do
        fail_result =
          if independent? do
            flow_terminal_many_independent(ctx, :fail, attrs_list)
          else
            Router.flow_fail_many(ctx, partition_key, attrs_list)
          end

        fail_result
        |> maybe_release_many_governance_limit(ctx, opts, length(attrs_list))
        |> maybe_return_many_ok_on_success(return_mode)
      end

    FlowTelemetry.observe(:fail, started, result, %{flow_id: nil, _count: length(items)})
  end

  def fail_many(_ctx, _partition_key, _items, _opts),
    do: {:error, "ERR flow opts must be a keyword list"}

  def cancel(ctx, id, opts \\ []) when is_binary(id) and is_list(opts) do
    started = flow_start_time()

    result =
      with {:ok, attrs} <- Ferricstore.Flow.MutationAttrs.cancel_attrs(id, opts),
           {:ok, attrs} <- ScopeBinding.bind_mutation(ctx, :cancel, attrs) do
        Router.flow_cancel(ctx, attrs)
      end
      |> maybe_release_governance_limit(ctx, opts)

    FlowTelemetry.observe(:cancel, started, result, %{flow_id: id, _count: 1})
  end

  def cancel_many(ctx, partition_key, items, opts) when is_list(items) and is_list(opts) do
    started = flow_start_time()

    result =
      with {:ok, partition_key} <- optional_partition_key(partition_key: partition_key),
           :ok <- validate_opts(opts, return: true),
           {:ok, return_mode} <- many_return_mode(opts),
           {:ok, independent?} <- optional_boolean(opts, :independent, false),
           :ok <- Ferricstore.Flow.MutationAttrs.validate_cancel_many_items(items),
           {:ok, attrs_list} <-
             Ferricstore.Flow.MutationAttrs.cancel_many_attrs(items, opts, partition_key),
           :ok <-
             Ferricstore.Flow.MutationAttrs.validate_unique_transition_ids(
               attrs_list,
               independent?
             ),
           {:ok, attrs_list} <- ScopeBinding.bind_mutations(ctx, :cancel_many, attrs_list),
           {:ok, partition_key} <-
             ScopeBinding.batch_partition_key(partition_key, attrs_list) do
        cancel_result =
          if independent? do
            flow_terminal_many_independent(ctx, :cancel, attrs_list)
          else
            Router.flow_cancel_many(ctx, partition_key, attrs_list)
          end

        cancel_result
        |> maybe_release_many_governance_limit(ctx, opts, length(attrs_list))
        |> maybe_return_many_ok_on_success(return_mode)
      end

    FlowTelemetry.observe(:cancel, started, result, %{flow_id: nil, _count: length(items)})
  end

  def cancel_many(_ctx, _partition_key, _items, _opts),
    do: {:error, "ERR flow opts must be a keyword list"}

  defdelegate retention_cleanup(ctx, opts \\ []), to: Ferricstore.Flow.Retention, as: :cleanup

  def rewind(ctx, id, opts) when is_binary(id) and is_list(opts) do
    started = flow_start_time()

    result =
      with {:ok, attrs} <- Ferricstore.Flow.MutationAttrs.rewind_attrs(id, opts),
           {:ok, attrs} <- ScopeBinding.bind_mutation(ctx, :rewind, attrs),
           {:ok, attrs} <- Ferricstore.Flow.RewindTarget.attach(ctx, attrs) do
        ctx
        |> Router.flow_rewind(attrs)
        |> maybe_notify_claim_waiters(attrs, :any)
      end

    FlowTelemetry.observe(:rewind, started, result, %{flow_id: id, _count: 1})
  end

  defdelegate fork(ctx, id, opts), to: Ferricstore.Flow.Fork
  defdelegate fork_get(ctx, group, opts \\ []), to: Ferricstore.Flow.Fork, as: :get
  defdelegate fork_cancel(ctx, group, opts \\ []), to: Ferricstore.Flow.Fork, as: :cancel

  defdelegate list(ctx, type, opts \\ []), to: Ferricstore.Flow.ReadAPI
  defdelegate search(ctx, opts \\ []), to: Ferricstore.Flow.ReadAPI
  defdelegate attributes(ctx, type, opts \\ []), to: Ferricstore.Flow.ReadAPI
  defdelegate attribute_values(ctx, type, attr_name, opts \\ []), to: Ferricstore.Flow.ReadAPI
  defdelegate stats(ctx, type, opts \\ []), to: Ferricstore.Flow.ReadAPI
  defdelegate terminals(ctx, type, opts \\ []), to: Ferricstore.Flow.ReadAPI
  defdelegate failures(ctx, type, opts \\ []), to: Ferricstore.Flow.ReadAPI

  defp flow_terminal_many_independent(ctx, op, attrs_list)
       when op in [:complete, :retry, :fail, :cancel] do
    commands = Enum.map(attrs_list, &{op, &1})
    {:ok, Router.flow_terminal_command_batch_independent(ctx, commands)}
  end

  defdelegate by_parent(ctx, parent_flow_id, opts \\ []), to: Ferricstore.Flow.ReadAPI
  defdelegate by_root(ctx, root_flow_id, opts \\ []), to: Ferricstore.Flow.ReadAPI
  defdelegate by_correlation(ctx, correlation_id, opts \\ []), to: Ferricstore.Flow.ReadAPI

  defdelegate info(ctx, type, opts \\ []), to: Ferricstore.Flow.InfoAPI

  defdelegate stuck(ctx, type, opts \\ []), to: Ferricstore.Flow.ReadAPI

  defdelegate history(ctx, id, opts \\ []), to: Ferricstore.Flow.HistoryAPI

  if Mix.env() == :test do
    def __flow_history_lmdb_query_scan_count_for_test__(count, reverse? \\ false),
      do: Ferricstore.Flow.HistoryRead.lmdb_query_scan_count_for_test(count, reverse?)
  end

  defp safe_decode_record(value) when is_binary(value) do
    {:ok, Codec.decode_record(value)}
  rescue
    _ -> {:error, "ERR invalid flow record"}
  end

  @doc false
  # Encodes the current Flow metadata schema. User payload bytes are not encoded
  # here; only payload_ref/result_ref/error_ref metadata is stored.
  defdelegate encode_record(record), to: Codec

  @doc false
  defdelegate encode_record_elixir(record), to: Codec

  @doc false
  defdelegate encode_value(value), to: Codec

  @doc false
  defdelegate decode_value(value), to: Codec

  @doc false
  defdelegate decode_value_with_user_size(value), to: Codec

  @doc false
  defdelegate record_blob?(value), to: Codec

  @doc false
  defdelegate decode_record(value), to: Codec

  defdelegate decode_record_meta(value), to: Codec

  @doc false
  defdelegate decode_record_elixir(value), to: Codec

  @doc false
  defdelegate encode_history_fields(record, event, now_ms, meta \\ %{}), to: Codec

  @doc false
  defdelegate encode_history_fields_elixir(record, event, now_ms, meta \\ %{}), to: Codec

  @doc false
  defdelegate history_snapshot(record, event, now_ms, meta \\ %{}), to: Codec

  @doc false
  defdelegate encode_history_snapshot(snapshot), to: Codec

  @doc false
  defdelegate decode_history_fields(value, context \\ %{}), to: Codec

  @doc false
  defdelegate decode_history_fields_elixir(value, context \\ %{}), to: Codec

  @doc false
  defdelegate flow_record_value_refs(record), to: Codec

  defp flow_start_time, do: System.monotonic_time()

  defp flow_elapsed_us(started) do
    System.convert_time_unit(System.monotonic_time() - started, :native, :microsecond)
  end

  defp validate_opts(opts, allowed \\ []) do
    cond do
      not Keyword.keyword?(opts) ->
        {:error, "ERR flow opts must be a keyword list"}

      Keyword.has_key?(opts, :return) and not Keyword.get(allowed, :return, false) ->
        {:error, "ERR flow return option is not supported"}

      true ->
        :ok
    end
  end

  defp maybe_release_governance_limit(result, ctx, opts) do
    release_governance_result(result, ctx, governance_release_now_ms(opts))
  end

  defp maybe_release_many_governance_limit(result, ctx, opts, expected_count) do
    _expected_count = expected_count
    release_governance_result(result, ctx, governance_release_now_ms(opts))
  end

  defp release_governance_result({:flow_governance_release, reservation}, ctx, now_ms) do
    release_governance_reservations(ctx, [reservation], now_ms)
    :ok
  end

  defp release_governance_result({:flow_governance_releases, reservations}, ctx, now_ms)
       when is_list(reservations) do
    release_governance_reservations(ctx, reservations, now_ms)
    :ok
  end

  defp release_governance_result({:ok, results}, ctx, now_ms) when is_list(results) do
    {normalized, releases} =
      Enum.map_reduce(results, [], fn
        {:flow_governance_release, reservation}, acc ->
          {:ok, [reservation | acc]}

        {:flow_governance_releases, reservations}, acc when is_list(reservations) ->
          {:ok, Enum.reverse(reservations, acc)}

        result, acc ->
          {result, acc}
      end)

    release_governance_reservations(ctx, Enum.reverse(releases), now_ms)
    {:ok, normalized}
  end

  defp release_governance_result(result, _ctx, _now_ms), do: result

  defp release_governance_reservations(ctx, reservations, now_ms) do
    reservations
    |> Enum.reduce(%{}, fn
      %{
        scope: scope,
        shard_id: shard_id,
        enforcement: enforcement,
        reservation_id: reservation_id
      },
      acc
      when is_binary(scope) and scope != "" and is_integer(shard_id) and shard_id >= 0 and
             enforcement in [:strict_global, :approximate_global] and
             is_binary(reservation_id) and reservation_id != "" ->
        Map.update(
          acc,
          {scope, shard_id, enforcement, :identified},
          [reservation_id],
          &[reservation_id | &1]
        )

      _invalid, acc ->
        acc
    end)
    |> Enum.each(fn
      {{scope, shard_id, enforcement, :identified}, reservation_ids} ->
        release_opts = [
          shard_id: shard_id,
          amount: length(reservation_ids),
          reservation_ids: reservation_ids
        ]

        release_opts =
          if is_integer(now_ms),
            do: Keyword.put(release_opts, :now_ms, now_ms),
            else: release_opts

        governance_limit_backend(enforcement).release(ctx, scope, release_opts)
    end)

    :ok
  end

  defp governance_release_now_ms(opts) when is_list(opts) do
    case Keyword.get(opts, :now_ms) do
      now_ms when is_integer(now_ms) and now_ms >= 0 -> now_ms
      _missing_or_invalid -> nil
    end
  end

  defp governance_release_now_ms(_opts), do: nil

  defp flow_stamp_governance_command_time(%{now_ms: now_ms} = attrs)
       when is_integer(now_ms) and now_ms >= 0,
       do: attrs

  defp flow_stamp_governance_command_time(attrs),
    do: Map.put(attrs, :now_ms, Ferricstore.CommandTime.now_ms())

  defp maybe_renew_governance_limit(ctx, %{id: id, partition_key: partition_key} = attrs) do
    case Router.flow_get_with_status(ctx, id, partition_key) do
      value when is_binary(value) ->
        case Ferricstore.Flow.decode_record(value) do
          %{
            lease_token: lease_token,
            fencing_token: fencing_token,
            governance_limit: %{
              scope: scope,
              shard_id: shard_id,
              enforcement: enforcement,
              reservation_id: reservation_id
            }
          }
          when lease_token == attrs.lease_token and fencing_token == attrs.fencing_token and
                 is_binary(scope) and scope != "" and is_integer(shard_id) and shard_id >= 0 and
                 enforcement in [:strict_global, :approximate_global] and
                 is_binary(reservation_id) and reservation_id != "" ->
            case governance_limit_backend(enforcement).renew(
                   ctx,
                   scope,
                   shard_id: shard_id,
                   ttl_ms: attrs.lease_ms,
                   now_ms: attrs.now_ms
                 ) do
              {:ok, _renewed} -> :ok
              {:error, _reason} = error -> error
            end

          %{
            lease_token: lease_token,
            fencing_token: fencing_token,
            governance_limit: governance_limit
          }
          when lease_token == attrs.lease_token and fencing_token == attrs.fencing_token and
                 is_map(governance_limit) ->
            {:error, "ERR invalid flow governance limit reservation"}

          _ungoverned_or_stale ->
            :ok
        end

      nil ->
        :ok

      :unavailable ->
        {:error, "ERR storage read failed"}

      {:error, _reason} ->
        {:error, "ERR storage read failed"}

      _invalid ->
        {:error, "ERR invalid flow record"}
    end
  rescue
    _decode_error -> {:error, "ERR invalid flow record"}
  end

  defp governance_limit_backend(:strict_global),
    do: Ferricstore.Flow.Governance.LimitStore

  defp governance_limit_backend(:approximate_global),
    do: Ferricstore.Flow.Governance.LimitCache

  defp many_return_mode(opts) do
    case Keyword.get(opts, :return, :items) do
      nil -> {:ok, :items}
      :items -> {:ok, :items}
      "items" -> {:ok, :items}
      "ITEMS" -> {:ok, :items}
      :ok_on_success -> {:ok, :ok_on_success}
      "ok_on_success" -> {:ok, :ok_on_success}
      "OK_ON_SUCCESS" -> {:ok, :ok_on_success}
      _ -> {:error, "ERR flow return must be items or ok_on_success"}
    end
  end

  defp extend_lease_return_mode(opts) do
    case Keyword.fetch(opts, :return) do
      :error ->
        {:ok, :record, opts}

      {:ok, value} when value in [nil, :record, "record", "RECORD"] ->
        {:ok, :record, Keyword.delete(opts, :return)}

      {:ok, value} when value in [:ok_on_success, "ok_on_success", "OK_ON_SUCCESS"] ->
        {:ok, :ok_on_success, Keyword.delete(opts, :return)}

      _ ->
        {:error, "ERR flow extend_lease return must be record or ok_on_success"}
    end
  end

  defp maybe_return_extend_lease({:ok, _record}, :ok_on_success), do: :ok
  defp maybe_return_extend_lease(result, _return_mode), do: result

  defp maybe_return_many_ok_on_success(result, :items), do: result
  defp maybe_return_many_ok_on_success(:ok, :ok_on_success), do: :ok

  defp maybe_return_many_ok_on_success({:ok, results}, :ok_on_success) when is_list(results) do
    if Enum.all?(results, &many_item_success?/1), do: :ok, else: {:ok, results}
  end

  defp maybe_return_many_ok_on_success(result, :ok_on_success), do: result

  defp maybe_return_terminal_local_items(:ok, ctx, attrs_list, :items) do
    results =
      Enum.map(attrs_list, fn attrs ->
        opts =
          case Map.get(attrs, :partition_key) do
            nil -> []
            partition_key -> [partition_key: partition_key]
          end

        case get(ctx, Map.fetch!(attrs, :id), opts) do
          {:ok, nil} -> {:error, "ERR flow not found"}
          {:ok, record} -> record
          {:error, _reason} = error -> error
        end
      end)

    {:ok, results}
  end

  defp maybe_return_terminal_local_items(result, _ctx, _attrs_list, _return_mode), do: result

  defp many_item_success?(:ok), do: true
  defp many_item_success?({:ok, _value}), do: true
  defp many_item_success?(_result), do: false

  defp validate_id(id) when is_binary(id) and id != "", do: :ok
  defp validate_id(_id), do: {:error, "ERR flow id must be a non-empty string"}

  defp validate_key_size(key) do
    if byte_size(key) <= Router.max_key_size() do
      :ok
    else
      {:error, "ERR key too large (max #{Router.max_key_size()} bytes)"}
    end
  end

  defp pipeline_claim_due_results(commands, ctx, acc, stats) do
    Ferricstore.Flow.PipelineClaimDue.results(commands, ctx, acc, stats, %{
      claim_due_result: &Ferricstore.Flow.ClaimDueAPI.result_resolved/4,
      return_records: &Ferricstore.Flow.ClaimDueAPI.return_records/5,
      normal_attrs: &Ferricstore.Flow.ClaimDueAPI.normal_attrs/3,
      normal_state_filter: &Ferricstore.Flow.ClaimDueAPI.normal_state_filter/1
    })
  end

  defp optional_boolean(opts, key, default) do
    case Keyword.get(opts, key, default) do
      value when is_boolean(value) -> {:ok, value}
      _ -> {:error, "ERR flow #{key} must be a boolean"}
    end
  end

  defp named_value_return_opts(opts) do
    case Keyword.fetch(opts, :values) do
      :error -> {:ok, nil}
      {:ok, true} -> {:ok, :all}
      {:ok, false} -> {:ok, []}
      {:ok, name} when is_binary(name) and name != "" -> {:ok, [name]}
      {:ok, names} when is_list(names) -> normalize_named_value_names(names)
      {:ok, _other} -> {:error, "ERR flow values must be true, false, a name, or a name list"}
    end
  end

  defp normalize_named_value_names(names) do
    names
    |> Enum.reduce_while({:ok, []}, fn
      name, {:ok, acc} when is_binary(name) and name != "" -> {:cont, {:ok, [name | acc]}}
      _bad, {:ok, _acc} -> {:halt, {:error, "ERR flow value name must be a non-empty string"}}
    end)
    |> case do
      {:ok, normalized} -> {:ok, normalized |> Enum.reverse() |> Enum.uniq()}
      {:error, _reason} = error -> error
    end
  end

  @max_exact_ms 9_007_199_254_740_991

  defp optional_now_ms(opts) do
    case Keyword.fetch(opts, :now_ms) do
      {:ok, value} when is_integer(value) and value >= 0 and value <= @max_exact_ms ->
        {:ok, value}

      {:ok, value} when is_integer(value) and value > @max_exact_ms ->
        {:error, "ERR flow now_ms exceeds maximum #{@max_exact_ms}"}

      {:ok, _value} ->
        {:error, "ERR flow now_ms must be a non-negative integer"}

      :error ->
        {:ok, nil}
    end
  end

  defp optional_partition_key(opts) do
    case Keyword.get(opts, :partition_key, nil) do
      nil -> {:ok, nil}
      :global -> {:ok, nil}
      value when is_binary(value) and value != "" -> {:ok, value}
      _ -> {:error, "ERR flow partition_key must be a non-empty string or :global"}
    end
  end

  defp now_ms, do: CommandTime.now_ms()
end
