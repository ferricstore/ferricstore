defmodule Ferricstore.Flow.ClaimWake do
  @moduledoc false
  # Wakes the claims that wait (`FLOW.CLAIM_DUE ... BLOCK`, and workers that
  # subscribed) for what a write made due.
  #
  # Blocked claims wait in each node's own registry (`ClaimWaiters`), so the node
  # that wrote a Flow wakes its own and sends the wake-up to the other members
  # (`Ferricstore.Cluster.Relay`). A wake-up is only a hint: the claim itself
  # decides what it gets, and one that waits looks again now and then
  # (`ClaimDueAPI`).

  alias Ferricstore.Cluster.Relay
  alias Ferricstore.Flow.{ClaimWaiters, Keys, LMDB}
  alias Ferricstore.Store.Router

  @default_priority 0
  @min_wake_budget_per_ready_bucket 8

  @type hint :: {:ready, tuple()} | {:scheduled, tuple()}

  @doc false
  # After a write whose attributes name the type and state of the Flows it made.
  @spec after_create(result, map() | [map()]) :: result when result: term()
  def after_create(result, attrs) do
    if waiters_anywhere?() do
      result
      |> written(List.wrap(attrs))
      |> Enum.flat_map(&attrs_hints/1)
      |> notify()
    end

    result
  end

  @doc false
  # After a write that moved stored Flows: their types, and what became due with
  # them, are in the store.
  @spec after_move(result, FerricStore.Instance.t(), map() | [map()]) :: result
        when result: term()
  def after_move(result, ctx, attrs) do
    if waiters_anywhere?() do
      result |> written(List.wrap(attrs)) |> moved_hints(ctx) |> notify()
    end

    result
  end

  @doc false
  # After a write that ended Flows: one may have been the last child its parent
  # waited for.
  @spec after_end(result, FerricStore.Instance.t(), map() | [map()]) :: result
        when result: term()
  def after_end(result, ctx, attrs) do
    if waiters_anywhere?() do
      result |> written(List.wrap(attrs)) |> ended_hints(ctx) |> notify()
    end

    result
  end

  @doc false
  # After a signal, which moves its Flow only when it names a state for it.
  def after_signal(result, ctx, %{transition_to: _state} = attrs),
    do: after_move(result, ctx, attrs)

  def after_signal(result, _ctx, _attrs), do: result

  @doc false
  # After a spawn: its children are due, and so is a parent that waits for nobody.
  def after_spawn(result, ctx, attrs) do
    if succeeded?(result) and waiters_anywhere?() do
      children = attrs |> Map.get(:children, []) |> Enum.flat_map(&attrs_hints/1)
      parent = if Map.get(attrs, :wait) == :none, do: moved_hints([attrs], ctx), else: []
      notify(children ++ parent)
    end

    result
  end

  @doc false
  # After a pipeline's run of commands, one result for each command.
  def after_commands(results, ctx, commands) do
    if waiters_anywhere?() do
      written = written(results, commands)

      [
        for({_key, {:flow_create, _state_key, attrs}} <- written, do: attrs_hints(attrs)),
        moved_hints(for(command <- written, attrs <- moved_attrs(command), do: attrs), ctx),
        ended_hints(
          for({op, attrs} when op in [:complete, :fail, :cancel] <- written, do: attrs),
          ctx
        )
      ]
      |> List.flatten()
      |> notify()
    end

    results
  end

  @doc false
  # Wakes this node's blocked claims for wake-ups another member relayed.
  @spec wake_relayed(list()) :: non_neg_integer()
  def wake_relayed(hints) when is_list(hints) do
    if ClaimWaiters.any_waiters?(),
      do: hints |> Enum.filter(&hint?/1) |> notify_here(),
      else: 0
  end

  defp waiters_anywhere?, do: ClaimWaiters.any_waiters?() or Relay.peers() != []

  # A signal moves its Flow only when it names a state for it, and a step keeps its
  # lease.
  defp moved_attrs({_key, {:flow_signal, _state_key, %{transition_to: _to} = attrs}}), do: [attrs]
  defp moved_attrs({_key, {:flow_transition, _state_key, attrs}}), do: [attrs]
  defp moved_attrs({_key, {:flow_rewind, _state_key, attrs}}), do: [attrs]
  defp moved_attrs({:retry, attrs}), do: [attrs]
  defp moved_attrs(_command), do: []

  # What of `items` the write took: a batch answers for each, or for all at once.
  defp written({:ok, results}, items) when is_list(results), do: written(results, items)

  defp written(results, items) when is_list(results) do
    if length(results) == length(items),
      do: for({result, item} <- Enum.zip(results, items), succeeded?(result), do: item),
      else: []
  end

  defp written(result, items), do: if(succeeded?(result), do: items, else: [])

  defp succeeded?(:ok), do: true
  defp succeeded?({:ok, {:error, _reason}}), do: false
  defp succeeded?({:ok, _value}), do: true
  defp succeeded?(_result), do: false

  defp attrs_hints(%{type: type} = attrs) when is_binary(type) do
    state = Map.get(attrs, :state)
    due_at_ms = Map.get(attrs, :run_at_ms)
    now_ms = Map.get(attrs, :now_ms) || Ferricstore.CommandTime.now_ms()

    [
      hint(type, state, Map.get(attrs, :priority), Map.get(attrs, :partition_key),
        due_at_ms: due_at_ms,
        now_ms: now_ms
      )
    ]
  end

  defp attrs_hints(_attrs), do: []

  defp hint(type, state, priority, partition_key, due_at_ms: due_at_ms, now_ms: now_ms) do
    priority = priority || @default_priority

    if is_integer(due_at_ms) and due_at_ms > now_ms,
      do: {:scheduled, {type, state, priority, partition_key, due_at_ms, 1}},
      else: {:ready, {type, state, priority, partition_key, 1}}
  end

  defp state_key(%{id: id} = attrs), do: Keys.state_key(id, Map.get(attrs, :partition_key))

  defp moved_hints([], _ctx), do: []

  defp moved_hints(attrs_list, ctx) do
    ctx
    |> stored_values(Enum.map(attrs_list, &state_key/1))
    |> Enum.zip(attrs_list)
    |> Enum.flat_map(fn {value, attrs} ->
      value |> decoded() |> Enum.map(&moved_to(&1, attrs))
    end)
    |> flow_hints(ctx)
  end

  # Most Flows that end have no parent to tell, which needs no decoding.
  defp ended_hints([], _ctx), do: []

  defp ended_hints(attrs_list, ctx) do
    values = stored_values(ctx, Enum.map(attrs_list, &state_key/1))

    values
    |> Enum.zip(Router.flow_terminal_after_noop_flags(values))
    |> Enum.flat_map(fn {value, alone?} -> if alone?, do: [], else: decoded(value) end)
    |> flow_hints(ctx)
  end

  # A node that does not lead the shard may not have applied the move yet, but the
  # write says where it went.
  defp moved_to(flow, %{to_state: state} = attrs), do: moved_to(flow, state, attrs)
  defp moved_to(flow, %{transition_to: state} = attrs), do: moved_to(flow, state, attrs)
  defp moved_to(flow, _attrs), do: flow

  defp moved_to(%{state: state} = flow, state, _attrs), do: flow

  defp moved_to(flow, state, attrs) when is_binary(state) do
    due_at_ms = Map.get(attrs, :run_at_ms) || Ferricstore.CommandTime.now_ms()
    Map.merge(flow, %{state: state, next_run_at_ms: due_at_ms})
  end

  defp moved_to(flow, _state, _attrs), do: flow

  # A Flow that ended makes nothing due itself, so the walk goes on with its
  # parent, and further up while parents end with it. A client names a Flow's
  # parent as it likes, also the Flow itself: no Flow is looked at twice.
  defp flow_hints(flows, ctx),
    do: flow_hints(flows, MapSet.new(flows, &state_key/1), ctx)

  defp flow_hints([], _seen, _ctx), do: []

  defp flow_hints(flows, seen, ctx) do
    now_ms = Ferricstore.CommandTime.now_ms()
    {ended, live} = Enum.split_with(flows, &LMDB.terminal_state?(&1.state))

    # When the last child of each parent ended.
    parents =
      for flow <- ended, key <- parent_key(flow), key not in seen, reduce: %{} do
        parents -> Map.update(parents, key, updated_at(flow), &max(&1, updated_at(flow)))
      end

    {keys, ended_at} = Enum.unzip(parents)

    next =
      for {value, at_ms} <- Enum.zip(stored_values(ctx, keys), ended_at),
          parent <- decoded(value),
          moved_by_child?(parent, at_ms),
          do: parent

    for(flow <- live, due?(flow), do: flow_hint(flow, now_ms)) ++
      flow_hints(next, MapSet.union(seen, MapSet.new(keys)), ctx)
  end

  # A parent that ended before its child has told its own parent already.
  defp moved_by_child?(parent, child_ended_at_ms),
    do: not LMDB.terminal_state?(parent.state) or updated_at(parent) >= child_ended_at_ms

  defp updated_at(flow), do: Map.get(flow, :updated_at_ms) || 0

  # A running Flow is due only at the end of its lease, which waiting claims look
  # up themselves.
  defp due?(%{state: "running"}), do: false
  defp due?(flow), do: is_integer(Map.get(flow, :next_run_at_ms))

  defp flow_hint(flow, now_ms) do
    hint(flow.type, flow.state, Map.get(flow, :priority), Map.get(flow, :partition_key),
      due_at_ms: flow.next_run_at_ms,
      now_ms: now_ms
    )
  end

  defp parent_key(%{parent_flow_id: parent} = flow) when is_binary(parent) and parent != "" do
    partition_key = Map.get(flow, :parent_partition_key) || Map.get(flow, :partition_key)
    [Keys.state_key(parent, partition_key)]
  end

  defp parent_key(_flow), do: []

  defp stored_values(_ctx, []), do: []

  # The write is done: what a wake-up cannot read must not fail it.
  defp stored_values(ctx, state_keys) do
    ctx
    |> Router.flow_batch_get_state_keys_with_status(state_keys)
    |> Enum.map(&if(is_binary(&1), do: &1))
  rescue
    _unavailable -> Enum.map(state_keys, fn _key -> nil end)
  catch
    :exit, _unavailable -> Enum.map(state_keys, fn _key -> nil end)
  end

  defp decoded(value) when is_binary(value) do
    case Ferricstore.Flow.decode_record(value) do
      %{type: type, state: state} = flow when is_binary(type) and is_binary(state) -> [flow]
      _unreadable -> []
    end
  rescue
    _unreadable -> []
  end

  defp decoded(_missing), do: []

  defp notify([]), do: 0

  defp notify(hints) do
    Relay.forward_claim_hints(hints)
    notify_here(hints)
  end

  defp hint?({:ready, {type, state, _priority, _partition_key, limit}}),
    do: is_binary(type) and is_binary(state) and is_integer(limit)

  defp hint?({:scheduled, {type, state, _priority, _partition_key, run_at, limit}}),
    do: is_binary(type) and is_binary(state) and is_integer(run_at) and is_integer(limit)

  defp hint?(_hint), do: false

  defp notify_here(hints) do
    {ready, scheduled} =
      Enum.reduce(hints, {[], %{}}, fn
        {:ready, hint}, {ready, scheduled} ->
          {[hint | ready], scheduled}

        {:scheduled, hint}, {ready, scheduled} ->
          {ready, Map.update(scheduled, hint, 1, &(&1 + 1))}
      end)

    Enum.each(scheduled, fn
      {{type, state, priority, partition_key, run_at_ms, limit}, occurrences} ->
        if waiting_for?(type, state, priority, partition_key) do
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

    ClaimWaiters.notify_ready_many(ready, @min_wake_budget_per_ready_bucket)
  end

  defp waiting_for?(type, state, priority, partition_key) do
    type
    |> ClaimWaiters.ready_keys(state, priority, partition_key)
    |> Enum.any?(&ClaimWaiters.has_live_waiter?/1)
  end
end
