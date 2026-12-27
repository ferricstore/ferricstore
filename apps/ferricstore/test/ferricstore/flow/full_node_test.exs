defmodule Ferricstore.Flow.FullNodeTest do
  @moduledoc """
  A Flow that exists is worked on to its end while the disk and the memory of
  the node are nearly full, with the approvals, budgets, limits and effects its
  steps need.
  """
  use Ferricstore.Test.FlowCase

  alias Ferricstore.Store.DiskPressure

  @partition "tenant-full-node"
  # The slot of the memory guard's flag that refuses new keys.
  @keydir_full 1

  setup do
    ctx = FerricStore.Instance.get(:default)
    shards = 0..(ctx.shard_count - 1)

    on_exit(fn ->
      Enum.each(shards, &DiskPressure.clear_operational/1)
      :atomics.put(ctx.pressure_flags, @keydir_full, 0)
    end)

    fill = fn ->
      Enum.each(shards, &DiskPressure.set_operational/1)
      :atomics.put(ctx.pressure_flags, @keydir_full, 1)

      assert {:error, "ERR disk pressure" <> _rest} = FerricStore.set("full-node:new", "v")
    end

    {:ok, fill: fill}
  end

  test "is claimed, moved on, retried, signalled and completed", %{fill: fill} do
    type = unique_flow_id("full-node")
    [first, second, third] = for name <- ["a", "b", "c"], do: create!(name, type)
    fill.()

    claimed = claim!(type, "queued", first)
    lease = lease(claimed)

    assert {:ok, _value} =
             FerricStore.flow_value_put("notes",
               owner_flow_id: first,
               name: "notes",
               partition_key: @partition
             )

    assert {:ok, _record} = FerricStore.flow_extend_lease(first, claimed.lease_token, lease)

    assert :ok =
             FerricStore.flow_transition(
               first,
               "running",
               "checked",
               [lease_token: claimed.lease_token] ++ lease
             )

    checked = claim!(type, "checked", first)

    assert :ok =
             FerricStore.flow_retry(
               first,
               checked.lease_token,
               [run_at_ms: 1_000, error: "later"] ++ lease(checked)
             )

    again = claim!(type, "checked", first)

    assert :ok =
             FerricStore.flow_complete(first, again.lease_token, [result: "done"] ++ lease(again))

    failing = claim!(type, "queued", second)

    assert :ok =
             FerricStore.flow_fail(second, failing.lease_token, [error: "no"] ++ lease(failing))

    refute match?(
             {:error, _},
             FerricStore.flow_signal(third, signal: "wake", partition_key: @partition)
           )

    waiting = claim!(type, "queued", third)

    assert :ok =
             FerricStore.flow_cancel(
               third,
               [lease_token: waiting.lease_token] ++ lease(waiting)
             )

    states =
      for id <- [first, second, third] do
        {:ok, record} = FerricStore.flow_get(id, partition_key: @partition)
        record.state
      end

    assert states == ["completed", "failed", "cancelled"]
  end

  test "reserves and settles its effects", %{fill: fill} do
    type = unique_flow_id("full-node-effect")

    assert {:ok, _policy} =
             FerricStore.flow_policy_set(type,
               governance: %{
                 mode: "ledger",
                 circuits: %{
                   "effect:stripe.charge" => %{failure_threshold: 5, open_ms: 30_000}
                 },
                 audit: %{effect_events: true, denials: "all"}
               }
             )

    id = create!("effects", type)
    claimed = claim!(type, "queued", id)
    fill.()

    for {effect, settle} <- [
          charge: &FerricStore.flow_effect_confirm/3,
          mail: &FerricStore.flow_effect_fail/3,
          refund: &FerricStore.flow_effect_compensate/3
        ] do
      name = Atom.to_string(effect)

      assert {:ok, %{status: :reserved}} =
               FerricStore.flow_effect_reserve(
                 id,
                 name,
                 "stripe.charge",
                 [
                   lease_token: claimed.lease_token,
                   operation_digest: "digest-#{name}",
                   idempotency_key: name
                 ] ++ lease(claimed)
               )

      assert {:ok, _settled} =
               settle.(id, name, [lease_token: claimed.lease_token] ++ lease(claimed))
    end

    assert {:ok, events} = FerricStore.flow_governance_ledger(id, partition_key: @partition)

    assert Enum.map(events, & &1.kind) == [
             :effect_reserved,
             :effect_confirmed,
             :effect_reserved,
             :effect_failed,
             :effect_reserved,
             :effect_compensated
           ]
  end

  test "asks for approval and gets its answer", %{fill: fill} do
    fill.()
    [approved, rejected] = for n <- 1..2, do: unique_flow_id("full-node-approval-#{n}")

    for id <- [approved, rejected] do
      assert {:ok, %{status: :pending}} =
               FerricStore.flow_approval_request(id, flow_id: "flow-1", scope: @partition)
    end

    assert {:ok, %{status: :approved}} =
             FerricStore.flow_approval_approve(approved, approver: "ada")

    assert {:ok, %{status: :rejected}} =
             FerricStore.flow_approval_reject(rejected, approver: "ada")

    assert {:ok, listed} = FerricStore.flow_approval_list(scope: @partition, limit: 10)
    assert Enum.sort(Enum.map(listed, & &1.id)) == Enum.sort([approved, rejected])
  end

  test "spends a budget and settles it", %{fill: fill} do
    fill.()
    scope = unique_flow_id("full-node-budget")

    assert {:ok, %{used: 80}} =
             FerricStore.flow_budget_reserve(scope, 80,
               limit: 100,
               window_ms: 60_000,
               reservation_id: "one"
             )

    assert {:ok, %{used: 55}} = FerricStore.flow_budget_commit(scope, "one", 55)
    assert {:ok, %{used: 65}} = FerricStore.flow_budget_reserve(scope, 10, reservation_id: "two")
    assert {:ok, %{used: 55}} = FerricStore.flow_budget_release(scope, "two")
  end

  test "opens and closes a circuit", %{fill: fill} do
    fill.()
    scope = unique_flow_id("full-node-circuit")
    assert {:ok, %{status: :open}} = FerricStore.flow_circuit_open(scope, open_ms: 30_000)
    assert {:ok, %{status: :closed}} = FerricStore.flow_circuit_close(scope)
  end

  test "is claimed within its running limit, which it gives back", %{fill: fill} do
    type = unique_flow_id("full-node-limit")
    scope = unique_flow_id("full-node-limit-scope")
    ids = for name <- ["a", "b"], do: create!(name, type)
    fill.()

    assert {:ok, _lease} =
             FerricStore.flow_limit_lease(scope,
               shard_id: 0,
               amount: 1,
               limit: 1,
               ttl_ms: 30_000,
               now_ms: 1_000
             )

    limit = [governance_limit_scope: scope, governance_shard_id: 0]

    for _id <- ids do
      claimed = claim!(type, "queued", nil, limit)

      assert :ok =
               FerricStore.flow_complete(claimed.id, claimed.lease_token, limit ++ lease(claimed))
    end
  end

  test "its shared values are refused like strings", %{fill: fill} do
    fill.()
    assert {:error, "ERR disk pressure on shard " <> _rest} = FerricStore.flow_value_put("shared")
  end

  defp create!(name, type) do
    id = unique_flow_id("#{type}-#{name}")

    assert :ok =
             FerricStore.flow_create(id,
               type: type,
               state: "queued",
               partition_key: @partition,
               run_at_ms: 1_000,
               now_ms: 1_000
             )

    id
  end

  defp claim!(type, state, id, opts \\ []) do
    assert {:ok, [claimed]} =
             FerricStore.flow_claim_due(
               type,
               [
                 states: [state],
                 partition_key: @partition,
                 worker: "worker-1",
                 limit: 1,
                 now_ms: 1_001
               ] ++ opts
             )

    assert is_nil(id) or claimed.id == id
    claimed
  end

  defp lease(claimed),
    do: [partition_key: @partition, fencing_token: claimed.fencing_token, now_ms: 1_001]
end
