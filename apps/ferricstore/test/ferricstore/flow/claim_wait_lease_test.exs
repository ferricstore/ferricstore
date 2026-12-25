defmodule Ferricstore.Flow.ClaimWaitLeaseTest do
  use ExUnit.Case, async: false
  @moduletag :flow

  alias Ferricstore.Flow.{ClaimWaiters, ClaimWaiterScheduler}

  setup do
    n = System.unique_integer([:positive])
    {:ok, type: "claim-wait-lease-#{n}", partition: "claim-wait-lease-#{n}"}
  end

  test "a waiting claim takes a Flow over when its lease runs out",
       %{type: type, partition: partition} do
    :ok = FerricStore.flow_create("lease-1", type: type, partition_key: partition)
    assert {:ok, [_job]} = claim(type, partition, "gone", lease_ms: 400)

    {elapsed_ms, result} =
      timed(fn -> claim(type, partition, "next", state: "queued", block_ms: 5_000) end)

    assert {:ok, [%{id: "lease-1"}]} = result
    assert elapsed_ms in 200..1_500
  end

  test "it wakes for every way to name what it waits for", %{type: type, partition: partition} do
    :ok = FerricStore.flow_create("lease-1", type: type, partition_key: partition)
    assert {:ok, [_job]} = claim(type, partition, "gone", lease_ms: 300)

    for {opts, n} <-
          Enum.with_index([
            [states: ["queued", "other"], partition_key: partition],
            [state: "queued", partition_key: partition],
            [partition_key: partition],
            [state: "running", partition_key: partition],
            [state: "queued", partition_keys: [partition, partition <> "-other"], priority: 0],
            [state: "queued", partition_key: partition, limit: 10]
          ]) do
      {elapsed_ms, result} =
        timed(fn ->
          FerricStore.flow_claim_due(
            type,
            [worker: "worker-#{n}", block_ms: 5_000, lease_ms: 300] ++ opts
          )
        end)

      assert {:ok, [%{id: "lease-1"}]} = result
      assert elapsed_ms < 1_500, "#{inspect(opts)} waited #{elapsed_ms} ms"
    end
  end

  test "an automatic partition wakes a claim that names none", %{type: type} do
    id = type <> "-auto"
    :ok = FerricStore.flow_create(id, type: type)
    assert {:ok, [_job]} = FerricStore.flow_claim_due(type, worker: "gone", lease_ms: 300)

    {elapsed_ms, result} =
      timed(fn ->
        FerricStore.flow_claim_due(type, worker: "next", state: "queued", block_ms: 5_000)
      end)

    assert {:ok, [%{id: ^id}]} = result
    assert elapsed_ms < 1_500
  end

  test "a waiting claim sees leases taken after its wait began",
       %{type: type, partition: partition} do
    waiting =
      Task.async(fn ->
        timed(fn -> claim(type, partition, "next", state: "queued", block_ms: 8_000) end)
      end)

    wait_until_waiting(type, partition)

    # start_and_claim gives the Flow to this worker without a wake-up.
    assert {:ok, _job} =
             FerricStore.flow_start_and_claim("lease-1", type, "queued",
               partition_key: partition,
               worker: "gone",
               lease_ms: 500
             )

    assert {elapsed_ms, {:ok, [%{id: "lease-1"}]}} = Task.await(waiting, 10_000)
    assert elapsed_ms < 4_000
  end

  test "a claim that does not take over running Flows sleeps through a lease end",
       %{type: type, partition: partition} do
    :ok = FerricStore.flow_create("lease-1", type: type, partition_key: partition)
    assert {:ok, [_job]} = claim(type, partition, "gone", lease_ms: 50)
    Process.sleep(80)

    for state <- [[], [state: "queued"]] do
      waiting =
        Task.async(fn ->
          claim(type, partition, "next", [block_ms: 600, reclaim_expired: false] ++ state)
        end)

      Process.sleep(100)
      {:reductions, before} = Process.info(waiting.pid, :reductions)
      Process.sleep(400)
      {:reductions, later} = Process.info(waiting.pid, :reductions)

      assert {:ok, []} = Task.await(waiting)
      assert later - before < 60_000, "#{inspect(state)} used #{later - before} reductions"
    end
  end

  test "the lease end is only scheduled for the states the claim waits on", %{type: type} do
    assert ClaimWaiterScheduler.schedule_next_lease_end(%{}, type, "queued", nil, :any) == :ok
    assert ClaimWaiterScheduler.schedule_next_lease_end(%{}, type, "queued", nil, "p") == :ok
    assert ClaimWaiterScheduler.schedule_next_lease_end(%{}, :bad, "queued", nil, "p") == :ok
  end

  defp claim(type, partition, worker, opts) do
    FerricStore.flow_claim_due(type, [worker: worker, partition_key: partition] ++ opts)
  end

  defp timed(fun) do
    {micros, result} = :timer.tc(fun)
    {div(micros, 1_000), result}
  end

  defp wait_until_waiting(type, partition, tries \\ 100) do
    keys = ClaimWaiters.wait_keys(type, "queued", nil, partition)

    cond do
      Enum.any?(keys, &ClaimWaiters.has_live_waiter?/1) -> :ok
      tries == 0 -> flunk("the claim never waited")
      true -> Process.sleep(10) && wait_until_waiting(type, partition, tries - 1)
    end
  end
end
