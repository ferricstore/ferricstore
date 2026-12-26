defmodule Ferricstore.Flow.RunningLimitTest do
  @moduledoc """
  A policy's running limit counts the Flows of a type that run at once, over
  every worker and partition. A claim is refused only when the places it asks
  for are really taken.
  """
  use Ferricstore.Test.FlowCase
  @moduletag :global_state

  alias Ferricstore.Flow.Governance.CreditLease
  alias Ferricstore.Flow.Governance.LimitStore
  alias Ferricstore.Flow.Keys
  alias Ferricstore.Store.Router

  @partition "tenant-running-limit"

  describe "claims over several shards" do
    test "without a partition key never run more than the limit" do
      type = governed_type(10)
      create(type, 14, partition_key: nil)

      assert {:ok, claimed} = claim(type, "worker", 10, partition_key: nil)
      assert length(claimed) == 10
      assert in_use(type) == 10

      assert {:error, %{code: "GOVERNANCE_LIMIT_EXCEEDED", free: 0}} =
               claim(type, "worker", 1, partition_key: nil)
    end

    test "of every priority never run more than the limit" do
      type = governed_type(3)
      for priority <- 0..2, do: create(type, 1, partition_key: nil, priority: priority)

      assert {:ok, [_, _, _]} = claim(type, "worker", 3, partition_key: nil)
      assert in_use(type) == 3
    end

    test "with a list of partition keys never run more than the limit" do
      type = governed_type(4)
      partitions = for index <- 1..12, do: "running-limit-#{index}"
      for partition <- partitions, do: create(type, 1, partition_key: partition)

      assert {:ok, claimed} = claim(type, "worker", 4, partition_keys: partitions)
      assert length(claimed) == 4
      assert in_use(type) == 4

      assert {:error, %{code: "GOVERNANCE_LIMIT_EXCEEDED"}} =
               claim(type, "worker", 1, partition_keys: partitions)
    end

    test "with expired and new Flows never run more than the limit" do
      type = governed_type(4)
      create(type, 2, now_ms: 1_000)
      assert {:ok, [_, _]} = claim(type, "first", 2, now_ms: 1_001, lease_ms: 100)
      create(type, 6, now_ms: 1_000)

      assert {:ok, claimed} = claim(type, "second", 4, now_ms: 5_000, lease_ms: 60_000)
      assert length(claimed) == 4
      assert {:ok, owner} = LimitStore.get(ctx(), scope(type), now_ms: 5_001)
      assert owner.leases |> Map.values() |> Enum.map(& &1.in_use) |> Enum.sum() == 4
    end
  end

  describe "places a claim did not use" do
    test "are free for another worker after a refused claim" do
      type = governed_type(2)
      create(type, 5)

      assert {:error, %{code: "GOVERNANCE_LIMIT_EXCEEDED", free: 2}} = claim(type, "a", 5)
      assert {:ok, [_, _]} = claim(type, other_worker("a"), 2)
    end

    test "are free for another worker after a claim that found fewer Flows" do
      type = governed_type(3)
      create(type, 1)

      assert {:ok, [_]} = claim(type, "a", 3)
      create(type, 2)
      assert {:ok, [_, _]} = claim(type, other_worker("a"), 2)
    end

    test "are free for another worker once a Flow is completed" do
      type = governed_type(1)
      create(type, 3)

      assert {:ok, [first]} = claim(type, "a", 1)
      assert :ok = complete(first)
      assert {:ok, [second]} = claim(type, other_worker("a"), 1)
      assert {:error, %{free: 0}} = claim(type, "a", 1)
      assert :ok = complete(second)
      assert {:ok, [_third]} = claim(type, "a", 1)
    end
  end

  test "a refusal tells how many places a claim can take" do
    type = governed_type(3)
    create(type, 6)

    assert {:ok, [_]} = claim(type, "a", 1)
    assert {:error, %{free: 2, limit: 3, requested: 3}} = claim(type, "a", 3)
    assert {:error, %{free: 2}} = claim(type, other_worker("a"), 3)
    assert {:ok, [_, _]} = claim(type, other_worker("a"), 2)
    assert {:error, %{free: 0}} = claim(type, "a", 1)
  end

  test "a limit raised by the policy counts at once" do
    type = governed_type(1)
    create(type, 4)
    assert {:ok, [_]} = claim(type, "a", 1)
    assert {:error, %{free: 0}} = claim(type, other_worker("a"), 1)

    set_limit(type, 3)
    assert {:ok, [_, _]} = claim(type, other_worker("a"), 2)

    set_limit(type, 2)
    assert {:error, %{free: 0, limit: 2}} = claim(type, "a", 1)
  end

  test "a refusal after the policy lowered the limit counts no places above it" do
    type = governed_type(5)
    create(type, 9)
    assert {:ok, [first, second, third | _]} = claim(type, "a", 5)
    for record <- [first, second, third], do: assert(:ok = complete(record))

    # Two Flows run, and the lease holds three idle places the limit has no more.
    set_limit(type, 2)
    assert {:error, %{free: 0, limit: 2, requested: 4}} = claim(type, "a", 4)
    assert {:error, %{free: 0, limit: 2}} = claim(type, other_worker("a"), 4)

    set_limit(type, 4)
    assert {:error, %{free: 2, limit: 4}} = claim(type, "a", 3)
    assert {:ok, [_, _]} = claim(type, "a", 2)
  end

  test "a spend counts although the lease sent with it is refused" do
    scope = unique_flow_id("limit-lease-refused")
    lease!(scope, 0, 2, 2)

    # The claim read the record while its lease had no idle place: they came back
    # before its request for new ones, which the full limit refuses.
    assert {:ok, %{reservation_ids: [reservation_id]}} =
             LimitStore.lease_and_spend(ctx(), scope,
               shard_id: 0,
               lease_amount: 1,
               amount: 1,
               ttl_ms: 1_000,
               now_ms: 1_001
             )

    assert {:ok, owner} =
             LimitStore.release(ctx(), scope,
               shard_id: 0,
               reservation_ids: [reservation_id],
               now_ms: 1_002
             )

    assert owner.leases[0].in_use == 0
  end

  test "a claim whose clock is behind the last one is not refused" do
    type = governed_type(2)
    create(type, 2)
    assert {:ok, [_]} = claim(type, "a", 1)

    # Another node's clock, or a claim that was applied out of order.
    push_last_spend(type, 200)
    assert {:ok, [_]} = claim(type, "a", 1)
  end

  test "workers that claim at the same time share the limit and never get stuck" do
    type = governed_type(3)
    create(type, 40)
    parent = self()

    workers =
      for worker <- 1..6 do
        Task.async(fn -> drain(type, "worker-#{worker}", parent, 200) end)
      end

    done = workers |> Task.await_many(60_000) |> List.flatten()

    assert length(Enum.uniq(done)) == 40
    assert max_running() <= 3
    assert in_use(type) == 0
  end

  test "claims of one worker at the same time are not refused over their clocks" do
    type = governed_type(400)
    create(type, 200)

    results =
      1..200
      |> Task.async_stream(fn _index -> claim(type, "a", 1) end,
        max_concurrency: 200,
        timeout: 60_000
      )
      |> Enum.map(fn {:ok, result} -> result end)

    assert [] = Enum.reject(results, &match?({:ok, [_]}, &1))
  end

  describe "cluster feature level 13" do
    setup do
      isolated = ShardHelpers.setup_isolated_data_dir()
      on_exit(fn -> ShardHelpers.teardown_isolated_data_dir(isolated) end)
    end

    test "a lease takes the idle credits of other shards" do
      raise_level()
      scope = unique_flow_id("limit-gather")
      lease!(scope, 0, 1, 2)
      lease!(scope, 1, 1, 2)

      assert {:ok, %{owner: owner, lease: lease}} =
               LimitStore.lease(ctx(), scope,
                 shard_id: 2,
                 amount: 2,
                 ttl_ms: 1_000,
                 now_ms: 1_001
               )

      assert lease.available == 2
      assert owner.free == 0
      assert Enum.map(0..1, &owner.leases[&1].available) == [0, 0]
    end

    test "a lease takes no idle credits when they are not enough" do
      raise_level()
      scope = unique_flow_id("limit-gather-short")
      lease!(scope, 0, 1, 2)
      lease!(scope, 1, 1, 2)

      assert {:error, %{free: 2}} =
               LimitStore.lease(ctx(), scope,
                 shard_id: 2,
                 amount: 3,
                 ttl_ms: 1_000,
                 now_ms: 1_001
               )

      assert {:ok, owner} = LimitStore.get(ctx(), scope, now_ms: 1_001)
      assert Enum.map(0..1, &owner.leases[&1].available) == [1, 1]
    end

    test "a claim takes places that are idle on two shards" do
      raise_level()
      type = governed_type(2)
      create(type, 4)
      workers = distinct_workers(3)
      [a, b, c] = workers
      assert {:ok, [first]} = claim(type, a, 1)
      assert {:ok, [second]} = claim(type, b, 1)
      assert :ok = complete(first)
      assert :ok = complete(second)
      assert {:ok, [_, _]} = claim(type, c, 2)
    end

    test "a shard can spend the credits another shard asked for" do
      scope = unique_flow_id("limit-reclaim")
      lease!(scope, 0, 2, 2)

      # Below the level the refusal marks both credits of shard 0.
      assert {:error, %{code: "GOVERNANCE_LIMIT_EXCEEDED"}} =
               LimitStore.lease(ctx(), scope,
                 shard_id: 1,
                 amount: 3,
                 ttl_ms: 1_000,
                 now_ms: 1_001
               )

      raise_level()

      assert {:ok, %{lease: %{available: 0, in_use: 2, pending_reclaim: 0}}} =
               LimitStore.spend(ctx(), scope, shard_id: 0, amount: 2, now_ms: 1_002)
    end
  end

  defp drain(_type, _worker, _parent, 0), do: []

  defp drain(type, worker, parent, tries) do
    case claim(type, worker, 2) do
      {:ok, [_ | _] = records} ->
        send(parent, {:running, System.monotonic_time(), length(records)})
        Process.sleep(2)

        Enum.map(records, fn record ->
          send(parent, {:running, System.monotonic_time(), -1})
          assert :ok = complete(record)
          record.id
        end) ++ drain(type, worker, parent, tries)

      {:ok, []} ->
        []

      {:error, %{code: "GOVERNANCE_LIMIT_EXCEEDED", free: free}} ->
        ids =
          with 1 <- free,
               {:ok, [record]} <- claim(type, worker, 1) do
            send(parent, {:running, System.monotonic_time(), 1})
            Process.sleep(1)
            send(parent, {:running, System.monotonic_time(), -1})
            assert :ok = complete(record)
            [record.id]
          else
            _refused -> []
          end

        Process.sleep(5)
        ids ++ drain(type, worker, parent, tries - 1)
    end
  end

  defp max_running do
    []
    |> collect_events()
    |> Enum.sort()
    |> Enum.reduce({0, 0}, fn {_at, change}, {running, max} ->
      {running + change, max(max, running + change)}
    end)
    |> elem(1)
  end

  defp collect_events(acc) do
    receive do
      {:running, at, change} -> collect_events([{at, change} | acc])
    after
      0 -> acc
    end
  end

  defp raise_level,
    do: assert({:ok, %{active: 13}} = FerricStore.raise_cluster_feature_level(13))

  defp ctx, do: FerricStore.Instance.get(:default)

  defp governed_type(limit) do
    type = unique_flow_id("running-limit")
    set_limit(type, limit)
    type
  end

  defp set_limit(type, limit) do
    assert {:ok, _policy} =
             FerricStore.flow_policy_set(type,
               governance: %{limits: %{"running" => %{limit: limit}}}
             )
  end

  # `partition_key: nil` leaves the partition to the server.
  defp create(type, count, opts \\ []) do
    opts = [type: type, state: "queued"] ++ with_partition(opts)

    for _index <- 1..count,
        do: assert(:ok = FerricStore.flow_create(unique_flow_id("limited"), opts))
  end

  defp claim(type, worker, limit, opts \\ []) do
    defaults = [states: ["queued"], worker: worker, limit: limit, lease_ms: 30_000]
    FerricStore.flow_claim_due(type, Keyword.merge(defaults, with_partition(opts)))
  end

  defp with_partition(opts) do
    if Keyword.has_key?(opts, :partition_keys),
      do: opts,
      else:
        opts
        |> Keyword.put_new(:partition_key, @partition)
        |> Keyword.reject(fn {_key, value} -> is_nil(value) end)
  end

  defp complete(record) do
    FerricStore.flow_complete(record.id, record.lease_token,
      partition_key: record.partition_key,
      fencing_token: record.fencing_token
    )
  end

  defp other_worker(worker) do
    shard = shard_id(worker)
    Enum.find(names(), &(shard_id(&1) != shard))
  end

  defp distinct_workers(count), do: names() |> Enum.uniq_by(&shard_id/1) |> Enum.take(count)
  defp names, do: for(index <- 1..200, do: "other-#{index}")
  defp shard_id(worker), do: :erlang.phash2(worker, ctx().shard_count)

  defp scope(type) do
    "flow-running:" <> (:sha256 |> :crypto.hash(type) |> Base.url_encode64(padding: false))
  end

  defp in_use(type) do
    assert {:ok, owner} = LimitStore.get(ctx(), scope(type))
    owner.leases |> Map.values() |> Enum.map(& &1.in_use) |> Enum.sum()
  end

  defp lease!(scope, shard_id, amount, limit) do
    assert {:ok, _lease} =
             LimitStore.lease(ctx(), scope,
               shard_id: shard_id,
               amount: amount,
               limit: limit,
               ttl_ms: 1_000,
               now_ms: 1_000
             )
  end

  # Moves the last spend of every lease ahead of this node's clock.
  defp push_last_spend(type, ahead_ms) do
    key = Keys.governance_limit_key(scope(type))
    assert {:ok, owner} = LimitStore.get(ctx(), scope(type))
    [shard_id] = Map.keys(owner.leases)
    now_ms = System.system_time(:millisecond) + ahead_ms

    take = [shard_id: shard_id, amount: 1, now_ms: now_ms]
    assert {:ok, _lease} = LimitStore.lease(ctx(), scope(type), [ttl_ms: 30_000] ++ take)
    assert {:ok, %{reservation_ids: ids}} = LimitStore.spend(ctx(), scope(type), take)

    assert {:ok, _owner} =
             LimitStore.release(ctx(), scope(type), shard_id: shard_id, reservation_ids: ids)

    assert {:ok, owner} =
             Ferricstore.Flow.Governance.LimitRecord.decode_owner(Router.get(ctx(), key))

    assert %CreditLease.Lease{last_spend_at_ms: ^now_ms} = owner.leases[shard_id]
  end
end
