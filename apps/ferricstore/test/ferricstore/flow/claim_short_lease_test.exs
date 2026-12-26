defmodule Ferricstore.Flow.ClaimShortLeaseTest do
  @moduledoc """
  A claim takes several steps, over states, priorities, partitions and shards.
  When a lease ends before the claim does, a later step takes the same Flow
  over again: the claim answers with the lease that counts, once.
  """

  use ExUnit.Case, async: false
  @moduletag :flow

  @in_partition [partition_key: "p"]

  for {name, partition, opts} <- [
        {"one state of a partition", @in_partition, [state: "queued", partition_key: "p"]},
        {"any state of a partition", @in_partition, [partition_key: "p"]},
        {"several partitions", @in_partition, [state: "queued", partition_keys: ["p", "q"]]},
        {"any partition", @in_partition, [state: "queued", partition_key: :any]},
        {"automatic partitions", [], [state: "queued"]}
      ] do
    test "a claim of #{name} returns a Flow once when its lease ends meanwhile" do
      type = "claim-short-lease-#{System.unique_integer([:positive])}"
      partition = unquote(partition)
      ids = for n <- 1..2, do: "#{type}-#{n}"
      for id <- ids, do: :ok = FerricStore.flow_create(id, [type: type] ++ partition)

      for _claim <- 1..10 do
        assert {:ok, jobs} =
                 FerricStore.flow_claim_due(
                   type,
                   [worker: "w", lease_ms: 1, limit: 10] ++ unquote(opts)
                 )

        assert ids == jobs |> Enum.map(& &1.id) |> Enum.sort()

        for job <- jobs do
          assert {:ok, %{fencing_token: current}} = FerricStore.flow_get(job.id, partition)
          assert job.fencing_token == current
        end

        Process.sleep(2)
      end
    end
  end
end
