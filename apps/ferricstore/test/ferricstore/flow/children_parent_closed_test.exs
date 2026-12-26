defmodule Ferricstore.Flow.ChildrenParentClosedTest do
  @moduledoc """
  What a spawn that waits for nobody does to its parent, and which children end
  with it. Replicas apply it from feature level 13 on.
  """
  use ExUnit.Case, async: false
  @moduletag :global_state

  alias Ferricstore.Cluster.FeatureLevel
  alias Ferricstore.Test.ShardHelpers

  @partition "tenant-children"

  setup_all do
    # Feature levels survive FLUSHDB, so raise them only on a throwaway data dir.
    isolated = ShardHelpers.setup_isolated_data_dir()
    on_exit(fn -> ShardHelpers.teardown_isolated_data_dir(isolated) end)
    supported = FeatureLevel.supported()

    assert {:ok, %{active: ^supported}} =
             FeatureLevel.raise(FerricStore.Instance.get(:default), supported)

    :ok
  end

  test "a parent that waits for nobody goes on in its success state" do
    {parent, [child]} = parent_with_children("dispatched")
    assert %{state: "dispatched", next_run_at_ms: due} = flow(parent)
    assert is_integer(due)

    complete(parent)
    assert %{state: "completed"} = flow(parent)
    assert %{state: "cancelled"} = flow(child)
  end

  test "a worker that already waits is woken for the parent" do
    parent = new_flow("p")
    %{type: type} = flow(parent)

    waiting =
      Task.async(fn ->
        FerricStore.flow_claim_due(type,
          worker: "w",
          state: "dispatched",
          partition_key: @partition,
          block_ms: 5_000
        )
      end)

    Process.sleep(200)
    started = System.monotonic_time(:millisecond)
    assert [_child] = spawn_children(parent, 1, exhaust_to: to("dispatched"))
    assert {:ok, [%{id: ^parent}]} = Task.await(waiting, 10_000)
    assert System.monotonic_time(:millisecond) - started < 2_000
  end

  test "abandoned children stay when their parent ends" do
    {parent, [child]} = parent_with_children("dispatched", on_parent_closed: :abandon_children)
    complete(parent)
    assert %{state: "queued"} = flow(child)
  end

  test "a spawn that ends its own parent leaves the new children to run" do
    {parent, [child]} = parent_with_children("completed")
    assert %{state: "completed", next_run_at_ms: nil} = flow(parent)
    assert %{state: "queued"} = flow(child)
    complete(child)
    assert %{state: "completed"} = flow(child)
  end

  test "a spawn that ends its own parent ends the children of earlier spawns" do
    {parent, [earlier]} = parent_with_children("dispatched")
    assert [new] = spawn_children(parent, 1, exhaust_to: to("completed"))
    assert %{state: "completed"} = flow(parent)
    assert %{state: "cancelled"} = flow(earlier)
    assert %{state: "queued"} = flow(new)
  end

  test "a spawn that ends its own parent counts for the grandparent" do
    grandparent = new_flow("g")

    assert [parent] =
             spawn_children(grandparent, 1,
               wait: :all,
               wait_state: "waiting",
               exhaust_to: to("all_done")
             )

    assert %{state: "waiting"} = flow(grandparent)
    assert [_child] = spawn_children(parent, 1, exhaust_to: to("completed"))
    assert %{state: "completed"} = flow(parent)
    assert %{state: "all_done"} = flow(grandparent)
  end

  test "one group's progress leaves the children of another group alone" do
    {parent, [unwaited]} = parent_with_children("dispatched")

    assert [first, second] =
             spawn_children(parent, 2,
               wait: :all,
               wait_state: "waiting",
               exhaust_to: to("all_done")
             )

    complete(first)
    assert %{state: "waiting"} = flow(parent)
    assert %{state: "queued"} = flow(second)
    assert %{state: "queued"} = flow(unwaited)

    complete(second)
    assert %{state: "all_done"} = flow(parent)
    assert %{state: "queued"} = flow(unwaited)

    complete(parent)
    assert %{state: "cancelled"} = flow(unwaited)
  end

  test "the first result of a group that waits for any ends only that group" do
    parent = new_flow("p")
    wait = [wait_state: "waiting", exhaust_to: to("next")]
    assert [open] = spawn_children(parent, 1, [wait: :all] ++ wait)
    assert [first, second] = spawn_children(parent, 2, [wait: :any] ++ wait)

    complete(first)
    assert %{state: "next"} = flow(parent)
    assert %{state: "cancelled"} = flow(second)
    assert %{state: "queued"} = flow(open)
  end

  test "a child that ends after its parent does not open the parent again" do
    parent = new_flow("p")
    group = [wait: :all, wait_state: "waiting", exhaust_to: to("all_done")]
    late = spawn_children(parent, 2, [on_parent_closed: :abandon_children] ++ group)

    assert :ok =
             FerricStore.flow_cancel(parent,
               fencing_token: flow(parent).fencing_token,
               partition_key: @partition
             )

    Enum.each(late, &complete/1)
    assert %{state: "cancelled", next_run_at_ms: nil} = flow(parent)
  end

  test "a child that ends after its parent leaves the children of the last spawn" do
    parent = new_flow("p")
    group = [wait: :all, wait_state: "waiting", exhaust_to: to("all_done")]
    [late] = spawn_children(parent, 1, [on_parent_closed: :abandon_children] ++ group)
    [last] = spawn_children(parent, 1, exhaust_to: to("completed"))
    assert %{state: "completed"} = flow(parent)

    complete(late)
    assert %{state: "completed"} = flow(parent)
    assert %{state: "queued"} = flow(last)
  end

  test "a group moves its parent into any state but running" do
    parent = new_flow("p")
    waiting = [wait: :all, wait_state: "waiting", exhaust_to: to("done")]

    for opts <- [
          [exhaust_to: to("running")],
          [exhaust_to: %{success: "done", failure: "running"}],
          Keyword.put(waiting, :wait_state, "running")
        ] do
      children = [%{id: unique("c"), type: "none"}]
      group = [group_id: "g", wait: :none, partition_key: @partition, fencing_token: 0]

      assert {:error, "ERR flow running state is only entered by FLOW.CLAIM_DUE"} =
               FerricStore.flow_spawn_children(parent, children, Keyword.merge(group, opts))
    end

    assert %{state: "queued"} = flow(parent)
  end

  defp parent_with_children(success, opts \\ []) do
    parent = new_flow("p")
    {parent, spawn_children(parent, 1, [exhaust_to: to(success)] ++ opts)}
  end

  defp to(success), do: %{success: success, failure: "failed"}

  defp new_flow(prefix) do
    id = unique(prefix)

    assert :ok =
             FerricStore.flow_create(id,
               type: "type-" <> id,
               state: "queued",
               partition_key: @partition
             )

    id
  end

  defp spawn_children(parent, count, opts) do
    ids = for _ <- 1..count, do: unique("c")

    assert :ok =
             FerricStore.flow_spawn_children(
               parent,
               Enum.map(ids, &%{id: &1, type: "type-" <> &1}),
               Keyword.merge(
                 [
                   group_id: unique("group"),
                   wait: :none,
                   partition_key: @partition,
                   fencing_token: flow(parent).fencing_token
                 ],
                 opts
               )
             )

    ids
  end

  defp complete(id) do
    %{type: type, state: state} = flow(id)

    assert {:ok, [claimed]} =
             FerricStore.flow_claim_due(type,
               worker: "w",
               state: state,
               partition_key: @partition
             )

    assert :ok =
             FerricStore.flow_complete(id, claimed.lease_token,
               fencing_token: claimed.fencing_token,
               partition_key: @partition
             )
  end

  defp flow(id) do
    {:ok, flow} = FerricStore.flow_get(id, partition_key: @partition)
    flow
  end

  defp unique(prefix), do: "#{prefix}-#{System.unique_integer([:positive])}"
end
