defmodule Ferricstore.Flow.ClaimWaitWakeTest do
  @moduledoc "A claim that waits returns as soon as any command makes a Flow due for it."
  use ExUnit.Case, async: false
  @moduletag :flow

  @partition "tenant-wake"
  # Long enough that only a wake-up, not the end of the wait, answers in time.
  @block_ms 4_000
  @prompt_ms 1_500

  test "a transition" do
    id = new_flow()
    assert_woken(id, "next", fn -> transition(id, "next") end)
  end

  test "a transition of many Flows" do
    id = new_flow()

    assert_woken(id, "next", fn ->
      FerricStore.flow_transition_many(@partition, "queued", "next", [%{id: id, fencing_token: 0}])
    end)
  end

  test "a transition in a pipeline" do
    id = new_flow()

    assert_woken(id, "next", fn ->
      assert [result] =
               Ferricstore.Flow.pipeline_write_batch_independent(ctx(), [
                 {:flow_transition, id, "queued", "next", in_partition(fencing_token: 0)}
               ])

      result
    end)
  end

  test "a signal that moves the Flow" do
    id = new_flow()

    assert_woken(id, "next", fn ->
      FerricStore.flow_signal(
        id,
        in_partition(signal: "go", if_state: "queued", transition_to: "next")
      )
    end)
  end

  test "a retry without a delay" do
    id = new_flow()
    job = claim(id)

    assert_woken(id, "queued", fn ->
      FerricStore.flow_retry(
        id,
        job.lease_token,
        in_partition(
          fencing_token: job.fencing_token,
          run_at_ms: System.system_time(:millisecond)
        )
      )
    end)
  end

  test "a rewind" do
    id = new_flow()
    {:ok, [{created, _fields} | _]} = FerricStore.flow_history(id, in_partition([]))
    assert :ok = transition(id, "next", run_at_ms: System.system_time(:millisecond) + 60_000)

    assert_woken(id, "queued", fn ->
      FerricStore.flow_rewind(id, in_partition(to_event: created))
    end)
  end

  test "a spawn wakes the workers of the children" do
    parent = new_flow()
    child = "c-" <> parent

    assert_woken(child, "queued", fn -> spawn_child(parent, child, wait_state: "waiting") end)
  end

  test "the last child of a parent, however it ends" do
    for ending <- [
          :complete,
          :fail,
          :cancel,
          :complete_many,
          :complete_many_items,
          :fail_many,
          :cancel_many,
          :pipeline
        ] do
      parent = new_flow()
      child = "c-" <> parent
      assert :ok = spawn_child(parent, child, wait_state: "waiting", on_child_failed: :ignore)
      job = claim(child)
      assert_woken(parent, "all_done", fn -> finish(ending, child, job) end)
    end
  end

  test "a Flow that is its own parent, or its parent's parent, ends at once" do
    self = "wake-self-#{System.unique_integer([:positive])}"
    first = "wake-first-#{System.unique_integer([:positive])}"
    second = "second-" <> first

    # Someone waits, so that each end looks for whom to wake.
    waiting =
      Task.async(fn ->
        FerricStore.flow_claim_due("type-none", in_partition(worker: "w", block_ms: @block_ms))
      end)

    Process.sleep(100)

    for {id, parent} <- [{self, self}, {first, second}, {second, first}] do
      opts = in_partition(type: "type-" <> id, state: "queued", parent_flow_id: parent)
      assert :ok = FerricStore.flow_create(id, opts)
    end

    for id <- [self, first, second] do
      job = claim(id)
      ending = Task.async(fn -> finish(:complete, id, job) end)
      assert {:ok, :ok} = Task.yield(ending, 2_000) || Task.shutdown(ending, :brutal_kill)
    end

    Task.shutdown(waiting, :brutal_kill)
  end

  test "work held back in line is asked for now and then, not without a pause" do
    first = new_flow()
    type = "type-" <> first

    assert {:ok, _policy} =
             FerricStore.flow_policy_set(type, states: %{"line" => %{mode: "fifo"}})

    second = "second-" <> first

    for id <- [first <> "-a", second],
        do: assert(:ok = FerricStore.flow_create(id, in_partition(type: type, state: "line")))

    claim = &FerricStore.flow_claim_due(type, in_partition([worker: "w", state: "line"] ++ &1))
    assert {:ok, [job]} = claim.([])

    waiting = Task.async(fn -> claim.(block_ms: @block_ms) end)
    :erlang.trace(waiting.pid, true, [:receive])
    Process.sleep(1_000)
    assert woken_times(0) in 1..20

    assert :ok =
             FerricStore.flow_complete(
               job.id,
               job.lease_token,
               in_partition(fencing_token: job.fencing_token)
             )

    started = System.monotonic_time(:millisecond)
    assert {:ok, [%{id: ^second}]} = Task.await(waiting, 10_000)
    assert System.monotonic_time(:millisecond) - started < @prompt_ms
  end

  test "claims that wait behind the same line look again together, not each for itself" do
    {type, [job]} = held_back("shared", 1)

    waiting =
      for n <- 1..20 do
        task = Task.async(fn -> wait_in_line(type, "w-#{n}") end)
        :erlang.trace(task.pid, true, [:receive])
        task
      end

    Process.sleep(1_500)
    # Ten times a second, whatever their number.
    assert woken_times(0) in 5..45

    assert :ok = complete(job)
    assert [_one] = first_done(waiting, @prompt_ms)
    Enum.each(waiting, &Task.shutdown(&1, :brutal_kill))
  end

  test "a claim that got its Flow leaves the others their next look" do
    {type, jobs} = held_back("passed-on", 6)
    waiting = for n <- 1..6, do: Task.async(fn -> wait_in_line(type, "w-#{n}") end)
    Process.sleep(500)

    for job <- jobs, do: assert(:ok = complete(job))
    assert length(first_done(waiting, 1_500)) == 6
    Enum.each(waiting, &Task.shutdown(&1, :brutal_kill))
  end

  # A line in each of `count` partitions, its first Flow claimed and its second
  # held back by it.
  defp held_back(name, count) do
    type = "type-#{name}-#{System.unique_integer([:positive])}"

    assert {:ok, _policy} =
             FerricStore.flow_policy_set(type, states: %{"line" => %{mode: "fifo"}})

    jobs =
      for index <- 1..count do
        partition = "#{type}-#{index}"

        for order <- 1..2 do
          assert :ok =
                   FerricStore.flow_create("#{partition}-#{order}",
                     type: type,
                     state: "line",
                     partition_key: partition
                   )
        end

        assert {:ok, [job]} =
                 FerricStore.flow_claim_due(type,
                   worker: "first",
                   state: "line",
                   partition_key: partition
                 )

        job
      end

    {type, jobs}
  end

  defp complete(job) do
    FerricStore.flow_complete(job.id, job.lease_token,
      partition_key: job.partition_key,
      fencing_token: job.fencing_token
    )
  end

  defp wait_in_line(type, worker) do
    FerricStore.flow_claim_due(type,
      worker: worker,
      state: "line",
      partition_key: :any,
      limit: 1,
      block_ms: @block_ms
    )
  end

  defp first_done(tasks, timeout_ms) do
    for {_task, {:ok, {:ok, [_ | _] = jobs}}} <- Task.yield_many(tasks, timeout: timeout_ms),
        job <- jobs,
        do: job.id
  end

  defp woken_times(count) do
    wake = Ferricstore.Flow.ClaimWaiters.message()

    receive do
      {:trace, _pid, :receive, {^wake, _key}} -> woken_times(count + 1)
      {:trace, _pid, :receive, _other} -> woken_times(count)
    after
      0 -> count
    end
  end

  defp finish(:complete, id, job),
    do:
      FerricStore.flow_complete(
        id,
        job.lease_token,
        in_partition(fencing_token: job.fencing_token)
      )

  defp finish(:fail, id, job),
    do: FerricStore.flow_fail(id, job.lease_token, in_partition(fencing_token: job.fencing_token))

  defp finish(:cancel, id, job),
    do:
      FerricStore.flow_cancel(
        id,
        in_partition(lease_token: job.lease_token, fencing_token: job.fencing_token)
      )

  defp finish(:complete_many, _id, job),
    do: FerricStore.flow_complete_many(@partition, [item(job)])

  # Completes on the Flow's own shard and answers with the records.
  defp finish(:complete_many_items, id, job) do
    opts = [terminal_local_only: true, return: :items]

    assert {:ok, [%{id: ^id, state: "completed"}]} =
             FerricStore.flow_complete_many(@partition, [item(job)], opts)
  end

  defp finish(:fail_many, _id, job), do: FerricStore.flow_fail_many(@partition, [item(job)])
  defp finish(:cancel_many, _id, job), do: FerricStore.flow_cancel_many(@partition, [item(job)])

  defp finish(:pipeline, id, job) do
    [result] =
      Ferricstore.Flow.pipeline_write_batch_independent(ctx(), [
        {:flow_complete, id, job.lease_token, in_partition(fencing_token: job.fencing_token)}
      ])

    result
  end

  defp item(job), do: Map.take(job, [:id, :lease_token, :fencing_token])

  defp assert_woken(id, state, write) do
    type = "type-" <> id
    test = self()

    waiting =
      Task.async(fn ->
        send(test, :waiting)

        FerricStore.flow_claim_due(
          type,
          in_partition(worker: "w", state: state, block_ms: @block_ms)
        )
      end)

    assert_receive :waiting, 1_000
    Process.sleep(150)
    started = System.monotonic_time(:millisecond)
    result = write.()
    assert result == :ok or match?({:ok, _}, result), "the write failed: #{inspect(result)}"
    assert {:ok, [%{id: ^id}]} = Task.await(waiting, 10_000)
    waited = System.monotonic_time(:millisecond) - started
    assert waited < @prompt_ms, "woken for #{state} only after #{waited} ms"
  end

  defp transition(id, to, opts \\ []) do
    FerricStore.flow_transition(id, "queued", to, in_partition([fencing_token: 0] ++ opts))
  end

  defp spawn_child(parent, child, opts) do
    FerricStore.flow_spawn_children(
      parent,
      [%{id: child, type: "type-" <> child}],
      in_partition(
        [
          group_id: "g",
          wait: :all,
          fencing_token: 0,
          exhaust_to: %{success: "all_done", failure: "all_done"}
        ] ++ opts
      )
    )
  end

  defp claim(id) do
    assert {:ok, [job]} =
             FerricStore.flow_claim_due("type-" <> id, in_partition(worker: "w", state: "queued"))

    job
  end

  defp new_flow do
    id = "wake-#{System.unique_integer([:positive])}"
    assert :ok = FerricStore.flow_create(id, in_partition(type: "type-" <> id, state: "queued"))
    id
  end

  defp in_partition(opts), do: [partition_key: @partition] ++ opts
  defp ctx, do: FerricStore.Instance.get(:default)
end
