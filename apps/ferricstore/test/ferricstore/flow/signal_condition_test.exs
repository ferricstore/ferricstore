defmodule Ferricstore.Flow.SignalConditionTest do
  @moduledoc """
  A repeated signal and a signal's IF_STATE answer the same on a server whose
  feature level was never raised and on one that has them all.
  """
  use ExUnit.Case, async: false
  @moduletag :global_state

  alias Ferricstore.Cluster.FeatureLevel
  alias Ferricstore.Test.ShardHelpers

  @partition "tenant-signal"

  setup_all do
    # Feature levels survive FLUSHDB, so raise them only on a throwaway data dir.
    isolated = ShardHelpers.setup_isolated_data_dir()
    on_exit(fn -> ShardHelpers.teardown_isolated_data_dir(isolated) end)
    :ok
  end

  test "signals below the feature levels and at the last one" do
    ctx = FerricStore.Instance.get(:default)
    assert {:ok, %{active: 0}} = FeatureLevel.status(ctx)
    check_signals()

    supported = FeatureLevel.supported()
    assert {:ok, %{active: ^supported}} = FeatureLevel.raise(ctx, supported)
    check_signals()
  end

  defp check_signals do
    check_repeat()
    check_repeat_after_move()
    check_condition_alone()
    check_condition_in_a_batch()
    check_condition_after_a_move_in_a_batch()
    check_repeat_without_a_partition()
    check_empty_target()
    check_unknown_flow()
  end

  # The second event answers OK and adds nothing.
  defp check_repeat do
    id = waiting_flow()
    opts = [signal: "paid", idempotency_key: "evt-1", values: %{"amount" => "10"}]

    assert :ok = signal(id, opts ++ [now_ms: 1_100])
    assert :ok = signal(id, opts ++ [now_ms: 1_200])
    assert [:ok] = batch([{id, opts ++ [now_ms: 1_300]}])

    assert %{version: 2} = flow(id)
    assert {:ok, [_created, _signaled]} = history(id)

    assert {:error, "ERR flow signal idempotency conflict"} =
             signal(id, Keyword.put(opts, :values, %{"amount" => "11"}))
  end

  defp check_repeat_after_move do
    id = waiting_flow()

    opts = [
      signal: "paid",
      idempotency_key: "evt-2",
      if_state: "waiting",
      transition_to: "verify"
    ]

    assert :ok = signal(id, opts)
    assert :ok = signal(id, opts)
    assert %{state: "verify", version: 2} = flow(id)
  end

  # IF_STATE holds for a signal that moves nothing, too.
  defp check_condition_alone do
    id = waiting_flow()

    assert {:error, "ERR flow state mismatch"} = signal(id, signal: "paid", if_state: "review")

    assert {:error, "ERR flow state mismatch"} =
             signal(id, signal: "paid", if_state: ["review", "verify"])

    assert %{state: "waiting", version: 1} = flow(id)
    assert :ok = signal(id, signal: "paid", if_state: "waiting")
    assert :ok = signal(id, signal: "paid", if_state: ["review", "waiting"])
    assert %{state: "waiting", version: 3} = flow(id)

    # A repeat of what was applied still answers OK once the Flow moved on.
    once = [signal: "seen", if_state: "waiting", idempotency_key: "evt-3"]
    assert :ok = signal(id, once)
    assert :ok = signal(id, signal: "go", if_state: "waiting", transition_to: "review")
    assert :ok = signal(id, once)
    assert %{state: "review", version: 5} = flow(id)
  end

  defp check_condition_in_a_batch do
    [first, second] = [waiting_flow(), waiting_flow()]

    assert [{:error, "ERR flow state mismatch"}, :ok] =
             batch([
               {first, [signal: "paid", if_state: "review"]},
               {second, [signal: "paid", if_state: "waiting"]}
             ])

    assert %{version: 1} = flow(first)
    assert %{version: 2} = flow(second)
  end

  # The signals of a batch run in order, so each meets the state the one before it left.
  defp check_condition_after_a_move_in_a_batch do
    id = waiting_flow()

    assert [:ok, :ok, {:error, "ERR flow state mismatch"}] =
             batch([
               {id, [signal: "go", if_state: "waiting", transition_to: "review"]},
               {id, [signal: "paid", if_state: "review"]},
               {id, [signal: "paid", if_state: "waiting"]}
             ])

    assert %{state: "review", version: 3} = flow(id)
  end

  # A Flow without a partition lives in one its id picks, and so do its signals.
  defp check_repeat_without_a_partition do
    id = "signal-condition-auto-#{System.unique_integer([:positive])}"
    assert :ok = FerricStore.flow_create(id, type: "signal-condition", state: "waiting")
    once = [signal: "go", if_state: "waiting", idempotency_key: "evt-4"]
    assert :ok = FerricStore.flow_signal(id, once)

    assert :ok =
             FerricStore.flow_signal(id,
               signal: "move",
               if_state: "waiting",
               transition_to: "review"
             )

    assert :ok = FerricStore.flow_signal(id, once)
    assert {:ok, %{state: "review", version: 3}} = FerricStore.flow_get(id)
  end

  defp check_empty_target do
    id = waiting_flow()

    assert {:error, "ERR flow transition_to must be a non-empty string"} =
             signal(id, signal: "paid", if_state: "waiting", transition_to: "")

    assert %{version: 1} = flow(id)
  end

  defp check_unknown_flow do
    assert {:error, "ERR flow not found"} =
             signal("signal-condition-none", signal: "paid", if_state: "waiting")
  end

  defp signal(id, opts), do: FerricStore.flow_signal(id, [partition_key: @partition] ++ opts)

  defp batch(signals) do
    attrs =
      for {id, opts} <- signals do
        assert {:ok, attrs} =
                 Ferricstore.Flow.Signal.attrs(id, [partition_key: @partition] ++ opts)

        attrs
      end

    ctx = FerricStore.Instance.get(:default)
    Ferricstore.Flow.Signal.write_many(ctx, attrs)
  end

  defp flow(id) do
    assert {:ok, flow} = FerricStore.flow_get(id, partition_key: @partition)
    flow
  end

  defp history(id), do: FerricStore.flow_history(id, partition_key: @partition, count: 10)

  defp waiting_flow do
    id = "signal-condition-#{System.unique_integer([:positive])}"

    assert :ok =
             FerricStore.flow_create(id,
               type: "signal-condition",
               partition_key: @partition,
               state: "waiting",
               run_at_ms: 1_000,
               now_ms: 1_000
             )

    id
  end
end
