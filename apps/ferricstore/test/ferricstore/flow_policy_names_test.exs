defmodule Ferricstore.FlowPolicyNamesTest do
  use ExUnit.Case, async: false
  @moduletag :flow

  setup do
    {:ok, type: "policy-names-#{System.unique_integer([:positive])}"}
  end

  test "the retention names of a Flow set the policy's retention", %{type: type} do
    assert {:ok, %{retention: %{ttl_ms: 60_000, history_max_events: 500}}} =
             FerricStore.flow_policy_set(type,
               retention_ttl_ms: 60_000,
               history_max_events: 500,
               states: %{"queued" => %{"retention_ttl_ms" => 30_000}}
             )

    assert {:ok, %{retention: %{ttl_ms: 30_000, history_max_events: 500}}} =
             FerricStore.flow_policy_get(type, state: "queued")

    # A patch changes only what it names.
    assert {:ok, %{retention: %{ttl_ms: 60_000, history_max_events: 900}}} =
             FerricStore.flow_policy_set(type, history_max_events: 900)
  end

  test "what retention itself says wins", %{type: type} do
    for {retention, n} <-
          Enum.with_index([%{ttl_ms: 1_000}, %{"ttl_ms" => 1_000}, [ttl_ms: 1_000]]) do
      assert {:ok, %{retention: %{ttl_ms: 1_000, history_max_events: 7}}} =
               FerricStore.flow_policy_set("#{type}-#{n}",
                 retention_ttl_ms: 60_000,
                 retention: retention,
                 history_max_events: 7
               )
    end
  end

  test "an empty retention says nothing", %{type: type} do
    for {empty, n} <- Enum.with_index([[], %{}, nil]) do
      state = %{"retention" => empty, "retention_ttl_ms" => 30_000}

      assert {:ok, %{retention: %{ttl_ms: 60_000}}} =
               FerricStore.flow_policy_set("#{type}-#{n}",
                 retention: empty,
                 retention_ttl_ms: 60_000,
                 states: %{"queued" => state}
               )

      assert {:ok, %{retention: %{ttl_ms: 30_000}}} =
               FerricStore.flow_policy_get("#{type}-#{n}", state: "queued")
    end
  end

  test "a name that is no text is refused, too", %{type: type} do
    assert {:error, "ERR flow policy has no option {:a, 1}"} =
             FerricStore.flow_policy_set(type, states: %{"queued" => %{{:a, 1} => 3}})
  end

  test "a name no policy has is refused and installs nothing", %{type: type} do
    assert {:error, "ERR flow policy has no option max_retry"} =
             FerricStore.flow_policy_set(type, max_active_ms: 1_000, max_retry: 3)

    assert {:error, "ERR flow policy has no option ttl"} =
             FerricStore.flow_policy_set(type, states: %{"queued" => %{"ttl" => 3}})

    assert {:error, "ERR flow state mode is state-level only"} =
             FerricStore.flow_policy_set(type, mode: :fifo)

    assert {:ok, %{generation: 0}} = FerricStore.flow_policy_get(type)
  end

  test "wrong retention values keep their errors", %{type: type} do
    assert {:error, "ERR flow retention" <> _rest} =
             FerricStore.flow_policy_set(type, retention: 5)

    assert {:error, "ERR flow retention" <> _rest} =
             FerricStore.flow_policy_set(type, retention: 5, retention_ttl_ms: 60_000)

    assert {:error, "ERR flow retention" <> _rest} =
             FerricStore.flow_policy_set(type, retention_ttl_ms: 0)

    assert {:error, "ERR flow retention" <> _rest} =
             FerricStore.flow_policy_set(type, history_hot_max_events: 5)
  end
end
