defmodule Ferricstore.FlowForkTest do
  use ExUnit.Case, async: false
  @moduletag :flow
  @moduletag :global_state

  alias Ferricstore.Test.ShardHelpers

  setup_all do
    ShardHelpers.wait_shards_alive()
    :ok
  end

  setup do
    ShardHelpers.flush_all_keys()
    :ok
  end

  defp uid(prefix), do: "#{prefix}-#{System.unique_integer([:positive])}"

  # A page that was drawn, then claimed for lettering and stopped: the bench
  # forks it at the event that put it in "lettering", before the claim.
  defp drawn_page(type, opts \\ []) do
    id = uid("page")
    partition = Keyword.get(opts, :partition_key, "realm-a")

    assert :ok =
             FerricStore.flow_create(id,
               type: type,
               state: "drawing",
               partition_key: partition,
               payload: "page-request-v1",
               values: %{"layout" => "layout-bytes"},
               attributes: %{"chapter" => "ch5", "page" => 14},
               priority: 2,
               run_at_ms: 1_000,
               now_ms: 1_000
             )

    assert {:ok, [drawing]} =
             FerricStore.flow_claim_due(type,
               worker: "live-worker",
               state: "drawing",
               partition_key: partition,
               limit: 1,
               now_ms: 1_000
             )

    assert :ok =
             FerricStore.flow_transition(id, "running", "lettering",
               partition_key: partition,
               lease_token: drawing.lease_token,
               fencing_token: drawing.fencing_token,
               payload: "page-request-v2",
               state_meta: %{"drawn_by" => "artist-7"},
               run_at_ms: 2_000,
               now_ms: 1_100
             )

    {:ok, history} = FerricStore.flow_history(id, partition_key: partition, count: 20)

    {lettering_event, _fields} =
      Enum.find(history, fn {_event, fields} ->
        fields["state"] == "lettering" and fields["event"] != "claimed"
      end)

    assert {:ok, [lettering]} =
             FerricStore.flow_claim_due(type,
               worker: "live-worker",
               state: "lettering",
               partition_key: partition,
               limit: 1,
               now_ms: 2_000
             )

    assert :ok =
             FerricStore.flow_fail(id, lettering.lease_token,
               partition_key: partition,
               fencing_token: lettering.fencing_token,
               error: "lettering stopped",
               now_ms: 2_100
             )

    {:ok, source} = FerricStore.flow_get(id, partition_key: partition)
    %{id: id, partition_key: partition, event: lettering_event, source: source}
  end

  describe "FLOW.FORK" do
    test "copies the run as it stood at the event into isolated runs and leaves the source alone" do
      page = drawn_page("comic_page")

      assert {:ok, fork} =
               FerricStore.flow_fork(page.id,
                 partition_key: page.partition_key,
                 to_event: page.event,
                 group: "bench-lettering",
                 arm: "a",
                 count: 2,
                 attributes: %{"code" => "v41"},
                 now_ms: 3_000
               )

      assert fork.type == "comic_page#fork:bench-lettering:a"
      assert fork.partition_key == "__flow_fork__:bench-lettering"

      assert fork.ids == [
               "#{page.id}~bench-lettering~a~0",
               "#{page.id}~bench-lettering~a~1"
             ]

      for fork_id <- fork.ids do
        assert {:ok, run} =
                 FerricStore.flow_get(fork_id,
                   partition_key: fork.partition_key,
                   payload: true,
                   values: ["layout"]
                 )

        assert run.type == "comic_page#fork:bench-lettering:a"
        assert run.state == "lettering"
        assert run.priority == 2
        assert run.attempts == 0
        assert run.payload == "page-request-v2"
        assert run.values == %{"layout" => "layout-bytes"}
        assert run.correlation_id == "bench-lettering"
        assert run.attributes["chapter"] == "ch5"
        assert run.attributes["page"] == 14
        assert run.attributes["code"] == "v41"
        assert run.attributes["fork.source"] == page.id
        assert run.attributes["fork.event"] == page.event
        assert run.attributes["fork.arm"] == "a"
        assert run.state_meta == %{"lettering" => %{"drawn_by" => "artist-7"}}
        assert is_nil(run.lease_token)
      end

      assert {:ok, source} = FerricStore.flow_get(page.id, partition_key: page.partition_key)
      assert source == page.source
    end

    test "live claims never see forks; a fork claim sees only its arm" do
      page = drawn_page("lane_page")

      for arm <- ["a", "b"] do
        assert {:ok, _fork} =
                 FerricStore.flow_fork(page.id,
                   partition_key: page.partition_key,
                   to_event: page.event,
                   group: "lanes",
                   arm: arm,
                   count: 2,
                   now_ms: 3_000
                 )
      end

      for partition <- [:any, :auto, page.partition_key] do
        assert {:ok, []} =
                 FerricStore.flow_claim_due("lane_page",
                   worker: "live-worker",
                   state: "lettering",
                   partition_key: partition,
                   limit: 10,
                   now_ms: 10_000
                 )
      end

      assert {:ok, claimed} =
               FerricStore.flow_claim_due("lane_page",
                 worker: "bench-v42",
                 state: "lettering",
                 fork_group: "lanes",
                 fork_arm: "b",
                 limit: 10,
                 now_ms: 10_000
               )

      assert claimed |> Enum.map(& &1.id) |> Enum.sort() == [
               "#{page.id}~lanes~b~0",
               "#{page.id}~lanes~b~1"
             ]

      [first | _] = claimed

      assert :ok =
               FerricStore.flow_complete(first.id, first.lease_token,
                 partition_key: first.partition_key,
                 fencing_token: first.fencing_token,
                 result: "lettered",
                 now_ms: 10_100
               )

      assert {:ok, summary} = FerricStore.flow_fork_get("lanes")
      assert summary.arms |> Map.keys() |> Enum.sort() == ["a", "b"]
      assert summary.arms["a"].counts == %{"lettering" => 2}
      assert summary.arms["b"].counts == %{"completed" => 1, "running" => 1}
      assert summary.arms["b"].type == "lane_page#fork:lanes:b"
    end

    test "is idempotent, grows by count and refuses another event for the same ids" do
      page = drawn_page("retry_page")

      fork = fn count, event ->
        FerricStore.flow_fork(page.id,
          partition_key: page.partition_key,
          to_event: event,
          group: "retries",
          arm: "a",
          count: count,
          now_ms: 3_000
        )
      end

      assert {:ok, %{ids: [_]}} = fork.(1, page.event)
      assert {:ok, %{ids: [_]}} = fork.(1, page.event)
      assert {:ok, %{ids: ids}} = fork.(3, page.event)
      assert length(ids) == 3

      assert {:ok, summary} = FerricStore.flow_fork_get("retries")
      assert length(summary.arms["a"].runs) == 3

      {:ok, history} =
        FerricStore.flow_history(page.id, partition_key: page.partition_key, count: 20)

      {created_event, _fields} =
        Enum.find(history, fn {_event, fields} -> fields["event"] == "created" end)

      assert {:error, message} = fork.(1, created_event)
      assert message =~ "another fork"
    end

    test "refuses claims, terminal events, missing events, bad names and stale versions" do
      page = drawn_page("refused_page")

      {:ok, history} =
        FerricStore.flow_history(page.id, partition_key: page.partition_key, count: 20)

      event_of = fn kind ->
        {event, _fields} = Enum.find(history, fn {_event, fields} -> fields["event"] == kind end)
        event
      end

      base = [partition_key: page.partition_key, group: "refusals", arm: "a"]

      assert {:error, claim} =
               FerricStore.flow_fork(page.id, [to_event: event_of.("claimed")] ++ base)

      assert claim =~ "claim"

      assert {:error, terminal} =
               FerricStore.flow_fork(page.id, [to_event: event_of.("failed")] ++ base)

      assert terminal =~ "terminal"

      assert {:error, missing} = FerricStore.flow_fork(page.id, [to_event: "1-999"] ++ base)
      assert missing =~ "not found"

      assert {:error, version} =
               FerricStore.flow_fork(page.id, [to_event: page.event, expected_version: 1] ++ base)

      assert version =~ "version"

      assert {:error, group} =
               FerricStore.flow_fork(page.id,
                 partition_key: page.partition_key,
                 to_event: page.event,
                 group: "bad group",
                 arm: "a"
               )

      assert group =~ "group"

      assert {:error, reserved} =
               FerricStore.flow_fork(
                 page.id,
                 [to_event: page.event, attributes: %{"fork.arm" => "z"}] ++ base
               )

      assert reserved =~ "reserved"

      assert {:error, count} =
               FerricStore.flow_fork(page.id, [to_event: page.event, count: 101] ++ base)

      assert count =~ "count"

      assert {:ok, fork} = FerricStore.flow_fork(page.id, [to_event: page.event] ++ base)
      [fork_id] = fork.ids

      {:ok, fork_history} =
        FerricStore.flow_history(fork_id, partition_key: fork.partition_key, count: 5)

      {created, _fields} = List.last(fork_history)

      assert {:error, nested} =
               FerricStore.flow_fork(fork_id,
                 partition_key: fork.partition_key,
                 to_event: created,
                 group: "nested",
                 arm: "a"
               )

      assert nested =~ "itself a fork"
    end

    test "the text commands fork, claim an arm, summarize and cancel" do
      alias Ferricstore.Commands.Dispatcher
      alias Ferricstore.Test.MockStore

      page = drawn_page("resp_page")

      assert %{"ids" => [fork_id], "partition_key" => partition, "type" => type} =
               Dispatcher.dispatch(
                 "FLOW.FORK",
                 [
                   page.id,
                   "TO_EVENT",
                   page.event,
                   "GROUP",
                   "resp",
                   "ARM",
                   "b",
                   "PARTITION",
                   page.partition_key,
                   "TTL_MS",
                   "60000",
                   "ATTRIBUTE",
                   "code",
                   "v42",
                   "NOW",
                   "3000"
                 ],
                 MockStore.make()
               )

      assert partition == "__flow_fork__:resp"
      assert type == "resp_page#fork:resp:b"

      assert [%{"id" => ^fork_id}] =
               Dispatcher.dispatch(
                 "FLOW.CLAIM_DUE",
                 [
                   "resp_page",
                   "WORKER",
                   "bench",
                   "STATE",
                   "lettering",
                   "FORK_GROUP",
                   "resp",
                   "ARM",
                   "b",
                   "NOW",
                   "10000"
                 ],
                 MockStore.make()
               )

      assert %{"arms" => %{"b" => %{"counts" => %{"running" => 1}}}} =
               Dispatcher.dispatch("FLOW.FORK.GET", ["resp"], MockStore.make())

      assert %{"cancelled" => [^fork_id]} =
               Dispatcher.dispatch(
                 "FLOW.FORK.CANCEL",
                 ["resp", "REASON", "done"],
                 MockStore.make()
               )
    end

    test "users cannot create runs in a fork lane" do
      assert {:error, partition} =
               FerricStore.flow_create(uid("squatter"),
                 type: "page",
                 partition_key: "__flow_fork__:lanes"
               )

      assert partition =~ "reserved for forks"

      assert {:error, type} = FerricStore.flow_create(uid("squatter"), type: "page#fork:lanes:a")
      assert type =~ "reserved for forks"
    end

    test "forks expire with their ttl and run under a copy of the source type's policy" do
      assert {:ok, _policy} = FerricStore.flow_policy_set("policy_page", retry: [max_retries: 7])
      page = drawn_page("policy_page")

      assert {:ok, fork} =
               FerricStore.flow_fork(page.id,
                 partition_key: page.partition_key,
                 to_event: page.event,
                 group: "ttl",
                 arm: "a",
                 ttl_ms: 60_000,
                 now_ms: 3_000
               )

      [fork_id] = fork.ids
      assert {:ok, run} = FerricStore.flow_get(fork_id, partition_key: fork.partition_key)
      assert run.max_active_ms == 60_000
      assert run.retention_ttl_ms == 60_000

      assert {:ok, policy} = FerricStore.flow_policy_get(fork.type)
      assert policy.retry.max_retries == 7
    end

    test "cancel closes every open run of the group" do
      page = drawn_page("cancel_page")

      assert {:ok, fork} =
               FerricStore.flow_fork(page.id,
                 partition_key: page.partition_key,
                 to_event: page.event,
                 group: "cancels",
                 arm: "a",
                 count: 3,
                 now_ms: 3_000
               )

      assert {:ok, result} = FerricStore.flow_fork_cancel("cancels")
      assert Enum.sort(result.cancelled) == Enum.sort(fork.ids)
      assert result.failed == []

      assert {:ok, summary} = FerricStore.flow_fork_get("cancels")
      assert summary.arms["a"].counts == %{"cancelled" => 3}

      assert {:ok, again} = FerricStore.flow_fork_cancel("cancels")
      assert again.cancelled == []
      assert again.already_terminal == 3
    end
  end
end
