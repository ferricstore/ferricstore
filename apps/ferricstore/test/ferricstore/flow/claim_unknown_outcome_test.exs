defmodule Ferricstore.Flow.ClaimUnknownOutcomeTest do
  @moduledoc """
  A claim over several shards or priorities where one part answers that its
  outcome is unknown: that part may have claimed Flows, and used places of a
  running limit for them.
  """
  use ExUnit.Case, async: true
  @moduletag :flow

  alias Ferricstore.Flow.{ClaimDueAPI, Keys}
  alias Ferricstore.Store.Router

  defmodule Shard do
    @moduledoc false
    use GenServer

    def start_link(answers), do: GenServer.start_link(__MODULE__, answers)

    @impl true
    def init(answers), do: {:ok, answers}

    @impl true
    def handle_call({:standalone_barrier_write, _claim}, _from, [answer | rest]),
      do: {:reply, answer, rest}

    def handle_call({:standalone_barrier_write, _claim}, _from, []), do: {:reply, {:ok, []}, []}

    def handle_call(_read, _from, answers), do: {:reply, :unavailable, answers}
  end

  @unknown {:error, {:timeout, :unknown_outcome}}
  @refused {:error, "ERR shard not available"}

  for partition_key <- [:any, :auto] do
    describe "a claim of #{inspect(partition_key)} partitions under a running limit" do
      test "reports an unknown outcome after a priority that gave a Flow" do
        ctx = ctx([[claimed("a"), @unknown, {:ok, []}]])
        assert @unknown = claim(ctx, unquote(partition_key), governed())
      end

      test "reports an unknown outcome after a shard that gave a Flow" do
        ctx = ctx([[claimed("a"), {:ok, []}], [@unknown, {:ok, []}]])
        assert @unknown = claim(ctx, unquote(partition_key), governed(%{priority: 0}))
      end

      test "still gives the Flows it has after a plain error" do
        ctx = ctx([[claimed("a"), @refused, {:ok, []}]])
        assert {:ok, [%{id: "a"}]} = claim(ctx, unquote(partition_key), governed())
      end
    end

    test "without a running limit, #{inspect(partition_key)} partitions give the Flows they have" do
      ctx = ctx([[claimed("a"), @unknown, {:ok, []}]])
      assert {:ok, [%{id: "a"}]} = claim(ctx, unquote(partition_key), %{})

      ctx = ctx([[claimed("a")], [@unknown]])
      assert {:ok, [%{id: "a"}]} = claim(ctx, unquote(partition_key), %{priority: 0})
    end
  end

  describe "a claim that also takes over Flows whose lease ended" do
    # It asks for those first, then for ready ones, then for the rest of those.
    @takes_over_first [claimed: "a", unknown: nil]

    test "gives the Flows it took over when the next part is unknown" do
      assert {:ok, [%{id: "a"}]} = claim_api(@takes_over_first, %{})
    end

    test "reports the unknown outcome under a running limit" do
      assert @unknown = claim_api(@takes_over_first, governed())
    end
  end

  describe "a claim of several partitions" do
    test "gives the Flows of one shard when another's outcome is unknown" do
      assert {:ok, [%{id: "a"}]} = claim_partitions(%{})
    end

    test "reports the unknown outcome under a running limit" do
      assert @unknown = claim_partitions(governed())
    end
  end

  defp claim_api(answers, attrs) do
    answers =
      for answer <- answers do
        case answer do
          {:claimed, id} -> claimed(id)
          {:unknown, _none} -> @unknown
        end
      end

    attrs =
      Map.merge(
        %{
          type: "type-#{System.unique_integer([:positive])}",
          state: "queued",
          worker: "worker",
          lease_ms: 1_000,
          limit: 3,
          priority: 0,
          partition_key: "p"
        },
        attrs
      )

    ClaimDueAPI.take_over_and_claim(ctx([answers]), attrs, 50)
  end

  # Two partitions, each on a shard of its own.
  defp claim_partitions(attrs) do
    type = "type-#{System.unique_integer([:positive])}"
    ctx = ctx([[claimed("a")], [@unknown]])

    by_shard =
      Map.new(1..64, fn n ->
        partition = "p#{n}"
        {Router.shard_for(ctx, Keys.due_key(type, "queued", 0, partition)), partition}
      end)

    claim(
      ctx,
      nil,
      Map.merge(attrs, %{type: type, priority: 0, partition_keys: [by_shard[0], by_shard[1]]})
    )
  end

  defp claimed(id),
    do: {:ok, [%{id: id, governance_limit: %{reservation_id: "place-1"}}]}

  defp governed(attrs \\ %{}) do
    Map.put(attrs, :governance_limit, %{
      scope: "limit",
      shard_id: 0,
      enforcement: :strict_global,
      reservation_ids: ["place-1", "place-2", "place-3"]
    })
  end

  defp claim(ctx, partition_key, attrs) do
    Router.flow_claim_due(
      ctx,
      Map.merge(
        %{
          type: "type-#{System.unique_integer([:positive])}",
          state: "queued",
          worker: "worker",
          lease_ms: 1_000,
          limit: 3,
          priority: nil,
          partition_key: partition_key
        },
        attrs
      )
    )
  end

  # One list of answers for each shard, which has no other state.
  defp ctx(answers) do
    shards = for shard <- answers, do: start_supervised!({Shard, shard}, id: make_ref())
    keydirs = for _shard <- answers, do: :ets.new(:claim_unknown_keydir, [:set, :public])

    %{
      name: :"claim-unknown-#{System.unique_integer([:positive])}",
      shard_count: length(shards),
      shard_names: List.to_tuple(shards),
      keydir_refs: List.to_tuple(keydirs),
      slot_map: Ferricstore.Store.SlotMap.build_uniform(length(shards)),
      disk_pressure: :atomics.new(length(shards), signed: false)
    }
  end
end
