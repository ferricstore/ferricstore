defmodule Ferricstore.Flow.Governance.ClaimCredit do
  @moduledoc false
  # Takes the places of a claim under a policy's running limit.
  #
  # The limit's owner record splits its places over leases, one per shard id,
  # and a worker's name picks its shard id. Places a lease holds and does not
  # use (a refused claim, a claim that found fewer Flows, a completed Flow) are
  # as good as free, so a claim first spends idle places, its own lease's or
  # another's, and only then leases new ones. Lease and spend go out as one
  # replicated entry, so no other claim is refused between the two and asks for
  # places that are about to be used.

  alias Ferricstore.Cluster.FeatureLevel
  alias Ferricstore.CommandTime
  alias Ferricstore.Flow.Governance.CreditLease
  alias Ferricstore.Flow.Governance.LimitCache
  alias Ferricstore.Flow.Governance.LimitStore
  alias Ferricstore.Flow.Keys
  alias Ferricstore.Store.Router

  @max_attempts 8
  @clock_error "ERR flow limit now_ms cannot precede last_spend_at_ms"
  # Another claim changed the record after this one read it.
  @stale_errors [
    "ERR flow limit lease generation changed",
    "ERR flow limit lease expired",
    "ERR flow limit not found",
    "ERR flow limit record is corrupt"
  ]

  @doc """
  Spends `limit.amount` places and returns the limit with the shard id and the
  reservation ids they were spent under.
  """
  def take(ctx, %{enforcement: :approximate_global} = limit) do
    # Prefetched places need no look at the owner record.
    case spend(ctx, limit, limit.shard_id) do
      {:ok, _limit} = spent -> spent
      {:error, %{code: "FLOW_LIMIT_SPEND_UNKNOWN_OUTCOME"}} = unknown -> unknown
      {:error, _reason} -> take_from_owner(ctx, limit)
    end
  end

  def take(ctx, limit), do: take_from_owner(ctx, limit)

  defp take_from_owner(ctx, limit) do
    with {:ok, owner} <- LimitStore.local_owner(ctx, limit.scope, limit.now_ms) do
      attempt(ctx, limit, owner, :local, @max_attempts)
    end
  end

  defp attempt(ctx, limit, owner, source, attempts_left) do
    limit = at_present(limit)
    stored = owner
    owner = configured(owner, limit)

    case plan(owner, limit, gather?(ctx, limit.scope)) do
      # This node's copy may be behind; a refusal is decided on the owner's.
      {:exhausted, _free} when source == :local ->
        refresh(ctx, limit, attempts_left)

      {:exhausted, free} ->
        refused = {:error, CreditLease.exhausted(owner || limit, limit.amount, free)}
        if outdated?(stored, owner), do: store_limit(ctx, limit, owner, refused), else: refused

      {:spend, shard_id} ->
        ctx
        |> spend(after_last_spend(limit, owner, shard_id), shard_id)
        |> retry(ctx, limit, attempts_left)

      {:lease, shard_id, amount} ->
        ctx
        |> lease_and_spend(after_last_spend(limit, owner, shard_id), shard_id, amount)
        |> retry(ctx, limit, attempts_left)
    end
  end

  # A claim that waited for other claims' spends must not date its own before them.
  defp at_present(%{server_clock?: true} = limit),
    do: %{limit | now_ms: max(limit.now_ms, CommandTime.now_ms())}

  defp at_present(limit), do: limit

  # The policy's limit replaces the owner's with the next lease or spend, which
  # takes idle places above a lower limit away.
  defp configured(%CreditLease.Owner{} = owner, %{config_version: version} = limit)
       when is_integer(version) do
    case CreditLease.reconfigure(owner, limit.limit, version) do
      {:ok, owner} -> owner
      {:error, _conflict, owner} -> owner
    end
  end

  defp configured(owner, _limit), do: owner

  defp outdated?(%{config_version: stored}, %{config_version: version}), do: stored != version
  defp outdated?(_no_owner, _limit), do: false

  # The first claim a new limit refuses writes that limit to the owner's record,
  # with a spend the store refuses as well, unless places came back meanwhile.
  defp store_limit(ctx, limit, owner, refused) do
    shard_id =
      if is_map_key(owner.leases, limit.shard_id),
        do: limit.shard_id,
        else: owner.leases |> Map.keys() |> Enum.min(fn -> limit.shard_id end)

    case spend(ctx, after_last_spend(limit, owner, shard_id), shard_id) do
      {:ok, _spent} = spent -> spent
      {:error, %{code: "FLOW_LIMIT_SPEND_UNKNOWN_OUTCOME"}} = unknown -> unknown
      {:error, _reason} -> refused
    end
  end

  # A lease refuses a spend dated before its last one. Another node's clock may
  # be ahead, and claims are not applied in the order they read the clock, so a
  # claim that brings no time of its own takes the later of the two.
  defp after_last_spend(%{server_clock?: true} = limit, %{leases: leases}, shard_id) do
    case leases do
      %{^shard_id => %{last_spend_at_ms: last_ms}} when is_integer(last_ms) ->
        %{limit | now_ms: max(limit.now_ms, last_ms)}

      _never_spent ->
        limit
    end
  end

  defp after_last_spend(limit, _owner, _shard_id), do: limit

  defp retry({:ok, _spent} = spent, _ctx, _limit, _attempts_left), do: spent
  defp retry(error, _ctx, _limit, attempts_left) when attempts_left <= 1, do: error

  defp retry({:error, %{code: "GOVERNANCE_LIMIT_EXCEEDED"}}, ctx, limit, attempts_left),
    do: refresh(ctx, limit, attempts_left - 1)

  defp retry({:error, @clock_error}, ctx, %{server_clock?: true} = limit, attempts_left),
    do: refresh(ctx, limit, attempts_left - 1)

  defp retry({:error, reason}, ctx, limit, attempts_left) when reason in @stale_errors,
    do: refresh(ctx, limit, attempts_left - 1)

  defp retry(error, _ctx, _limit, _attempts_left), do: error

  defp refresh(ctx, limit, attempts_left) do
    with {:ok, owner} <- LimitStore.get(ctx, limit.scope, now_ms: limit.now_ms) do
      attempt(ctx, limit, record(owner), :owner, attempts_left)
    end
  end

  # `LimitStore.get/3` answers with plain maps.
  defp record(nil), do: nil

  defp record(owner) do
    leases = Map.new(owner.leases, fn {id, lease} -> {id, struct(CreditLease.Lease, lease)} end)
    struct(CreditLease.Owner, %{owner | leases: leases})
  end

  # Where the places come from: this shard's idle ones, another shard's, new
  # ones for the lease that needs the fewest, or (`gather?`) the idle places of
  # several shards together.
  defp plan(nil, limit, _gather?), do: plan_new_owner(limit)

  defp plan(owner, limit, gather?) do
    free = owner.free

    leases =
      owner.leases
      |> Enum.sort_by(fn {shard_id, _lease} -> {shard_id != limit.shard_id, shard_id} end)
      |> Enum.map(fn {shard_id, lease} -> {shard_id, CreditLease.spendable(lease, gather?)} end)

    {best_shard, most} = Enum.max_by(leases, &elem(&1, 1), fn -> {limit.shard_id, 0} end)
    {own_shard, own} = List.keyfind(leases, limit.shard_id, 0, {limit.shard_id, 0})
    idle = leases |> Enum.map(&elem(&1, 1)) |> Enum.sum()
    lease_amount = fn missing -> max(missing, min(limit.lease_size, free)) end

    cond do
      own >= limit.amount -> {:spend, own_shard}
      most >= limit.amount -> {:spend, best_shard}
      free + own >= limit.amount -> {:lease, own_shard, lease_amount.(limit.amount - own)}
      free + most >= limit.amount -> {:lease, best_shard, lease_amount.(limit.amount - most)}
      gather? and free + idle >= limit.amount -> {:lease, own_shard, limit.amount - own}
      gather? -> {:exhausted, free + idle}
      true -> {:exhausted, free + most}
    end
  end

  defp plan_new_owner(%{limit: max, amount: amount}) when max < amount and max > 0,
    do: {:exhausted, max}

  defp plan_new_owner(limit),
    do: {:lease, limit.shard_id, max(limit.amount, min(limit.lease_size, limit.limit))}

  defp spend(ctx, limit, shard_id) do
    ctx
    |> backend(limit).spend(limit.scope, options(limit, shard_id))
    |> spent(limit, shard_id)
  end

  defp lease_and_spend(ctx, %{enforcement: :strict_global} = limit, shard_id, lease_amount) do
    options =
      limit |> options(shard_id) |> Keyword.merge(lease_amount: lease_amount, limit: limit.limit)

    ctx
    |> LimitStore.lease_and_spend(limit.scope, options)
    |> spent(limit, shard_id)
  end

  # The cache prefetches places from the lease, so the two are separate.
  defp lease_and_spend(ctx, limit, shard_id, lease_amount) do
    options =
      limit |> options(shard_id) |> Keyword.merge(amount: lease_amount, limit: limit.limit)

    with {:ok, _lease} <- LimitStore.lease(ctx, limit.scope, options) do
      spend(ctx, limit, shard_id)
    end
  end

  defp spent({:ok, %{reservation_ids: ids}}, limit, shard_id) when is_list(ids),
    do: {:ok, limit |> Map.put(:shard_id, shard_id) |> Map.put(:reservation_ids, ids)}

  defp spent({:error, _reason} = error, _limit, _shard_id), do: error

  defp options(limit, shard_id) do
    [
      shard_id: shard_id,
      amount: limit.amount,
      now_ms: limit.now_ms,
      ttl_ms: limit.ttl_ms
    ] ++ configuration(limit)
  end

  defp configuration(%{config_version: version} = limit)
       when is_integer(version) and version >= 0 do
    [limit: limit.limit, config_version: version] ++ policy_version(limit.policy_version)
  end

  defp configuration(_limit), do: []

  defp policy_version(version) when is_integer(version) and version >= 0,
    do: [policy_version: version]

  defp policy_version(version) when is_binary(version) and version != "",
    do: [policy_version: version]

  defp policy_version(_none), do: []

  defp backend(%{enforcement: :strict_global}), do: LimitStore
  defp backend(%{enforcement: :approximate_global}), do: LimitCache

  defp gather?(ctx, scope) do
    shard_index = Router.shard_for(ctx, Keys.governance_limit_key(scope))

    Router.read_shard_value(ctx, shard_index, FeatureLevel.key(13)) ==
      {:ok, FeatureLevel.marker()}
  end
end
