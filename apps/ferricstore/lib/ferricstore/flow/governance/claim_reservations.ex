defmodule Ferricstore.Flow.Governance.ClaimReservations do
  @moduledoc false
  # A claim under a running limit spends one reservation id for each Flow it
  # may take. A claim that asks several shards must not give one id to two of
  # them: both would take a Flow for it, and one Flow more than the limit runs.

  @doc "The claim's attributes without the ids that `records` took."
  def drop_used(
        %{governance_limit: %{reservation_ids: [_ | _] = ids} = limit} = attrs,
        [
          _ | _
        ] = records
      ) do
    used = MapSet.new(records, &reservation_id/1)

    %{
      attrs
      | governance_limit: %{limit | reservation_ids: Enum.reject(ids, &MapSet.member?(used, &1))}
    }
  end

  def drop_used(attrs, _records), do: attrs

  @doc "Gives the first `count` ids to one claim and keeps the rest for the next."
  def take(%{governance_limit: %{reservation_ids: [_ | _] = ids} = limit} = attrs, count) do
    {mine, rest} = Enum.split(ids, count)

    {%{attrs | governance_limit: %{limit | reservation_ids: mine}},
     %{attrs | governance_limit: %{limit | reservation_ids: rest}}}
  end

  def take(attrs, _count), do: {attrs, attrs}

  defp reservation_id(record), do: get_in(record, [:governance_limit, :reservation_id])
end
