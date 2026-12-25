defmodule Ferricstore.Flow.SignalDigest do
  @moduledoc false

  # What a signal with an idempotency key asked for. The digest is stored next to
  # the Flow, and a repeat of the signal is one whose digest is the same.

  @fields [
    :signal,
    :if_state,
    :transition_to,
    :run_at_ms,
    :values,
    :value_refs,
    :drop_values,
    :override_values
  ]

  @doc """
  The digest feature level 5 stores. No OTP release changes it
  (`Ferricstore.CanonicalTerm`); "c1:" tells it from the older one.
  """
  @spec canonical(map()) :: binary()
  def canonical(attrs) do
    fields = Map.new(@fields, &{&1, Map.get(attrs, &1)})
    "c1:" <> Base.encode16(Ferricstore.CanonicalTerm.digest(fields), case: :lower)
  end

  @doc "The digest stored below feature level 5, which a repeat still matches."
  @spec legacy(map()) :: binary()
  def legacy(attrs) do
    attrs
    |> Map.take(@fields)
    |> :erlang.term_to_binary()
    |> then(&:crypto.hash(:sha256, &1))
    |> Base.encode16(case: :lower)
  end

  @doc "Whether `stored` is the digest of the same signal."
  @spec same?(binary(), map()) :: boolean()
  def same?(stored, attrs), do: stored == canonical(attrs) or stored == legacy(attrs)
end
