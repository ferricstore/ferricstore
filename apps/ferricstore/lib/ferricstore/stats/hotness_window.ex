defmodule Ferricstore.Stats.HotnessWindow do
  @moduledoc false
  # Read counts of the last seconds. The counters only grow, so a window is their
  # value now without their value back then, from a sample taken now and then:
  # every `interval_ms/0` for the last two minutes, one a minute for the last
  # hour. A reset starts over.

  @interval_ms 10_000
  @fine_ms 120_000
  @coarse_step_ms 60_000
  @kept_ms 3_600_000

  @typedoc "Hot and cold reads: in all, and of each key prefix."
  @type counts :: {non_neg_integer(), non_neg_integer(), %{binary() => {integer(), integer()}}}

  @typedoc "The samples, newest first. There is always one."
  @type t :: [{integer(), counts()}, ...]

  def interval_ms, do: @interval_ms

  @doc "A window that starts now, with all counters at zero."
  @spec new(integer()) :: t()
  def new(now_ms), do: [{now_ms, {0, 0, %{}}}]

  @doc "Remembers the counters of this moment."
  @spec sample(t(), integer(), counts()) :: t()
  def sample(samples, now_ms, counts), do: thin([{now_ms, counts} | samples], now_ms)

  @doc """
  The reads of the last `window_ms` and the time they really span: a little more
  than asked for, or less when the counters do not go back that far.
  """
  @spec last(t(), integer(), pos_integer(), counts()) :: {non_neg_integer(), counts()}
  def last(samples, now_ms, window_ms, {hot, cold, prefixes}) do
    {then_ms, {then_hot, then_cold, then_prefixes}} =
      Enum.find(samples, List.last(samples), fn {at_ms, _counts} ->
        now_ms - at_ms >= window_ms
      end)

    prefixes =
      for {prefix, {hot, cold}} <- prefixes,
          {then_hot, then_cold} = Map.get(then_prefixes, prefix, {0, 0}),
          hot > then_hot or cold > then_cold,
          into: %{},
          do: {prefix, {more(hot, then_hot), more(cold, then_cold)}}

    {now_ms - then_ms, {more(hot, then_hot), more(cold, then_cold), prefixes}}
  end

  defp more(now, back_then), do: max(now - back_then, 0)

  defp thin(samples, now_ms) do
    {fine, older} =
      samples
      |> Enum.reject(fn {at_ms, _counts} -> now_ms - at_ms > @kept_ms + @coarse_step_ms end)
      |> Enum.split_while(fn {at_ms, _counts} -> now_ms - at_ms <= @fine_ms end)

    fine ++ Enum.dedup_by(older, fn {at_ms, _counts} -> div(at_ms, @coarse_step_ms) end)
  end
end
