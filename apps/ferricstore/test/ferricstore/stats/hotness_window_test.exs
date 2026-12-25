defmodule Ferricstore.Stats.HotnessWindowTest do
  use ExUnit.Case, async: true

  alias Ferricstore.Stats.HotnessWindow

  # One hot read of "a" a second, and one cold read of "b" every ten.
  defp counts(second),
    do: {second, div(second, 10), %{"a" => {second, 0}, "b" => {0, div(second, 10)}}}

  defp sampled(seconds) do
    for second <- 10..seconds//10, reduce: HotnessWindow.new(0) do
      samples -> HotnessWindow.sample(samples, second * 1_000, counts(second))
    end
  end

  test "a window counts what the counters grew by" do
    samples = sampled(600)

    assert {30_000, {30, 3, %{"a" => {30, 0}, "b" => {0, 3}}}} =
             HotnessWindow.last(samples, 600_000, 30_000, counts(600))

    # It reaches back to the sample before the one asked for.
    assert {35_000, {35, 3, _prefixes}} =
             HotnessWindow.last(samples, 605_000, 30_000, counts(605))

    assert {span, _counts} = HotnessWindow.last(samples, 600_000, 300_000, counts(600))
    assert span in 300_000..360_000
  end

  test "a window longer than the samples spans all of them" do
    assert {5_000, {5, 0, %{"a" => {5, 0}}}} =
             HotnessWindow.last(HotnessWindow.new(0), 5_000, 60_000, counts(5))

    assert {span, _counts} =
             HotnessWindow.last(sampled(9_000), 9_000_000, 7_200_000, counts(9_000))

    assert span in 3_600_000..3_720_000
  end

  test "prefixes without a read in the window are left out" do
    samples = HotnessWindow.sample(HotnessWindow.new(0), 10_000, counts(10))
    now = {11, 1, %{"a" => {11, 0}, "b" => {0, 1}, "new" => {0, 1}}}

    assert {10_000, {1, 0, prefixes}} = HotnessWindow.last(samples, 20_000, 10_000, now)
    assert prefixes == %{"a" => {1, 0}, "new" => {0, 1}}
  end

  test "an hour takes few samples" do
    assert length(sampled(36_000)) < 80
  end
end
