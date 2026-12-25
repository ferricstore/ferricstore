defmodule Ferricstore.Commands.StreamExpiredEntriesTest do
  @moduledoc """
  EXPIRE stores a stream's TTL on its entries, which stay stored after they
  expired until the sweep takes them. No read may return them, whether the
  stream is gone or has been written again since.
  """

  use ExUnit.Case, async: false

  alias Ferricstore.Commands.Stream

  @reads [
    {"XRANGE", [:key, "-", "+"]},
    {"XRANGE", [:key, "0-1", "+"]},
    {"XRANGE", [:key, "-", "+", "COUNT", "100"]},
    {"XREVRANGE", [:key, "+", "-"]},
    {"XREVRANGE", [:key, "+", "0-1"]},
    {"XREVRANGE", [:key, "+", "-", "COUNT", "100"]}
  ]

  for stored <- [3, 200] do
    test "a stream of #{stored} entries that expired has nothing to read" do
      key = expired_stream(unquote(stored))

      for {command, args} <- @reads do
        assert {command, args, []} == {command, args, run(command, args, key)}
      end

      assert [] == run("XREAD", ["STREAMS", :key, "0"], key)
      assert [] == run("XREAD", ["COUNT", "100", "STREAMS", :key, "0"], key)
      assert 0 == run("XLEN", [:key], key)
    end

    test "a stream written again after #{stored} entries expired has only the new ones" do
      key = expired_stream(unquote(stored))

      assert "10-1" == run("XADD", [:key, "10-1", "f", "new"], key)
      assert "2000-1" == run("XADD", [:key, "2000-1", "f", "newer"], key)

      new = [["10-1", "f", "new"], ["2000-1", "f", "newer"]]

      for {command, args} <- @reads do
        expected = if command == "XRANGE", do: new, else: Enum.reverse(new)
        assert {command, args, expected} == {command, args, run(command, args, key)}
      end

      assert [[key, new]] == run("XREAD", ["STREAMS", :key, "0"], key)
      assert 2 == run("XLEN", [:key], key)

      assert 1 == run("XTRIM", [:key, "MAXLEN", "1"], key)
      assert [["2000-1", "f", "newer"]] == run("XRANGE", [:key, "-", "+"], key)
    end
  end

  test "a stream with a TTL that has not passed is read whole" do
    key = "stream_live_ttl_#{System.unique_integer([:positive])}"
    add(key, 200)
    assert {:ok, true} = FerricStore.pexpire(key, 60_000)

    assert 200 == length(run("XRANGE", [:key, "-", "+"], key))
    assert 150 == length(run("XREVRANGE", [:key, "+", "-", "COUNT", "150"], key))
  end

  defp expired_stream(entries) do
    key = "stream_expired_#{System.unique_integer([:positive])}"
    add(key, entries)
    assert {:ok, true} = FerricStore.pexpire(key, 20)
    Process.sleep(40)
    key
  end

  defp add(key, entries) do
    for n <- 1..entries do
      id = "#{n}-1"
      assert id == run("XADD", [:key, id, "f", "old"], key)
    end
  end

  defp run(command, args, key) do
    args = Enum.map(args, &if(&1 == :key, do: key, else: &1))
    Stream.handle(command, args, FerricStore.Instance.get(:default))
  end
end
