defmodule Ferricstore.Commands.ProbRecreateTest do
  @moduledoc """
  A deleted Bloom filter, Cuckoo filter, Count-Min sketch or Top-K list is gone
  for every command: its key is free again, also while its file is still there.
  """
  use ExUnit.Case, async: false

  alias Ferricstore.Commands.Dispatcher

  # {create, its options, add, its arguments, read, its arguments}
  @types [
    {"BF.RESERVE", ["0.01", "100"], "BF.ADD", ["m"], "BF.EXISTS", ["m"]},
    {"CF.RESERVE", ["100"], "CF.ADD", ["m"], "CF.EXISTS", ["m"]},
    {"CMS.INITBYDIM", ["10", "5"], "CMS.INCRBY", ["m", "3"], "CMS.QUERY", ["m"]},
    {"TOPK.RESERVE", ["3"], "TOPK.ADD", ["m"], "TOPK.QUERY", ["m"]}
  ]

  setup do
    ctx = FerricStore.Instance.get(:default)
    tag = "recreate:{#{System.unique_integer([:positive])}}"

    %{
      d: fn command, args -> Dispatcher.dispatch(command, args, ctx) end,
      k: &(tag <> &1)
    }
  end

  for {create, options, add, added, read, asked} <- @types do
    test "#{create} makes a new one after DEL", %{d: d, k: k} do
      key = k.("deleted")
      :ok = d.(unquote(create), [key | unquote(options)])
      refute match?({:error, _}, d.(unquote(add), [key | unquote(added)]))
      never_made = d.(unquote(read), [k.("never") | unquote(asked)])

      assert 1 == d.("DEL", [key])
      assert never_made == d.(unquote(read), [key | unquote(asked)])
      assert :ok == d.(unquote(create), [key | unquote(options)])
      assert d.(unquote(read), [key | unquote(asked)]) in [0, [0]]
    end
  end

  test "NOCREATE does not bring a deleted filter back", %{d: d, k: k} do
    for {create, options, insert} <- [
          {"BF.RESERVE", ["0.01", "100"], "BF.INSERT"},
          {"CF.RESERVE", ["100"], "CF.INSERT"}
        ] do
      key = k.(insert)
      :ok = d.(create, [key | options])
      assert 1 == d.("DEL", [key])
      assert {:error, "ERR not found"} == d.(insert, [key, "NOCREATE", "ITEMS", "m"])
      assert 0 == d.("EXISTS", [key])
    end
  end

  test "BF.INSERT makes a deleted filter again with its own options", %{d: d, k: k} do
    :ok = d.("BF.RESERVE", [k.("bf"), "0.01", "100"])
    :ok = d.("BF.RESERVE", [k.("like"), "0.01", "5000"])
    assert 1 == d.("DEL", [k.("bf")])

    assert [1] ==
             d.("BF.INSERT", [k.("bf"), "CAPACITY", "5000", "ERROR", "0.01", "ITEMS", "m"])

    assert capacity(d, k.("like")) == capacity(d, k.("bf"))
  end

  defp capacity(d, key) do
    d.("BF.INFO", [key])
    |> Enum.chunk_every(2)
    |> Enum.find_value(fn [name, value] ->
      if name == "Capacity", do: value
    end)
  end
end
