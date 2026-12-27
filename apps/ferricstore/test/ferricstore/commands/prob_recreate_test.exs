for {module, level} <- [
      {Ferricstore.Commands.ProbRecreateTest, :none},
      {Ferricstore.Commands.ProbRecreateHighestLevelTest, :highest}
    ] do
  defmodule module do
    @moduledoc """
    A deleted Bloom filter, Cuckoo filter, Count-Min sketch or Top-K list is gone
    for every command: its key is free again, and so is the space of its file.
    """
    use ExUnit.Case, async: false

    alias Ferricstore.Cluster.FeatureLevel
    alias Ferricstore.Commands.{Dispatcher, PreparedCommand}
    alias Ferricstore.Store.Router
    alias Ferricstore.Test.ShardHelpers
    alias Ferricstore.Transaction.Coordinator

    # {create, its options, add, its arguments, read, its arguments}
    @types [
      {"BF.RESERVE", ["0.01", "100"], "BF.ADD", ["m"], "BF.EXISTS", ["m"]},
      {"CF.RESERVE", ["100"], "CF.ADD", ["m"], "CF.EXISTS", ["m"]},
      {"CMS.INITBYDIM", ["10", "5"], "CMS.INCRBY", ["m", "3"], "CMS.QUERY", ["m"]},
      {"TOPK.RESERVE", ["3"], "TOPK.ADD", ["m"], "TOPK.QUERY", ["m"]}
    ]

    @level level

    # DEL is two entries on a new node, and one from feature level 6.
    setup_all do
      isolated = ShardHelpers.setup_isolated_data_dir()
      on_exit(fn -> ShardHelpers.teardown_isolated_data_dir(isolated) end)

      if @level == :highest do
        {:ok, _level} =
          FeatureLevel.raise(FerricStore.Instance.get(:default), FeatureLevel.supported())
      end

      %{isolated: isolated}
    end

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

    # {create, its options, the extension of its file}
    @files [
      {"BF.RESERVE", ["0.01", "100"], "bloom"},
      {"CF.RESERVE", ["100"], "cuckoo"},
      {"CMS.INITBYDIM", ["10", "5"], "cms"},
      {"TOPK.RESERVE", ["3"], "topk"}
    ]

    for {create, options, extension} <- @files, command <- ~w(DEL UNLINK SET MULTI) do
      test "#{command} of a #{extension} key gives its file back", %{d: d, k: k} do
        key = k.("file")
        file = file(key, unquote(extension))
        :ok = d.(unquote(create), [key | unquote(options)])
        assert File.exists?(file)

        case unquote(command) do
          "SET" ->
            assert :ok == d.("SET", [key, "v"])
            assert "v" == d.("GET", [key])

          "MULTI" ->
            {:ok, del} = PreparedCommand.prepare("DEL", [key])
            assert [1] == Coordinator.execute([del], %{}, nil)

          delete ->
            assert 1 == d.(delete, [key])
        end

        refute File.exists?(file)

        # Made again, it has a file of its own.
        assert d.("DEL", [key]) in [0, 1]
        assert :ok == d.(unquote(create), [key | unquote(options)])
        assert File.exists?(file)
      end
    end

    test "a restart keeps the files of the keys that are there", context do
      %{d: d, k: k, isolated: isolated} = context

      for key <- ["kept", "deleted", "again"] do
        :ok = d.("BF.RESERVE", [k.(key), "0.01", "100"])
        assert 1 == d.("BF.ADD", [k.(key), "old"])
      end

      assert 1 == d.("DEL", [k.("deleted")])
      assert 1 == d.("DEL", [k.("again")])
      :ok = d.("BF.RESERVE", [k.("again"), "0.01", "100"])
      assert 1 == d.("BF.ADD", [k.("again"), "new"])

      ShardHelpers.restart_current_data_dir(isolated)
      ctx = FerricStore.Instance.get(:default)
      d = fn command, args -> Dispatcher.dispatch(command, args, ctx) end

      assert [1, 0] == d.("BF.MEXISTS", [k.("kept"), "old", "new"])
      assert [0, 1] == d.("BF.MEXISTS", [k.("again"), "old", "new"])
      assert 0 == d.("EXISTS", [k.("deleted")])
      refute File.exists?(file(k.("deleted"), "bloom"))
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

    defp file(key, extension) do
      ctx = FerricStore.Instance.get(:default)

      ctx.data_dir
      |> Ferricstore.DataDir.shard_data_path(Router.shard_for(ctx, key))
      |> Path.join("prob")
      |> Ferricstore.ProbFile.path(key, extension)
    end

    defp capacity(d, key) do
      d.("BF.INFO", [key])
      |> Enum.chunk_every(2)
      |> Enum.find_value(fn [name, value] ->
        if name == "Capacity", do: value
      end)
    end
  end
end
