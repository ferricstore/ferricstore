for {name, level} <- [DiskAdmissionTest: :none, DiskAdmissionHighestLevelTest: :highest] do
  defmodule Module.concat(Ferricstore.Store, name) do
    @moduledoc """
    What a node with a nearly full disk refuses and what it goes on with, for
    every write command of the catalog, by the routes a client can take: a
    command, a pipeline, MULTI and the embedded API.
    """
    use ExUnit.Case, async: false

    @moduletag :global_state

    alias Ferricstore.Cluster.FeatureLevel
    alias Ferricstore.Commands.{Dispatcher, KeyDiscovery, PreparedCommand}
    alias Ferricstore.Store.{DiskAdmission, DiskPressure, Router}
    alias Ferricstore.Test.ShardHelpers
    alias Ferricstore.Transaction.{Coordinator, WatchIndex}

    doctest DiskAdmission

    # Every key shares one hash tag, so the commands with several keys run too.
    @k "{disk}:k"
    @o "{disk}:other"
    @d "{disk}:dest"

    @hash ["HSET", @k, "f", "1", "g", "2"]
    @list ["RPUSH", @k, "a", "b", "c"]
    @set ["SADD", @k, "a", "b", "c"]
    @zset ["ZADD", @k, "1", "a", "2", "b", "3", "c"]
    @geo ["GEOADD", @k, "13.361389", "38.115556", "Palermo", "15.087269", "37.502669", "Catania"]
    @stream ["XADD", @k, "1-1", "f", "v"]
    @group ["XGROUP", "CREATE", @k, "g", "0"]
    @read_group ["XREADGROUP", "GROUP", "g", "c1", "COUNT", "10", "STREAMS", @k, ">"]
    # What a command that replaces its destination must leave alone.
    @dest_hash ["HSET", @d, "keep", "me"]
    @dest_string ["SET", @d, "keep"]

    # {command and its arguments, the commands that prepare its keys}
    @refused [
      {["SET", @k, "v"], []},
      {["SET", @k, "v", "XX", "GET"], [["SET", @k, "old"]]},
      {["SETNX", @k, "v"], []},
      {["SETEX", @k, "10", "v"], []},
      {["PSETEX", @k, "10000", "v"], []},
      {["MSET", @k, "v", @o, "w"], []},
      {["MSETNX", @k, "v", @o, "w"], []},
      {["APPEND", @k, "more"], [["SET", @k, "old"]]},
      {["INCR", @k], []},
      {["DECR", @k], []},
      {["INCRBY", @k, "5"], [["SET", @k, "1"]]},
      {["DECRBY", @k, "5"], [["SET", @k, "1"]]},
      {["INCRBYFLOAT", @k, "1.5"], []},
      {["GETSET", @k, "new"], [["SET", @k, "old"]]},
      {["SETRANGE", @k, "10", "x"], [["SET", @k, "old"]]},
      {["SETBIT", @k, "7", "1"], []},
      {["BITFIELD", @k, "SET", "u8", "0", "9"], []},
      {["BITOP", "NOT", @d, @k], [["SET", @k, "abc"], @dest_string]},
      {["BITOP", "NOT", @d, @k], [["SET", @k, "abc"], @dest_hash]},
      {["COPY", @k, @d], [["SET", @k, "v"]]},
      {["COPY", @k, @d, "REPLACE"], [@hash, @dest_string]},
      {["COPY", @k, @d, "REPLACE"], [["SET", @k, "v"], @dest_hash]},
      {["RENAME", @k, @d], [@hash, @dest_string]},
      {["RENAME", @k, @d], [["SET", @k, "v"], @dest_hash]},
      {["RENAMENX", @k, @d], [@hash]},
      {["SORT", @k, "ALPHA", "STORE", @d], [@list, @dest_hash]},
      {["HSET", @k, "f", "9", "new", "v"], [@hash]},
      {["HSET", @k, "f", "v"], []},
      {["HMSET", @k, "f", "v"], [@hash]},
      {["HSETNX", @k, "new", "v"], [@hash]},
      {["HSETEX", @k, "EX", "60", "FIELDS", "1", "f", "v"], [@hash]},
      {["HINCRBY", @k, "f", "1"], [@hash]},
      {["HINCRBY", @k, "f", "1"], []},
      {["HINCRBYFLOAT", @k, "f", "1.5"], [@hash]},
      {["LPUSH", @k, "x"], []},
      {["LPUSH", @k, "x"], [@list]},
      {["RPUSH", @k, "x", "y"], [@list]},
      {["LPUSHX", @k, "x"], [@list]},
      {["RPUSHX", @k, "x"], [@list]},
      {["LSET", @k, "0", "x"], [@list]},
      {["LINSERT", @k, "BEFORE", "b", "x"], [@list]},
      {["LMOVE", @k, @d, "LEFT", "RIGHT"], [@list]},
      {["RPOPLPUSH", @k, @d], [@list]},
      {["SADD", @k, "x"], []},
      {["SADD", @k, "x", "y"], [@set]},
      {["SMOVE", @k, @d, "a"], [@set]},
      {["SUNIONSTORE", @d, @k], [@set, @dest_string]},
      {["SUNIONSTORE", @d, @k], [@set, @dest_hash]},
      {["SINTERSTORE", @d, @k], [@set, @dest_hash]},
      {["SDIFFSTORE", @d, @k], [@set, @dest_hash]},
      {["ZADD", @k, "1", "x"], []},
      {["ZADD", @k, "5", "a", "6", "x"], [@zset]},
      {["ZADD", @k, "XX", "CH", "5", "a"], [@zset]},
      {["ZADD", @k, "INCR", "5", "a"], [@zset]},
      {["ZINCRBY", @k, "1", "a"], [@zset]},
      {["ZUNIONSTORE", @d, "1", @k], [@zset, @dest_hash]},
      {["ZINTERSTORE", @d, "1", @k], [@zset, @dest_string]},
      {["ZDIFFSTORE", @d, "1", @k], [@zset, @dest_hash]},
      {["ZRANGESTORE", @d, @k, "0", "-1"], [@zset, @dest_hash]},
      {["GEOADD", @k, "13.361389", "38.115556", "Palermo"], []},
      {["GEOADD", @k, "CH", "13.4", "38.1", "Palermo"], [@geo]},
      {["GEOSEARCHSTORE", @d, @k, "FROMMEMBER", "Palermo", "BYRADIUS", "500", "km"],
       [@geo, @dest_hash]},
      {["GEOSEARCHSTORE", @d, @k, "FROMMEMBER", "Palermo", "BYRADIUS", "500", "km"],
       [@geo, @dest_string]},
      {["PFADD", @k, "a"], []},
      {["PFMERGE", @d, @k], [["PFADD", @k, "a"]]},
      {["XADD", @k, "*", "f", "v"], []},
      {["XADD", @k, "*", "f", "v"], [@stream]},
      {["XGROUP", "CREATE", @k, "g", "0"], [@stream]},
      {["XGROUP", "CREATE", @k, "g", "0", "MKSTREAM"], []},
      {["XGROUP", "CREATECONSUMER", @k, "g", "c9"], [@stream, @group]},
      {["XSETID", @k, "9-1"], [@stream]},
      {["BF.RESERVE", @k, "0.01", "100"], []},
      {["BF.ADD", @k, "a"], []},
      {["BF.ADD", @k, "b"], [["BF.ADD", @k, "a"]]},
      {["BF.MADD", @k, "b", "c"], [["BF.ADD", @k, "a"]]},
      {["BF.INSERT", @k, "ITEMS", "b"], []},
      {["CF.RESERVE", @k, "100"], []},
      {["CF.ADD", @k, "a"], []},
      {["CF.ADDNX", @k, "b"], [["CF.ADD", @k, "a"]]},
      {["CF.INSERT", @k, "ITEMS", "b"], []},
      {["CF.INSERTNX", @k, "ITEMS", "b"], [["CF.ADD", @k, "a"]]},
      {["CMS.INITBYDIM", @k, "100", "5"], []},
      {["CMS.INITBYPROB", @k, "0.01", "0.01"], []},
      {["CMS.INCRBY", @k, "a", "1"], [["CMS.INITBYDIM", @k, "100", "5"]]},
      {["CMS.MERGE", @d, "1", @k],
       [["CMS.INITBYDIM", @k, "100", "5"], ["CMS.INITBYDIM", @d, "100", "5"]]},
      {["TOPK.RESERVE", @k, "3"], []},
      {["TOPK.ADD", @k, "a"], [["TOPK.RESERVE", @k, "3"]]},
      {["TOPK.INCRBY", @k, "a", "2"], [["TOPK.RESERVE", @k, "3"]]},
      {["TDIGEST.CREATE", @k], []},
      {["TDIGEST.ADD", @k, "1", "2"], [["TDIGEST.CREATE", @k]]},
      {["TDIGEST.MERGE", @d, "1", @k], [["TDIGEST.CREATE", @k], ["TDIGEST.ADD", @k, "1"]]},
      {["CAS", @k, "old", "new"], [["SET", @k, "old"]]},
      {["LOCK", @k, "me", "10000"], []},
      {["RATELIMIT.ADD", @k, "1000", "10"], []},
      {["FETCH_OR_COMPUTE", @k, "10000"], []}
    ]

    @goes_on [
      {["DEL", @k], [["SET", @k, "v"]]},
      {["DEL", @k], [@hash]},
      {["UNLINK", @k], [@list]},
      {["GETDEL", @k], [["SET", @k, "v"]]},
      {["GETEX", @k, "EX", "60"], [["SET", @k, "v"]]},
      {["EXPIRE", @k, "60"], [["SET", @k, "v"]]},
      {["EXPIRE", @k, "60"], [@hash]},
      {["EXPIRE", @k, "60", "NX"], [["SET", @k, "v"]]},
      {["PEXPIRE", @k, "60000"], [@list]},
      {["EXPIREAT", @k, "4102444800"], [@set]},
      {["PEXPIREAT", @k, "4102444800000"], [@zset]},
      {["PERSIST", @k], [["SET", @k, "v", "EX", "60"]]},
      {["PERSIST", @k], [@hash, ["EXPIRE", @k, "60"]]},
      {["HDEL", @k, "f"], [@hash]},
      {["HGETDEL", @k, "FIELDS", "1", "f"], [@hash]},
      {["HGETEX", @k, "EX", "60", "FIELDS", "1", "f"], [@hash]},
      {["HEXPIRE", @k, "60", "FIELDS", "1", "f"], [@hash]},
      {["HPEXPIRE", @k, "60000", "FIELDS", "1", "f"], [@hash]},
      {["HEXPIREAT", @k, "4102444800", "FIELDS", "1", "f"], [@hash]},
      {["HPEXPIREAT", @k, "4102444800000", "FIELDS", "1", "f"], [@hash]},
      {["HPERSIST", @k, "FIELDS", "1", "f"], [@hash, ["HEXPIRE", @k, "60", "FIELDS", "1", "f"]]},
      {["LPOP", @k], [@list]},
      {["RPOP", @k, "2"], [@list]},
      {["LMPOP", "1", @k, "LEFT"], [@list]},
      {["LREM", @k, "0", "b"], [@list]},
      {["LTRIM", @k, "0", "0"], [@list]},
      {["SREM", @k, "a"], [@set]},
      {["SREM", @k, "a", "b", "c"], [@set]},
      {["SPOP", @k], [@set]},
      {["ZREM", @k, "a"], [@zset]},
      {["ZREMRANGEBYRANK", @k, "0", "0"], [@zset]},
      {["ZREMRANGEBYSCORE", @k, "1", "2"], [@zset]},
      {["ZREMRANGEBYLEX", @k, "[a", "[b"], [["ZADD", @k, "0", "a", "0", "b", "0", "c"]]},
      {["ZPOPMIN", @k], [@zset]},
      {["ZPOPMAX", @k], [@zset]},
      {["ZMPOP", "1", @k, "MIN"], [@zset]},
      {["XDEL", @k, "1-1"], [@stream]},
      {["XTRIM", @k, "MAXLEN", "0"], [@stream]},
      {@read_group, [@stream, @group]},
      {["XACK", @k, "g", "1-1"], [@stream, @group, @read_group]},
      {["XCLAIM", @k, "g", "c2", "0", "1-1"], [@stream, @group, @read_group]},
      {["XAUTOCLAIM", @k, "g", "c2", "0", "0"], [@stream, @group, @read_group]},
      {["XGROUP", "SETID", @k, "g", "0"], [@stream, @group]},
      {["XGROUP", "DELCONSUMER", @k, "g", "c1"], [@stream, @group, @read_group]},
      {["XGROUP", "DESTROY", @k, "g"], [@stream, @group]},
      {["CF.DEL", @k, "a"], [["CF.ADD", @k, "a"]]},
      {["TDIGEST.RESET", @k], [["TDIGEST.CREATE", @k], ["TDIGEST.ADD", @k, "1"]]},
      {["UNLOCK", @k, "me"], [["LOCK", @k, "me", "10000"]]},
      {["EXTEND", @k, "me", "20000"], [["LOCK", @k, "me", "10000"]]},
      # Reads, though these commands can write.
      {["BITFIELD", @k, "GET", "u8", "0"], [["SET", @k, "abc"]]},
      {["SORT", @k, "ALPHA"], [@list]},
      {["FETCH_OR_COMPUTE", @k, "10000"], [["SET", @k, "cached"]]}
    ]

    # Tested on their own below, or only on a gateway, which runs them as the
    # commands above.
    @elsewhere ~w(FETCH_OR_COMPUTE_RESULT FETCH_OR_COMPUTE_ERROR PIPELINE BLMOVE BLPOP BRPOP
                  BLMPOP BZPOPMIN BZPOPMAX BZMPOP)

    @level level

    # The commands take other routes below and above the feature levels, and a
    # new node starts below all of them.
    setup_all do
      if @level == :highest do
        isolated = ShardHelpers.setup_isolated_data_dir()
        on_exit(fn -> ShardHelpers.teardown_isolated_data_dir(isolated) end)

        {:ok, _level} =
          FeatureLevel.raise(FerricStore.Instance.get(:default), FeatureLevel.supported())
      end

      :ok
    end

    setup do
      ShardHelpers.flush_all_keys()
      ShardHelpers.reset_memory_guard_pressure()
      ctx = FerricStore.Instance.get(:default)
      on_exit(fn -> relieve(ctx) end)
      {:ok, ctx: ctx, shard: Router.shard_for(ctx, @k)}
    end

    test "every write command is either refused or goes on" do
      tested = for {[command | _], _seed} <- @refused ++ @goes_on, do: command

      undecided =
        KeyDiscovery.write_commands()
        |> Enum.reject(&String.starts_with?(&1, ["FLOW.", "INVOCATION."]))
        |> Kernel.--(tested ++ @elsewhere)

      assert undecided == []
    end

    test "every replicated entry is classified" do
      # `WatchIndex` names them all, which its own test checks against the
      # state machine.
      assert WatchIndex.classified_tags() -- DiskAdmission.classified_tags() == []
      assert DiskAdmission.classified_tags() -- WatchIndex.classified_tags() == []
    end

    describe "a command" do
      test "that stores data is refused and changes nothing", %{ctx: ctx, shard: shard} do
        check_each(@refused, ctx, fn command, read, before ->
          ctx |> run(command) |> check_refused(shard, read, before)
        end)
      end

      test "that stores a large value is refused and changes nothing", %{ctx: ctx, shard: shard} do
        # Large values take another way to the disk than small ones.
        big = String.duplicate("x", ctx.blob_side_channel_threshold_bytes + 1)

        commands = [
          {["SET", @k, big], []},
          {["GETSET", @k, big], [["SET", @k, "old"]]},
          {["APPEND", @k, big], [["SET", @k, "old"]]},
          {["HSET", @k, "f", big], []},
          {["HSET", @k, "f", big], [@hash]},
          {["HSET", @k, "f", big, "g", "small"], [@hash]},
          {["HSETNX", @k, "new", big], [@hash]},
          {["HSETEX", @k, "EX", "60", "FIELDS", "1", "f", big], [@hash]},
          {["LPUSH", @k, big], [@list]},
          {["RPUSH", @k, big, "small"], [@list]},
          {["LSET", @k, "0", big], [@list]},
          {["LINSERT", @k, "AFTER", "b", big], [@list]},
          {["XADD", @k, "*", "f", big], [@stream]}
        ]

        check_each(commands, ctx, fn command, read, before ->
          ctx |> run(command) |> check_refused(shard, read, before)
        end)
      end

      test "that frees space, sets an expiry or only reads goes on", %{ctx: ctx} do
        check_each(@goes_on, ctx, fn command, _read, _before ->
          case run(ctx, command) do
            {:error, _reason} = error -> [{:refused, error}]
            _result -> [:ok]
          end
        end)
      end

      test "goes on when another shard's disk is full, and again when there is room", %{ctx: ctx} do
        [blocked, free] = ShardHelpers.keys_on_different_shards(2)
        DiskPressure.set_operational(Router.shard_for(ctx, blocked))

        assert run(ctx, ["HSET", blocked, "f", "v"]) == disk_error(Router.shard_for(ctx, blocked))
        assert run(ctx, ["HSET", free, "f", "v"]) == 1

        relieve(ctx)
        assert run(ctx, ["HSET", blocked, "f", "v"]) == 1
      end

      test "FETCH_OR_COMPUTE_RESULT is refused, and the lease can be given back", %{
        ctx: ctx,
        shard: shard
      } do
        assert ["compute", _hint, token] = run(ctx, ["FETCH_OR_COMPUTE", @k, "10000"])
        press(ctx)

        assert run(ctx, ["FETCH_OR_COMPUTE_RESULT", @k, token, "value", "10000"]) ==
                 disk_error(shard)

        assert run(ctx, ["GET", @k]) == nil
        refute match?({:error, _}, run(ctx, ["FETCH_OR_COMPUTE_ERROR", @k, token, "full"]))
      end
    end

    describe "MULTI" do
      test "with a command that stores data is refused whole", %{ctx: ctx, shard: shard} do
        check_each(in_transactions(@refused), ctx, fn command, read, before ->
          [prepare(command)]
          |> Coordinator.execute(%{}, nil)
          |> check_refused(shard, read, before)
        end)

        relieve(ctx)
        run(ctx, @hash)
        press(ctx)
        queue = Enum.map([["HDEL", @k, "f"], ["HSET", @k, "g", "9"]], &prepare/1)
        assert Coordinator.execute(queue, %{}, nil) == disk_error(shard)
        assert run(ctx, ["HGETALL", @k]) == ["f", "1", "g", "2"]
      end

      test "with commands that free space goes on", %{ctx: ctx} do
        check_each(in_transactions(@goes_on), ctx, fn command, _read, _before ->
          case Coordinator.execute([prepare(command)], %{}, nil) do
            [{:error, _reason} = error] -> [{:refused, error}]
            [_result] -> [:ok]
            other -> [{:refused, other}]
          end
        end)
      end
    end

    describe "a pipeline" do
      test "refuses each command that stores data and runs the others in order", %{
        ctx: ctx,
        shard: shard
      } do
        error = disk_error(shard)
        run(ctx, @hash)
        press(ctx)

        queue =
          Enum.map(
            [["HSET", @k, "f", "9"], ["HGET", @k, "f"], ["HDEL", @k, "f"], ["HLEN", @k]],
            &prepare/1
          )

        assert Coordinator.execute_pipeline(queue, nil) == [error, "1", 1, 1]
        relieve(ctx)
        assert Coordinator.execute_pipeline(queue, nil) == [1, "9", 1, 1]
      end

      test "of router commands refuses the same ones", %{ctx: ctx, shard: shard} do
        error = disk_error(shard)
        run(ctx, @hash)
        press(ctx)

        assert Router.pipeline_write_batch(ctx, [
                 {@k, {:hset_single, @k, "f", "9"}},
                 {@o, {:zrem_single, @o, "a"}},
                 {@o, {:put, @o, "v", 0}},
                 {@o, {:list_op, @o, {:rpush, ["v"]}}},
                 {@o, {:lpush_single, @o, "v"}},
                 {@o, {:rpush_single, @o, "v"}}
               ]) == [error, 0, error, error, error, error]

        assert Router.pipeline_write_batch(ctx, [
                 {@o, {:zadd_single, @o, 1.0, "a"}},
                 {@o, {:zadd_single, @o, 2.0, "b"}}
               ]) == [error, error]

        assert Router.pipeline_write_batch(ctx, [
                 {@o, {:stream_append, @o, :auto, ["f", "v"], nil, false}},
                 {@o, {:stream_append, @o, :auto, ["f", "w"], nil, false}}
               ]) == [error, error]

        assert Router.stream_append_many_auto(ctx, @o, [["f", "v"], ["f", "w"]]) == [error, error]

        assert Router.stream_append_auto_items(ctx, [{@o, ["f", "v"]}, {@d, ["f", "w"]}]) ==
                 [error, error]

        assert run(ctx, ["HGET", @k, "f"]) == "1"
        assert run(ctx, ["EXISTS", @o, @d]) == 0
      end

      test "on several shards refuses only those on the full one", %{ctx: ctx} do
        [blocked, free] = ShardHelpers.keys_on_different_shards(2)
        shard = Router.shard_for(ctx, blocked)
        DiskPressure.set_operational(shard)
        error = disk_error(shard)

        assert [^error, 1, ^error] =
                 Router.pipeline_write_batch(ctx, [
                   {blocked, {:zadd_single, blocked, 1.0, "a"}},
                   {free, {:zadd_single, free, 1.0, "a"}},
                   {blocked, {:zadd_single, blocked, 2.0, "b"}}
                 ])

        assert [^error, id, ^error] =
                 Router.stream_append_auto_items(ctx, [
                   {blocked, ["f", "v"]},
                   {free <> ":stream", ["f", "v"]} |> on_shard_of(ctx, free),
                   {blocked, ["f", "w"]}
                 ])

        assert is_binary(id)
      end
    end

    test "the embedded API answers the same error", %{ctx: ctx, shard: shard} do
      error = disk_error(shard)
      run(ctx, @hash)
      run(ctx, ["SADD", @o, "a"])
      run(ctx, @dest_hash)
      press(ctx)
      before = snapshot(ctx, [@k, @o, @d])
      new = "{disk}:new"

      for {name, call} <- [
            set: fn -> FerricStore.set(new, "v") end,
            incr: fn -> FerricStore.incr(new) end,
            append: fn -> FerricStore.append(new, "v") end,
            setrange: fn -> FerricStore.setrange(new, 1, "v") end,
            setbit: fn -> FerricStore.setbit(new, 1, 1) end,
            hset: fn -> FerricStore.hset(@k, %{"f" => "9"}) end,
            hset_new: fn -> FerricStore.hset(new, %{"f" => "9"}) end,
            hincrby: fn -> FerricStore.hincrby(@k, "f", 1) end,
            hincrby_new: fn -> FerricStore.hincrby(new, "f", 1) end,
            hincrbyfloat: fn -> FerricStore.hincrbyfloat(@k, "f", 1.5) end,
            lpush: fn -> FerricStore.lpush(new, ["v"]) end,
            rpush: fn -> FerricStore.rpush(new, ["v"]) end,
            sadd: fn -> FerricStore.sadd(new, ["v"]) end,
            sunionstore: fn -> FerricStore.sunionstore(@d, [@o]) end,
            zadd: fn -> FerricStore.zadd(new, [{1.0, "v"}]) end,
            zincrby: fn -> FerricStore.zincrby(new, 1.0, "v") end,
            geoadd: fn -> FerricStore.geoadd(new, [{13.3, 38.1, "v"}]) end,
            pfadd: fn -> FerricStore.pfadd(new, ["v"]) end,
            xadd: fn -> FerricStore.xadd(new, ["f", "v"]) end,
            bf_add: fn -> FerricStore.bf_add(new, "v") end,
            topk_reserve: fn -> FerricStore.topk_reserve(new, 3) end,
            tdigest_create: fn -> FerricStore.tdigest_create(new) end,
            copy: fn -> FerricStore.copy(@k, new) end,
            rename: fn -> FerricStore.rename(@k, new) end,
            lock: fn -> FerricStore.lock(new, "me", 1_000) end
          ] do
        assert {name, call.()} == {name, error}
      end

      assert FerricStore.xadd_many([{new, ["f", "v"]}, {@d <> "s", ["f", "v"]}]) == [error, error]
      assert snapshot(ctx, [@k, @o, @d]) == before
      assert run(ctx, ["EXISTS", new, @d <> "s"]) == 0
    end

    test "the embedded API goes on with what frees space or sets an expiry", %{ctx: ctx} do
      for command <- [["SET", "{disk}:s", "v"], @hash, ["RPUSH", @o, "a", "b", "c"]],
          do: refute(match?({:error, _}, run(ctx, command)))

      press(ctx)

      for {name, call, expected} <-
            [
              getex: {fn -> FerricStore.getex("{disk}:s", ttl: 60_000) end, {:ok, "v"}},
              persist: {fn -> FerricStore.persist("{disk}:s") end, {:ok, true}},
              expire: {fn -> FerricStore.expire(@k, 60_000) end, {:ok, true}},
              hdel: {fn -> FerricStore.hdel(@k, ["f"]) end, {:ok, 1}},
              lpop: {fn -> FerricStore.lpop(@o) end, {:ok, "a"}},
              lrem: {fn -> FerricStore.lrem(@o, 0, "b") end, {:ok, 1}},
              getdel: {fn -> FerricStore.getdel("{disk}:s") end, {:ok, "v"}},
              del: {fn -> FerricStore.del([@k, @o]) end, {:ok, 2}}
            ]
            |> Enum.map(fn {name, {call, expected}} -> {name, call, expected} end) do
        assert {name, call.()} == {name, expected}
      end
    end

    test "a standalone instance refuses them after a failed flush" do
      ctx = Ferricstore.Test.IsolatedInstance.checkout(shard_count: 1)
      on_exit(fn -> Ferricstore.Test.IsolatedInstance.checkin(ctx) end)
      run(ctx, @hash)
      run(ctx, ["SADD", @o, "a"])
      DiskPressure.set(ctx, 0)

      for command <- [
            ["HSET", @k, "f", "9"],
            ["LPUSH", @d, "v"],
            ["SADD", @d, "v"],
            ["ZADD", @d, "1", "v"],
            ["XADD", @d, "*", "f", "v"],
            ["INCR", @d],
            ["SUNIONSTORE", @k, @o],
            ["RENAME", @k, @d]
          ] do
        assert {command, run(ctx, command)} == {command, disk_error(0)}
      end

      assert run(ctx, ["HGETALL", @k]) == ["f", "1", "g", "2"]
      assert run(ctx, ["EXISTS", @d]) == 0
      assert run(ctx, ["HDEL", @k, "f"]) == 1
    end

    # Runs each command under pressure, on keys of its own, and reports every
    # failure. `check` gets the command, a function that reads its keys, and what
    # they held before.
    defp check_each(commands, ctx, check) do
      failures =
        for {{command, seed}, number} <- Enum.with_index(commands),
            own_keys = &String.replace(&1, "{disk}:", "{disk}:#{number}:"),
            command = Enum.map(command, own_keys),
            read = fn -> snapshot(ctx, Enum.map([@k, @o, @d], own_keys)) end,
            relieve(ctx),
            seeded = seed(ctx, Enum.map(seed, &Enum.map(&1, own_keys))),
            before = read.(),
            press(ctx),
            problem <- if(seeded == :ok, do: check.(command, read, before), else: [seeded]),
            problem != :ok and not needs_level?(problem),
            do: {Enum.map(command, &String.slice(&1, 0, 40)), problem}

      assert failures == [], inspect(failures, pretty: true, limit: :infinity)
    end

    defp seed(ctx, commands) do
      Enum.find_value(commands, :ok, fn command ->
        case run(ctx, command) do
          {:error, reason} -> {:seed_failed, reason}
          _result -> nil
        end
      end)
    end

    # Below its feature level a command is refused for that.
    defp needs_level?({_problem, result}) when @level == :none,
      do: inspect(result) =~ "cluster feature level"

    defp needs_level?(_problem), do: false

    defp check_refused(result, shard, read, before) do
      [
        if(refused?(result, shard), do: :ok, else: {:not_refused, result}),
        if(read.() == before, do: :ok, else: {:changed, {before, read.()}})
      ]
    end

    defp in_transactions(commands) do
      Enum.filter(commands, fn {command, _seed} ->
        prepare(command).transaction_mode == :local
      end)
    end

    # FETCH_OR_COMPUTE puts words of its own before every error.
    defp refused?({:error, "ERR compute failed: " <> reason}, shard),
      do: {:error, reason} == disk_error(shard)

    defp refused?(result, shard), do: result == disk_error(shard)

    defp prepare([name | args]) do
      {:ok, prepared} = PreparedCommand.prepare(name, args)
      prepared
    end

    defp run(ctx, [name | args]), do: Dispatcher.dispatch_raw(name, args, ctx)

    defp snapshot(ctx, keys),
      do: Map.new(keys, &{&1, {contents(ctx, &1), run(ctx, ["PTTL", &1])}})

    defp contents(ctx, key) do
      {:simple, type} = run(ctx, ["TYPE", key])

      value =
        case type do
          "none" -> nil
          "string" -> run(ctx, ["GET", key])
          "hash" -> run(ctx, ["HGETALL", key])
          "list" -> run(ctx, ["LRANGE", key, "0", "-1"])
          "set" -> ctx |> run(["SMEMBERS", key]) |> Enum.sort()
          "zset" -> run(ctx, ["ZRANGE", key, "0", "-1", "WITHSCORES"])
          "stream" -> {run(ctx, ["XRANGE", key, "-", "+"]), run(ctx, ["XINFO", "STREAM", key])}
          "bloom" -> run(ctx, ["BF.INFO", key])
          "cuckoo" -> run(ctx, ["CF.INFO", key])
          "cms" -> run(ctx, ["CMS.INFO", key])
          "topk" -> run(ctx, ["TOPK.LIST", key])
          "tdigest" -> run(ctx, ["TDIGEST.INFO", key])
        end

      {type, value}
    end

    defp press(ctx) do
      for shard <- 0..(ctx.shard_count - 1), do: DiskPressure.set_operational(shard)
      true
    end

    defp relieve(ctx) do
      for shard <- 0..(ctx.shard_count - 1), do: DiskPressure.clear_operational(shard)
      true
    end

    defp disk_error(shard), do: {:error, "ERR disk pressure on shard #{shard}, rejecting write"}

    defp on_shard_of({_key, fields}, ctx, other) do
      key =
        Enum.find_value(1..10_000, fn n ->
          key = "stream:#{n}"
          if Router.shard_for(ctx, key) == Router.shard_for(ctx, other), do: key
        end)

      {key, fields}
    end
  end
end
