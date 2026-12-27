defmodule Ferricstore.Commands.KeyDiscovery do
  @moduledoc false

  alias Ferricstore.Commands.{Extension, NativeAstParser, TransactionPolicy}
  alias Ferricstore.Flow.Keys
  alias Ferricstore.Flow.Query
  alias Ferricstore.Flow.Query.Request

  @type result :: {:ok, [binary()]} | :not_dynamic
  @type access :: :read | :write | :rw
  @type description :: %{
          command_keys: [binary()],
          acl_keys: [binary()],
          channel_keys: [binary()],
          routing_scope: :none | :keys | :coordinated,
          routing_keys: [binary()],
          read_keys: [binary()],
          write_keys: [binary()],
          transaction_mode: Ferricstore.Commands.TransactionPolicy.mode()
        }
  @type prepared_description :: %{
          command: binary(),
          args: [binary()],
          ast: term(),
          command_keys: [binary()],
          acl_keys: [binary()],
          channel_keys: [binary()],
          routing_scope: :none | :keys | :coordinated,
          routing_keys: [binary()],
          read_keys: [binary()],
          write_keys: [binary()],
          transaction_mode: Ferricstore.Commands.TransactionPolicy.mode()
        }

  @read_key_commands MapSet.new(~w(
    SORT SORT_RO
    LCS
    GET MGET GETRANGE STRLEN
    HGET HMGET HGETALL HKEYS HVALS HLEN HEXISTS HRANDFIELD HSCAN HSTRLEN HTTL HPTTL
    HEXPIRETIME HPEXPIRETIME
    LRANGE LLEN LINDEX LPOS
    SMEMBERS SISMEMBER SMISMEMBER SCARD SRANDMEMBER SSCAN SINTER SUNION SDIFF SINTERCARD
    ZSCORE ZRANK ZREVRANK ZRANGE ZREVRANGE ZCARD ZCOUNT ZRANDMEMBER ZMSCORE ZSCAN
    ZRANGEBYSCORE ZREVRANGEBYSCORE ZUNION ZINTER ZDIFF ZINTERCARD ZRANGEBYLEX ZREVRANGEBYLEX
    ZLEXCOUNT
    GETBIT BITCOUNT BITPOS BITFIELD_RO PFCOUNT GEOHASH GEOPOS GEODIST GEOSEARCH
    XLEN XRANGE XREVRANGE XREAD XINFO XPENDING
    BF.EXISTS BF.MEXISTS BF.CARD BF.INFO CF.EXISTS CF.MEXISTS CF.COUNT CF.INFO
    CMS.QUERY CMS.INFO TOPK.QUERY TOPK.LIST TOPK.COUNT TOPK.INFO
    TDIGEST.QUANTILE TDIGEST.CDF TDIGEST.RANK TDIGEST.REVRANK TDIGEST.BYRANK
    TDIGEST.BYREVRANK TDIGEST.TRIMMED_MEAN TDIGEST.MIN TDIGEST.MAX TDIGEST.INFO
    EXISTS TOUCH TYPE OBJECT MEMORY TTL PTTL EXPIRETIME PEXPIRETIME
    KEY_INFO ROUTE ROUTE_BATCH CLUSTER.KEYSLOT FERRICSTORE.KEY_INFO FERRICSTORE.CAPABILITIES
    FERRICSTORE.TELEMETRY WATCH
    FLOW.GET FLOW.POLICY.GET FLOW.QUERY FLOW.INFO FLOW.STATS FLOW.ATTRIBUTES
    FLOW.ATTRIBUTE_VALUES FLOW.EFFECT.GET FLOW.GOVERNANCE.LEDGER FLOW.GOVERNANCE.OVERVIEW
    FLOW.APPROVAL.GET FLOW.APPROVAL.LIST FLOW.CIRCUIT.GET FLOW.BUDGET.GET FLOW.BUDGET.LIST
    FLOW.LIMIT.GET FLOW.LIMIT.LIST FLOW.HISTORY FLOW.FORK.GET
    FLOW.SCHEDULE.GET FLOW.SCHEDULE.LIST FLOW.VALUE.MGET
    INVOCATION.DEFINITION.GET INVOCATION.DEFINITION.LIST INVOCATION.GET
    INVOCATION.PARTITION.LIST
  ))

  @write_key_commands MapSet.new(~w(
    SET SETNX SETEX PSETEX MSET MSETNX PIPELINE APPEND SETRANGE INCR DECR INCRBY DECRBY
    INCRBYFLOAT GETSET GETDEL GETEX
    HSET HMSET HDEL HINCRBY HINCRBYFLOAT HSETNX HEXPIRE HPEXPIRE HPERSIST HGETDEL HGETEX HSETEX
    HEXPIREAT HPEXPIREAT
    LPUSH RPUSH LPOP RPOP LMPOP LSET LINSERT LTRIM LREM LMOVE LPUSHX RPUSHX RPOPLPUSH
    BLPOP BRPOP BLMOVE BLMPOP BZPOPMIN BZPOPMAX BZMPOP
    SADD SREM SPOP SMOVE SDIFFSTORE SINTERSTORE SUNIONSTORE
    ZADD ZREM ZINCRBY ZPOPMIN ZPOPMAX SETBIT BITFIELD BITOP PFADD PFMERGE GEOADD GEOSEARCHSTORE
    ZUNIONSTORE ZINTERSTORE ZDIFFSTORE ZRANGESTORE ZREMRANGEBYRANK ZREMRANGEBYSCORE
    ZREMRANGEBYLEX ZMPOP
    XADD XTRIM XDEL XGROUP XREADGROUP XACK XCLAIM XAUTOCLAIM XSETID
    BF.RESERVE BF.ADD BF.MADD BF.INSERT CF.RESERVE CF.ADD CF.ADDNX CF.INSERT CF.INSERTNX CF.DEL
    CMS.INITBYDIM CMS.INITBYPROB CMS.INCRBY CMS.MERGE
    TOPK.RESERVE TOPK.ADD TOPK.INCRBY
    TDIGEST.CREATE TDIGEST.ADD TDIGEST.RESET TDIGEST.MERGE
    DEL UNLINK RENAME RENAMENX COPY EXPIRE PEXPIRE EXPIREAT PEXPIREAT PERSIST
    CAS LOCK UNLOCK EXTEND RATELIMIT.ADD FETCH_OR_COMPUTE FETCH_OR_COMPUTE_RESULT
    FETCH_OR_COMPUTE_ERROR
    FLOW.CREATE FLOW.CREATE_MANY FLOW.VALUE.PUT FLOW.SIGNAL FLOW.SPAWN_CHILDREN FLOW.POLICY.SET
    FLOW.CLAIM_DUE FLOW.RECLAIM FLOW.EXTEND_LEASE FLOW.COMPLETE FLOW.COMPLETE_MANY
    FLOW.TRANSITION FLOW.STEP_CONTINUE FLOW.START_AND_CLAIM FLOW.RUN_STEPS_MANY
    FLOW.TRANSITION_MANY FLOW.RETRY FLOW.RETRY_MANY FLOW.FAIL FLOW.FAIL_MANY FLOW.CANCEL
    FLOW.CANCEL_MANY FLOW.REWIND FLOW.FORK FLOW.FORK.CANCEL FLOW.RETENTION_CLEANUP
    FLOW.EFFECT.RESERVE FLOW.EFFECT.CONFIRM
    FLOW.EFFECT.FAIL FLOW.EFFECT.COMPENSATE FLOW.APPROVAL.REQUEST FLOW.APPROVAL.APPROVE
    FLOW.APPROVAL.REJECT FLOW.CIRCUIT.OPEN FLOW.CIRCUIT.CLOSE FLOW.BUDGET.RESERVE
    FLOW.BUDGET.COMMIT FLOW.BUDGET.RELEASE FLOW.LIMIT.LEASE FLOW.LIMIT.SPEND FLOW.LIMIT.RELEASE
    FLOW.SCHEDULE.CREATE FLOW.SCHEDULE.DELETE FLOW.SCHEDULE.FIRE FLOW.SCHEDULE.PAUSE
    FLOW.SCHEDULE.RESUME FLOW.SCHEDULE.FIRE_DUE
    INVOCATION.DEFINITION.PUT INVOCATION.CREATE
  ))

  @read_write_key_commands MapSet.new(~w(
    SETNX MSETNX APPEND SETRANGE INCR DECR INCRBY DECRBY INCRBYFLOAT GETSET GETDEL GETEX
    HSET HMSET HDEL HINCRBY HINCRBYFLOAT HSETNX HEXPIRE HPEXPIRE HPERSIST HGETDEL HGETEX HSETEX
    HEXPIREAT HPEXPIREAT
    LPUSH RPUSH LPOP RPOP LMPOP LSET LINSERT LTRIM LREM LPUSHX RPUSHX BLPOP BRPOP BLMPOP
    BZPOPMIN BZPOPMAX BZMPOP
    SADD SREM SPOP ZADD ZREM ZINCRBY ZPOPMIN ZPOPMAX SETBIT BITFIELD PFADD GEOADD
    ZREMRANGEBYRANK ZREMRANGEBYSCORE ZREMRANGEBYLEX ZMPOP
    XADD XTRIM XDEL XACK XREADGROUP XCLAIM XAUTOCLAIM XSETID
    EXPIRE PEXPIRE EXPIREAT PEXPIREAT PERSIST
    CAS LOCK UNLOCK EXTEND RATELIMIT.ADD FETCH_OR_COMPUTE FETCH_OR_COMPUTE_RESULT
    FETCH_OR_COMPUTE_ERROR BF.ADD BF.MADD BF.INSERT CF.ADD CF.ADDNX CF.INSERT CF.INSERTNX CF.DEL
    CMS.INCRBY
    TOPK.ADD TOPK.INCRBY TDIGEST.ADD TDIGEST.RESET
  ))

  @destination_source_commands ~w(
    BITOP PFMERGE SDIFFSTORE SINTERSTORE SUNIONSTORE GEOSEARCHSTORE CMS.MERGE TDIGEST.MERGE
    ZINTERSTORE ZUNIONSTORE ZDIFFSTORE ZRANGESTORE
  )

  @source_destination_commands ~w(RENAME RENAMENX LMOVE BLMOVE RPOPLPUSH SMOVE)
  @read_write_source_destination_commands ~w(LMOVE BLMOVE RPOPLPUSH SMOVE)

  @acl_only_routing_commands ~w(
    PUBLISH SPUBLISH PUBSUB SUBSCRIBE UNSUBSCRIBE PSUBSCRIBE PUNSUBSCRIBE SSUBSCRIBE SUNSUBSCRIBE
    FERRICSTORE.NAMESPACE FERRICSTORE.QUOTA
  )
  @channel_acl_commands ~w(
    PUBLISH SPUBLISH PUBSUB SUBSCRIBE UNSUBSCRIBE PSUBSCRIBE PUNSUBSCRIBE SSUBSCRIBE SUNSUBSCRIBE
  )

  @structured_native_commands MapSet.new(~w(
    FLOW.QUERY FLOW.VALUE.MGET FLOW.STEP_CONTINUE FLOW.START_AND_CLAIM FLOW.RUN_STEPS_MANY
    FLOW.SCHEDULE.CREATE FLOW.SCHEDULE.GET FLOW.SCHEDULE.DELETE FLOW.SCHEDULE.FIRE_DUE
    FLOW.SCHEDULE.LIST FLOW.SCHEDULE.FIRE FLOW.SCHEDULE.PAUSE FLOW.SCHEDULE.RESUME
    FLOW.EFFECT.RESERVE FLOW.EFFECT.CONFIRM FLOW.EFFECT.FAIL FLOW.EFFECT.COMPENSATE
    FLOW.EFFECT.GET FLOW.GOVERNANCE.LEDGER FLOW.GOVERNANCE.OVERVIEW
    FLOW.APPROVAL.REQUEST FLOW.APPROVAL.APPROVE FLOW.APPROVAL.REJECT FLOW.APPROVAL.GET
    FLOW.APPROVAL.LIST FLOW.CIRCUIT.OPEN FLOW.CIRCUIT.CLOSE FLOW.CIRCUIT.GET
    FLOW.BUDGET.RESERVE FLOW.BUDGET.COMMIT FLOW.BUDGET.RELEASE FLOW.BUDGET.GET
    FLOW.BUDGET.LIST FLOW.LIMIT.LEASE FLOW.LIMIT.SPEND FLOW.LIMIT.RELEASE
    FLOW.LIMIT.GET FLOW.LIMIT.LIST
  ))

  @doc false
  # The commands that can write to their keys, in upper case.
  @spec write_commands() :: [binary()]
  def write_commands, do: MapSet.to_list(@write_key_commands)

  @doc false
  @spec structured_native_command?(binary()) :: boolean()
  def structured_native_command?(command) when is_binary(command) do
    MapSet.member?(@structured_native_commands, String.upcase(command))
  end

  def structured_native_command?(_command), do: false

  # These commands can mutate data or control-plane state outside one data
  # shard. Treat read-only subcommands conservatively because routing metadata
  # is intentionally command-level and immutable after parsing.
  @coordinated_routing_commands ~w(
    ACL CONFIG DBSIZE DEBUG FLUSHALL FLUSHDB KEYS MODULE RANDOMKEY SANDBOX SCAN SLOWLOG
    SAVE BGSAVE WAITAOF
    CLUSTER.JOIN CLUSTER.LEAVE CLUSTER.FAILOVER CLUSTER.PROMOTE CLUSTER.DEMOTE
    FERRICSTORE.CONFIG FERRICSTORE.BLOBGC FERRICSTORE.DOCTOR FERRICSTORE.TELEMETRY
    FERRICSTORE.NAMESPACE FERRICSTORE.QUOTA
  )

  @spec prepare(binary(), [term()], keyword()) ::
          {:ok, prepared_description()}
          | {:error, binary() | Ferricstore.Flow.Query.Error.t()}
  def prepare(name, args, opts \\ []) when is_list(opts) do
    case NativeAstParser.parse(name, args) do
      {:ok, command, parsed_args, {:unknown, unknown_command, _unknown_args}, _parser_keys}
      when unknown_command == command ->
        prepare_extension(command, parsed_args)

      {:ok, "FLOW.QUERY", _parsed_args, {:flow_query, {:error, reason}}, _discovered_keys}
      when is_binary(reason) ->
        {:error, reason}

      {:ok, "FLOW.QUERY", parsed_args, {:flow_query, version, query, params}, _discovered_keys} ->
        prepare_flow_query(parsed_args, version, query, params, opts)

      {:ok, command, parsed_args, ast, discovered_keys} ->
        prepared_ast =
          if MapSet.member?(@structured_native_commands, command) do
            {:structured_native_command, command}
          else
            ast
          end

        {:ok, describe_prepared(command, parsed_args, prepared_ast, discovered_keys)}

      {:error, _reason} = error ->
        error
    end
  end

  defp prepare_flow_query(parsed_args, version, query, params, opts) do
    parser = Keyword.get(opts, :flow_query_parser, Ferricstore.Flow.Query.ReferenceParser)

    with {:ok, %Request{} = request} <-
           Query.prepare_text_diagnostic(version, query, params, parser),
         {:ok, partition_key} <- Query.partition_key(request) do
      {:ok,
       describe_prepared(
         "FLOW.QUERY",
         parsed_args,
         {:flow_query, request},
         [partition_key]
       )}
    else
      {:error, %Ferricstore.Flow.Query.Error{} = error} ->
        if Keyword.get(opts, :flow_query_error_format) == :structured,
          do: {:error, error},
          else: {:error, Ferricstore.Flow.Query.Error.format(error)}
    end
  end

  defp prepare_extension(command, parsed_args) do
    case Extension.prepare(command, parsed_args) do
      {:ok, %{ast: ast, keys: keys}} when is_list(keys) ->
        if Enum.all?(keys, &is_binary/1) do
          {:ok, describe_prepared(command, parsed_args, ast, keys)}
        else
          invalid_extension_keys(command)
        end

      {:error, :invalid_keys} ->
        invalid_extension_keys(command)

      :error ->
        unknown_command(command)
    end
  end

  defp describe_prepared(command, args, ast, discovered_keys) do
    {acl_keys, channel_keys} = acl_resources(command, discovered_keys)

    {read_keys, write_keys, routing_scope, routing_keys, transaction_mode} =
      discovery_metadata(command, ast, acl_keys)

    pattern_keys = pattern_acl_keys(command, ast)
    read_keys = read_keys ++ pattern_keys

    %{
      command: command,
      args: args,
      ast: ast,
      command_keys: command_keys(command, ast, discovered_keys),
      acl_keys: acl_keys ++ pattern_keys,
      channel_keys: channel_keys,
      routing_scope: routing_scope,
      routing_keys: routing_keys,
      read_keys: read_keys,
      write_keys: write_keys,
      transaction_mode: transaction_mode
    }
  end

  defp command_keys(command, {tag, id, opts}, _acl_keys)
       when command in ["FLOW.GET", "FLOW.HISTORY"] and
              tag in [:flow_get, :flow_history] and is_binary(id) and is_list(opts) do
    case Keyword.get(opts, :partition_key) do
      partition when is_binary(partition) and partition != "" -> [partition]
      _none -> [id]
    end
  end

  defp command_keys(_command, _ast, discovered_keys), do: discovered_keys

  @spec extract(binary(), [binary()]) :: result()
  def extract(command, args)

  def extract(command, [destination, count | rest])
      when command in ["CMS.MERGE", "TDIGEST.MERGE", "ZUNIONSTORE", "ZINTERSTORE", "ZDIFFSTORE"] do
    {:ok, [destination | counted_keys(count, rest)]}
  end

  def extract(command, [destination | _args])
      when command in ["CMS.MERGE", "TDIGEST.MERGE", "ZUNIONSTORE", "ZINTERSTORE", "ZDIFFSTORE"],
      do: {:ok, [destination]}

  def extract(command, [])
      when command in ["CMS.MERGE", "TDIGEST.MERGE", "ZUNIONSTORE", "ZINTERSTORE", "ZDIFFSTORE"],
      do: {:ok, []}

  def extract(command, [count | rest])
      when command in ["SINTERCARD", "ZUNION", "ZINTER", "ZDIFF", "ZINTERCARD", "ZMPOP", "LMPOP"],
      do: {:ok, counted_keys(count, rest)}

  def extract(command, [])
      when command in ["SINTERCARD", "ZUNION", "ZINTER", "ZDIFF", "ZINTERCARD", "ZMPOP", "LMPOP"],
      do: {:ok, []}

  def extract("PFCOUNT", keys), do: {:ok, keys}
  def extract("TOUCH", keys), do: {:ok, keys}
  def extract("LCS", [key_a, key_b | _options]), do: {:ok, [key_a, key_b]}
  def extract("LCS", keys), do: {:ok, keys}

  def extract("SORT", [key | _options] = args),
    do: {:ok, [key | List.wrap(Ferricstore.Commands.Sort.store_destination(args))]}

  def extract(command, [key | _options]) when command in ["SORT", "SORT_RO"], do: {:ok, [key]}
  def extract(command, []) when command in ["SORT", "SORT_RO"], do: {:ok, []}

  def extract("OBJECT", [subcommand, key | _args]) do
    if String.upcase(subcommand) in ["ENCODING", "FREQ", "IDLETIME", "REFCOUNT"] do
      {:ok, [key]}
    else
      {:ok, []}
    end
  end

  def extract("OBJECT", _args), do: {:ok, []}

  def extract("MEMORY", [subcommand, key | _args]) do
    if String.upcase(subcommand) == "USAGE", do: {:ok, [key]}, else: {:ok, []}
  end

  def extract("MEMORY", _args), do: {:ok, []}

  def extract("XINFO", [subcommand, key | _args]) do
    if String.upcase(subcommand) in ["STREAM", "GROUPS", "CONSUMERS"] do
      {:ok, [key]}
    else
      {:ok, []}
    end
  end

  def extract("XINFO", _args), do: {:ok, []}

  def extract("XGROUP", [subcommand, key | _args]) do
    if String.upcase(subcommand) in [
         "CREATE",
         "SETID",
         "DESTROY",
         "CREATECONSUMER",
         "DELCONSUMER"
       ] do
      {:ok, [key]}
    else
      {:ok, []}
    end
  end

  def extract("XGROUP", _args), do: {:ok, []}
  def extract(_command, _args), do: :not_dynamic

  @spec describe(binary(), [binary()]) :: description()
  def describe(command, discovered_keys)
      when is_binary(command) and is_list(discovered_keys) do
    describe(command, nil, discovered_keys)
  end

  @spec describe(binary(), term(), [binary()]) :: description()
  def describe(command, ast, discovered_keys)
      when is_binary(command) and is_list(discovered_keys) do
    command = String.upcase(command)
    {acl_keys, channel_keys} = acl_resources(command, discovered_keys)

    {read_keys, write_keys, routing_scope, routing_keys, transaction_mode} =
      discovery_metadata(command, ast, acl_keys)

    pattern_keys = pattern_acl_keys(command, ast)
    read_keys = read_keys ++ pattern_keys

    %{
      command_keys: command_keys(command, ast, discovered_keys),
      acl_keys: acl_keys ++ pattern_keys,
      channel_keys: channel_keys,
      routing_scope: routing_scope,
      routing_keys: routing_keys,
      read_keys: read_keys,
      write_keys: write_keys,
      transaction_mode: transaction_mode
    }
  end

  @spec describe_structured(binary(), map()) :: {:ok, description()} | {:error, binary()}
  def describe_structured(command, payload) when is_binary(command) and is_map(payload) do
    command = String.upcase(command)

    with {:ok, discovered_keys} <- structured_keys(command, payload) do
      {:ok, describe(command, {:structured_native_command, command}, discovered_keys)}
    end
  end

  def describe_structured(_command, _payload),
    do: {:error, "ERR structured command payload must be a map"}

  defp structured_keys("FLOW.SCHEDULE.CREATE", payload) do
    schedule_key = payload |> structured_option("id") |> bounded_acl_key()
    target_key = payload |> structured_option("target") |> schedule_target_acl_key()
    {:ok, Enum.uniq([schedule_key, target_key])}
  end

  defp structured_keys(command, _payload),
    do: {:error, "ERR unsupported structured key discovery for #{command}"}

  defp schedule_target_acl_key(target) when is_map(target) do
    target
    |> structured_target_key()
    |> bounded_acl_key()
  end

  defp schedule_target_acl_key(target) when is_list(target) do
    target
    |> structured_target_key()
    |> bounded_acl_key()
  end

  defp schedule_target_acl_key(_target), do: "*"

  defp structured_target_key(target) do
    structured_field(target, "partition_key") ||
      structured_field(target, "id") ||
      generated_target_scope(target)
  end

  defp generated_target_scope(target) do
    case structured_field(target, "id_prefix") do
      value when is_binary(value) and value != "" -> "*"
      _missing -> nil
    end
  end

  defp bounded_acl_key(value) when is_binary(value) and value != "", do: value
  defp bounded_acl_key(_value), do: "*"

  defp structured_option(payload, key) do
    case fetch_structured_field(payload, key) do
      {:ok, value} ->
        value

      :error ->
        case structured_field(payload, "opts") do
          opts when is_map(opts) or is_list(opts) -> structured_field(opts, key)
          _no_opts -> nil
        end
    end
  end

  defp structured_field(value, key) do
    case fetch_structured_field(value, key) do
      {:ok, field} -> field
      :error -> nil
    end
  end

  defp fetch_structured_field(map, key) when is_map(map) do
    case Map.fetch(map, key) do
      {:ok, _value} = found -> found
      :error -> Map.fetch(map, structured_atom_key(key))
    end
  end

  defp fetch_structured_field(list, key) when is_list(list) do
    case List.keyfind(list, key, 0) do
      {^key, value} ->
        {:ok, value}

      nil ->
        atom_key = structured_atom_key(key)

        case List.keyfind(list, atom_key, 0) do
          {^atom_key, value} -> {:ok, value}
          nil -> :error
        end
    end
  end

  defp fetch_structured_field(_value, _key), do: :error

  defp structured_atom_key("id"), do: :id
  defp structured_atom_key("id_prefix"), do: :id_prefix
  defp structured_atom_key("opts"), do: :opts
  defp structured_atom_key("partition_key"), do: :partition_key
  defp structured_atom_key("target"), do: :target

  defp acl_resources(command, discovered_keys) when command in @channel_acl_commands,
    do: {[], discovered_keys}

  defp acl_resources(_command, discovered_keys), do: {discovered_keys, []}

  # SORT's BY and GET patterns read keys named by the elements, which no
  # check can list in advance: as in Redis, "*" asks for read access to every
  # key. It is not routed or counted among the keys the command names.
  defp pattern_acl_keys(command, {tag, args})
       when command in ["SORT", "SORT_RO"] and tag in [:sort, :sort_ro] and is_list(args),
       do: Ferricstore.Commands.Sort.pattern_acl_keys(args)

  defp pattern_acl_keys(_command, _ast), do: []

  defp discovery_metadata(command, ast, acl_keys) do
    {read_keys, write_keys} = footprint(command, ast, acl_keys)
    {routing_scope, routing_keys} = routing(command, ast, acl_keys)
    transaction_mode = TransactionPolicy.mode(command, ast, routing_scope)
    {read_keys, write_keys, routing_scope, routing_keys, transaction_mode}
  end

  @spec access_keys(binary(), [binary()]) :: {[binary()], [binary()]}
  def access_keys(command, keys) when is_binary(command) and is_list(keys),
    do: footprint(String.upcase(command), keys)

  @spec route_keys(binary(), [binary()]) :: [binary()]
  def route_keys(command, keys) when is_binary(command) and is_list(keys),
    do: command |> String.upcase() |> routing(nil, keys) |> elem(1)

  @spec command_access_type(binary()) :: access()
  def command_access_type(command) when is_binary(command) do
    command = String.upcase(command)

    cond do
      MapSet.member?(@read_write_key_commands, command) -> :rw
      MapSet.member?(@read_key_commands, command) -> :read
      MapSet.member?(@write_key_commands, command) -> :write
      access = Extension.non_shadowing_command_access_type(command) -> access
      true -> :rw
    end
  end

  defp footprint("SET", {:set, _key, _value, opts}, keys) when is_list(opts) do
    if Enum.any?(opts, &(&1 in [:get, :nx, :xx, :keepttl])),
      do: {keys, keys},
      else: {[], keys}
  end

  defp footprint(
         "COPY",
         {:copy, source, destination, false},
         _keys
       ),
       do: {[source, destination], [destination]}

  defp footprint(
         "COPY",
         {:copy, source, destination, true},
         _keys
       ),
       do: {[source], [destination]}

  defp footprint(
         _command,
         {:extension_command, _module, _name, _args, access},
         keys
       )
       when access in [:read, :write, :rw],
       do: access_footprint(access, keys)

  defp footprint(command, _ast, keys), do: footprint(command, keys)

  defp footprint(command, [source, destination | _rest])
       when command in ["COPY", "SORT"],
       do: {[source], [destination]}

  defp footprint("RENAMENX", [source, destination | _rest]) do
    keys = Enum.uniq([source, destination])
    {keys, keys}
  end

  defp footprint("PFMERGE", [destination | sources]) do
    {Enum.uniq([destination | sources]), [destination]}
  end

  defp footprint(command, [destination | sources])
       when command in @destination_source_commands,
       do: {sources, [destination]}

  defp footprint(command, [source, destination | _rest])
       when command in @read_write_source_destination_commands do
    keys = Enum.uniq([source, destination])
    {keys, keys}
  end

  defp footprint(command, [source, destination | _rest])
       when command in @source_destination_commands,
       do: {[source], [source, destination]}

  defp footprint(command, keys) do
    command |> command_access_type() |> access_footprint(keys)
  end

  defp access_footprint(:read, keys), do: {keys, []}
  defp access_footprint(:write, keys), do: {[], keys}
  defp access_footprint(:rw, keys), do: {keys, keys}

  defp routing("FLOW.QUERY", {:flow_query, %Request{} = request}, _keys) do
    case Query.partition_key(request) do
      {:ok, partition_key} -> {:keys, [Keys.state_key("", partition_key)]}
      {:error, _reason} -> {:coordinated, []}
    end
  end

  defp routing("FLOW." <> _rest, _ast, _keys), do: {:coordinated, []}

  defp routing(command, _ast, _keys) when command in @coordinated_routing_commands,
    do: {:coordinated, []}

  defp routing(command, _ast, _keys) when command in @acl_only_routing_commands, do: {:none, []}
  defp routing(_command, _ast, []), do: {:none, []}
  defp routing(_command, _ast, keys), do: {:keys, keys}

  defp counted_keys(count, keys) do
    case Integer.parse(count) do
      {parsed, ""} when parsed >= 0 -> Enum.take(keys, parsed)
      _invalid -> []
    end
  end

  defp invalid_extension_keys(command) do
    {:error, "ERR invalid key metadata for extension command '#{String.downcase(command)}'"}
  end

  defp unknown_command(command) do
    {:error, "ERR unknown command '#{String.downcase(command)}', with args beginning with: "}
  end
end
