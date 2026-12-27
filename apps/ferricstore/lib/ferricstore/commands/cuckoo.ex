defmodule Ferricstore.Commands.Cuckoo do
  @moduledoc """
  Handles Cuckoo filter commands.

  Write commands (CF.RESERVE, CF.ADD, CF.ADDNX, CF.DEL) route through
  Raft via `store.prob_write`. Read commands (CF.EXISTS, CF.MEXISTS,
  CF.COUNT, CF.INFO) use stateless pread NIFs on local files.
  """

  alias Ferricstore.Bitcask.{Async, NIF}
  alias Ferricstore.Commands.ProbType
  alias Ferricstore.ProbFile
  alias Ferricstore.Store.Ops

  @prob_read_timeout_ms 5_000
  @default_capacity 1024
  @bucket_size 4
  @element_type_error {:error, "ERR cuckoo elements must be strings"}
  @max_capacity 1_073_741_824
  @max_batch_items 10_000

  # -------------------------------------------------------------------
  # Public command handler
  # -------------------------------------------------------------------

  @spec handle_ast(term(), map()) :: term()
  def handle_ast({tag, {:error, msg}}, _store) when is_atom(tag), do: {:error, msg}
  def handle_ast({tag, _key, {:error, msg}}, _store) when is_atom(tag), do: {:error, msg}

  def handle_ast({:cf_reserve, key, capacity}, store) do
    with :ok <- validate_cuckoo_capacity(capacity),
         :ok <- check_cuckoo_not_exists(key, store) do
      store
      |> do_prob_write({:cuckoo_create, key, capacity, @bucket_size})
      |> normalize_create_result()
    end
  end

  def handle_ast({:cf_add, args}, store), do: cf_add_args(args, store)
  def handle_ast({:cf_addnx, args}, store), do: cf_addnx_args(args, store)
  def handle_ast({:cf_del, args}, store), do: cf_del_args(args, store)
  def handle_ast({:cf_exists, args}, store), do: cf_exists_args(args, store)
  def handle_ast({:cf_mexists, args}, store), do: cf_mexists_args(args, store)
  def handle_ast({:cf_count, args}, store), do: cf_count_args(args, store)
  def handle_ast({:cf_info, args}, store), do: cf_info_args(args, store)

  @spec handle(binary(), [binary()], map()) :: term()
  def handle(cmd, args, store)

  # ---------------------------------------------------------------------------
  # CF.RESERVE key capacity
  # ---------------------------------------------------------------------------

  def handle("CF.RESERVE", [key, capacity_str], store) do
    with {:ok, capacity} <- parse_pos_integer(capacity_str, "capacity"),
         :ok <- validate_cuckoo_capacity(capacity),
         :ok <- check_cuckoo_not_exists(key, store) do
      store
      |> do_prob_write({:cuckoo_create, key, capacity, @bucket_size})
      |> normalize_create_result()
    end
  end

  def handle("CF.RESERVE", _args, _store),
    do: {:error, "ERR wrong number of arguments for 'cf.reserve' command"}

  # ---------------------------------------------------------------------------
  # CF.ADD key element — write through Raft
  # ---------------------------------------------------------------------------

  def handle("CF.ADD", args, store), do: cf_add_args(args, store)
  def handle("CF.ADDNX", args, store), do: cf_addnx_args(args, store)

  # CF.INSERT / CF.INSERTNX key [CAPACITY capacity] [NOCREATE] ITEMS item
  # [item ...]: CF.ADD (or CF.ADDNX) of each item, the first creating a
  # missing filter with the capacity; NOCREATE refuses a missing filter
  # first. Every add carries creation parameters, so a filter it finds
  # missing is created, never refused (a missing file refused in apply stops
  # a WARaft shard's apply until it restarts). An item the full filter cannot
  # take answers -1, as in RedisBloom.
  def handle(command, [key | args], store) when command in ["CF.INSERT", "CF.INSERTNX"] do
    op = if command == "CF.INSERT", do: :cuckoo_add, else: :cuckoo_addnx

    with {:ok, opts, items} <- parse_insert(command, args, %{capacity: nil, create: true}),
         true <- Enum.all?(items, &is_binary/1) || @element_type_error,
         :ok <- ProbType.check_expected(key, :cuckoo, store),
         :ok <- insert_allowed(key, opts, store) do
      params = %{capacity: opts.capacity || @default_capacity, bucket_size: @bucket_size}
      insert_items(items, key, op, params, store, [])
    end
  end

  def handle(command, _args, _store) when command in ["CF.INSERT", "CF.INSERTNX"],
    do: insert_arity_error(command)

  def handle("CF.DEL", args, store), do: cf_del_args(args, store)
  def handle("CF.EXISTS", args, store), do: cf_exists_args(args, store)
  def handle("CF.MEXISTS", args, store), do: cf_mexists_args(args, store)
  def handle("CF.COUNT", args, store), do: cf_count_args(args, store)
  def handle("CF.INFO", args, store), do: cf_info_args(args, store)

  # The embedded API passes the element through as given; one that is not a
  # binary raised in the NIF while the write was applied, crashing the shard.
  defp cf_add_args([_key, element], _store) when not is_binary(element),
    do: @element_type_error

  defp cf_add_args([key, element], store) do
    with :ok <- ProbType.check_expected(key, :cuckoo, store) do
      auto_params = %{capacity: @default_capacity, bucket_size: @bucket_size}
      result = do_prob_write(store, {:cuckoo_add, key, element, auto_params})

      case result do
        {:ok, 1} -> 1
        {:ok, _} -> 1
        :ok -> 1
        {:error, reason} -> normalize_add_error(reason)
        other -> other
      end
    end
  end

  defp cf_add_args(_args, _store),
    do: {:error, "ERR wrong number of arguments for 'cf.add' command"}

  defp cf_addnx_args([_key, element], _store) when not is_binary(element),
    do: @element_type_error

  defp cf_addnx_args([key, element], store) do
    with :ok <- ProbType.check_expected(key, :cuckoo, store) do
      auto_params = %{capacity: @default_capacity, bucket_size: @bucket_size}
      result = do_prob_write(store, {:cuckoo_addnx, key, element, auto_params})

      case result do
        {:ok, n} when n in [0, 1] -> n
        {:error, reason} -> normalize_add_error(reason)
        other -> other
      end
    end
  end

  defp cf_addnx_args(_args, _store),
    do: {:error, "ERR wrong number of arguments for 'cf.addnx' command"}

  defp cf_del_args([_key, element], _store) when not is_binary(element),
    do: @element_type_error

  defp cf_del_args([key, element], store) do
    case ProbType.check_create(key, :cuckoo, store) do
      {:error, :exists} ->
        result = do_prob_write(store, {:cuckoo_del, key, element})

        case result do
          {:ok, n} -> n
          {:error, "ERR " <> _message} = error -> error
          {:error, reason} -> {:error, "ERR cuckoo del failed: #{inspect(reason)}"}
          other -> other
        end

      :ok ->
        maybe_delete_file_only_filter(key, element, store)

      {:error, _} = error ->
        error
    end
  end

  defp cf_del_args(_args, _store),
    do: {:error, "ERR wrong number of arguments for 'cf.del' command"}

  defp maybe_delete_file_only_filter(key, element, store) do
    if metadata_backed_store?(store) or
         not Ferricstore.FS.exists?(prob_path(store, key, "cuckoo")) do
      0
    else
      case do_prob_write(store, {:cuckoo_del, key, element}) do
        {:ok, n} -> n
        {:error, "ERR " <> _message} = error -> error
        {:error, reason} -> {:error, "ERR cuckoo del failed: #{inspect(reason)}"}
        other -> other
      end
    end
  end

  defp metadata_backed_store?(%FerricStore.Instance{}), do: true
  defp metadata_backed_store?(%Ferricstore.Store.LocalTxStore{}), do: true
  defp metadata_backed_store?(store) when is_map(store), do: Map.has_key?(store, :get)
  defp metadata_backed_store?(_store), do: false

  defp cf_exists_args([key, element], store) do
    case cuckoo_read_status(key, store) do
      :ok -> do_cf_exists(key, element, store)
      :missing -> 0
      {:error, _} = error -> error
    end
  end

  defp cf_exists_args(_args, _store),
    do: {:error, "ERR wrong number of arguments for 'cf.exists' command"}

  defp cf_mexists_args([key | elements], store) when elements != [] do
    with :ok <- validate_batch_size(elements) do
      case cuckoo_read_status(key, store) do
        :ok -> do_cf_mexists(key, elements, store)
        :missing -> List.duplicate(0, length(elements))
        {:error, _} = error -> error
      end
    end
  end

  defp cf_mexists_args(_args, _store),
    do: {:error, "ERR wrong number of arguments for 'cf.mexists' command"}

  defp cf_count_args([key, element], store) do
    case cuckoo_read_status(key, store) do
      :ok -> do_cf_count(key, element, store)
      :missing -> 0
      {:error, _} = error -> error
    end
  end

  defp cf_count_args(_args, _store),
    do: {:error, "ERR wrong number of arguments for 'cf.count' command"}

  defp cf_info_args([key], store) do
    case cuckoo_read_status(key, store) do
      :ok -> do_cf_info(key, store)
      :missing -> {:error, "ERR not found"}
      {:error, _} = error -> error
    end
  end

  defp cf_info_args(_args, _store),
    do: {:error, "ERR wrong number of arguments for 'cf.info' command"}

  defp do_cf_exists(key, element, store) do
    path = prob_path(store, key, "cuckoo")

    case await_nif(fn proxy, corr_id ->
           NIF.cuckoo_file_exists_async(proxy, corr_id, path, element)
         end) do
      {:ok, result} -> result
      {:error, "enoent"} -> missing_or_wrongtype(key, store, 0)
      {:error, :timeout} -> {:error, "ERR timeout"}
      {:error, reason} -> {:error, "ERR cuckoo exists failed: #{reason}"}
    end
  end

  defp do_cf_mexists(key, elements, store) do
    path = prob_path(store, key, "cuckoo")

    case await_nif(fn proxy, corr_id ->
           NIF.cuckoo_file_mexists_async(proxy, corr_id, path, elements)
         end) do
      {:ok, results} -> results
      {:error, "enoent"} -> missing_or_wrongtype(key, store, List.duplicate(0, length(elements)))
      {:error, :timeout} -> {:error, "ERR timeout"}
      {:error, reason} -> {:error, "ERR cuckoo mexists failed: #{reason}"}
    end
  end

  defp do_cf_count(key, element, store) do
    path = prob_path(store, key, "cuckoo")

    case await_nif(fn proxy, corr_id ->
           NIF.cuckoo_file_count_async(proxy, corr_id, path, element)
         end) do
      {:ok, count} -> count
      {:error, "enoent"} -> missing_or_wrongtype(key, store, 0)
      {:error, :timeout} -> {:error, "ERR timeout"}
      {:error, reason} -> {:error, "ERR cuckoo count failed: #{reason}"}
    end
  end

  defp do_cf_info(key, store) do
    path = prob_path(store, key, "cuckoo")

    case await_nif(fn proxy, corr_id ->
           NIF.cuckoo_file_info_async(proxy, corr_id, path)
         end) do
      {:ok,
       {num_buckets, bucket_size, fingerprint_size, num_items, num_deletes, total_slots,
        max_kicks}} ->
        [
          "Size",
          total_slots,
          "Number of buckets",
          num_buckets,
          "Number of filters",
          1,
          "Number of items inserted",
          num_items,
          "Number of items deleted",
          num_deletes,
          "Bucket size",
          bucket_size,
          "Fingerprint size",
          fingerprint_size,
          "Max iterations",
          max_kicks,
          "Expansion rate",
          0
        ]

      {:error, "enoent"} ->
        missing_or_wrongtype(key, store, {:error, "ERR not found"})

      {:error, :timeout} ->
        {:error, "ERR timeout"}

      {:error, reason} ->
        {:error, "ERR cuckoo info failed: #{reason}"}
    end
  end

  # ---------------------------------------------------------------------------
  # Deletion
  # ---------------------------------------------------------------------------

  @spec nif_delete(binary(), map()) :: :ok | {:error, term()}
  def nif_delete(key, store) do
    path = prob_path(store, key, "cuckoo")

    case Ferricstore.FS.rm(path) do
      :ok -> prob_fsync_dir(Path.dirname(path), :delete_prob_file)
      {:error, {:not_found, _msg}} -> :ok
      {:error, reason} -> {:error, {:delete_prob_file_failed, reason}}
    end
  end

  # ---------------------------------------------------------------------------
  # Private helpers
  # ---------------------------------------------------------------------------

  defp await_nif(submit_fun), do: Async.await(submit_fun, @prob_read_timeout_ms)

  defp validate_batch_size(elements) do
    if length(elements) <= @max_batch_items,
      do: :ok,
      else: {:error, "ERR cuckoo batch exceeds maximum of #{@max_batch_items} items"}
  end

  defp normalize_add_error("filter is full"), do: {:error, "ERR filter is full"}

  defp normalize_add_error({:fsync_dir_failed, _phase, _reason} = reason),
    do: {:error, reason}

  # The state machine's own answers (a file this node lost) pass through.
  defp normalize_add_error("ERR " <> _message = message), do: {:error, message}

  defp normalize_add_error(reason) do
    rendered = inspect(reason, limit: 20, printable_limit: 256)
    {:error, "ERR cuckoo add failed: #{rendered}"}
  end

  defp parse_insert(command, [option | rest], opts) do
    case {String.upcase(option), rest} do
      {"ITEMS", [_ | _] = items} ->
        {:ok, opts, items}

      {"CAPACITY", [raw | rest]} ->
        with {:ok, capacity} <- parse_pos_integer(raw, "capacity"),
             :ok <- validate_cuckoo_capacity(capacity),
             do: parse_insert(command, rest, %{opts | capacity: capacity})

      {"NOCREATE", rest} ->
        parse_insert(command, rest, %{opts | create: false})

      {name, _rest} when name in ["ITEMS", "CAPACITY"] ->
        insert_arity_error(command)

      _other ->
        {:error, "ERR syntax error"}
    end
  end

  defp parse_insert(command, [], _opts), do: insert_arity_error(command)

  defp insert_arity_error(command),
    do: {:error, "ERR wrong number of arguments for '#{String.downcase(command)}' command"}

  defp insert_allowed(key, %{create: false}, store) do
    if cuckoo_exists?(key, store), do: :ok, else: {:error, "ERR not found"}
  end

  defp insert_allowed(_key, _opts, _store), do: :ok

  defp insert_items([], _key, _op, _params, _store, replies), do: Enum.reverse(replies)

  defp insert_items([item | items], key, op, params, store, replies) do
    case do_prob_write(store, {op, key, item, params}) do
      {:ok, added} when added in [0, 1] ->
        insert_items(items, key, op, params, store, [added | replies])

      :ok ->
        insert_items(items, key, op, params, store, [1 | replies])

      {:error, "filter is full"} ->
        insert_items(items, key, op, params, store, [-1 | replies])

      {:error, reason} ->
        normalize_add_error(reason)

      other ->
        other
    end
  end

  # The key exists but this node lost its file: ask for a copy from a replica.
  defp lost_file(store, key, result) do
    Ferricstore.ProbRepair.request_for_store(store, key, :cuckoo)
    result
  end

  defp missing_or_wrongtype(key, store, missing_result) do
    case ProbType.check_create(key, :cuckoo, store) do
      :ok -> missing_result
      {:error, :exists} -> lost_file(store, key, {:error, "ERR cuckoo filter file is missing"})
      {:error, _} = error -> error
    end
  end

  defp cuckoo_read_status(key, store) do
    case ProbType.check_create(key, :cuckoo, store) do
      {:error, :exists} ->
        :ok

      :ok ->
        if metadata_backed_store?(store) or
             not Ferricstore.FS.exists?(prob_path(store, key, "cuckoo")) do
          :missing
        else
          :ok
        end

      {:error, _} = error ->
        error
    end
  end

  defp prob_path(store, key, ext) do
    prob_dir = resolve_prob_dir(store, key)
    ProbFile.path(prob_dir, key, ext)
  end

  defp resolve_prob_dir(%{prob_dir_for_key: f}, key) when is_function(f), do: f.(key)

  defp resolve_prob_dir(%{prob_dir: prob_dir_fn}, _key) when is_function(prob_dir_fn),
    do: prob_dir_fn.()

  defp resolve_prob_dir(%{cuckoo_registry: %{dir: dir}}, _key), do: dir

  defp resolve_prob_dir(%FerricStore.Instance{} = ctx, key) do
    idx = Ferricstore.Store.Router.shard_for(ctx, key)
    shard_path = Ferricstore.DataDir.shard_data_path(ctx.data_dir, idx)
    Path.join(shard_path, "prob")
  end

  defp resolve_prob_dir(_store, key) do
    ctx = FerricStore.Instance.get(:default)
    idx = Ferricstore.Store.Router.shard_for(ctx, key)
    shard_path = Ferricstore.DataDir.shard_data_path(ctx.data_dir, idx)
    Path.join(shard_path, "prob")
  end

  defp do_prob_write(%FerricStore.Instance{} = ctx, command) do
    Ferricstore.Store.Router.prob_write(ctx, command)
  end

  defp do_prob_write(store, command) do
    case Map.get(store, :prob_write) do
      nil -> apply_prob_locally(store, command)
      write_fn -> write_fn.(command)
    end
  end

  defp apply_prob_locally(store, {:cuckoo_create, key, capacity, bucket_size}) do
    path = prob_path(store, key, "cuckoo")
    dir = Path.dirname(path)

    with :ok <- ensure_prob_dir(dir),
         {:ok, _resource} = result <- NIF.cuckoo_file_create(path, capacity, bucket_size) do
      ProbType.finalize_created_file(path, result, fn ->
        with :ok <- prob_fsync_dir(dir, :prob_file_dir),
             :ok <- register_cuckoo_meta(result, store, key, capacity) do
          :ok
        end
      end)
    end
  end

  defp apply_prob_locally(store, {:cuckoo_add, key, element, auto_params}) do
    path = prob_path(store, key, "cuckoo")
    dir = Path.dirname(path)

    with :ok <- ensure_prob_dir(dir),
         :ok <- maybe_auto_create_cuckoo(store, key, path, dir, auto_params) do
      NIF.cuckoo_file_add(path, element)
    end
  end

  defp apply_prob_locally(store, {:cuckoo_addnx, key, element, auto_params}) do
    path = prob_path(store, key, "cuckoo")
    dir = Path.dirname(path)

    with :ok <- ensure_prob_dir(dir),
         :ok <- maybe_auto_create_cuckoo(store, key, path, dir, auto_params) do
      NIF.cuckoo_file_addnx(path, element)
    end
  end

  defp apply_prob_locally(store, {:cuckoo_del, key, element}) do
    path = prob_path(store, key, "cuckoo")
    NIF.cuckoo_file_del(path, element)
  end

  defp maybe_auto_create_cuckoo(store, key, path, dir, auto_params) do
    cond do
      Ferricstore.FS.exists?(path) ->
        :ok

      is_map(auto_params) ->
        %{capacity: cap, bucket_size: bs} = auto_params

        with {:ok, _resource} = result <- NIF.cuckoo_file_create(path, cap, bs) do
          case ProbType.finalize_created_file(path, result, fn ->
                 with :ok <- prob_fsync_dir(dir, :prob_file_dir),
                      :ok <- register_cuckoo_meta(result, store, key, cap) do
                   :ok
                 end
               end) do
            {:ok, _resource} -> :ok
            {:error, _reason} = error -> error
          end
        end

      true ->
        :ok
    end
  end

  # Creates the prob dir if missing and fsyncs its parent so the new
  # directory entry is durable.
  defp ensure_prob_dir(dir) do
    if Ferricstore.FS.dir?(dir) do
      :ok
    else
      Ferricstore.FS.mkdir_p!(dir)
      prob_fsync_dir(Path.dirname(dir), :create_prob_dir)
    end
  end

  defp prob_fsync_dir(path, phase) do
    result =
      case Process.get(:ferricstore_prob_command_fsync_dir_hook) do
        fun when is_function(fun, 1) -> fun.(path)
        _ -> NIF.v2_fsync_dir(path)
      end

    case result do
      :ok -> :ok
      {:error, reason} -> {:error, {:fsync_dir_failed, phase, reason}}
    end
  end

  # The key says whether it exists. Its file can be there after the key is
  # deleted, so it is asked only for a store without keys.
  defp cuckoo_exists?(key, store) when is_struct(store), do: Ops.exists?(store, key)
  defp cuckoo_exists?(key, %{exists?: exists?}), do: exists?.(key)
  defp cuckoo_exists?(key, store), do: Ferricstore.FS.exists?(prob_path(store, key, "cuckoo"))

  defp check_cuckoo_not_exists(key, store) do
    case ProbType.check_create(key, :cuckoo, store) do
      :ok -> if cuckoo_exists?(key, store), do: {:error, "ERR item exists"}, else: :ok
      {:error, :exists} -> {:error, "ERR item exists"}
      {:error, _} = error -> error
    end
  end

  defp register_cuckoo_meta(_result, store, key, capacity) do
    ProbType.register(store, key, {:cuckoo_meta, %{capacity: capacity}})
  end

  defp normalize_create_result({:ok, _}), do: :ok
  defp normalize_create_result(:ok), do: :ok
  defp normalize_create_result(other), do: other

  defp validate_cuckoo_capacity(capacity)
       when is_integer(capacity) and capacity > 0 and capacity <= @max_capacity,
       do: :ok

  defp validate_cuckoo_capacity(capacity)
       when is_integer(capacity) and capacity > @max_capacity,
       do: {:error, "ERR capacity exceeds maximum of #{@max_capacity}"}

  defp validate_cuckoo_capacity(_capacity), do: {:error, "ERR bad capacity value"}

  @spec parse_pos_integer(binary(), binary()) :: {:ok, pos_integer()} | {:error, binary()}
  defp parse_pos_integer(str, name) do
    case Integer.parse(str) do
      {val, ""} when val > 0 -> {:ok, val}
      _ -> {:error, "ERR bad #{name} value"}
    end
  end
end
