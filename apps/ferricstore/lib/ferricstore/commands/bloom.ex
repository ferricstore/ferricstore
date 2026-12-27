defmodule Ferricstore.Commands.Bloom do
  @moduledoc """
  Handles Bloom filter commands.

  Write commands (BF.RESERVE, BF.ADD, BF.MADD) route through Raft via
  `store.prob_write` so that mutations are replicated to follower nodes.
  Read commands (BF.EXISTS, BF.MEXISTS, BF.CARD, BF.INFO) use stateless
  pread NIFs directly on the local file — no Raft, no mmap, no resource
  caching.

  ## Supported Commands

    * `BF.RESERVE key error_rate capacity` -- creates a new Bloom filter
    * `BF.ADD key element` -- adds an element (auto-creates with defaults if missing)
    * `BF.MADD key element [element ...]` -- adds multiple elements
    * `BF.INSERT key [CAPACITY c] [ERROR e] [EXPANSION x] [NOCREATE] [NONSCALING]
      ITEMS item [item ...]` -- adds items, creating the filter with the options
    * `BF.EXISTS key element` -- checks if an element may exist
    * `BF.MEXISTS key element [element ...]` -- checks multiple elements
    * `BF.CARD key` -- returns the number of elements added
    * `BF.INFO key` -- returns filter metadata
  """

  alias Ferricstore.Bitcask.{Async, NIF}
  alias Ferricstore.Commands.ProbType
  alias Ferricstore.ProbFile
  alias Ferricstore.Store.Ops
  alias Ferricstore.TermCodec

  @prob_read_timeout_ms 5_000
  @default_error_rate 0.01
  @default_capacity 100
  @element_type_error {:error, "ERR bloom elements must be strings"}
  @max_bloom_bits 8_589_934_592
  @max_bloom_hashes 1_024
  @default_max_batch_items 10_000

  # -------------------------------------------------------------------
  # Public command handler
  # -------------------------------------------------------------------

  @spec handle_ast(term(), map()) :: term()
  def handle_ast({tag, {:error, msg}}, _store) when is_atom(tag), do: {:error, msg}
  def handle_ast({tag, _key, {:error, msg}}, _store) when is_atom(tag), do: {:error, msg}

  def handle_ast({:bf_reserve, key, error_rate, capacity}, store) do
    with :ok <- validate_error_rate(error_rate),
         :ok <- validate_bloom_capacity(capacity),
         {:ok, num_bits, num_hashes} <- validated_bloom_params(capacity, error_rate),
         :ok <- check_bloom_not_exists(key, store) do
      do_bloom_reserve(key, capacity, error_rate, num_bits, num_hashes, store)
    end
  end

  def handle_ast({:bf_add, args}, store), do: bf_add_args(args, store)
  def handle_ast({:bf_madd, args}, store), do: bf_madd_args(args, store)
  def handle_ast({:bf_exists, args}, store), do: bf_exists_args(args, store)
  def handle_ast({:bf_mexists, args}, store), do: bf_mexists_args(args, store)
  def handle_ast({:bf_card, args}, store), do: bf_card_args(args, store)
  def handle_ast({:bf_info, args}, store), do: bf_info_args(args, store)

  @spec handle(binary(), [binary()], map()) :: term()
  def handle(cmd, args, store)

  # ---------------------------------------------------------------------------
  # BF.RESERVE key error_rate capacity
  # ---------------------------------------------------------------------------

  def handle("BF.RESERVE", [key, error_rate_str, capacity_str], store) do
    with {:ok, error_rate} <- parse_float(error_rate_str, "error_rate"),
         {:ok, capacity} <- parse_pos_integer(capacity_str, "capacity"),
         :ok <- validate_error_rate(error_rate),
         :ok <- validate_bloom_capacity(capacity),
         {:ok, num_bits, num_hashes} <- validated_bloom_params(capacity, error_rate),
         :ok <- check_bloom_not_exists(key, store) do
      do_bloom_reserve(key, capacity, error_rate, num_bits, num_hashes, store)
    end
  end

  def handle("BF.RESERVE", _args, _store) do
    {:error, "ERR wrong number of arguments for 'bf.reserve' command"}
  end

  # ---------------------------------------------------------------------------
  # BF.ADD key element — write through Raft
  # ---------------------------------------------------------------------------

  def handle("BF.ADD", args, store), do: bf_add_args(args, store)

  # ---------------------------------------------------------------------------
  # BF.MADD key element [element ...] — write through Raft
  # ---------------------------------------------------------------------------

  def handle("BF.MADD", args, store), do: bf_madd_args(args, store)

  # ---------------------------------------------------------------------------
  # BF.INSERT key [CAPACITY capacity] [ERROR error_rate] [EXPANSION expansion]
  #   [NOCREATE] [NONSCALING] ITEMS item [item ...] — BF.RESERVE of a missing
  #   filter with the options (refused with NOCREATE), then BF.MADD
  # ---------------------------------------------------------------------------

  # The add always carries the default creation parameters: a filter the
  # write finds missing is created, never refused. (A missing file refused
  # in apply stops a WARaft shard's apply until it restarts.)
  def handle("BF.INSERT", [key | args], store) do
    with {:ok, opts, items} <- parse_insert(args, %{capacity: nil, error_rate: nil, create: true}),
         :ok <- check_element_types(items),
         :ok <- validate_bloom_batch_size(items),
         :ok <- ProbType.check_expected(key, :bloom, store),
         :ok <- ensure_insert_filter(key, opts, store) do
      store
      |> do_prob_write({:bloom_madd, key, items, default_auto_create_params()})
      |> normalize_add_result()
    end
  end

  def handle("BF.INSERT", _args, _store), do: insert_arity_error()

  # ---------------------------------------------------------------------------
  # BF.EXISTS key element — local stateless pread
  # ---------------------------------------------------------------------------

  def handle("BF.EXISTS", args, store), do: bf_exists_args(args, store)

  # ---------------------------------------------------------------------------
  # BF.MEXISTS key element [element ...] — local stateless pread
  # ---------------------------------------------------------------------------

  def handle("BF.MEXISTS", args, store), do: bf_mexists_args(args, store)

  # ---------------------------------------------------------------------------
  # BF.CARD key — local stateless pread
  # ---------------------------------------------------------------------------

  def handle("BF.CARD", args, store), do: bf_card_args(args, store)

  # ---------------------------------------------------------------------------
  # BF.INFO key — local stateless pread
  # ---------------------------------------------------------------------------

  def handle("BF.INFO", args, store), do: bf_info_args(args, store)

  defp bf_add_args([_key, element], _store) when not is_binary(element),
    do: @element_type_error

  defp bf_add_args([key, element], store) do
    with :ok <- ProbType.check_expected(key, :bloom, store) do
      auto_params = default_auto_create_params()
      result = do_prob_write(store, {:bloom_add, key, element, auto_params})
      normalize_add_result(result)
    end
  end

  defp bf_add_args(_args, _store) do
    {:error, "ERR wrong number of arguments for 'bf.add' command"}
  end

  defp bf_madd_args([key | elements], store) when elements != [] do
    with :ok <- check_element_types(elements),
         :ok <- validate_bloom_batch_size(elements),
         :ok <- ProbType.check_expected(key, :bloom, store) do
      auto_params = default_auto_create_params()
      result = do_prob_write(store, {:bloom_madd, key, elements, auto_params})
      normalize_add_result(result)
    end
  end

  defp bf_madd_args(_args, _store) do
    {:error, "ERR wrong number of arguments for 'bf.madd' command"}
  end

  # EXPANSION and NONSCALING are taken and change nothing: FerricStore's
  # filters do not grow.
  defp parse_insert(["ITEMS" | items], opts) when items != [], do: {:ok, opts, items}

  defp parse_insert([option | rest], opts) do
    case {String.upcase(option), rest} do
      {"ITEMS", [_ | _] = items} ->
        {:ok, opts, items}

      {"CAPACITY", [raw | rest]} ->
        with {:ok, capacity} <- parse_pos_integer(raw, "capacity"),
             do: parse_insert(rest, %{opts | capacity: capacity})

      {"ERROR", [raw | rest]} ->
        with {:ok, error_rate} <- parse_float(raw, "error_rate"),
             :ok <- validate_error_rate(error_rate),
             do: parse_insert(rest, %{opts | error_rate: error_rate})

      {"EXPANSION", [raw | rest]} ->
        with {:ok, _expansion} <- parse_pos_integer(raw, "expansion"),
             do: parse_insert(rest, opts)

      {"NOCREATE", rest} ->
        parse_insert(rest, %{opts | create: false})

      {"NONSCALING", rest} ->
        parse_insert(rest, opts)

      {name, _rest} when name in ["ITEMS", "CAPACITY", "ERROR", "EXPANSION"] ->
        insert_arity_error()

      _other ->
        {:error, "ERR syntax error"}
    end
  end

  defp parse_insert([], _opts), do: insert_arity_error()

  defp insert_arity_error, do: {:error, "ERR wrong number of arguments for 'bf.insert' command"}

  # A missing filter is reserved with the options, as BF.RESERVE would (one
  # another client reserved in between is used as it is); with NOCREATE it is
  # refused.
  defp ensure_insert_filter(key, opts, store) do
    cond do
      bloom_exists?(key, store) ->
        :ok

      not opts.create ->
        {:error, "ERR not found"}

      true ->
        capacity = opts.capacity || @default_capacity
        error_rate = opts.error_rate || @default_error_rate

        with :ok <- validate_bloom_capacity(capacity),
             {:ok, num_bits, num_hashes} <- validated_bloom_params(capacity, error_rate) do
          case check_bloom_not_exists(key, store) do
            :ok ->
              case do_bloom_reserve(key, capacity, error_rate, num_bits, num_hashes, store) do
                :ok -> :ok
                {:error, "ERR item exists"} -> :ok
                {:error, _reason} = error -> error
              end

            {:error, "ERR item exists"} ->
              :ok

            {:error, _reason} = error ->
              error
          end
        end
    end
  end

  # The embedded API passes elements through as given; one that is not a
  # binary raised in the NIF while the write was applied, crashing the shard.
  defp check_element_types(elements) do
    if Enum.all?(elements, &is_binary/1), do: :ok, else: @element_type_error
  end

  defp bf_exists_args([key, element], store) do
    case bloom_read_status(key, store) do
      :ok -> do_bf_exists(key, element, store)
      :missing -> 0
      {:error, _} = error -> error
    end
  end

  defp bf_exists_args(_args, _store) do
    {:error, "ERR wrong number of arguments for 'bf.exists' command"}
  end

  defp bf_mexists_args([key | elements], store) when elements != [] do
    with :ok <- validate_bloom_batch_size(elements) do
      case bloom_read_status(key, store) do
        :ok -> do_bf_mexists(key, elements, store)
        :missing -> List.duplicate(0, length(elements))
        {:error, _} = error -> error
      end
    end
  end

  defp bf_mexists_args(_args, _store) do
    {:error, "ERR wrong number of arguments for 'bf.mexists' command"}
  end

  defp bf_card_args([key], store) do
    case bloom_read_status(key, store) do
      :ok -> do_bf_card(key, store)
      :missing -> 0
      {:error, _} = error -> error
    end
  end

  defp bf_card_args(_args, _store) do
    {:error, "ERR wrong number of arguments for 'bf.card' command"}
  end

  defp bf_info_args([key], store) do
    case bloom_read_status(key, store) do
      :ok -> do_bf_info(key, store)
      :missing -> {:error, "ERR not found"}
      {:error, _} = error -> error
    end
  end

  defp bf_info_args(_args, _store) do
    {:error, "ERR wrong number of arguments for 'bf.info' command"}
  end

  defp do_bf_exists(key, element, store) do
    path = prob_path(store, key, "bloom")

    case await_nif(fn proxy, corr_id ->
           NIF.bloom_file_exists_async(proxy, corr_id, path, element)
         end) do
      {:ok, result} ->
        result

      {:error, "enoent"} ->
        missing_or_wrongtype(key, store, 0)

      {:error, :timeout} ->
        {:error, "ERR timeout"}

      {:error, reason} ->
        {:error, "ERR bloom exists failed: #{reason}"}
    end
  end

  defp do_bf_mexists(key, elements, store) do
    path = prob_path(store, key, "bloom")

    case await_nif(fn proxy, corr_id ->
           NIF.bloom_file_mexists_async(proxy, corr_id, path, elements)
         end) do
      {:ok, results} ->
        results

      {:error, "enoent"} ->
        missing_or_wrongtype(key, store, List.duplicate(0, length(elements)))

      {:error, :timeout} ->
        {:error, "ERR timeout"}

      {:error, reason} ->
        {:error, "ERR bloom mexists failed: #{reason}"}
    end
  end

  defp do_bf_card(key, store) do
    path = prob_path(store, key, "bloom")

    case await_nif(fn proxy, corr_id ->
           NIF.bloom_file_card_async(proxy, corr_id, path)
         end) do
      {:ok, count} ->
        count

      {:error, "enoent"} ->
        missing_or_wrongtype(key, store, 0)

      {:error, :timeout} ->
        {:error, "ERR timeout"}

      {:error, reason} ->
        {:error, "ERR bloom card failed: #{reason}"}
    end
  end

  defp do_bf_info(key, store) do
    path = prob_path(store, key, "bloom")

    case await_nif(fn proxy, corr_id ->
           NIF.bloom_file_info_async(proxy, corr_id, path)
         end) do
      {:ok, {num_bits, count, num_hashes}} ->
        # Try to get capacity/error_rate from stored metadata
        {capacity, error_rate} = recover_bloom_meta(key, store, num_bits, num_hashes)

        [
          "Capacity",
          capacity,
          "Size",
          count,
          "Number of filters",
          1,
          "Number of items inserted",
          count,
          "Expansion rate",
          0,
          "Error rate",
          error_rate,
          "Number of hash functions",
          num_hashes,
          "Number of bits",
          num_bits
        ]

      {:error, "enoent"} ->
        missing_or_wrongtype(key, store, {:error, "ERR not found"})

      {:error, :timeout} ->
        {:error, "ERR timeout"}

      {:error, reason} ->
        {:error, "ERR bloom info failed: #{reason}"}
    end
  end

  # ---------------------------------------------------------------------------
  # Deletion (called from DEL / UNLINK handlers)
  # ---------------------------------------------------------------------------

  @spec nif_delete(binary(), map()) :: :ok | {:error, term()}
  def nif_delete(key, store) do
    path = prob_path(store, key, "bloom")

    case Ferricstore.FS.rm(path) do
      :ok -> prob_fsync_dir(Path.dirname(path), :delete_prob_file)
      {:error, {:not_found, _msg}} -> :ok
      {:error, reason} -> {:error, {:delete_prob_file_failed, reason}}
    end
  end

  # ---------------------------------------------------------------------------
  # Optimal sizing (public for tests)
  # ---------------------------------------------------------------------------

  @doc false
  @spec optimal_num_bits(pos_integer(), float()) :: pos_integer()
  def optimal_num_bits(capacity, error_rate) do
    m = -1.0 * capacity * :math.log(error_rate) / :math.pow(:math.log(2), 2)
    max(1, ceil(m))
  end

  @doc false
  @spec optimal_num_hashes(pos_integer(), pos_integer()) :: pos_integer()
  def optimal_num_hashes(num_bits, capacity) do
    k = num_bits / capacity * :math.log(2)
    max(1, round(k))
  end

  # ---------------------------------------------------------------------------
  # Private helpers
  # ---------------------------------------------------------------------------

  defp await_nif(submit_fun), do: Async.await(submit_fun, @prob_read_timeout_ms)

  defp bloom_read_status(key, store) do
    case Map.get(store, :exists?) do
      exists_fn when is_function(exists_fn, 1) ->
        if exists_fn.(key), do: ProbType.check_expected(key, :bloom, store), else: :missing

      _ ->
        if production_prob_store?(store) do
          production_bloom_read_status(key, store)
        else
          bloom_file_read_status(key, store)
        end
    end
  rescue
    _ -> {:error, "ERR bloom metadata lookup failed"}
  end

  defp production_bloom_read_status(key, store) do
    case ProbType.check_create(key, :bloom, store) do
      {:error, :exists} ->
        if Ferricstore.FS.exists?(prob_path(store, key, "bloom")) do
          :ok
        else
          lost_file(store, key, {:error, "ERR bloom filter file is missing"})
        end

      :ok ->
        :missing

      {:error, _} = error ->
        error
    end
  end

  defp bloom_file_read_status(key, store) do
    if Ferricstore.FS.exists?(prob_path(store, key, "bloom")) do
      ProbType.check_expected(key, :bloom, store)
    else
      case ProbType.check_expected(key, :bloom, store) do
        :ok -> :missing
        {:error, _} = error -> error
      end
    end
  end

  defp production_prob_store?(%FerricStore.Instance{}), do: true
  defp production_prob_store?(%Ferricstore.Store.LocalTxStore{}), do: true

  defp production_prob_store?(store) when is_map(store),
    do: is_function(Map.get(store, :prob_write), 1)

  # The key exists but this node lost its file: ask for a copy from a replica.
  defp lost_file(store, key, result) do
    Ferricstore.ProbRepair.request_for_store(store, key, :bloom)
    result
  end

  defp missing_or_wrongtype(key, store, missing_result) do
    case ProbType.check_create(key, :bloom, store) do
      :ok -> missing_result
      {:error, :exists} -> lost_file(store, key, {:error, "ERR bloom filter file is missing"})
      {:error, _} = error -> error
    end
  end

  defp check_bloom_not_exists(key, store) do
    case ProbType.check_create(key, :bloom, store) do
      :ok -> if bloom_exists?(key, store), do: {:error, "ERR item exists"}, else: :ok
      {:error, :exists} -> {:error, "ERR item exists"}
      {:error, _} = error -> error
    end
  end

  defp do_bloom_reserve(key, capacity, error_rate, num_bits, num_hashes, store) do
    meta =
      {:bloom_meta,
       %{
         path: prob_path(store, key, "bloom"),
         num_bits: num_bits,
         num_hashes: num_hashes,
         capacity: capacity,
         error_rate: error_rate
       }}

    result = do_prob_write(store, {:bloom_create, key, num_bits, num_hashes, meta})

    case result do
      {:ok, _} -> :ok
      :ok -> :ok
      other -> other
    end
  end

  defp compute_params(capacity, error_rate) do
    num_bits = optimal_num_bits(capacity, error_rate)
    num_hashes = optimal_num_hashes(num_bits, capacity)
    {num_bits, num_hashes}
  end

  defp validate_bloom_capacity(capacity) when is_integer(capacity) and capacity > 0 do
    case Application.get_env(:ferricstore, :bloom_max_capacity) do
      max_capacity
      when is_integer(max_capacity) and max_capacity > 0 and capacity > max_capacity ->
        {:error, "ERR bloom capacity exceeds configured maximum capacity"}

      _ ->
        :ok
    end
  end

  defp validate_bloom_capacity(_capacity), do: {:error, "ERR bad capacity value"}

  defp validate_bloom_num_bits(num_bits)
       when is_integer(num_bits) and num_bits > 0 and num_bits <= @max_bloom_bits do
    if num_bits <= configured_bloom_max_bits() do
      :ok
    else
      {:error, "ERR bloom computed bits exceed configured maximum bits"}
    end
  end

  defp validate_bloom_num_bits(_num_bits),
    do: {:error, "ERR bloom computed bits exceed native maximum bits"}

  defp validate_bloom_num_hashes(num_hashes)
       when is_integer(num_hashes) and num_hashes > 0 and num_hashes <= @max_bloom_hashes,
       do: :ok

  defp validate_bloom_num_hashes(_num_hashes),
    do: {:error, "ERR bloom hash count exceeds native maximum"}

  defp validated_bloom_params(capacity, error_rate) do
    max_bits = configured_bloom_max_bits()
    bits_per_item = -:math.log(error_rate) / :math.pow(:math.log(2), 2)
    max_capacity = floor(max_bits / bits_per_item)

    if capacity > max_capacity do
      {:error, "ERR bloom computed bits exceed configured maximum bits"}
    else
      {num_bits, num_hashes} = compute_params(capacity, error_rate)

      with :ok <- validate_bloom_num_bits(num_bits),
           :ok <- validate_bloom_num_hashes(num_hashes) do
        {:ok, num_bits, num_hashes}
      end
    end
  rescue
    ArithmeticError -> {:error, "ERR bloom sizing parameters are out of range"}
  end

  defp configured_bloom_max_bits do
    case Application.get_env(:ferricstore, :bloom_max_num_bits) do
      max_bits when is_integer(max_bits) and max_bits > 0 -> min(max_bits, @max_bloom_bits)
      _ -> @max_bloom_bits
    end
  end

  defp validate_bloom_batch_size(elements) do
    configured = Application.get_env(:ferricstore, :bloom_max_batch_items)

    max_items =
      if is_integer(configured) and configured > 0,
        do: min(configured, @default_max_batch_items),
        else: @default_max_batch_items

    if length(elements) > max_items,
      do: {:error, "ERR bloom batch exceeds configured maximum batch size"},
      else: :ok
  end

  defp default_auto_create_params do
    {num_bits, num_hashes} = compute_params(@default_capacity, @default_error_rate)

    %{
      num_bits: num_bits,
      num_hashes: num_hashes,
      capacity: @default_capacity,
      error_rate: @default_error_rate
    }
  end

  defp prob_path(store, key, ext) do
    prob_dir = resolve_prob_dir(store, key)
    ProbFile.path(prob_dir, key, ext)
  end

  defp resolve_prob_dir(%{prob_dir_for_key: f}, key) when is_function(f), do: f.(key)

  defp resolve_prob_dir(%{prob_dir: prob_dir_fn}, _key) when is_function(prob_dir_fn),
    do: prob_dir_fn.()

  defp resolve_prob_dir(%{bloom_registry: %{dir: dir}}, _key), do: dir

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

  # The key says whether it exists. Its file can be there after the key is
  # deleted, so it is asked only for a store without keys.
  defp bloom_exists?(key, store) when is_struct(store), do: Ops.exists?(store, key)
  defp bloom_exists?(key, %{exists?: exists?}), do: exists?.(key)
  defp bloom_exists?(key, store), do: Ferricstore.FS.exists?(prob_path(store, key, "bloom"))

  defp normalize_add_result({:ok, result}), do: result

  # The state machine's own answers (a file this node lost) pass through.
  defp normalize_add_result({:error, "ERR " <> _message} = error), do: error

  defp normalize_add_result({:error, reason}),
    do: {:error, "ERR bloom add failed: #{inspect(reason)}"}

  defp normalize_add_result(:ok), do: :ok
  defp normalize_add_result(other), do: other

  defp do_prob_write(%FerricStore.Instance{} = ctx, command) do
    Ferricstore.Store.Router.prob_write(ctx, command)
  end

  defp do_prob_write(store, command) do
    case Map.get(store, :prob_write) do
      nil -> apply_prob_locally(store, command)
      write_fn -> write_fn.(command)
    end
  end

  # Direct NIF application for test stores without Raft. Every path that
  # creates a prob file fsyncs the containing dir so the filename entry
  # is durable — matches the Raft state-machine path.
  defp apply_prob_locally(store, {:bloom_create, key, num_bits, num_hashes, meta}) do
    path = prob_path(store, key, "bloom")
    dir = Path.dirname(path)

    with :ok <- ensure_prob_dir(dir),
         {:ok, _resource} = result <- NIF.bloom_file_create(path, num_bits, num_hashes) do
      ProbType.finalize_created_file(path, result, fn ->
        with :ok <- prob_fsync_dir(dir, :prob_file_dir),
             :ok <- register_bloom_meta(result, store, key, meta) do
          :ok
        end
      end)
    end
  end

  defp apply_prob_locally(store, {:bloom_add, key, element, auto_params}) do
    path = prob_path(store, key, "bloom")
    dir = Path.dirname(path)

    with :ok <- ensure_prob_dir(dir),
         :ok <- maybe_auto_create_bloom(store, key, path, dir, auto_params) do
      NIF.bloom_file_add(path, element)
    end
  end

  defp apply_prob_locally(store, {:bloom_madd, key, elements, auto_params}) do
    path = prob_path(store, key, "bloom")
    dir = Path.dirname(path)

    with :ok <- ensure_prob_dir(dir),
         :ok <- maybe_auto_create_bloom(store, key, path, dir, auto_params) do
      NIF.bloom_file_madd(path, elements)
    end
  end

  defp maybe_auto_create_bloom(store, key, path, dir, auto_params) do
    cond do
      Ferricstore.FS.exists?(path) ->
        :ok

      is_map(auto_params) ->
        %{num_bits: nb, num_hashes: nh} = auto_params

        with {:ok, _resource} = result <- NIF.bloom_file_create(path, nb, nh) do
          case ProbType.finalize_created_file(path, result, fn ->
                 with :ok <- prob_fsync_dir(dir, :prob_file_dir),
                      :ok <-
                        register_bloom_meta(
                          result,
                          store,
                          key,
                          {:bloom_meta, Map.put(auto_params, :path, path)}
                        ) do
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

  defp register_bloom_meta(_result, store, key, meta), do: ProbType.register(store, key, meta)

  # Creates the prob dir if missing and fsyncs its parent so the new
  # directory entry is durable. No-op if the dir already exists.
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

  defp recover_bloom_meta(key, store, num_bits, num_hashes) do
    case fetch_stored_meta(key, store) do
      {capacity, error_rate} -> {capacity, error_rate}
      nil -> derive_bloom_params(num_bits, num_hashes)
    end
  end

  defp fetch_stored_meta(key, store) do
    case Map.get(store, :get) do
      nil -> nil
      get_fn -> parse_stored_meta(get_fn.(key))
    end
  end

  defp parse_stored_meta(nil), do: nil

  defp parse_stored_meta(value) when is_binary(value) do
    case TermCodec.decode(value) do
      {:ok, {:bloom_meta, %{capacity: capacity, error_rate: error_rate}}}
      when is_integer(capacity) and capacity > 0 and is_number(error_rate) and
             error_rate > 0 and error_rate < 1 ->
        {capacity, error_rate}

      _invalid ->
        nil
    end
  end

  defp parse_stored_meta(_), do: nil

  defp derive_bloom_params(num_bits, num_hashes) do
    capacity =
      if num_hashes > 0,
        do: max(1, round(num_bits * :math.log(2) / num_hashes)),
        else: @default_capacity

    error_rate =
      if capacity > 0,
        do: :math.exp(-num_bits * :math.pow(:math.log(2), 2) / capacity),
        else: @default_error_rate

    {capacity, error_rate}
  end

  # ---------------------------------------------------------------------------
  # Private: input validation
  # ---------------------------------------------------------------------------

  @spec parse_float(binary(), binary()) :: {:ok, float()} | {:error, binary()}
  defp parse_float(str, name) do
    case Float.parse(str) do
      {val, ""} ->
        {:ok, val}

      {val, ".0"} ->
        {:ok, val}

      _ ->
        case Integer.parse(str) do
          {int_val, ""} -> {:ok, int_val / 1}
          _ -> {:error, "ERR bad #{name} value"}
        end
    end
  rescue
    ArgumentError -> {:error, "ERR bad #{name} value"}
    ArithmeticError -> {:error, "ERR bad #{name} value"}
  end

  @spec parse_pos_integer(binary(), binary()) :: {:ok, pos_integer()} | {:error, binary()}
  defp parse_pos_integer(str, name) do
    case Integer.parse(str) do
      {val, ""} when val > 0 -> {:ok, val}
      _ -> {:error, "ERR bad #{name} value"}
    end
  end

  @spec validate_error_rate(float()) :: :ok | {:error, binary()}
  defp validate_error_rate(rate) when is_float(rate) and rate > 0.0 and rate < 1.0, do: :ok
  defp validate_error_rate(_), do: {:error, "ERR (0 < error rate range < 1)"}
end
