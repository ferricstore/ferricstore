defmodule Ferricstore.Commands.CMS do
  @moduledoc """
  Count-Min Sketch commands routed through Raft for replication.

  Write commands (CMS.INITBYDIM, CMS.INITBYPROB, CMS.INCRBY, CMS.MERGE)
  route through Raft via `store.prob_write`. Read commands (CMS.QUERY,
  CMS.INFO) use stateless pread NIFs on local files.
  """

  alias Ferricstore.Bitcask.{Async, NIF}
  alias Ferricstore.Commands.{ProbParameters, ProbType}
  alias Ferricstore.ProbFile
  alias Ferricstore.Store.Ops

  @prob_read_timeout_ms 5_000
  @max_cms_depth 1_024
  @max_cms_counters 16_777_216
  @max_batch_items 10_000
  @max_int64 9_223_372_036_854_775_807
  @no_sketch {:error, "ERR CMS: key does not exist"}
  @min_int64 -9_223_372_036_854_775_808

  # -------------------------------------------------------------------
  # Public command handler
  # -------------------------------------------------------------------

  @spec handle_ast(term(), map()) :: term()
  def handle_ast({tag, {:error, msg}}, _store) when is_atom(tag), do: {:error, msg}
  def handle_ast({tag, _key, {:error, msg}}, _store) when is_atom(tag), do: {:error, msg}

  def handle_ast({:cms_initbydim, key, width, depth}, store) do
    with :ok <- validate_cms_dimensions(width, depth),
         :ok <- check_not_exists(key, store) do
      result = do_prob_write(store, {:cms_create, key, width, depth})

      case result do
        {:ok, _} -> :ok
        :ok -> :ok
        other -> other
      end
    end
  end

  def handle_ast({:cms_initbyprob, key, error, prob}, store) do
    with {:ok, width, depth} <- cms_dimensions_for_probability(error, prob) do
      handle_ast({:cms_initbydim, key, width, depth}, store)
    end
  end

  def handle_ast({:cms_incrby, key, pairs}, store) do
    with :ok <- validate_cms_pairs(pairs),
         :ok <- ProbType.check_expected(key, :cms, store) do
      result = do_prob_write(store, {:cms_incrby, key, pairs})
      normalize_result(result)
    end
  end

  def handle_ast({:cms_query, args}, store), do: cms_query_args(args, store)
  def handle_ast({:cms_info, args}, store), do: cms_info_args(args, store)

  def handle_ast({:cms_merge, dst, src_keys, weights}, store) do
    with :ok <- validate_cms_merge_args(src_keys, weights),
         :ok <- ProbType.check_expected(dst, :cms, store),
         :ok <- check_source_types(src_keys, store),
         {:ok, first_w, first_d} <- get_first_sketch_dims(store, src_keys),
         :ok <- validate_merge_work(length(src_keys), first_w, first_d),
         :ok <- validate_sketch_dims(store, tl(src_keys), first_w, first_d) do
      create_params = %{width: first_w, depth: first_d}
      result = do_prob_write(store, {:cms_merge, dst, src_keys, weights, create_params})
      normalize_result(result)
    end
  end

  @spec handle(binary(), [binary()], map()) :: term()
  def handle(cmd, args, store)

  def handle("CMS.INITBYDIM", [key, width_str, depth_str], store) do
    with {:ok, width} <- parse_pos_integer(width_str, "width"),
         {:ok, depth} <- parse_pos_integer(depth_str, "depth"),
         :ok <- validate_cms_dimensions(width, depth),
         :ok <- check_not_exists(key, store) do
      result = do_prob_write(store, {:cms_create, key, width, depth})

      case result do
        {:ok, _} -> :ok
        :ok -> :ok
        other -> other
      end
    end
  end

  def handle("CMS.INITBYDIM", _args, _store),
    do: {:error, "ERR wrong number of arguments for 'cms.initbydim' command"}

  def handle("CMS.INITBYPROB", [key, error_str, prob_str], store) do
    with {:ok, error} <- parse_pos_float(error_str, "error"),
         {:ok, prob} <- parse_prob_float(prob_str, "probability"),
         {:ok, width, depth} <- cms_dimensions_for_probability(error, prob),
         :ok <- check_not_exists(key, store) do
      result = do_prob_write(store, {:cms_create, key, width, depth})

      case result do
        {:ok, _} -> :ok
        :ok -> :ok
        other -> other
      end
    end
  end

  def handle("CMS.INITBYPROB", _args, _store),
    do: {:error, "ERR wrong number of arguments for 'cms.initbyprob' command"}

  def handle("CMS.INCRBY", [key | rest], store) when rest != [] do
    with :ok <- validate_raw_pair_batch(rest),
         :ok <- ProbType.check_expected(key, :cms, store),
         {:ok, pairs} <- parse_element_count_pairs(rest) do
      result = do_prob_write(store, {:cms_incrby, key, pairs})
      normalize_result(result)
    end
  end

  def handle("CMS.INCRBY", _args, _store),
    do: {:error, "ERR wrong number of arguments for 'cms.incrby' command"}

  # CMS.QUERY — local stateless pread (async)
  def handle("CMS.QUERY", args, store), do: cms_query_args(args, store)

  def handle("CMS.MERGE", [dst, numkeys_str | rest], store) do
    with {:ok, numkeys} <- parse_pos_integer(numkeys_str, "numkeys"),
         :ok <- validate_merge_source_count(numkeys),
         {:ok, src_keys, weights} <- parse_merge_args(rest, numkeys),
         :ok <- validate_cms_merge_args(src_keys, weights),
         :ok <- ProbType.check_expected(dst, :cms, store),
         :ok <- check_source_types(src_keys, store),
         {:ok, first_w, first_d} <- get_first_sketch_dims(store, src_keys),
         :ok <- validate_merge_work(numkeys, first_w, first_d),
         :ok <- validate_sketch_dims(store, tl(src_keys), first_w, first_d) do
      create_params = %{width: first_w, depth: first_d}
      result = do_prob_write(store, {:cms_merge, dst, src_keys, weights, create_params})
      normalize_result(result)
    end
  end

  def handle("CMS.MERGE", _args, _store),
    do: {:error, "ERR wrong number of arguments for 'cms.merge' command"}

  # CMS.INFO — local stateless pread (async)
  def handle("CMS.INFO", args, store), do: cms_info_args(args, store)

  defp cms_query_args([key | elements], store) when elements != [] do
    with :ok <- validate_batch_count(length(elements)) do
      case cms_read_status(key, store) do
        :ok -> do_cms_query(key, elements, store)
        :missing -> @no_sketch
        {:error, _} = error -> error
      end
    end
  end

  defp cms_query_args(_args, _store),
    do: {:error, "ERR wrong number of arguments for 'cms.query' command"}

  defp cms_info_args([key], store) do
    case cms_read_status(key, store) do
      :ok -> do_cms_info(key, store)
      :missing -> @no_sketch
      {:error, _} = error -> error
    end
  end

  defp cms_info_args(_args, _store),
    do: {:error, "ERR wrong number of arguments for 'cms.info' command"}

  defp do_cms_query(key, elements, store) do
    path = prob_path(store, key, "cms")

    case await_nif(fn proxy, corr_id ->
           NIF.cms_file_query_async(proxy, corr_id, path, elements)
         end) do
      {:ok, counts} ->
        counts

      {:error, "enoent"} ->
        missing_or_wrongtype(key, store, @no_sketch)

      {:error, :timeout} ->
        {:error, "ERR timeout"}

      {:error, reason} ->
        {:error, "ERR CMS query failed: #{reason}"}
    end
  end

  defp do_cms_info(key, store) do
    path = prob_path(store, key, "cms")

    case await_nif(fn proxy, corr_id ->
           NIF.cms_file_info_async(proxy, corr_id, path)
         end) do
      {:ok, {width, depth, count}} ->
        ["width", width, "depth", depth, "count", count]

      {:error, "enoent"} ->
        missing_or_wrongtype(key, store, @no_sketch)

      {:error, :timeout} ->
        {:error, "ERR timeout"}

      {:error, reason} ->
        {:error, "ERR CMS info failed: #{reason}"}
    end
  end

  # ---------------------------------------------------------------------------
  # Deletion
  # ---------------------------------------------------------------------------

  @spec nif_delete(binary(), map()) :: :ok | {:error, term()}
  def nif_delete(key, store) do
    path = prob_path(store, key, "cms")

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

  # The key exists but this node lost its file: ask for a copy from a replica.
  defp lost_file(store, key, result) do
    Ferricstore.ProbRepair.request_for_store(store, key, :cms)
    result
  end

  defp missing_or_wrongtype(key, store, missing_result) do
    case ProbType.check_create(key, :cms, store) do
      :ok -> missing_result
      {:error, :exists} -> lost_file(store, key, {:error, "ERR CMS sketch file is missing"})
      {:error, _} = error -> error
    end
  end

  defp cms_read_status(key, store) do
    case ProbType.check_create(key, :cms, store) do
      {:error, :exists} ->
        :ok

      :ok ->
        if file_only_cms_store?(store) and Ferricstore.FS.exists?(prob_path(store, key, "cms")) do
          :ok
        else
          :missing
        end

      {:error, _} = error ->
        error
    end
  end

  defp file_only_cms_store?(%{cms_registry: _} = store),
    do: not is_function(Map.get(store, :prob_write), 1)

  defp file_only_cms_store?(_store), do: false

  defp prob_path(store, key, ext) do
    prob_dir = resolve_prob_dir(store, key)
    ProbFile.path(prob_dir, key, ext)
  end

  defp resolve_prob_dir(%{prob_dir_for_key: f}, key) when is_function(f), do: f.(key)

  defp resolve_prob_dir(%{prob_dir: prob_dir_fn}, _key) when is_function(prob_dir_fn),
    do: prob_dir_fn.()

  defp resolve_prob_dir(%{cms_registry: %{dir: dir}}, _key), do: dir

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

  defp apply_prob_locally(store, {:cms_create, key, width, depth}) do
    path = prob_path(store, key, "cms")
    dir = Path.dirname(path)

    with :ok <- ensure_prob_dir(dir),
         {:ok, _resource} = result <- NIF.cms_file_create(path, width, depth) do
      ProbType.finalize_created_file(path, result, fn ->
        with :ok <- prob_fsync_dir(dir, :prob_file_dir),
             :ok <- register_cms_meta(result, store, key, width, depth) do
          :ok
        end
      end)
    end
  end

  defp apply_prob_locally(store, {:cms_incrby, key, items}) do
    path = prob_path(store, key, "cms")
    NIF.cms_file_incrby(path, items)
  end

  defp apply_prob_locally(store, {:cms_merge, dst_key, src_keys, weights, create_params}) do
    dst_path = prob_path(store, dst_key, "cms")
    src_paths = Enum.map(src_keys, &prob_path(store, &1, "cms"))
    dir = Path.dirname(dst_path)

    with :ok <- ensure_prob_dir(dir),
         :ok <- maybe_create_merge_destination(store, dst_key, dst_path, dir, create_params) do
      NIF.cms_file_merge(dst_path, src_paths, weights)
    end
  end

  defp maybe_create_merge_destination(store, dst_key, dst_path, dir, create_params) do
    if Ferricstore.FS.exists?(dst_path) do
      :ok
    else
      %{width: w, depth: d} = create_params

      with {:ok, _resource} = result <- NIF.cms_file_create(dst_path, w, d) do
        case ProbType.finalize_created_file(dst_path, result, fn ->
               with :ok <- prob_fsync_dir(dir, :prob_file_dir),
                    :ok <- register_cms_meta(result, store, dst_key, w, d) do
                 :ok
               end
             end) do
          {:ok, _resource} -> :ok
          {:error, _reason} = error -> error
        end
      end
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

  defp check_not_exists(key, store) do
    case ProbType.check_create(key, :cms, store) do
      :ok -> if cms_exists?(key, store), do: {:error, "ERR item already exists"}, else: :ok
      {:error, :exists} -> {:error, "ERR item already exists"}
      {:error, _} = error -> error
    end
  end

  # The key says whether it exists. Its file can be there after the key is
  # deleted, so it is asked only for a store without keys.
  defp cms_exists?(key, store) when is_struct(store), do: Ops.exists?(store, key)
  defp cms_exists?(key, %{exists?: exists?}), do: exists?.(key)
  defp cms_exists?(key, store), do: Ferricstore.FS.exists?(prob_path(store, key, "cms"))

  defp cms_file_info_for_key(store, key) do
    path = prob_path(store, key, "cms")

    case NIF.cms_file_info(path) do
      {:error, reason} when reason in [:enoent, "enoent"] ->
        missing_or_wrongtype(key, store, @no_sketch)

      other ->
        other
    end
  end

  defp normalize_result({:ok, result}), do: result
  defp normalize_result(:ok), do: :ok
  defp normalize_result({:error, reason}) when reason in [:enoent, "enoent"], do: @no_sketch
  defp normalize_result({:error, _} = err), do: err
  defp normalize_result(other), do: other

  defp validate_cms_dimensions(width, depth)
       when is_integer(width) and width > 0 and is_integer(depth) and depth > 0 do
    cond do
      depth > @max_cms_depth ->
        {:error, "ERR depth must be <= #{@max_cms_depth}"}

      width > div(@max_cms_counters, depth) ->
        {:error, "ERR CMS counter count exceeds #{@max_cms_counters}"}

      true ->
        :ok
    end
  end

  defp validate_cms_dimensions(_width, _depth),
    do: {:error, "ERR width and depth must be positive integers"}

  defp cms_dimensions_for_probability(error, probability)
       when is_float(error) and error > 0.0 and is_float(probability) and probability > 0.0 and
              probability < 1.0 do
    depth = ceil(-:math.log(probability))

    with :ok <- validate_cms_dimensions(1, depth) do
      max_width = div(@max_cms_counters, depth)

      if error < :math.exp(1) / max_width do
        {:error, "ERR CMS counter count exceeds #{@max_cms_counters}"}
      else
        width = ceil(:math.exp(1) / error)

        case validate_cms_dimensions(width, depth) do
          :ok -> {:ok, width, depth}
          {:error, _} = error -> error
        end
      end
    end
  rescue
    ArithmeticError -> {:error, "ERR CMS probability parameters are out of range"}
  end

  defp cms_dimensions_for_probability(_error, _probability),
    do: {:error, "ERR CMS probability parameters are out of range"}

  defp validate_cms_pairs([_ | _] = pairs) do
    with :ok <- validate_batch_count(length(pairs)) do
      if Enum.all?(pairs, fn
           {element, count}
           when is_binary(element) and is_integer(count) and count > 0 and count <= @max_int64 ->
             true

           _other ->
             false
         end) do
        :ok
      else
        {:error, "ERR CMS: invalid element/count pairs"}
      end
    end
  end

  defp validate_cms_pairs(_pairs), do: {:error, "ERR CMS: invalid element/count pairs"}

  defp validate_raw_pair_batch(args) do
    validate_batch_count(div(length(args) + 1, 2))
  end

  defp validate_batch_count(count) when count <= @max_batch_items, do: :ok

  defp validate_batch_count(_count),
    do: {:error, "ERR CMS: batch exceeds maximum of #{@max_batch_items} items"}

  defp validate_cms_merge_args([_ | _] = src_keys, weights) when is_list(weights) do
    with :ok <- validate_merge_source_count(length(src_keys)) do
      validate_cms_merge_pairs(src_keys, weights)
    end
  end

  defp validate_cms_merge_args(_src_keys, _weights),
    do: {:error, "ERR CMS: invalid merge arguments"}

  defp validate_merge_source_count(count) do
    case ProbParameters.validate_cms_merge_source_count(count) do
      :ok ->
        :ok

      {:error, :cms_merge_source_limit_exceeded} ->
        {:error,
         "ERR CMS: too many source keys (maximum #{ProbParameters.cms_merge_source_limit()})"}
    end
  end

  defp validate_merge_work(source_count, width, depth) do
    case ProbParameters.validate_cms_merge_work(source_count, width, depth) do
      :ok -> :ok
      {:error, :cms_merge_work_limit_exceeded} -> {:error, "ERR CMS: merge work limit exceeded"}
      {:error, _invalid_dimensions} -> {:error, "ERR CMS: invalid merge dimensions"}
    end
  end

  defp validate_cms_merge_pairs([], []), do: :ok

  defp validate_cms_merge_pairs([key | keys], [weight | weights])
       when is_binary(key) and is_integer(weight) and weight >= @min_int64 and
              weight <= @max_int64,
       do: validate_cms_merge_pairs(keys, weights)

  defp validate_cms_merge_pairs(_keys, _weights),
    do: {:error, "ERR CMS: invalid merge arguments"}

  defp parse_pos_integer(str, label) do
    case Integer.parse(str) do
      {n, ""} when n > 0 -> {:ok, n}
      {_n, ""} -> {:error, "ERR #{label} must be a positive integer"}
      _ -> {:error, "ERR #{label} is not an integer or out of range"}
    end
  end

  defp parse_pos_float(str, label) do
    case Float.parse(str) do
      {f, ""} when f > 0 -> {:ok, f}
      {_f, ""} -> {:error, "ERR #{label} must be a positive number"}
      _ -> {:error, "ERR #{label} is not a valid number"}
    end
  rescue
    ArgumentError -> {:error, "ERR #{label} is not a valid number"}
  end

  defp get_first_sketch_dims(store, src_keys) do
    case cms_file_info_for_key(store, hd(src_keys)) do
      {:ok, {w, d, _}} -> {:ok, w, d}
      {:error, _} = err -> err
    end
  end

  defp validate_sketch_dims(store, src_keys, first_w, first_d) do
    Enum.reduce_while(src_keys, :ok, fn key, :ok ->
      case cms_file_info_for_key(store, key) do
        {:ok, {^first_w, ^first_d, _count}} ->
          {:cont, :ok}

        {:ok, _other_dims} ->
          {:halt, {:error, "ERR CMS: width/depth of src sketches must be equal"}}

        {:error, _reason} = error ->
          {:halt, error}
      end
    end)
  end

  defp check_source_types(src_keys, store) do
    Enum.reduce_while(src_keys, :ok, fn key, :ok ->
      case ProbType.check_expected(key, :cms, store) do
        :ok -> {:cont, :ok}
        {:error, _} = error -> {:halt, error}
      end
    end)
  end

  defp register_cms_meta(_result, store, key, width, depth) do
    ProbType.register(store, key, {:cms_meta, %{width: width, depth: depth}})
  end

  defp parse_prob_float(str, label) do
    case Float.parse(str) do
      {f, ""} when f > 0 and f < 1 -> {:ok, f}
      {_f, ""} -> {:error, "ERR #{label} must be between 0 and 1 exclusive"}
      _ -> {:error, "ERR #{label} is not a valid number"}
    end
  rescue
    ArgumentError -> {:error, "ERR #{label} is not a valid number"}
  end

  defp parse_element_count_pairs(args) do
    if rem(length(args), 2) != 0 do
      {:error, "ERR wrong number of arguments for 'cms.incrby' command"}
    else
      do_parse_pairs(args)
    end
  end

  defp do_parse_pairs(args) do
    result =
      args
      |> Enum.chunk_every(2)
      |> Enum.reduce_while([], fn [element, count_str], acc ->
        case parse_count(count_str) do
          {:ok, count} -> {:cont, [{element, count} | acc]}
          {:error, _} = err -> {:halt, err}
        end
      end)

    case result do
      {:error, _} = err -> err
      list -> {:ok, Enum.reverse(list)}
    end
  end

  defp parse_count(str) do
    case Integer.parse(str) do
      {count, ""} when count >= 1 and count <= @max_int64 -> {:ok, count}
      _ -> {:error, "ERR CMS: invalid count value"}
    end
  end

  defp parse_merge_args(args, numkeys) when length(args) < numkeys do
    _ = numkeys
    {:error, "ERR wrong number of arguments for 'cms.merge' command"}
  end

  defp parse_merge_args(args, numkeys) do
    {src_keys, remaining} = Enum.split(args, numkeys)
    parse_merge_weights(src_keys, remaining, numkeys)
  end

  defp parse_merge_weights(src_keys, [], numkeys),
    do: {:ok, src_keys, List.duplicate(1, numkeys)}

  defp parse_merge_weights(src_keys, [opt | weight_strs], numkeys) do
    if String.upcase(opt) == "WEIGHTS" do
      if length(weight_strs) != numkeys do
        {:error, "ERR wrong number of weights for 'cms.merge' command"}
      else
        parse_weight_values(src_keys, weight_strs)
      end
    else
      {:error, "ERR syntax error in 'cms.merge' command"}
    end
  end

  defp parse_weight_values(src_keys, weight_strs) do
    weights =
      Enum.reduce_while(weight_strs, [], fn w_str, acc ->
        case Integer.parse(w_str) do
          {w, ""} when w >= @min_int64 and w <= @max_int64 -> {:cont, [w | acc]}
          _ -> {:halt, :error}
        end
      end)

    case weights do
      :error -> {:error, "ERR CMS: invalid weight value"}
      ws -> {:ok, src_keys, Enum.reverse(ws)}
    end
  end
end
