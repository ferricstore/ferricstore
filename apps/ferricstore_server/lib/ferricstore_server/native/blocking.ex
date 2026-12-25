defmodule FerricstoreServer.Native.Blocking do
  @moduledoc false

  alias Ferricstore.Commands.Blocking, as: BlockingCmd
  alias Ferricstore.Commands.Dispatcher
  alias Ferricstore.Commands.PreparedCommand
  alias Ferricstore.Commands.List, as: ListCmd
  alias Ferricstore.Commands.SortedSet, as: SortedSetCmd
  alias Ferricstore.Commands.Stream, as: StreamCmd
  alias Ferricstore.Waiters
  alias FerricstoreServer.Native.{OutboundBudget, ResourceBudget, Session}

  @blocking_commands MapSet.new(
                       ~w(BLPOP BRPOP BLMOVE BLMPOP BZPOPMIN BZPOPMAX BZMPOP XREAD XREADGROUP)
                     )
  @delivery_overhead_bytes 128

  @spec blocking_command?(binary()) :: boolean()
  def blocking_command?(cmd) when is_binary(cmd), do: MapSet.member?(@blocking_commands, cmd)
  def blocking_command?(_cmd), do: false

  @spec start_request(map(), map(), map()) ::
          {:ok, pid(), reference()} | {:error, atom(), binary()}
  def start_request(payload, state, meta) do
    with {:ok, prepared} <- Session.prepare_command(payload) do
      start_prepared(prepared, state, meta)
    else
      {:error, reason} -> {:error, :bad_request, reason}
    end
  end

  @spec start_prepared(PreparedCommand.t(), map(), map()) ::
          {:ok, pid(), reference()} | {:error, atom(), binary()}
  def start_prepared(%PreparedCommand{} = prepared, state, meta) do
    with true <-
           blocking_command?(prepared.command) ||
             {:error, :bad_request, "ERR native command is not blocking"},
         :ok <- Session.authorize_command(prepared, state) do
      parent = self()
      ctx = state.instance_ctx
      budget = Map.get(state, :resource_budget, ResourceBudget)
      start_ref = make_ref()

      {pid, monitor_ref} =
        spawn_monitor(fn ->
          case ResourceBudget.acquire(budget, :blocking_requests, self(), 1) do
            {:ok, budget_token} ->
              send(parent, {:native_blocking_started, start_ref, self()})

              try do
                run_with_owner_guard(parent, fn ->
                  {status, value} =
                    run_blocking(prepared.command, prepared.args, prepared.ast, ctx)

                  notify_keyspace(prepared, status, value)

                  deliver_result(parent, meta, status, value, state)
                end)
              after
                ResourceBudget.release(budget, budget_token)
              end

            {:error, reason} ->
              send(parent, {:native_blocking_rejected, start_ref, self(), reason})
          end
        end)

      await_worker_start(pid, monitor_ref, start_ref)
    else
      {:error, status, reason} -> {:error, status, reason}
      {:error, reason} -> {:error, :bad_request, reason}
    end
  end

  defp await_worker_start(pid, monitor_ref, start_ref) do
    receive do
      {:native_blocking_started, ^start_ref, ^pid} ->
        {:ok, pid, monitor_ref}

      {:native_blocking_rejected, ^start_ref, ^pid, {:limit, :blocking_requests}} ->
        Process.demonitor(monitor_ref, [:flush])
        {:error, :busy, "ERR native global blocking request limit exceeded"}

      {:native_blocking_rejected, ^start_ref, ^pid, _reason} ->
        Process.demonitor(monitor_ref, [:flush])
        {:error, :busy, "ERR native resource budget unavailable"}

      {:DOWN, ^monitor_ref, :process, ^pid, reason} ->
        {:error, :busy, "ERR native blocking worker failed to start: #{inspect(reason)}"}
    after
      5_000 ->
        Process.exit(pid, :kill)
        Process.demonitor(monitor_ref, [:flush])
        {:error, :busy, "ERR native blocking worker start timed out"}
    end
  end

  defp deliver_result(parent, %{no_reply: true} = meta, _status, _value, _state) do
    send(parent, {:native_blocking_done, meta, self()})
  end

  defp deliver_result(parent, meta, status, value, state) do
    if Map.has_key?(state, :outbound_counter) do
      bytes = :erlang.external_size({meta, status, value}) + @delivery_overhead_bytes

      case OutboundBudget.reserve_bytes(state, self(), bytes) do
        {:ok, lease} ->
          send(
            parent,
            {:native_blocking_response_budgeted, meta, self(), status, value, lease}
          )

          await_outbound_release(lease)

        {:error, _reason} ->
          send(parent, {:native_blocking_outbound_overflow, meta, self()})
      end
    else
      send(parent, {:native_blocking_response, meta, self(), status, value})
    end
  rescue
    _error -> send(parent, {:native_blocking_outbound_overflow, meta, self()})
  end

  defp await_outbound_release(%OutboundBudget{resource_token: token}) do
    receive do
      {:native_blocking_outbound_released, ^token} -> :ok
    end
  end

  # The list pops here bypass the dispatcher, which fires these for other
  # commands; stream reads already run through it.
  defp notify_keyspace(%PreparedCommand{command: command, args: args}, :ok, value)
       when command in ~w(BLPOP BRPOP BLMPOP BLMOVE BZPOPMIN BZPOPMAX BZMPOP),
       do: Ferricstore.KeyspaceNotifications.after_command(command, args, value)

  defp notify_keyspace(_prepared, _status, _value), do: :ok

  defp run_with_owner_guard(owner, fun) do
    worker = self()

    guardian =
      spawn_link(fn ->
        monitor_ref = Process.monitor(owner)

        receive do
          {:stop_owner_guard, ^worker} ->
            Process.demonitor(monitor_ref, [:flush])

          {:DOWN, ^monitor_ref, :process, ^owner, _reason} ->
            Process.exit(worker, :shutdown)
        end
      end)

    try do
      fun.()
    after
      send(guardian, {:stop_owner_guard, worker})
    end
  end

  defp run_blocking("BLPOP", args, _ast, store), do: run_pop(args, store, :left)
  defp run_blocking("BRPOP", args, _ast, store), do: run_pop(args, store, :right)
  defp run_blocking("BLMOVE", args, _ast, store), do: run_blmove(args, store)
  defp run_blocking("BLMPOP", args, _ast, store), do: run_blmpop(args, store)
  defp run_blocking("BZPOPMIN", args, _ast, store), do: run_bzpop("BZPOPMIN", args, store)
  defp run_blocking("BZPOPMAX", args, _ast, store), do: run_bzpop("BZPOPMAX", args, store)
  defp run_blocking("BZMPOP", args, _ast, store), do: run_bzmpop(args, store)

  defp run_blocking(cmd, _args, ast, store) when cmd in ["XREAD", "XREADGROUP"],
    do: run_stream_read(ast, store)

  defp run_blocking(_cmd, _args, _ast, _store),
    do: {:bad_request, "ERR unsupported blocking command"}

  defp run_pop(args, store, direction) do
    with {:ok, keys, timeout_ms} <- BlockingCmd.parse_blpop_args(args) do
      wait_keys = keys

      try do
        case first_pop(keys, store, direction) do
          nil -> wait_for_list(wait_keys, timeout_ms, fn -> first_pop(keys, store, direction) end)
          other -> native_result(other)
        end
      after
        cleanup_list_waiters(keys)
      end
    else
      {:error, reason} -> {:bad_request, reason}
    end
  end

  defp run_blmove(args, store) do
    with {:ok, source, destination, from_dir, to_dir, timeout_ms} <-
           BlockingCmd.parse_blmove_args(args) do
      keys = [source]

      try do
        move = fn ->
          case ListCmd.handle_ast({:lmove, source, destination, from_dir, to_dir}, store) do
            value when is_binary(value) -> finish_list_pop(keys, source, store, value)
            other -> other
          end
        end

        case move.() do
          nil ->
            wait_for_list([source], timeout_ms, move)

          other ->
            native_result(other)
        end
      after
        cleanup_list_waiters(keys)
      end
    else
      {:error, reason} -> {:bad_request, reason}
    end
  end

  defp run_blmpop(args, store) do
    with {:ok, keys, direction, count, timeout_ms} <- BlockingCmd.parse_blmpop_args(args) do
      try do
        pop = fn -> first_mpop(keys, store, direction, count) end

        case pop.() do
          nil -> wait_for_list(keys, timeout_ms, pop)
          other -> native_result(other)
        end
      after
        cleanup_list_waiters(keys)
      end
    else
      {:error, reason} -> {:bad_request, reason}
    end
  end

  # Sorted sets wait in the same registry as lists: a write that gives the
  # set members wakes one waiter (the state machine's or the WARaft
  # projection's wake), which passes the wake-up on if members remain.
  defp run_bzpop(command, args, store) do
    pop = if command == "BZPOPMIN", do: "ZPOPMIN", else: "ZPOPMAX"

    with {:ok, keys, timeout_ms} <- BlockingCmd.parse_bzpop_args(command, args) do
      try do
        pop_fun = fn ->
          first_zpop(keys, store, fn key ->
            case SortedSetCmd.handle(pop, [key], store) do
              [member, score] -> [key, member, score]
              other -> other
            end
          end)
        end

        case pop_fun.() do
          nil -> wait_for_list(keys, timeout_ms, pop_fun)
          other -> native_result(other)
        end
      after
        cleanup_list_waiters(keys)
      end
    else
      {:error, reason} -> {:bad_request, reason}
    end
  end

  defp run_bzmpop(args, store) do
    with {:ok, keys, side, count, timeout_ms} <- BlockingCmd.parse_bzmpop_args(args) do
      pop = if side == :min, do: "ZPOPMIN", else: "ZPOPMAX"

      try do
        pop_fun = fn ->
          first_zpop(keys, store, fn key ->
            case SortedSetCmd.handle(pop, [key, Integer.to_string(count)], store) do
              [_ | _] = flat -> [key, Enum.chunk_every(flat, 2)]
              other -> other
            end
          end)
        end

        case pop_fun.() do
          nil -> wait_for_list(keys, timeout_ms, pop_fun)
          other -> native_result(other)
        end
      after
        cleanup_list_waiters(keys)
      end
    else
      {:error, reason} -> {:bad_request, reason}
    end
  end

  defp first_zpop(keys, store, pop_key) do
    Enum.reduce_while(keys, nil, fn key, nil ->
      case pop_key.(key) do
        [] -> {:cont, nil}
        {:error, _reason} = error -> {:halt, error}
        result -> {:halt, finish_zset_pop(keys, key, store, result)}
      end
    end)
  end

  defp finish_zset_pop(keys, key, store, result) do
    cleanup_list_waiters(keys)

    case SortedSetCmd.handle("ZCARD", [key], store) do
      remaining when is_integer(remaining) and remaining > 0 -> Waiters.notify_push(key)
      _empty_or_error -> :ok
    end

    result
  end

  # A waiting XREAD reads again from the ids "$" stood for when it began. They
  # come last in the raw arguments, one for each stream.
  defp waiting_stream_read({:xread, args}, stream_ids) when is_list(args) do
    ids = Enum.map(stream_ids, fn {_key, id} -> id end)
    {:xread, Enum.drop(args, -length(ids)) ++ ids}
  end

  defp waiting_stream_read({:xread, count, block, _stream_ids}, stream_ids),
    do: {:xread, count, block, stream_ids}

  defp waiting_stream_read(ast, _stream_ids), do: ast

  defp run_stream_read(ast, store) do
    case Dispatcher.dispatch_ast(ast, store) do
      {:block, timeout_ms, stream_ids, _count} ->
        ast = waiting_stream_read(ast, stream_ids)

        try do
          wait_for_stream(stream_ids, timeout_ms, store, fn ->
            case Dispatcher.dispatch_ast(ast, store) do
              {:block, _timeout_ms, _stream_ids, _count} -> nil
              [] -> nil
              result -> result
            end
          end)
        after
          StreamCmd.cleanup_stream_waiters(self())
        end

      other ->
        native_result(other)
    end
  catch
    :exit, {:noproc, _} -> {:error, "ERR server not ready, shard process unavailable"}
  end

  defp first_pop(keys, store, direction) do
    ast_tag = if direction == :left, do: :lpop, else: :rpop

    Enum.reduce_while(keys, nil, fn key, nil ->
      case ListCmd.handle_ast({ast_tag, key}, store) do
        nil -> {:cont, nil}
        {:error, _reason} = error -> {:halt, error}
        value -> {:halt, finish_list_pop(keys, key, store, [key, value])}
      end
    end)
  end

  defp first_mpop(keys, store, direction, count) do
    ast_tag = if direction == :left, do: :lpop, else: :rpop

    Enum.reduce_while(keys, nil, fn key, nil ->
      case ListCmd.handle_ast({ast_tag, key, count}, store) do
        nil -> {:cont, nil}
        [] -> {:cont, nil}
        {:error, _reason} = error -> {:halt, error}
        value when is_list(value) -> {:halt, finish_list_pop(keys, key, store, [key, value])}
        value -> {:halt, finish_list_pop(keys, key, store, [key, [value]])}
      end
    end)
  end

  defp cleanup_list_waiters(keys) do
    # A list worker registers only its parsed keys. Binding the ETS key avoids
    # scanning every unrelated blocked client on ordinary request completion.
    Enum.each(keys, &Waiters.unregister(&1, self()))
  end

  defp finish_list_pop(keys, key, store, result) do
    # A push wakes one waiter. Pass the wake-up along after consuming values,
    # preserving FIFO without racing every blocked client for the same batch.
    # Drop our registration first, including the register/recheck fast path.
    cleanup_list_waiters(keys)

    case ListCmd.handle_ast({:llen, key}, store) do
      remaining when is_integer(remaining) and remaining > 0 -> Waiters.notify_push(key)
      _empty_or_error -> :ok
    end

    result
  end

  defp wait_for_list(keys, timeout_ms, pop_fun) do
    deadline = deadline(timeout_ms)
    register_and_wait_for_list(Enum.uniq(keys), deadline, pop_fun)
  end

  defp register_and_wait_for_list(keys, deadline, pop_fun) do
    if deadline_expired?(deadline) do
      final_wait_result(pop_fun)
    else
      Enum.each(keys, fn key ->
        Waiters.unregister(key, self())
        Waiters.register(key, self(), waiter_deadline(deadline))
      end)

      # Recheck after registering to close the gap between a lost pop and the
      # next push. Keep the original absolute deadline across all wake-ups.
      case pop_fun.() do
        nil -> wait_list_loop(keys, deadline, pop_fun)
        other -> native_result(other)
      end
    end
  end

  defp wait_list_loop(keys, deadline, pop_fun) do
    if deadline_expired?(deadline) do
      final_wait_result(pop_fun)
    else
      receive do
        {:waiter_notify, _key} ->
          case pop_fun.() do
            nil -> register_and_wait_for_list(keys, deadline, pop_fun)
            other -> native_result(other)
          end
      after
        wait_ms(deadline) -> final_wait_result(pop_fun)
      end
    end
  end

  defp wait_for_stream(stream_ids, timeout_ms, store, read_fun) do
    deadline = deadline(timeout_ms)

    Enum.each(stream_ids, fn {key, id} ->
      StreamCmd.register_stream_waiter(key, self(), id, store)
    end)

    case read_fun.() do
      nil -> wait_stream_loop(deadline, stream_ids, store, read_fun)
      other -> native_result(other)
    end
  end

  defp wait_stream_loop(deadline, stream_ids, store, read_fun) do
    if deadline_expired?(deadline) do
      final_wait_result(read_fun)
    else
      receive do
        {:stream_waiter_notify, _key} ->
          case read_fun.() do
            nil ->
              Enum.each(stream_ids, fn {key, id} ->
                StreamCmd.register_stream_waiter(key, self(), id, store)
              end)

              case read_fun.() do
                nil -> wait_stream_loop(deadline, stream_ids, store, read_fun)
                other -> native_result(other)
              end

            other ->
              native_result(other)
          end
      after
        wait_ms(deadline) -> final_wait_result(read_fun)
      end
    end
  end

  defp final_wait_result(fun) do
    case fun.() do
      nil -> {:ok, nil}
      other -> native_result(other)
    end
  end

  defp native_result({:error, reason}), do: {:error, reason}
  defp native_result(:ok), do: {:ok, "OK"}
  defp native_result(value), do: {:ok, value}

  defp deadline(0), do: 0
  defp deadline(timeout_ms), do: System.monotonic_time(:millisecond) + timeout_ms

  defp waiter_deadline(0), do: 0
  defp waiter_deadline(deadline), do: deadline

  defp wait_ms(0), do: :infinity

  defp wait_ms(deadline) do
    max(deadline - System.monotonic_time(:millisecond), 0)
  end

  defp deadline_expired?(0), do: false

  defp deadline_expired?(deadline) do
    deadline <= System.monotonic_time(:millisecond)
  end
end
