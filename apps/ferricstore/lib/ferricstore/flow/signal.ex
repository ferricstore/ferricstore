defmodule Ferricstore.Flow.Signal do
  @moduledoc false

  alias Ferricstore.Cluster.Relay
  alias Ferricstore.Flow.{ClaimWake, Keys, ScopeBinding, SignalDigest}
  alias Ferricstore.Flow.Telemetry, as: FlowTelemetry
  alias Ferricstore.Store.Router

  @max_ref_size 4_096
  @state_mismatch {:error, "ERR flow state mismatch"}

  @doc false
  def run(ctx, id, opts) when is_binary(id) and is_list(opts) do
    started = FlowTelemetry.start_time()

    result =
      with {:ok, attrs} <- attrs(id, opts),
           {:ok, attrs} <- ScopeBinding.bind_mutation(ctx, :signal, attrs) do
        write(ctx, attrs)
      end

    FlowTelemetry.observe(:signal, started, result, %{flow_id: id, _count: 1})
  end

  def run(_ctx, id, _opts) when not is_binary(id),
    do: {:error, "ERR flow id must be a non-empty string"}

  def run(_ctx, _id, _opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc false
  # Sends a signal to its Flow's shard, unless the answer is already known.
  def write(ctx, attrs) do
    known_answer(ctx, attrs) ||
      ctx |> Router.flow_signal(attrs) |> ClaimWake.after_signal(ctx, attrs)
  end

  @doc false
  # Signals of one Flow run in order, so one whose answer depends on the state
  # is looked at after those before it that may move the Flow.
  def write_many(ctx, attrs_list) do
    attrs_list
    |> runs([], MapSet.new())
    |> Enum.flat_map(&write_run(ctx, &1))
  end

  defp runs([], run, _moved), do: [Enum.reverse(run)]

  defp runs([attrs | rest], run, moved) do
    flow = {Map.get(attrs, :id), Map.get(attrs, :partition_key)}

    cond do
      condition_alone?(attrs) and MapSet.member?(moved, flow) ->
        [Enum.reverse(run) | runs(rest, [attrs], MapSet.new())]

      Map.get(attrs, :transition_to) != nil ->
        runs(rest, [attrs | run], MapSet.put(moved, flow))

      true ->
        runs(rest, [attrs | run], moved)
    end
  end

  defp write_run(ctx, attrs_list) do
    known = Enum.map(attrs_list, &known_answer(ctx, &1))

    written =
      Router.flow_signal_batch(
        ctx,
        for({attrs, nil} <- Enum.zip(attrs_list, known), do: attrs)
      )

    merge_answers(known, written)
  end

  defp merge_answers([nil | known], [answer | written]),
    do: [answer | merge_answers(known, written)]

  defp merge_answers([answer | known], written), do: [answer | merge_answers(known, written)]
  defp merge_answers([], []), do: []

  # The shard answers a repeat from feature level 5 and an IF_STATE without a
  # TRANSITION_TO from level 13. A server whose level was never raised gets the
  # same answers here: a repeat is one this node has seen applied, and a server
  # on its own always knows its Flow's state.
  defp known_answer(ctx, %{id: id} = attrs) when is_binary(id) do
    key = Map.get(attrs, :idempotency_key)

    if (is_binary(key) and key != "") or condition_alone?(attrs) do
      with value when is_binary(value) <-
             Router.flow_get(ctx, id, Map.get(attrs, :partition_key)),
           %{} = flow <- decoded(value) do
        case stored_digest(ctx, flow, id, key) do
          nil -> if condition_alone?(attrs) and Relay.peers() == [], do: refused(flow, attrs)
          digest -> if SignalDigest.same?(digest, attrs), do: :ok
        end
      else
        _missing_or_unavailable -> nil
      end
    end
  end

  defp known_answer(_ctx, _attrs), do: nil

  defp condition_alone?(attrs),
    do: Map.get(attrs, :if_state) != nil and Map.get(attrs, :transition_to) == nil

  # The digest is stored in the partition the Flow is in, which its id picks when
  # nobody names one.
  defp stored_digest(ctx, flow, id, key) when is_binary(key) and key != "" do
    case Router.get(ctx, Keys.signal_idempotency_key(id, key, Map.get(flow, :partition_key))) do
      digest when is_binary(digest) -> digest
      _missing_or_unavailable -> nil
    end
  end

  defp stored_digest(_ctx, _flow, _id, _key), do: nil

  defp refused(%{state: state}, %{if_state: if_state}),
    do: if(state not in List.wrap(if_state), do: @state_mismatch)

  defp decoded(value) do
    case Ferricstore.Flow.decode_record(value) do
      %{state: _state} = flow -> flow
      _unreadable -> nil
    end
  rescue
    _unreadable -> nil
  end

  @doc false
  def attrs(id, opts) do
    with :ok <- validate_opts(opts),
         :ok <- validate_id(id),
         {:ok, signal} <- required_binary(opts, :signal),
         {:ok, if_state} <- optional_signal_states(opts),
         {:ok, transition_to} <- optional_state(opts, :transition_to),
         :ok <- reject_running_state_transition(transition_to),
         {:ok, idempotency_key} <- optional_binary_or_nil(opts, :idempotency_key, nil),
         :ok <- validate_ref_size(:idempotency_key, idempotency_key),
         {:ok, partition_key} <- optional_partition_key(opts),
         :ok <- validate_key_size(Keys.state_key(id, partition_key)),
         {:ok, now} <- optional_now_ms(opts),
         {:ok, run_at_ms} <- optional_non_neg_integer_or_nil(opts, :run_at_ms) do
      attrs =
        %{
          id: id,
          signal: signal,
          partition_key: partition_key
        }
        |> maybe_put_attr(:if_state, if_state)
        |> maybe_put_attr(:transition_to, transition_to)
        |> maybe_put_attr(:idempotency_key, idempotency_key)
        |> maybe_put_named_value_opts(opts)
        |> maybe_put_attr(:now_ms, now)
        |> maybe_put_attr(:run_at_ms, run_at_ms)

      {:ok, attrs}
    end
  end

  defp optional_signal_states(opts) do
    values = Keyword.get_values(opts, :if_state)

    case values do
      [] -> {:ok, nil}
      [state] -> normalize_signal_states(state)
      [_ | _] -> normalize_signal_states(values)
    end
  end

  defp normalize_signal_states(state) when is_binary(state) and state != "", do: {:ok, state}

  defp normalize_signal_states(states) when is_list(states) do
    states
    |> Enum.reduce_while({:ok, []}, fn
      state, {:ok, acc} when is_binary(state) and state != "" ->
        {:cont, {:ok, [state | acc]}}

      _bad, {:ok, _acc} ->
        {:halt, {:error, "ERR flow if_state must be a non-empty string"}}
    end)
    |> case do
      {:ok, [single]} -> {:ok, single}
      {:ok, values} -> {:ok, values |> Enum.reverse() |> Enum.uniq()}
      {:error, _reason} = error -> error
    end
  end

  defp normalize_signal_states(_state),
    do: {:error, "ERR flow if_state must be a non-empty string"}

  defp validate_opts(opts) do
    if Keyword.keyword?(opts), do: :ok, else: {:error, "ERR flow opts must be a keyword list"}
  end

  defp validate_id(id) when is_binary(id) and id != "", do: :ok
  defp validate_id(_id), do: {:error, "ERR flow id must be a non-empty string"}

  defp required_binary(opts, key) do
    case Keyword.fetch(opts, key) do
      {:ok, value} when is_binary(value) and value != "" -> {:ok, value}
      {:ok, _} -> {:error, "ERR flow #{key} must be a non-empty string"}
      :error -> {:error, "ERR flow #{key} is required"}
    end
  end

  defp optional_binary_or_nil(opts, key, default) do
    case Keyword.get(opts, key, default) do
      nil -> {:ok, nil}
      value when is_binary(value) -> {:ok, value}
      _ -> {:error, "ERR flow #{key} must be a string"}
    end
  end

  defp optional_state(opts, key) do
    case Keyword.get(opts, key) do
      nil -> {:ok, nil}
      value when is_binary(value) and value != "" -> {:ok, value}
      _ -> {:error, "ERR flow #{key} must be a non-empty string"}
    end
  end

  defp reject_running_state_transition("running"),
    do: {:error, "ERR flow running state is only entered by FLOW.CLAIM_DUE"}

  defp reject_running_state_transition(_state), do: :ok

  defp validate_ref_size(_key, nil), do: :ok

  defp validate_ref_size(key, value) when is_binary(value) do
    if byte_size(value) <= @max_ref_size do
      :ok
    else
      {:error, "ERR flow #{key} too large (max #{@max_ref_size} bytes)"}
    end
  end

  defp optional_partition_key(opts) do
    case Keyword.get(opts, :partition_key, nil) do
      nil -> {:ok, nil}
      :global -> {:ok, nil}
      value when is_binary(value) and value != "" -> {:ok, value}
      _ -> {:error, "ERR flow partition_key must be a non-empty string or :global"}
    end
  end

  defp validate_key_size(key) do
    if byte_size(key) <= Router.max_key_size() do
      :ok
    else
      {:error, "ERR key too large (max #{Router.max_key_size()} bytes)"}
    end
  end

  defp optional_now_ms(opts) do
    case Keyword.fetch(opts, :now_ms) do
      {:ok, value} when is_integer(value) and value >= 0 ->
        {:ok, value}

      {:ok, _value} ->
        {:error, "ERR flow now_ms must be a non-negative integer"}

      :error ->
        {:ok, nil}
    end
  end

  defp optional_non_neg_integer_or_nil(opts, key) do
    case Keyword.get(opts, key, nil) do
      nil -> {:ok, nil}
      value when is_integer(value) and value >= 0 -> {:ok, value}
      _ -> {:error, "ERR flow #{key} must be a non-negative integer"}
    end
  end

  defp maybe_put_attr(attrs, _key, nil), do: attrs
  defp maybe_put_attr(attrs, key, value), do: Map.put(attrs, key, value)

  defp maybe_put_flow_value_ref(attrs, opts, key) do
    if Keyword.has_key?(opts, key) do
      Map.put(attrs, key, Keyword.fetch!(opts, key))
    else
      attrs
    end
  end

  defp maybe_put_named_value_opts(attrs, opts) do
    attrs
    |> maybe_put_flow_value_ref(opts, :values)
    |> maybe_put_flow_value_ref(opts, :value_refs)
    |> maybe_put_flow_value_ref(opts, :drop_values)
    |> maybe_put_flow_value_ref(opts, :override_values)
  end
end
