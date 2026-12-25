defmodule Ferricstore.Flow.MutationAttrs do
  @moduledoc false

  alias Ferricstore.Flow.{Attributes, Internal, Keys, RetryPolicy, StateMeta}
  alias Ferricstore.Flow.Query.QueryRowCodec
  alias Ferricstore.Flow.Schedule.Metadata, as: ScheduleMetadata
  alias Ferricstore.Store.Router

  import Ferricstore.Flow.Options,
    only: [
      required_non_neg_integer: 2,
      validate_ref_size: 2
    ]

  @default_state "queued"
  @default_priority 0
  @max_priority 2
  @default_lease_ms 30_000
  @max_history_hot_max_events 10_000
  @max_history_max_events 1_000_000
  @max_active_ms 31_536_000_000
  @default_max_batch_items 1_000
  @max_batch_items 100_000
  @max_exact_integer 9_007_199_254_740_991
  @query_row_admission_indexed_attributes Enum.map(1..3, fn index ->
                                            String.duplicate("a", 63) <>
                                              Integer.to_string(index)
                                          end)
  @query_row_admission_indexed_state_meta String.duplicate("m", 64)

  def validate_opts(opts, allowed \\ []) do
    cond do
      not Keyword.keyword?(opts) ->
        {:error, "ERR flow opts must be a keyword list"}

      Keyword.has_key?(opts, :return) and not Keyword.get(allowed, :return, false) ->
        {:error, "ERR flow return option is not supported"}

      true ->
        :ok
    end
  end

  def reject_public_value_ref_input(opts, ref_key, value_key) do
    if Keyword.has_key?(opts, ref_key) do
      {:error, "ERR flow #{ref_key} input is not supported; use #{value_key}"}
    else
      :ok
    end
  end

  def validate_id(id) when is_binary(id) and id != "", do: :ok
  def validate_id(_id), do: {:error, "ERR flow id must be a non-empty string"}

  # A Flow's id is part of its state key, history keys, every index entry and
  # reverse row, so each id byte costs about 12 bytes of RAM and 30-60 bytes
  # of LMDB and disk. New Flows take ids up to this size. Flows stored with
  # longer ids keep working, and internal creates (schedule runs) derive their
  # ids from already admitted ones.
  @max_new_id_bytes 256
  # A partition key is stored in the record and in every index entry that
  # leads with it. New Flows take one up to this size; a child may inherit
  # its parent's partition, which already exists.
  @max_new_partition_key_bytes 256

  # Names a Flow keeps in its record, index keys and history. Values already
  # stored keep working; a create, claim or transition that writes a new one
  # is limited.
  @max_type_bytes 128
  @max_state_bytes 64
  @max_worker_bytes 256
  @max_correlation_id_bytes 256
  @max_group_id_bytes 128

  @doc false
  def max_new_id_bytes, do: @max_new_id_bytes

  def validate_new_type(type, opts), do: validate_new_bytes(:type, type, @max_type_bytes, opts)

  def validate_new_state(state, opts),
    do: validate_new_bytes(:state, state, @max_state_bytes, opts)

  def validate_new_worker(worker, opts),
    do: validate_new_bytes(:worker, worker, @max_worker_bytes, opts)

  defp validate_new_bytes(name, value, max_bytes, opts)
       when is_binary(value) and byte_size(value) > max_bytes do
    if Internal.allowed?(opts),
      do: :ok,
      else: {:error, "ERR flow #{name} is longer than #{max_bytes} bytes"}
  end

  defp validate_new_bytes(_name, _value, _max_bytes, _opts), do: :ok

  def validate_new_id(id, opts) do
    with :ok <- validate_id(id) do
      if byte_size(id) > @max_new_id_bytes and not Internal.allowed?(opts),
        do: {:error, "ERR flow id is longer than #{@max_new_id_bytes} bytes"},
        else: :ok
    end
  end

  defp validate_new_partition_key(partition_key, opts, :new_partition)
       when is_binary(partition_key) and byte_size(partition_key) > @max_new_partition_key_bytes do
    if Internal.allowed?(opts),
      do: :ok,
      else:
        {:error, "ERR flow partition_key is longer than #{@max_new_partition_key_bytes} bytes"}
  end

  defp validate_new_partition_key(_partition_key, _opts, _partition), do: :ok

  # Fork lanes (`Ferricstore.Flow.Fork`) are created only by FLOW.FORK; a fork's
  # worker may still spawn children into its fork's partition.
  defp reject_fork_lane(type, _partition_key, opts, :inherited),
    do: Ferricstore.Flow.Fork.reject_reserved(type, nil, opts)

  defp reject_fork_lane(type, partition_key, opts, _partition),
    do: Ferricstore.Flow.Fork.reject_reserved(type, partition_key, opts)

  def validate_state(_name, state) when is_binary(state) and state != "", do: :ok
  def validate_state(name, _state), do: {:error, "ERR flow #{name} must be a non-empty string"}

  def reject_running_state_transition("running"),
    do: {:error, "ERR flow running state is only entered by FLOW.CLAIM_DUE"}

  def reject_running_state_transition(_state), do: :ok

  def validate_lease_token(token) when is_binary(token) and token != "", do: :ok

  def validate_lease_token(_token),
    do: {:error, "ERR flow lease_token must be a non-empty string"}

  def optional_lease_token(opts) do
    case Keyword.get(opts, :lease_token, nil) do
      nil -> {:ok, nil}
      value when is_binary(value) and value != "" -> {:ok, value}
      _ -> {:error, "ERR flow lease_token must be a non-empty string"}
    end
  end

  def validate_key_size(key) do
    if byte_size(key) <= Router.max_key_size() do
      :ok
    else
      {:error, "ERR key too large (max #{Router.max_key_size()} bytes)"}
    end
  end

  def optional_now_ms(opts) do
    case Keyword.fetch(opts, :now_ms) do
      {:ok, value} when is_integer(value) and value >= 0 and value <= @max_exact_integer ->
        {:ok, value}

      {:ok, value} when is_integer(value) and value > @max_exact_integer ->
        {:error, "ERR flow now_ms exceeds maximum #{@max_exact_integer}"}

      {:ok, _value} ->
        {:error, "ERR flow now_ms must be a non-negative integer"}

      :error ->
        {:ok, nil}
    end
  end

  def create_attrs(id, opts, partition \\ :new_partition) do
    with :ok <- validate_opts(opts),
         :ok <- validate_new_id(id, opts),
         :ok <- Internal.reject_reserved_id(id, opts),
         {:ok, type} <- required_binary(opts, :type),
         :ok <- validate_new_type(type, opts),
         :ok <- Internal.reject_reserved_type(type, opts),
         {:ok, state} <- optional_binary(opts, :state, @default_state),
         :ok <- validate_new_state(state, opts),
         :ok <- reject_running_state_transition(state),
         {:ok, parent_flow_id} <- optional_binary_or_nil(opts, :parent_flow_id, nil),
         :ok <- validate_ref_size(:parent_flow_id, parent_flow_id),
         {:ok, root_flow_id} <- optional_binary_or_nil(opts, :root_flow_id, nil),
         :ok <- validate_ref_size(:root_flow_id, root_flow_id),
         root_flow_id = root_flow_id || id,
         {:ok, correlation_id} <- optional_binary_or_nil(opts, :correlation_id, nil),
         :ok <- validate_ref_size(:correlation_id, correlation_id),
         :ok <-
           validate_new_bytes(:correlation_id, correlation_id, @max_correlation_id_bytes, opts),
         {:ok, idempotent} <- optional_boolean(opts, :idempotent, false),
         {:ok, now} <- optional_now_ms(opts),
         {:ok, run_at_ms} <- optional_non_neg_integer(opts, :run_at_ms, now),
         {:ok, retention_ttl_ms} <- optional_retention_ttl_ms(opts),
         {:ok, max_active_ms} <- optional_max_active_ms(opts),
         {:ok, history_hot_max_events} <- optional_history_hot_max_events(opts),
         {:ok, history_max_events} <- optional_history_max_events(opts),
         :ok <- validate_history_event_caps(history_hot_max_events, history_max_events),
         {:ok, priority} <- optional_priority(opts, @default_priority),
         {:ok, partition_key} <- optional_partition_key(opts),
         :ok <- validate_new_partition_key(partition_key, opts, partition),
         :ok <- reject_fork_lane(type, partition_key, opts, partition),
         {:ok, attributes} <- Attributes.from_opts(opts),
         {:ok, state_meta} <- StateMeta.update_from_opts(opts),
         {:ok, schedule_metadata} <- optional_schedule_metadata(opts, type) do
      partition_key_explicit? = not is_nil(partition_key)
      partition_key = partition_key || Ferricstore.Flow.Keys.auto_partition_key(id)

      attrs =
        %{
          id: id,
          type: type,
          state: state,
          partition_key: partition_key
        }
        |> maybe_put_attr(:parent_flow_id, parent_flow_id)
        |> maybe_put_attr(:root_flow_id, if(root_flow_id == id, do: nil, else: root_flow_id))
        |> maybe_put_attr(:correlation_id, correlation_id)
        |> maybe_put_default_attr(:idempotent, idempotent, false)
        |> maybe_put_attr(:retention_ttl_ms, retention_ttl_ms)
        |> maybe_put_attr(:max_active_ms, max_active_ms)
        |> maybe_put_attr(:history_hot_max_events, history_hot_max_events)
        |> maybe_put_attr(:history_max_events, history_max_events)
        |> maybe_put_default_attr(:priority, priority, @default_priority)
        |> maybe_put_default_attr(:partition_key_explicit, partition_key_explicit?, true)
        |> maybe_put_flow_value(opts, :payload)
        |> maybe_put_flow_value_ref(opts, :payload_ref)
        |> maybe_put_named_value_opts(opts)
        |> maybe_put_attr(:attributes, attributes)
        |> maybe_put_attr(:schedule_metadata, schedule_metadata)
        |> maybe_put_state_meta_update_opts(state, state_meta)
        |> maybe_put_attr(:now_ms, now)
        |> maybe_put_attr(:run_at_ms, run_at_ms)

      with :ok <- validate_create_query_row(attrs) do
        {:ok, attrs}
      end
    end
  end

  defp optional_schedule_metadata(opts, type) do
    case Keyword.fetch(opts, :schedule_metadata) do
      :error ->
        {:ok, nil}

      {:ok, metadata} ->
        with true <- Internal.allowed?(opts),
             true <- Internal.reserved_type?(type),
             {:ok, %{} = normalized} <- ScheduleMetadata.normalize(metadata) do
          {:ok, normalized}
        else
          _invalid -> {:error, "ERR flow schedule metadata is reserved for internal use"}
        end
    end
  end

  # A reschedule may lower the history window only for internal callers: a
  # schedule moving to a shorter window (applied at feature level 2).
  defp optional_internal_history_max_events(opts) do
    cond do
      not Keyword.has_key?(opts, :history_max_events) -> {:ok, nil}
      Internal.allowed?(opts) -> optional_history_max_events(opts)
      true -> {:error, "ERR flow history_max_events is set when the flow is created"}
    end
  end

  def start_and_claim_attrs(id, type, initial_state, opts) do
    with :ok <- validate_opts(opts, return: true),
         :ok <- reject_start_and_claim_create_opts(opts),
         :ok <- validate_new_id(id, opts),
         :ok <- Internal.reject_reserved_id(id, opts),
         :ok <- validate_state(:type, type),
         :ok <- validate_new_type(type, opts),
         :ok <- Internal.reject_reserved_type(type, opts),
         :ok <- validate_state(:state, initial_state),
         :ok <- validate_new_state(initial_state, opts),
         :ok <- reject_running_state_transition(initial_state),
         {:ok, worker} <- required_binary(opts, :worker),
         :ok <- validate_new_worker(worker, opts),
         {:ok, lease_ms} <- optional_pos_integer(opts, :lease_ms, @default_lease_ms),
         {:ok, parent_flow_id} <- optional_binary_or_nil(opts, :parent_flow_id, nil),
         :ok <- validate_ref_size(:parent_flow_id, parent_flow_id),
         {:ok, root_flow_id} <- optional_binary_or_nil(opts, :root_flow_id, nil),
         :ok <- validate_ref_size(:root_flow_id, root_flow_id),
         root_flow_id = root_flow_id || id,
         {:ok, correlation_id} <- optional_binary_or_nil(opts, :correlation_id, nil),
         :ok <- validate_ref_size(:correlation_id, correlation_id),
         :ok <-
           validate_new_bytes(:correlation_id, correlation_id, @max_correlation_id_bytes, opts),
         {:ok, now} <- optional_now_ms(opts),
         :ok <- validate_deadline(now, lease_ms, :lease_ms),
         {:ok, retention_ttl_ms} <- optional_retention_ttl_ms(opts),
         {:ok, max_active_ms} <- optional_max_active_ms(opts),
         {:ok, history_hot_max_events} <- optional_history_hot_max_events(opts),
         {:ok, history_max_events} <- optional_history_max_events(opts),
         :ok <- validate_history_event_caps(history_hot_max_events, history_max_events),
         {:ok, priority} <- optional_priority(opts, @default_priority),
         {:ok, partition_key} <- optional_partition_key(opts),
         :ok <- validate_new_partition_key(partition_key, opts, :new_partition),
         :ok <- reject_fork_lane(type, partition_key, opts, :new_partition),
         {:ok, attributes} <- Attributes.from_opts(opts),
         {:ok, state_meta} <- StateMeta.update_from_opts(opts) do
      partition_key_explicit? = not is_nil(partition_key)
      partition_key = partition_key || Ferricstore.Flow.Keys.auto_partition_key(id)

      attrs =
        %{
          id: id,
          type: type,
          state: "running",
          run_state: initial_state,
          worker: worker,
          lease_ms: lease_ms,
          partition_key: partition_key
        }
        |> maybe_put_attr(:parent_flow_id, parent_flow_id)
        |> maybe_put_attr(:root_flow_id, if(root_flow_id == id, do: nil, else: root_flow_id))
        |> maybe_put_attr(:correlation_id, correlation_id)
        |> maybe_put_attr(:retention_ttl_ms, retention_ttl_ms)
        |> maybe_put_attr(:max_active_ms, max_active_ms)
        |> maybe_put_attr(:history_hot_max_events, history_hot_max_events)
        |> maybe_put_attr(:history_max_events, history_max_events)
        |> maybe_put_default_attr(:priority, priority, @default_priority)
        |> maybe_put_default_attr(:partition_key_explicit, partition_key_explicit?, true)
        |> maybe_put_flow_value(opts, :payload)
        |> maybe_put_flow_value_ref(opts, :payload_ref)
        |> maybe_put_named_value_opts(opts)
        |> maybe_put_attr(:attributes, attributes)
        |> maybe_put_state_meta_update_opts(initial_state, state_meta)
        |> maybe_put_attr(:now_ms, now)

      with :ok <- validate_create_query_row(attrs) do
        {:ok, attrs}
      end
    end
  end

  defp reject_start_and_claim_create_opts(opts) do
    cond do
      Keyword.has_key?(opts, :idempotent) ->
        {:error, "ERR flow idempotent start_and_claim is not supported"}

      Keyword.has_key?(opts, :run_at_ms) ->
        {:error, "ERR flow run_at_ms is not supported by start_and_claim"}

      true ->
        :ok
    end
  end

  def create_many_attrs(
        items,
        opts,
        partition_key,
        mismatch_error \\ "ERR flow partition_key mismatch in batch"
      ) do
    base_opts =
      opts
      |> Keyword.delete(:partition_key)
      |> Keyword.delete(:return)

    Enum.reduce_while(items, {:ok, []}, fn item, {:ok, acc} ->
      with {:ok, id, item_opts} <- create_many_item_opts(item),
           {:ok, item_partition_key} <-
             many_item_partition_key(id, partition_key, item_opts, mismatch_error),
           {:ok, attrs} <-
             create_attrs(
               id,
               merge_many_item_opts(base_opts, item_opts, item_partition_key),
               many_item_partition(mismatch_error, partition_key, item_partition_key)
             ) do
        {:cont, {:ok, [attrs | acc]}}
      else
        {:error, _reason} = error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, attrs_list} -> {:ok, Enum.reverse(attrs_list)}
      {:error, _reason} = error -> error
    end
  end

  # Spawned children may stay in the parent's partition, which already exists.
  defp many_item_partition(:allow_override, partition_key, partition_key), do: :inherited

  defp many_item_partition(_mismatch_error, _partition_key, _item_partition_key),
    do: :new_partition

  def spawn_children_attrs(parent_id, children, opts) do
    with :ok <- validate_opts(opts),
         :ok <- validate_id(parent_id),
         :ok <- Internal.reject_reserved_id(parent_id, opts),
         :ok <- validate_children(children),
         :ok <- validate_many_item_count(children),
         {:ok, partition_key} <- required_partition_key(Keyword.get(opts, :partition_key)),
         {:ok, group_id} <- required_binary(opts, :group_id),
         :ok <- validate_new_bytes(:group_id, group_id, @max_group_id_bytes, opts),
         :ok <- validate_child_group_id(group_id),
         {:ok, wait} <- optional_child_policy(opts, :wait, :all, [:all, :any, :none]),
         {:ok, on_child_failed} <-
           optional_child_policy(opts, :on_child_failed, :fail_parent, [
             :fail_parent,
             :ignore
           ]),
         {:ok, on_parent_closed} <-
           optional_child_policy(opts, :on_parent_closed, :cancel_children, [
             :cancel_children,
             :abandon_children
           ]),
         {:ok, exhaust_to} <- exhaust_to_opts(opts),
         :ok <- validate_new_state(exhaust_to["success"], opts),
         :ok <- validate_new_state(exhaust_to["failure"], opts),
         :ok <- reject_running_state_transition(exhaust_to["success"]),
         :ok <- reject_running_state_transition(exhaust_to["failure"]),
         {:ok, from_state} <- optional_binary_or_nil(opts, :from_state, nil),
         {:ok, wait_state} <- optional_binary_or_nil(opts, :wait_state, nil),
         :ok <- validate_new_state(wait_state, opts),
         :ok <- reject_running_state_transition(wait_state),
         {:ok, lease_token} <- optional_lease_token(opts),
         {:ok, fencing_token} <- required_non_neg_integer(opts, :fencing_token),
         {:ok, now} <- optional_now_ms(opts),
         {:ok, child_attrs} <- create_many_attrs(children, opts, partition_key, :allow_override),
         :ok <- validate_unique_create_ids(child_attrs),
         :ok <- validate_no_parent_child_id(parent_id, child_attrs),
         :ok <- validate_key_size(Ferricstore.Flow.Keys.state_key(parent_id, partition_key)) do
      attrs =
        %{
          id: parent_id,
          partition_key: partition_key,
          group_id: group_id,
          wait: wait,
          on_child_failed: on_child_failed,
          on_parent_closed: on_parent_closed,
          exhaust_to: exhaust_to,
          from_state: from_state,
          wait_state: wait_state,
          lease_token: lease_token,
          fencing_token: fencing_token,
          children: child_attrs
        }
        |> maybe_put_attr(:now_ms, now)

      {:ok, attrs}
    end
  end

  def validate_children(children), do: Ferricstore.Flow.ChildPolicy.validate_children(children)

  def validate_no_parent_child_id(parent_id, child_attrs) do
    Ferricstore.Flow.ChildPolicy.validate_no_parent_child_id(parent_id, child_attrs)
  end

  def optional_child_policy(opts, key, default, allowed) do
    Ferricstore.Flow.ChildPolicy.optional_policy(opts, key, default, allowed)
  end

  def exhaust_to_opts(opts) do
    Ferricstore.Flow.ChildPolicy.exhaust_to_opts(opts)
  end

  def create_many_item_opts(item), do: Ferricstore.Flow.ManyItemOpts.create(item)

  def transition_attrs(id, from_state, to_state, opts) do
    with :ok <- validate_opts(opts),
         :ok <- validate_id(id),
         :ok <- Internal.reject_reserved_id(id, opts),
         :ok <- validate_state(:from, from_state),
         :ok <- validate_state(:to, to_state),
         :ok <- validate_new_state(to_state, opts),
         :ok <- reject_running_state_transition(to_state),
         {:ok, lease_token} <- optional_lease_token(opts),
         {:ok, fencing_token} <- required_non_neg_integer(opts, :fencing_token),
         {:ok, partition_key} <- optional_partition_key(opts),
         :ok <- validate_key_size(Ferricstore.Flow.Keys.state_key(id, partition_key)),
         {:ok, now} <- optional_now_ms(opts),
         {:ok, run_at_ms} <- optional_non_neg_integer(opts, :run_at_ms, now),
         {:ok, priority} <- optional_priority_or_nil(opts),
         {:ok, attributes_merge, attributes_delete} <- Attributes.update_from_opts(opts),
         {:ok, state_meta} <- StateMeta.update_from_opts(opts) do
      partition_key_explicit? = not is_nil(partition_key)

      attrs =
        %{
          id: id,
          from_state: from_state,
          to_state: to_state,
          fencing_token: fencing_token,
          partition_key: partition_key
        }
        |> maybe_put_attr(:lease_token, lease_token)
        |> maybe_put_attr(:priority, priority)
        |> maybe_put_default_attr(:partition_key_explicit, partition_key_explicit?, true)
        |> maybe_put_flow_value(opts, :payload)
        |> maybe_put_flow_value_ref(opts, :payload_ref)
        |> maybe_put_named_value_opts(opts)
        |> maybe_put_attribute_update_opts(attributes_merge, attributes_delete)
        |> maybe_put_state_meta_update_opts(to_state, state_meta)
        |> maybe_put_attr(:now_ms, now)
        |> maybe_put_attr(:run_at_ms, run_at_ms)

      {:ok, attrs}
    end
  end

  def step_continue_attrs(id, lease_token, from_state, to_state, opts) do
    with :ok <- validate_opts(opts, return: true),
         :ok <- validate_id(id),
         :ok <- Internal.reject_reserved_id(id, opts),
         :ok <- validate_lease_token(lease_token),
         :ok <- validate_state(:from, from_state),
         :ok <- validate_state(:to, to_state),
         :ok <- validate_new_state(to_state, opts),
         :ok <- reject_running_state_transition(to_state),
         {:ok, fencing_token} <- required_non_neg_integer(opts, :fencing_token),
         {:ok, partition_key} <- optional_partition_key(opts),
         :ok <- validate_key_size(Ferricstore.Flow.Keys.state_key(id, partition_key)),
         {:ok, now} <- optional_now_ms(opts),
         {:ok, lease_ms} <- optional_pos_integer(opts, :lease_ms, @default_lease_ms),
         :ok <- validate_deadline(now, lease_ms, :lease_ms),
         {:ok, worker} <- optional_binary_or_nil(opts, :worker, nil),
         :ok <- validate_new_worker(worker, opts),
         {:ok, attributes_merge, attributes_delete} <- Attributes.update_from_opts(opts),
         {:ok, state_meta} <- StateMeta.update_from_opts(opts) do
      attrs =
        %{
          id: id,
          lease_token: lease_token,
          from_state: from_state,
          to_state: to_state,
          fencing_token: fencing_token,
          lease_ms: lease_ms,
          partition_key: partition_key
        }
        |> maybe_put_attr(:worker, worker)
        |> maybe_put_flow_value(opts, :payload)
        |> maybe_put_flow_value_ref(opts, :payload_ref)
        |> maybe_put_named_value_opts(opts)
        |> maybe_put_attribute_update_opts(attributes_merge, attributes_delete)
        |> maybe_put_state_meta_update_opts(to_state, state_meta)
        |> maybe_put_attr(:now_ms, now)

      {:ok, attrs}
    end
  end

  def retry_attrs(id, lease_token, opts) do
    with :ok <- validate_opts(opts),
         :ok <- reject_public_value_ref_input(opts, :error_ref, :error),
         :ok <- validate_id(id),
         :ok <- Internal.reject_reserved_id(id, opts),
         :ok <- validate_lease_token(lease_token),
         {:ok, fencing_token} <- required_non_neg_integer(opts, :fencing_token),
         {:ok, partition_key} <- optional_partition_key(opts),
         :ok <- validate_key_size(Ferricstore.Flow.Keys.state_key(id, partition_key)),
         {:ok, now} <- optional_now_ms(opts),
         {:ok, run_at_ms} <- optional_non_neg_integer_or_nil(opts, :run_at_ms),
         {:ok, retry_policy} <- optional_retry_policy(opts),
         {:ok, attributes_merge, attributes_delete} <- Attributes.update_from_opts(opts),
         {:ok, state_meta} <- StateMeta.update_from_opts(opts) do
      attrs =
        %{
          id: id,
          lease_token: lease_token,
          fencing_token: fencing_token,
          partition_key: partition_key
        }
        |> maybe_put_flow_value(opts, :payload)
        |> maybe_put_flow_value(opts, :error)
        |> maybe_put_attribute_update_opts(attributes_merge, attributes_delete)
        |> maybe_put_state_meta_update_opts(nil, state_meta)
        |> maybe_put_attr(:now_ms, now)
        |> maybe_put_attr(:run_at_ms, run_at_ms)
        |> maybe_put_attr(:retry_policy, retry_policy)

      {:ok, attrs}
    end
  end

  def reschedule_attrs(id, lease_token, opts) do
    with :ok <- validate_opts(opts),
         :ok <- validate_id(id),
         :ok <- Internal.reject_reserved_id(id, opts),
         :ok <- validate_lease_token(lease_token),
         {:ok, state} <- required_binary(opts, :state),
         :ok <- validate_new_state(state, opts),
         :ok <- reject_running_state_transition(state),
         {:ok, fencing_token} <- required_non_neg_integer(opts, :fencing_token),
         {:ok, partition_key} <- optional_partition_key(opts),
         :ok <- validate_key_size(Ferricstore.Flow.Keys.state_key(id, partition_key)),
         {:ok, now} <- optional_now_ms(opts),
         {:ok, run_at_ms} <- optional_non_neg_integer(opts, :run_at_ms, nil),
         {:ok, priority} <- optional_priority_or_nil(opts),
         {:ok, attributes_merge, attributes_delete} <- Attributes.update_from_opts(opts),
         {:ok, state_meta} <- StateMeta.update_from_opts(opts),
         {:ok, history_max_events} <- optional_internal_history_max_events(opts) do
      partition_key_explicit? = not is_nil(partition_key)

      attrs =
        %{
          id: id,
          lease_token: lease_token,
          state: state,
          fencing_token: fencing_token,
          partition_key: partition_key,
          run_at_ms: run_at_ms
        }
        |> maybe_put_attr(:priority, priority)
        |> maybe_put_attr(:history_max_events, history_max_events)
        |> maybe_put_default_attr(:partition_key_explicit, partition_key_explicit?, true)
        |> maybe_put_flow_value(opts, :payload)
        |> maybe_put_flow_value_ref(opts, :payload_ref)
        |> maybe_put_named_value_opts(opts)
        |> maybe_put_attribute_update_opts(attributes_merge, attributes_delete)
        |> maybe_put_state_meta_update_opts(state, state_meta)
        |> maybe_put_attr(:now_ms, now)

      {:ok, attrs}
    end
  end

  def complete_attrs(id, lease_token, opts) do
    with :ok <- validate_opts(opts),
         :ok <- reject_public_value_ref_input(opts, :result_ref, :result),
         :ok <- validate_id(id),
         :ok <- Internal.reject_reserved_id(id, opts),
         :ok <- validate_lease_token(lease_token),
         {:ok, fencing_token} <- required_non_neg_integer(opts, :fencing_token),
         {:ok, partition_key} <- optional_partition_key(opts),
         :ok <- validate_key_size(Ferricstore.Flow.Keys.state_key(id, partition_key)),
         {:ok, now} <- optional_now_ms(opts),
         {:ok, ttl_ms} <- optional_pos_integer_or_nil(opts, :ttl_ms),
         :ok <- validate_deadline(now, ttl_ms, :ttl_ms),
         {:ok, attributes_merge, attributes_delete} <- Attributes.update_from_opts(opts),
         {:ok, state_meta} <- StateMeta.update_from_opts(opts) do
      attrs =
        %{
          id: id,
          lease_token: lease_token,
          fencing_token: fencing_token,
          partition_key: partition_key
        }
        |> maybe_put_attr(:ttl_ms, ttl_ms)
        |> maybe_put_flow_value(opts, :payload)
        |> maybe_put_flow_value(opts, :result)
        |> maybe_put_named_value_opts(opts)
        |> maybe_put_attribute_update_opts(attributes_merge, attributes_delete)
        |> maybe_put_state_meta_update_opts("completed", state_meta)
        |> maybe_put_attr(:now_ms, now)

      {:ok, attrs}
    end
  end

  def extend_lease_attrs(id, lease_token, opts) do
    with :ok <- validate_opts(opts),
         :ok <- validate_id(id),
         :ok <- Internal.reject_reserved_id(id, opts),
         :ok <- validate_lease_token(lease_token),
         {:ok, fencing_token} <- required_non_neg_integer(opts, :fencing_token),
         {:ok, partition_key} <- optional_partition_key(opts),
         :ok <- validate_key_size(Ferricstore.Flow.Keys.state_key(id, partition_key)),
         {:ok, now} <- optional_now_ms(opts),
         {:ok, lease_ms} <- optional_pos_integer(opts, :lease_ms, @default_lease_ms),
         :ok <- validate_deadline(now, lease_ms, :lease_ms) do
      attrs =
        %{
          id: id,
          lease_token: lease_token,
          fencing_token: fencing_token,
          lease_ms: lease_ms,
          partition_key: partition_key
        }
        |> maybe_put_attr(:now_ms, now)

      {:ok, attrs}
    end
  end

  def complete_many_attrs(items, opts, partition_key) do
    base_opts =
      opts
      |> Keyword.delete(:partition_key)
      |> Keyword.delete(:return)

    Enum.reduce_while(items, {:ok, []}, fn item, {:ok, acc} ->
      with {:ok, id, lease_token, item_opts} <- complete_many_item_opts(item),
           {:ok, item_partition_key} <- many_item_partition_key(id, partition_key, item_opts),
           {:ok, attrs} <-
             complete_attrs(
               id,
               lease_token,
               merge_many_item_opts(base_opts, item_opts, item_partition_key)
             ) do
        {:cont, {:ok, [attrs | acc]}}
      else
        {:error, _reason} = error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, attrs_list} -> {:ok, Enum.reverse(attrs_list)}
      {:error, _reason} = error -> error
    end
  end

  def fail_attrs(id, lease_token, opts) do
    with :ok <- validate_opts(opts),
         :ok <- reject_public_value_ref_input(opts, :error_ref, :error),
         :ok <- validate_id(id),
         :ok <- Internal.reject_reserved_id(id, opts),
         :ok <- validate_lease_token(lease_token),
         {:ok, fencing_token} <- required_non_neg_integer(opts, :fencing_token),
         {:ok, partition_key} <- optional_partition_key(opts),
         :ok <- validate_key_size(Ferricstore.Flow.Keys.state_key(id, partition_key)),
         {:ok, now} <- optional_now_ms(opts),
         {:ok, ttl_ms} <- optional_pos_integer_or_nil(opts, :ttl_ms),
         :ok <- validate_deadline(now, ttl_ms, :ttl_ms),
         {:ok, attributes_merge, attributes_delete} <- Attributes.update_from_opts(opts),
         {:ok, state_meta} <- StateMeta.update_from_opts(opts) do
      attrs =
        %{
          id: id,
          lease_token: lease_token,
          fencing_token: fencing_token,
          partition_key: partition_key
        }
        |> maybe_put_attr(:ttl_ms, ttl_ms)
        |> maybe_put_flow_value(opts, :payload)
        |> maybe_put_flow_value(opts, :error)
        |> maybe_put_named_value_opts(opts)
        |> maybe_put_attribute_update_opts(attributes_merge, attributes_delete)
        |> maybe_put_state_meta_update_opts("failed", state_meta)
        |> maybe_put_attr(:now_ms, now)

      {:ok, attrs}
    end
  end

  def cancel_attrs(id, opts) do
    with :ok <- validate_opts(opts),
         :ok <- reject_external_ref_input(opts, :reason_ref, :reason),
         :ok <- validate_id(id),
         :ok <- Internal.reject_reserved_id(id, opts),
         {:ok, lease_token} <- optional_lease_token(opts),
         {:ok, fencing_token} <- required_non_neg_integer(opts, :fencing_token),
         {:ok, expected_version} <- optional_non_neg_integer_or_nil(opts, :expected_version),
         {:ok, expect_state} <- optional_binary_or_nil(opts, :expect_state, nil),
         {:ok, partition_key} <- optional_partition_key(opts),
         :ok <- validate_key_size(Ferricstore.Flow.Keys.state_key(id, partition_key)),
         {:ok, now} <- optional_now_ms(opts),
         {:ok, ttl_ms} <- optional_pos_integer_or_nil(opts, :ttl_ms),
         :ok <- validate_deadline(now, ttl_ms, :ttl_ms),
         :ok <- validate_cancel_reason_source(opts),
         {:ok, attributes_merge, attributes_delete} <- Attributes.update_from_opts(opts),
         {:ok, state_meta} <- StateMeta.update_from_opts(opts) do
      attrs =
        %{
          id: id,
          fencing_token: fencing_token,
          expected_version: expected_version,
          expect_state: expect_state,
          partition_key: partition_key
        }
        |> maybe_put_attr(:lease_token, lease_token)
        |> maybe_put_attr(:ttl_ms, ttl_ms)
        |> maybe_put_cancel_reason(opts)
        |> maybe_put_named_value_opts(opts)
        |> maybe_put_attribute_update_opts(attributes_merge, attributes_delete)
        |> maybe_put_state_meta_update_opts("cancelled", state_meta)
        |> maybe_put_attr(:now_ms, now)

      {:ok, attrs}
    end
  end

  def validate_cancel_reason_source(opts) do
    if Keyword.has_key?(opts, :reason) and Keyword.has_key?(opts, :reason_ref) do
      {:error, "ERR flow reason and reason_ref are mutually exclusive"}
    else
      :ok
    end
  end

  def reject_external_ref_input(opts, ref_key, replacement_key) do
    if Keyword.has_key?(opts, ref_key) do
      {:error, "ERR flow #{ref_key} input is not supported; use #{replacement_key}"}
    else
      :ok
    end
  end

  def maybe_put_cancel_reason(attrs, opts) do
    if Keyword.has_key?(opts, :reason) do
      Map.put(attrs, :error, Keyword.fetch!(opts, :reason))
    else
      attrs
    end
  end

  def rewind_attrs(id, opts) do
    with :ok <- validate_opts(opts),
         :ok <- reject_external_ref_input(opts, :reason_ref, :reason),
         :ok <- validate_id(id),
         :ok <- Internal.reject_reserved_id(id, opts),
         {:ok, to_event} <- required_binary(opts, :to_event),
         {:ok, expected_version} <- optional_non_neg_integer_or_nil(opts, :expected_version),
         {:ok, expect_state} <- optional_binary_or_nil(opts, :expect_state, nil),
         {:ok, run_at_ms} <- optional_non_neg_integer_or_nil(opts, :run_at_ms),
         {:ok, now} <- optional_now_ms(opts),
         {:ok, partition_key} <- optional_partition_key(opts),
         :ok <- validate_key_size(Ferricstore.Flow.Keys.state_key(id, partition_key)),
         :ok <- validate_key_size(Ferricstore.Flow.Keys.history_key(id, partition_key)) do
      attrs =
        %{
          id: id,
          to_event: to_event,
          expected_version: expected_version,
          expect_state: expect_state,
          run_at_ms: run_at_ms,
          reason_ref: nil,
          partition_key: partition_key
        }
        |> maybe_put_cancel_reason(opts)
        |> maybe_put_attr(:now_ms, now)

      {:ok, attrs}
    end
  end

  def required_binary(opts, key) do
    case Keyword.fetch(opts, key) do
      {:ok, value} when is_binary(value) and value != "" -> {:ok, value}
      {:ok, _} -> {:error, "ERR flow #{key} must be a non-empty string"}
      :error -> {:error, "ERR flow #{key} is required"}
    end
  end

  defp validate_child_group_id("__" <> _suffix), do: {:error, "ERR flow group_id is reserved"}
  defp validate_child_group_id(_group_id), do: :ok

  def optional_binary(opts, key, default) do
    case Keyword.get(opts, key, default) do
      value when is_binary(value) and value != "" -> {:ok, value}
      _ -> {:error, "ERR flow #{key} must be a non-empty string"}
    end
  end

  def optional_binary_or_nil(opts, key, default) do
    case Keyword.get(opts, key, default) do
      nil -> {:ok, nil}
      value when is_binary(value) -> {:ok, value}
      _ -> {:error, "ERR flow #{key} must be a string"}
    end
  end

  def optional_boolean(opts, key, default) do
    case Keyword.get(opts, key, default) do
      value when is_boolean(value) -> {:ok, value}
      _ -> {:error, "ERR flow #{key} must be a boolean"}
    end
  end

  def optional_non_neg_integer(opts, key, default) do
    case Keyword.fetch(opts, key) do
      {:ok, value} when is_integer(value) and value >= 0 and value <= @max_exact_integer ->
        {:ok, value}

      {:ok, value} when is_integer(value) and value > @max_exact_integer ->
        {:error, "ERR flow #{key} exceeds maximum #{@max_exact_integer}"}

      {:ok, _} ->
        {:error, "ERR flow #{key} must be a non-negative integer"}

      :error
      when is_integer(default) and default >= 0 and default <= @max_exact_integer ->
        {:ok, default}

      :error when is_nil(default) ->
        {:ok, nil}

      :error ->
        {:error, "ERR flow #{key} must be a non-negative integer"}
    end
  end

  def maybe_put_attr(attrs, _key, nil), do: attrs
  def maybe_put_attr(attrs, key, value), do: Map.put(attrs, key, value)

  def maybe_put_default_attr(attrs, _key, value, value), do: attrs
  def maybe_put_default_attr(attrs, key, value, _default), do: Map.put(attrs, key, value)

  def fail_many_attrs(items, opts, partition_key) do
    base_opts =
      opts
      |> Keyword.delete(:partition_key)
      |> Keyword.delete(:return)

    Enum.reduce_while(items, {:ok, []}, fn item, {:ok, acc} ->
      with {:ok, id, lease_token, item_opts} <- fail_many_item_opts(item),
           {:ok, item_partition_key} <- many_item_partition_key(id, partition_key, item_opts),
           {:ok, attrs} <-
             fail_attrs(
               id,
               lease_token,
               merge_many_item_opts(base_opts, item_opts, item_partition_key)
             ) do
        {:cont, {:ok, [attrs | acc]}}
      else
        {:error, _reason} = error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, attrs_list} -> {:ok, Enum.reverse(attrs_list)}
      {:error, _reason} = error -> error
    end
  end

  def cancel_many_attrs(items, opts, partition_key) do
    base_opts =
      opts
      |> Keyword.delete(:partition_key)
      |> Keyword.delete(:return)

    Enum.reduce_while(items, {:ok, []}, fn item, {:ok, acc} ->
      with {:ok, id, item_opts} <- cancel_many_item_opts(item),
           {:ok, item_partition_key} <- many_item_partition_key(id, partition_key, item_opts),
           {:ok, attrs} <-
             cancel_attrs(id, merge_many_item_opts(base_opts, item_opts, item_partition_key)) do
        {:cont, {:ok, [attrs | acc]}}
      else
        {:error, _reason} = error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, attrs_list} -> {:ok, Enum.reverse(attrs_list)}
      {:error, _reason} = error -> error
    end
  end

  def retry_many_attrs(items, opts, partition_key) do
    base_opts =
      opts
      |> Keyword.delete(:partition_key)
      |> Keyword.delete(:return)

    Enum.reduce_while(items, {:ok, []}, fn item, {:ok, acc} ->
      with {:ok, id, lease_token, item_opts} <- retry_many_item_opts(item),
           {:ok, item_partition_key} <- many_item_partition_key(id, partition_key, item_opts),
           {:ok, attrs} <-
             retry_attrs(
               id,
               lease_token,
               merge_many_item_opts(base_opts, item_opts, item_partition_key)
             ) do
        {:cont, {:ok, [attrs | acc]}}
      else
        {:error, _reason} = error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, attrs_list} -> {:ok, Enum.reverse(attrs_list)}
      {:error, _reason} = error -> error
    end
  end

  def complete_many_item_opts(item), do: Ferricstore.Flow.ManyItemOpts.complete(item)

  def retry_many_item_opts(item), do: Ferricstore.Flow.ManyItemOpts.retry(item)

  def fail_many_item_opts(item), do: Ferricstore.Flow.ManyItemOpts.fail(item)

  def cancel_many_item_opts(item), do: Ferricstore.Flow.ManyItemOpts.cancel(item)

  def transition_many_attrs(items, opts, partition_key, from_state, to_state) do
    base_opts =
      opts
      |> Keyword.delete(:partition_key)
      |> Keyword.delete(:return)

    Enum.reduce_while(items, {:ok, []}, fn item, {:ok, acc} ->
      with {:ok, id, item_opts} <- transition_many_item_opts(item),
           {:ok, item_partition_key} <- many_item_partition_key(id, partition_key, item_opts),
           {:ok, attrs} <-
             transition_attrs(
               id,
               from_state,
               to_state,
               merge_many_item_opts(base_opts, item_opts, item_partition_key)
             ) do
        {:cont, {:ok, [attrs | acc]}}
      else
        {:error, _reason} = error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, attrs_list} -> {:ok, Enum.reverse(attrs_list)}
      {:error, _reason} = error -> error
    end
  end

  def transition_many_item_opts(item), do: Ferricstore.Flow.ManyItemOpts.transition(item)

  def merge_many_item_opts(base_opts, item_opts, partition_key),
    do: Ferricstore.Flow.ManyItemOpts.merge(base_opts, item_opts, partition_key)

  def many_item_partition_key(
        id,
        partition_key,
        item_opts,
        mismatch_error \\ "ERR flow partition_key mismatch in batch"
      )

  def many_item_partition_key(id, nil, item_opts, _mismatch_error) do
    case optional_partition_key(partition_key: Keyword.get(item_opts, :partition_key)) do
      {:ok, nil} when is_binary(id) -> {:ok, Ferricstore.Flow.Keys.auto_partition_key(id)}
      other -> other
    end
  end

  def many_item_partition_key(_id, partition_key, item_opts, :allow_override)
      when is_binary(partition_key) do
    item_opts
    |> Keyword.get(:partition_key, partition_key)
    |> required_partition_key()
  end

  def many_item_partition_key(_id, partition_key, item_opts, mismatch_error)
      when is_binary(partition_key) do
    case Keyword.fetch(item_opts, :partition_key) do
      {:ok, item_partition_key} ->
        case required_partition_key(item_partition_key) do
          {:ok, ^partition_key} -> {:ok, partition_key}
          {:ok, _other} -> {:error, mismatch_error}
          {:error, _reason} = error -> error
        end

      :error ->
        {:ok, partition_key}
    end
  end

  def validate_create_many_items([_ | _] = items), do: validate_many_item_count(items)
  def validate_create_many_items(_items), do: {:error, "ERR flow items must be a non-empty list"}

  def validate_transition_many_items([_ | _] = items), do: validate_many_item_count(items)

  def validate_transition_many_items(_items),
    do: {:error, "ERR flow items must be a non-empty list"}

  def validate_complete_many_items([_ | _] = items), do: validate_many_item_count(items)

  def validate_complete_many_items(_items),
    do: {:error, "ERR flow items must be a non-empty list"}

  def validate_retry_many_items([_ | _] = items), do: validate_many_item_count(items)

  def validate_retry_many_items(_items),
    do: {:error, "ERR flow items must be a non-empty list"}

  def validate_fail_many_items([_ | _] = items), do: validate_many_item_count(items)

  def validate_fail_many_items(_items),
    do: {:error, "ERR flow items must be a non-empty list"}

  def validate_cancel_many_items([_ | _] = items), do: validate_many_item_count(items)

  def validate_cancel_many_items(_items),
    do: {:error, "ERR flow items must be a non-empty list"}

  def validate_many_item_count(items) do
    max = flow_max_batch_items()

    if length(items) <= max do
      :ok
    else
      {:error, "ERR flow batch item count exceeds maximum #{max}"}
    end
  end

  def flow_max_batch_items do
    case Application.get_env(:ferricstore, :flow_max_batch_items, @default_max_batch_items) do
      value when is_integer(value) and value > 0 -> min(value, @max_batch_items)
      _ -> @default_max_batch_items
    end
  end

  def validate_unique_create_ids(_attrs_list, true), do: :ok
  def validate_unique_create_ids(attrs_list, false), do: validate_unique_create_ids(attrs_list)

  def validate_unique_transition_ids(_attrs_list, true), do: :ok

  def validate_unique_transition_ids(attrs_list, false),
    do: validate_unique_transition_ids(attrs_list)

  def validate_unique_create_ids(attrs_list) do
    {_seen, result} =
      Enum.reduce_while(attrs_list, {MapSet.new(), :ok}, fn %{id: id}, {seen, :ok} ->
        if MapSet.member?(seen, id) do
          {:halt, {seen, {:error, "ERR flow duplicate id in batch"}}}
        else
          {:cont, {MapSet.put(seen, id), :ok}}
        end
      end)

    result
  end

  def validate_unique_transition_ids(attrs_list) do
    {_seen, result} =
      Enum.reduce_while(attrs_list, {MapSet.new(), :ok}, fn %{id: id}, {seen, :ok} ->
        if MapSet.member?(seen, id) do
          {:halt, {seen, {:error, "ERR flow duplicate id in batch"}}}
        else
          {:cont, {MapSet.put(seen, id), :ok}}
        end
      end)

    result
  end

  def optional_non_neg_integer_or_nil(opts, key) do
    case Keyword.get(opts, key, nil) do
      nil ->
        {:ok, nil}

      value when is_integer(value) and value >= 0 and value <= @max_exact_integer ->
        {:ok, value}

      value when is_integer(value) and value > @max_exact_integer ->
        {:error, "ERR flow #{key} exceeds maximum #{@max_exact_integer}"}

      _ ->
        {:error, "ERR flow #{key} must be a non-negative integer"}
    end
  end

  def optional_pos_integer_or_nil(opts, key) do
    case Keyword.get(opts, key, nil) do
      nil ->
        {:ok, nil}

      value when is_integer(value) and value > 0 and value <= @max_exact_integer ->
        {:ok, value}

      value when is_integer(value) and value > @max_exact_integer ->
        {:error, "ERR flow #{key} exceeds maximum #{@max_exact_integer}"}

      _ ->
        {:error, "ERR flow #{key} must be a positive integer"}
    end
  end

  def optional_retry_policy(opts) do
    if Keyword.has_key?(opts, :retry) do
      opts
      |> Keyword.get(:retry)
      |> RetryPolicy.normalize_override()
    else
      {:ok, nil}
    end
  end

  def optional_retention_ttl_ms(opts) do
    cond do
      Keyword.has_key?(opts, :ttl_ms) ->
        {:error, "ERR flow ttl_ms was renamed to retention_ttl_ms"}

      Keyword.has_key?(opts, :retention_ttl_ms) ->
        case Keyword.get(opts, :retention_ttl_ms) do
          value when is_integer(value) and value > 0 ->
            {:ok, value}

          _ ->
            {:error, "ERR flow retention_ttl_ms must be a positive integer"}
        end

      true ->
        {:ok, nil}
    end
  end

  def optional_max_active_ms(opts) do
    if Keyword.has_key?(opts, :max_active_ms) do
      case Keyword.get(opts, :max_active_ms) do
        value when is_integer(value) and value > 0 and value <= @max_active_ms ->
          {:ok, value}

        value when value in [nil, :infinity, "infinity", "INFINITY"] ->
          {:ok, :infinity}

        _ ->
          {:error, "ERR flow max_active_ms must be between 1 and #{@max_active_ms} or infinity"}
      end
    else
      {:ok, nil}
    end
  end

  def optional_history_hot_max_events(opts) do
    if Keyword.has_key?(opts, :history_hot_max_events) do
      case Keyword.get(opts, :history_hot_max_events) do
        value when is_integer(value) and value >= 0 ->
          max = flow_max_history_hot_max_events()

          if value <= max do
            {:ok, value}
          else
            {:error, "ERR flow history_hot_max_events exceeds maximum #{max}"}
          end

        _ ->
          {:error, "ERR flow history_hot_max_events must be a non-negative integer"}
      end
    else
      {:ok, nil}
    end
  end

  def optional_history_max_events(opts) do
    if Keyword.has_key?(opts, :history_max_events) do
      case Keyword.get(opts, :history_max_events) do
        value when is_integer(value) and value > 0 ->
          max = flow_max_history_max_events()

          if value <= max do
            {:ok, value}
          else
            {:error, "ERR flow history_max_events exceeds maximum #{max}"}
          end

        _ ->
          {:error, "ERR flow history_max_events must be a positive integer"}
      end
    else
      {:ok, nil}
    end
  end

  def validate_history_event_caps(nil, _history_max_events), do: :ok
  def validate_history_event_caps(_history_hot_max_events, nil), do: :ok

  def validate_history_event_caps(history_hot_max_events, history_max_events)
      when is_integer(history_hot_max_events) and is_integer(history_max_events) do
    if history_max_events >= history_hot_max_events do
      :ok
    else
      {:error,
       "ERR flow history_max_events must be greater than or equal to history_hot_max_events"}
    end
  end

  def flow_max_history_hot_max_events do
    case Application.get_env(
           :ferricstore,
           :flow_max_history_hot_max_events,
           @max_history_hot_max_events
         ) do
      value when is_integer(value) and value > 0 -> value
      _ -> @max_history_hot_max_events
    end
  end

  def flow_max_history_max_events do
    case Application.get_env(
           :ferricstore,
           :flow_max_history_max_events,
           @max_history_max_events
         ) do
      value when is_integer(value) and value > 0 -> min(value, @max_history_max_events)
      _ -> @max_history_max_events
    end
  end

  def optional_priority(opts, default) do
    case Keyword.get(opts, :priority, default) do
      value when is_integer(value) and value >= 0 and value <= @max_priority -> {:ok, value}
      _ -> {:error, "ERR flow priority must be between 0 and #{@max_priority}"}
    end
  end

  def optional_priority_or_nil(opts) do
    case Keyword.get(opts, :priority, nil) do
      nil -> {:ok, nil}
      value when is_integer(value) and value >= 0 and value <= @max_priority -> {:ok, value}
      _ -> {:error, "ERR flow priority must be between 0 and #{@max_priority}"}
    end
  end

  def optional_pos_integer(opts, key, default) do
    case Keyword.get(opts, key, default) do
      value when is_integer(value) and value > 0 and value <= @max_exact_integer ->
        {:ok, value}

      value when is_integer(value) and value > @max_exact_integer ->
        {:error, "ERR flow #{key} exceeds maximum #{@max_exact_integer}"}

      _ ->
        {:error, "ERR flow #{key} must be a positive integer"}
    end
  end

  defp validate_deadline(_now_ms, nil, _key), do: :ok
  defp validate_deadline(nil, _duration_ms, _key), do: :ok

  defp validate_deadline(now_ms, duration_ms, _key)
       when now_ms <= @max_exact_integer - duration_ms,
       do: :ok

  defp validate_deadline(_now_ms, _duration_ms, key),
    do: {:error, "ERR flow #{key} deadline exceeds maximum #{@max_exact_integer}"}

  def optional_partition_key(opts) do
    case Keyword.get(opts, :partition_key, nil) do
      nil -> {:ok, nil}
      :global -> {:ok, nil}
      value when is_binary(value) and value != "" -> {:ok, value}
      _ -> {:error, "ERR flow partition_key must be a non-empty string or :global"}
    end
  end

  def required_partition_key(partition_key) do
    case optional_partition_key(partition_key: partition_key) do
      {:ok, nil} -> {:error, "ERR flow partition_key is required"}
      {:ok, value} -> {:ok, value}
      {:error, _reason} = error -> error
    end
  end

  def maybe_put_flow_value(attrs, opts, key) do
    if Keyword.has_key?(opts, key) do
      Map.put(attrs, key, Keyword.fetch!(opts, key))
    else
      attrs
    end
  end

  def maybe_put_flow_value_ref(attrs, opts, key) do
    if Keyword.has_key?(opts, key) do
      Map.put(attrs, key, Keyword.fetch!(opts, key))
    else
      attrs
    end
  end

  def maybe_put_named_value_opts(attrs, opts) do
    attrs
    |> maybe_put_flow_value_ref(opts, :values)
    |> maybe_put_flow_value_ref(opts, :value_refs)
    |> maybe_put_flow_value_ref(opts, :drop_values)
    |> maybe_put_flow_value_ref(opts, :override_values)
  end

  def maybe_put_attribute_update_opts(attrs, merge, delete) do
    attrs
    |> maybe_put_attr(:attributes_merge, merge)
    |> maybe_put_attr(:attributes_delete, delete)
  end

  def maybe_put_state_meta_update_opts(attrs, _state, meta) when meta in [nil, %{}], do: attrs

  def maybe_put_state_meta_update_opts(attrs, state, meta) do
    attrs
    |> maybe_put_attr(:state_meta_state, state)
    |> maybe_put_attr(:state_meta_update, meta)
  end

  defp validate_create_query_row(%{id: id, partition_key: partition_key} = attrs) do
    now_ms = Map.get(attrs, :now_ms, 0) || 0

    record =
      %{
        id: id,
        type: Map.get(attrs, :type),
        state: Map.get(attrs, :state),
        version: 1,
        priority: Map.get(attrs, :priority, @default_priority),
        partition_key: partition_key,
        created_at_ms: now_ms,
        updated_at_ms: now_ms,
        next_run_at_ms: Map.get(attrs, :run_at_ms, now_ms),
        lease_deadline_ms: 0,
        attempts: 0,
        run_state: Map.get(attrs, :run_state),
        max_active_ms: RetryPolicy.resolve_max_active_ms(%{}, Map.get(attrs, :max_active_ms)),
        state_enter_seq: 0,
        history_max_events: 0,
        history_hot_max_events: 0,
        parent_flow_id: Map.get(attrs, :parent_flow_id),
        root_flow_id: Map.get(attrs, :root_flow_id) || id,
        correlation_id: Map.get(attrs, :correlation_id)
      }
      |> maybe_put_attr(:attributes, Map.get(attrs, :attributes))
      |> maybe_put_create_state_meta(attrs)
      |> reserve_create_projection_config()

    state_key = Keys.state_key(id, partition_key)

    with :ok <- validate_key_size(state_key) do
      QueryRowCodec.validate_record(state_key, record)
    end
  end

  defp validate_create_query_row(_attrs), do: {:error, "ERR invalid flow query metadata"}

  defp maybe_put_create_state_meta(record, %{state_meta_update: update} = attrs)
       when is_map(update) and map_size(update) > 0 do
    state =
      Map.get(attrs, :state_meta_state) || Map.get(attrs, :run_state) || Map.get(attrs, :state)

    Map.put(record, :state_meta, %{state => update})
  end

  defp maybe_put_create_state_meta(record, _attrs), do: record

  defp reserve_create_projection_config(record) do
    record
    |> maybe_reserve_attribute_projection_config()
    |> maybe_reserve_state_meta_projection_config()
  end

  defp maybe_reserve_attribute_projection_config(%{attributes: attributes} = record)
       when is_map(attributes) and map_size(attributes) > 0,
       do: Map.put(record, :indexed_attributes, @query_row_admission_indexed_attributes)

  defp maybe_reserve_attribute_projection_config(record), do: record

  defp maybe_reserve_state_meta_projection_config(%{state_meta: state_meta} = record)
       when is_map(state_meta) and map_size(state_meta) > 0,
       do: Map.put(record, :indexed_state_meta, @query_row_admission_indexed_state_meta)

  defp maybe_reserve_state_meta_projection_config(record), do: record
end
