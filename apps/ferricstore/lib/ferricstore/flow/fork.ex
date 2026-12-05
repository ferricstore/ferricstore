defmodule Ferricstore.Flow.Fork do
  @moduledoc """
  FLOW.FORK: copies a Flow as it stood at one of its history events into new
  runs, leaving the source untouched.

  A fork is an ordinary Flow, created through the create path, so no replicated
  command changes and no feature level is needed:

    * its type is `<type>#fork:<group>:<arm>`, so claims, stats and lists of the
      source type never see it; a claim with `fork_group:` and `fork_arm:` claims
      that arm by rewriting its type and partition (`claim_opts/2`);
    * it lives in the group's partition, `__flow_fork__:<group>`, and its
      correlation id is the group, so one index read lists a group's runs;
    * it starts in the event's state with the event's priority, payload, named
      values, attributes and the state's metadata, attempts at zero and no
      lease, plus the attributes `fork.source`, `fork.event` and `fork.arm`;
    * the payload and named values are copied, so the source's retention never
      reaches a fork, and a fork's retention never touches the source;
    * the source type's policy is copied to the fork type before the first fork;
    * `ttl_ms` (default seven days) bounds both the fork's active life
      (`max_active_ms`) and how long it is kept once terminal.

  Fork ids are `<source id>~<group>~<arm>~<index>`. The creates are idempotent,
  so retrying a fork creates nothing new, and a larger count adds the missing
  indexes. A fork of a different event to the same ids is refused.

  Children a fork's worker creates are ordinary Flows: a worker running forks
  must create them in the fork's lane, and must keep its side effects out of
  the live system.
  """

  alias Ferricstore.Flow
  alias Ferricstore.Flow.{Codec, HistoryEvent, Internal, Keys, MutationAttrs, Policy}
  alias Ferricstore.Flow.{RewindTarget, ScopeBinding, StateMeta, ValueStore}
  alias Ferricstore.Store.Router

  @partition_prefix "__flow_fork__:"
  @type_marker "#fork:"
  @max_group_bytes 64
  @max_arm_bytes 32
  @max_count 100
  @max_group_runs 1_000
  @default_ttl_ms 7 * 24 * 60 * 60 * 1_000
  @max_ttl_ms 365 * 24 * 60 * 60 * 1_000
  @terminal_states ~w(completed failed cancelled)
  @fork_attributes ~w(fork.source fork.event fork.arm)

  @doc "The partition every run of fork group `group` lives in."
  @spec partition_key(binary()) :: binary()
  def partition_key(group) when is_binary(group), do: @partition_prefix <> group

  @doc "Whether `partition_key` is a fork group's partition."
  @spec partition_key?(term()) :: boolean()
  def partition_key?(@partition_prefix <> _group), do: true
  def partition_key?(_partition_key), do: false

  @doc "The type of the forks of `type` in `group`'s `arm`."
  @spec fork_type(binary(), binary(), binary()) :: binary()
  def fork_type(type, group, arm), do: type <> @type_marker <> group <> ":" <> arm

  @doc "Whether `type` names a fork lane (`<type>#fork:<group>:<arm>`)."
  @spec fork_type?(term()) :: boolean()
  def fork_type?(type) when is_binary(type), do: match?({:ok, _parts}, parse_type(type))
  def fork_type?(_type), do: false

  @doc """
  Creates `count` forks of Flow `id` as it stood at history event `to_event`.

  Options: `:to_event`, `:group`, `:arm` (required), `:count` (1..#{@max_count},
  default 1), `:partition_key` of the source, `:expected_version` of the
  source, `:run_at_ms`, `:ttl_ms`, `:attributes` merged over the event's and
  `:now_ms`.
  """
  @spec fork(map(), binary(), keyword()) :: {:ok, map()} | {:error, binary()}
  def fork(ctx, id, opts) when is_binary(id) and is_list(opts) do
    with :ok <- MutationAttrs.validate_opts(opts),
         :ok <- MutationAttrs.validate_id(id),
         {:ok, event_id} <- MutationAttrs.required_binary(opts, :to_event),
         {:ok, group} <- name(opts, :group, @max_group_bytes),
         {:ok, arm} <- name(opts, :arm, @max_arm_bytes),
         {:ok, count} <- count(opts),
         {:ok, ttl_ms} <- ttl(opts),
         {:ok, expected_version} <-
           MutationAttrs.optional_non_neg_integer_or_nil(opts, :expected_version),
         {:ok, run_at_ms} <- MutationAttrs.optional_non_neg_integer_or_nil(opts, :run_at_ms),
         {:ok, now_ms} <- MutationAttrs.optional_now_ms(opts),
         {:ok, user_attributes} <- user_attributes(opts),
         {:ok, source_partition} <- MutationAttrs.optional_partition_key(opts),
         {:ok, record} <- read_source(ctx, id, source_partition),
         :ok <- reject_fork_of_fork(record),
         :ok <- check_expected_version(record, expected_version),
         :ok <- check_retained(record, event_id),
         {:ok, entry} <-
           RewindTarget.read_flushed(ctx, id, Map.get(record, :partition_key), event_id),
         {:ok, fields} <- entry_fields(entry, record, event_id),
         {:ok, state} <- fork_state(fields),
         {:ok, values} <- read_values(ctx, fields),
         {:ok, attributes} <- attributes(fields, user_attributes, id, event_id, arm),
         {:ok, priority} <- integer_field(fields, "priority", Map.get(record, :priority, 0)),
         fork_type = fork_type(Map.fetch!(record, :type), group, arm),
         :ok <- copy_policy(ctx, Map.fetch!(record, :type), fork_type),
         ids = Enum.map(0..(count - 1), &fork_id(id, group, arm, &1)),
         partition = partition_key(group),
         create_opts =
           [
             type: fork_type,
             state: state,
             priority: priority,
             correlation_id: group,
             attributes: attributes,
             max_active_ms: ttl_ms,
             retention_ttl_ms: ttl_ms,
             idempotent: true
           ]
           |> put_present(:payload, Map.get(values, :payload))
           |> put_present(:payload_ref, Map.get(values, :payload_ref))
           |> put_present(:values, Map.get(values, :named))
           |> put_present(:value_refs, Map.get(values, :named_refs))
           |> put_present(:state_meta, state_meta(fields, state))
           |> put_present(:run_at_ms, run_at_ms)
           |> put_present(:now_ms, now_ms)
           |> Internal.put(),
         {:ok, missing} <- missing_forks(ctx, partition, ids, fork_type, id, event_id),
         {:ok, _created} <- create(ctx, partition, missing, create_opts) do
      {:ok,
       %{
         group: group,
         arm: arm,
         type: fork_type,
         partition_key: partition,
         source_id: id,
         event_id: event_id,
         ids: ids
       }}
    end
  end

  def fork(_ctx, id, _opts) when not is_binary(id),
    do: {:error, "ERR flow id must be a non-empty string"}

  def fork(_ctx, _id, _opts), do: {:error, "ERR flow opts must be a keyword list"}

  @doc """
  A fork group's runs by arm: each arm's type, counts by state and runs.
  """
  @spec get(map(), binary(), keyword()) :: {:ok, map()} | {:error, binary()}
  def get(ctx, group, opts \\ [])

  def get(ctx, group, opts) when is_binary(group) and is_list(opts) do
    with :ok <- MutationAttrs.validate_opts(opts),
         {:ok, group} <- name([group: group], :group, @max_group_bytes),
         {:ok, records} <- group_records(ctx, group) do
      arms =
        records
        |> Enum.group_by(&record_arm(&1, group))
        |> Map.delete(nil)
        |> Map.new(fn {arm, runs} -> {arm, arm_summary(runs)} end)

      {:ok, %{group: group, partition_key: partition_key(group), arms: arms}}
    end
  end

  def get(_ctx, _group, _opts), do: {:error, "ERR flow fork group must be a non-empty string"}

  @doc """
  Cancels every run of a fork group that is not terminal yet.
  """
  @spec cancel(map(), binary(), keyword()) :: {:ok, map()} | {:error, binary()}
  def cancel(ctx, group, opts \\ [])

  def cancel(ctx, group, opts) when is_binary(group) and is_list(opts) do
    with :ok <- MutationAttrs.validate_opts(opts),
         {:ok, group} <- name([group: group], :group, @max_group_bytes),
         {:ok, reason} <- optional_binary(opts, :reason, "fork group cancelled"),
         {:ok, records} <- group_records(ctx, group) do
      partition = partition_key(group)

      {cancelled, terminal, failed} =
        Enum.reduce(records, {[], 0, []}, fn record, {cancelled, terminal, failed} ->
          id = field(record, :id)

          cond do
            record_arm(record, group) == nil ->
              {cancelled, terminal, failed}

            field(record, :state) in @terminal_states ->
              {cancelled, terminal + 1, failed}

            true ->
              cancel_opts =
                [
                  partition_key: partition,
                  reason: reason,
                  fencing_token: field(record, :fencing_token) || 0
                ]
                |> put_present(:lease_token, field(record, :lease_token))

              case Flow.cancel(ctx, id, cancel_opts) do
                :ok -> {[id | cancelled], terminal, failed}
                {:ok, _result} -> {[id | cancelled], terminal, failed}
                {:error, message} -> {cancelled, terminal, [[id, message] | failed]}
              end
          end
        end)

      {:ok,
       %{
         group: group,
         cancelled: Enum.reverse(cancelled),
         already_terminal: terminal,
         failed: Enum.reverse(failed)
       }}
    end
  end

  def cancel(_ctx, _group, _opts), do: {:error, "ERR flow fork group must be a non-empty string"}

  @doc """
  Rewrites a claim's type and partition to a fork arm's when `opts` names one
  with `:fork_group` and `:fork_arm`; any other claim is returned unchanged.
  """
  @spec claim_opts(binary(), keyword()) :: {:ok, binary(), keyword()} | {:error, binary()}
  def claim_opts(type, opts) when is_binary(type) and is_list(opts) do
    case {Keyword.fetch(opts, :fork_group), Keyword.fetch(opts, :fork_arm)} do
      {:error, :error} ->
        {:ok, type, opts}

      {{:ok, group}, {:ok, arm}} ->
        with {:ok, group} <- name([group: group], :group, @max_group_bytes),
             {:ok, arm} <- name([arm: arm], :arm, @max_arm_bytes),
             :ok <- reject_claim_partition(opts) do
          opts =
            opts
            |> Keyword.drop([:fork_group, :fork_arm])
            |> Keyword.put(:partition_key, partition_key(group))

          {:ok, fork_type(type, group, arm), opts}
        end

      _one_of_them ->
        {:error, "ERR flow fork claims need both fork_group and fork_arm"}
    end
  end

  def claim_opts(type, opts), do: {:ok, type, opts}

  @doc "Refuses a user create in a fork partition or of a fork type."
  @spec reject_reserved(binary() | nil, binary() | nil, keyword()) :: :ok | {:error, binary()}
  def reject_reserved(type, partition_key, opts) do
    cond do
      Internal.allowed?(opts) ->
        :ok

      partition_key?(partition_key) ->
        {:error, "ERR flow partition_key is reserved for forks"}

      is_binary(type) and String.contains?(type, @type_marker) ->
        {:error, "ERR flow type is reserved for forks"}

      true ->
        :ok
    end
  end

  # ── source ────────────────────────────────────────────────────────────────

  defp read_source(ctx, id, partition_key) do
    with {:ok, physical, expected_metadata} <-
           ScopeBinding.bind_read_partition(ctx, :runs, id, partition_key) do
      case Router.flow_get_with_status(ctx, id, physical) do
        nil ->
          {:error, "ERR flow not found"}

        value when is_binary(value) ->
          value
          |> decode_record()
          |> ScopeBinding.verify_read_result(expected_metadata)

        {:error, _reason} = error ->
          error

        :unavailable ->
          {:error, "ERR storage read failed"}
      end
    end
  end

  defp decode_record(value) do
    {:ok, Codec.decode_record(value)}
  rescue
    _invalid -> {:error, "ERR invalid flow record"}
  end

  defp reject_fork_of_fork(record) do
    if fork_type?(Map.get(record, :type)),
      do: {:error, "ERR flow fork source is itself a fork"},
      else: :ok
  end

  defp check_expected_version(_record, nil), do: :ok

  defp check_expected_version(%{version: version}, version), do: :ok

  defp check_expected_version(%{version: version}, expected),
    do: {:error, "ERR flow version mismatch: expected #{expected}, current #{version}"}

  # As a rewind: events carry consecutive versions, and every history projector
  # keeps the newest history_max_events of them.
  defp check_retained(%{version: version} = record, event_id) do
    target = HistoryEvent.version(event_id)
    max_events = Map.get(record, :history_max_events)

    if target > 0 and target <= version and
         (not (is_integer(max_events) and max_events > 0) or version - target < max_events),
       do: :ok,
       else: {:error, "ERR flow fork target event not found"}
  end

  defp entry_fields(entry, record, event_id) do
    fields =
      entry
      |> Codec.decode_history_fields(record)
      |> Enum.chunk_every(2)
      |> Enum.reduce(%{}, fn
        [key, value], acc when is_binary(key) -> Map.put(acc, key, value)
        _pair, acc -> acc
      end)

    if to_string(Map.get(fields, "version")) == Integer.to_string(HistoryEvent.version(event_id)),
      do: {:ok, fields},
      else: {:error, "ERR flow fork target event not found"}
  rescue
    _invalid -> {:error, "ERR flow fork target event not found"}
  end

  defp fork_state(fields) do
    case Map.get(fields, "state") do
      "running" ->
        {:error, "ERR flow fork target event is a claim; fork the event before it"}

      state when state in @terminal_states ->
        {:error, "ERR flow fork target event is terminal"}

      state when is_binary(state) and state != "" ->
        {:ok, state}

      _missing ->
        {:error, "ERR flow fork target event cannot restore state"}
    end
  end

  # The event's own values are copied; a ref the Flow was given from elsewhere
  # (an external payload_ref or value ref) is passed on as a ref.
  defp read_values(ctx, fields) do
    payload_ref = nilable(Map.get(fields, "payload_ref"))
    named_refs = named_refs(Map.get(fields, "value_refs"))

    {owned_named, external_named} =
      Enum.split_with(named_refs, fn {_name, ref} -> owned?(ref) end)

    owned = Enum.map(owned_named, &elem(&1, 1))
    owned = if owned?(payload_ref), do: [payload_ref | owned], else: owned

    with {:ok, values} <- fetch_values(ctx, Enum.uniq(owned)) do
      by_ref = Map.new(Enum.zip(Enum.uniq(owned), values))

      {:ok,
       %{
         payload: if(owned?(payload_ref), do: Map.fetch!(by_ref, payload_ref)),
         payload_ref: if(payload_ref && not owned?(payload_ref), do: payload_ref),
         named:
           non_empty(Map.new(owned_named, fn {name, ref} -> {name, Map.fetch!(by_ref, ref)} end)),
         named_refs: non_empty(Map.new(external_named))
       }}
    end
  end

  defp owned?(ref) when is_binary(ref), do: Keys.value_key?(ref)
  defp owned?(_ref), do: false

  defp non_empty(map) when map_size(map) == 0, do: nil
  defp non_empty(map), do: map

  defp fetch_values(_ctx, []), do: {:ok, []}

  defp fetch_values(ctx, refs) do
    case ValueStore.value_mget(ctx, refs) do
      {:ok, values} when is_list(values) ->
        if Enum.all?(values, &is_binary/1),
          do: {:ok, values},
          else: {:error, "ERR flow fork target event values were released"}

      values when is_list(values) ->
        fetch_values_result(values)

      {:error, _reason} = error ->
        error
    end
  end

  defp fetch_values_result(values) do
    if Enum.all?(values, &is_binary/1),
      do: {:ok, values},
      else: {:error, "ERR flow fork target event values were released"}
  end

  defp named_refs(refs) when is_binary(refs) and refs != "" do
    case Jason.decode(refs) do
      {:ok, decoded} -> named_refs(decoded)
      _invalid -> %{}
    end
  end

  defp named_refs(refs) when is_map(refs) do
    Enum.reduce(refs, %{}, fn
      {name, %{"ref" => ref}}, acc when is_binary(name) and is_binary(ref) and ref != "" ->
        Map.put(acc, name, ref)

      {name, %{ref: ref}}, acc when is_binary(name) and is_binary(ref) and ref != "" ->
        Map.put(acc, name, ref)

      {name, ref}, acc when is_binary(name) and is_binary(ref) and ref != "" ->
        Map.put(acc, name, ref)

      _entry, acc ->
        acc
    end)
  end

  defp named_refs(_refs), do: %{}

  defp attributes(fields, user_attributes, id, event_id, arm) do
    event_attributes =
      case Map.get(fields, "attributes") do
        value when is_binary(value) and value != "" ->
          case Jason.decode(value) do
            {:ok, decoded} when is_map(decoded) -> decoded
            _invalid -> %{}
          end

        _missing ->
          %{}
      end

    event_attributes
    |> Map.drop(@fork_attributes)
    |> Map.merge(user_attributes)
    |> Map.merge(%{"fork.source" => id, "fork.event" => event_id, "fork.arm" => arm})
    |> Ferricstore.Flow.Attributes.normalize()
  end

  defp state_meta(fields, state) do
    with value when is_binary(value) and value != "" <- Map.get(fields, "state_meta"),
         {:ok, decoded} <- Jason.decode(value),
         {:ok, normalized} <- StateMeta.normalize(decoded),
         entries when is_map(entries) and map_size(entries) > 0 <- Map.get(normalized, state) do
      entries
    else
      _none -> nil
    end
  end

  # ── policy and create ─────────────────────────────────────────────────────

  # The fork type runs under the source type's policy (retries, indexed
  # attributes, retention, governance), copied the way Flow transfer restores it.
  defp copy_policy(ctx, type, fork_type) do
    with {:ok, {_generation, source}} <- Policy.raw_entry(ctx, type),
         {:ok, {_generation, current}} <- Policy.raw_entry(ctx, fork_type) do
      source = source && Map.delete(source, :type)

      cond do
        is_nil(source) ->
          :ok

        current && Map.delete(current, :type) == source ->
          :ok

        true ->
          case Policy.set(ctx, fork_type, Map.to_list(source) ++ [replace: true]) do
            {:ok, _policy} -> :ok
            {:error, _reason} = error -> error
          end
      end
    end
  end

  # Fork ids already created by an earlier call are left alone: a retry creates
  # nothing and a larger count adds the missing indexes. An existing id must be
  # a fork of the same source event; its values are not compared, since the
  # history projector may already have moved them off the keydir.
  defp missing_forks(ctx, partition, ids, fork_type, source_id, event_id) do
    Enum.reduce_while(ids, {:ok, []}, fn fork_id, {:ok, missing} ->
      case read_fork(ctx, fork_id, partition) do
        {:ok, nil} ->
          {:cont, {:ok, [fork_id | missing]}}

        {:ok, existing} ->
          attributes = Ferricstore.Flow.Attributes.record(existing)

          if Map.get(existing, :type) == fork_type and
               Map.get(attributes, "fork.source") == source_id and
               Map.get(attributes, "fork.event") == event_id,
             do: {:cont, {:ok, missing}},
             else: {:halt, {:error, fork_create_error("exists")}}

        {:error, _reason} = error ->
          {:halt, error}
      end
    end)
    |> case do
      {:ok, missing} -> {:ok, Enum.reverse(missing)}
      {:error, _reason} = error -> error
    end
  end

  defp read_fork(ctx, fork_id, partition) do
    with {:ok, physical, expected_metadata} <-
           ScopeBinding.bind_read_partition(ctx, :runs, fork_id, partition) do
      case Router.flow_get_with_status(ctx, fork_id, physical) do
        nil ->
          {:ok, nil}

        value when is_binary(value) ->
          value |> decode_record() |> ScopeBinding.verify_read_result(expected_metadata)

        {:error, _reason} = error ->
          error

        :unavailable ->
          {:error, "ERR storage read failed"}
      end
    end
  end

  defp create(_ctx, _partition, [], _opts), do: {:ok, []}

  defp create(ctx, partition, ids, opts) do
    case Flow.create_many(ctx, partition, ids, opts) do
      :ok ->
        {:ok, ids}

      {:ok, results} when is_list(results) ->
        case Enum.find(results, &match?({:error, _reason}, &1)) do
          nil -> {:ok, ids}
          {:error, reason} -> {:error, fork_create_error(reason)}
        end

      {:ok, _result} ->
        {:ok, ids}

      {:error, reason} ->
        {:error, fork_create_error(reason)}
    end
  end

  defp fork_create_error(reason) when is_binary(reason) do
    if String.contains?(reason, "idempotency conflict") or String.contains?(reason, "exists"),
      do: "ERR flow fork ids exist from another fork; use another group or arm",
      else: reason
  end

  defp fork_create_error(reason), do: inspect(reason)

  defp fork_id(id, group, arm, index), do: Enum.join([id, group, arm, index], "~")

  # ── group reads ───────────────────────────────────────────────────────────

  defp group_records(ctx, group) do
    case Flow.by_correlation(ctx, group,
           partition_key: partition_key(group),
           count: @max_group_runs,
           include_cold: true
         ) do
      {:ok, records} when is_list(records) -> {:ok, records}
      {:ok, %{} = page} -> {:ok, Map.get(page, :records) || Map.get(page, "records") || []}
      {:error, _reason} = error -> error
    end
  end

  defp record_arm(record, group) do
    case parse_type(field(record, :type)) do
      {:ok, {_type, ^group, arm}} -> arm
      _other -> nil
    end
  end

  defp arm_summary(records) do
    runs =
      records
      |> Enum.map(fn record ->
        %{
          id: field(record, :id),
          state: field(record, :state),
          version: field(record, :version),
          attempts: field(record, :attempts),
          updated_at_ms: field(record, :updated_at_ms)
        }
      end)
      |> Enum.sort_by(& &1.id)

    %{
      type: records |> List.first() |> field(:type),
      counts: Enum.frequencies_by(runs, & &1.state),
      runs: runs
    }
  end

  defp field(record, key) when is_map(record),
    do: Map.get(record, key, Map.get(record, Atom.to_string(key)))

  defp field(_record, _key), do: nil

  defp parse_type(type) when is_binary(type) do
    case :binary.matches(type, @type_marker) do
      [] ->
        :error

      matches ->
        {at, _len} = List.last(matches)
        base = binary_part(type, 0, at)

        tail =
          binary_part(
            type,
            at + byte_size(@type_marker),
            byte_size(type) - at - byte_size(@type_marker)
          )

        case :binary.split(tail, ":") do
          [group, arm] when base != "" and group != "" and arm != "" -> {:ok, {base, group, arm}}
          _other -> :error
        end
    end
  end

  defp parse_type(_type), do: :error

  # ── options ───────────────────────────────────────────────────────────────

  defp name(opts, key, max_bytes) do
    case Keyword.get(opts, key) do
      value when is_binary(value) and byte_size(value) > 0 and byte_size(value) <= max_bytes ->
        if Regex.match?(~r/\A[A-Za-z0-9][A-Za-z0-9._-]*\z/, value),
          do: {:ok, value},
          else: {:error, "ERR flow fork #{key} may hold only letters, digits, '.', '_' and '-'"}

      nil ->
        {:error, "ERR flow fork #{key} is required"}

      _invalid ->
        {:error, "ERR flow fork #{key} must be 1 to #{max_bytes} bytes"}
    end
  end

  defp count(opts) do
    case Keyword.get(opts, :count, 1) do
      count when is_integer(count) and count >= 1 and count <= @max_count -> {:ok, count}
      _invalid -> {:error, "ERR flow fork count must be between 1 and #{@max_count}"}
    end
  end

  defp ttl(opts) do
    case Keyword.get(opts, :ttl_ms, @default_ttl_ms) do
      ttl when is_integer(ttl) and ttl > 0 and ttl <= @max_ttl_ms -> {:ok, ttl}
      _invalid -> {:error, "ERR flow fork ttl_ms must be between 1 and #{@max_ttl_ms}"}
    end
  end

  defp user_attributes(opts) do
    with {:ok, attributes} <- Ferricstore.Flow.Attributes.from_opts(opts) do
      if Enum.any?(Map.keys(attributes), &String.starts_with?(&1, "fork.")),
        do: {:error, "ERR flow attribute names starting with fork. are reserved for forks"},
        else: {:ok, attributes}
    end
  end

  defp reject_claim_partition(opts) do
    if Keyword.has_key?(opts, :partition_key) or Keyword.has_key?(opts, :partition_keys),
      do: {:error, "ERR flow fork claims take the group's partition; drop the partition"},
      else: :ok
  end

  defp optional_binary(opts, key, default) do
    case Keyword.get(opts, key, default) do
      value when is_binary(value) and value != "" -> {:ok, value}
      _invalid -> {:error, "ERR flow #{key} must be a non-empty string"}
    end
  end

  defp integer_field(fields, key, default) do
    case Map.get(fields, key) do
      nil ->
        {:ok, default}

      "" ->
        {:ok, default}

      value when is_integer(value) ->
        {:ok, value}

      value when is_binary(value) ->
        case Integer.parse(value) do
          {int, ""} -> {:ok, int}
          _invalid -> {:error, "ERR flow fork target event cannot restore state"}
        end

      _invalid ->
        {:error, "ERR flow fork target event cannot restore state"}
    end
  end

  defp nilable(value) when value in [nil, ""], do: nil
  defp nilable(value), do: value

  defp put_present(opts, _key, nil), do: opts
  defp put_present(opts, key, value), do: Keyword.put(opts, key, value)
end
