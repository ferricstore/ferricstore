defmodule FerricstoreServer.Native.Connection do
  @moduledoc """
  Ranch protocol handler for FerricStore native TCP clients.

  The native listener is a binary, request-id based data plane for SDKs that
  need routing hints, pipelined command execution, and structured Flow results
  without text protocol parsing. It shares the same engine path as embedded commands; this module only
  handles network framing, ACL/protected-mode, client registry, and response
  coalescing.
  """

  @behaviour :ranch_protocol

  alias Ferricstore.Commands.PreparedCommand
  alias FerricstoreServer.Connection.Registry, as: ConnRegistry
  alias FerricstoreServer.Connection.Send

  alias FerricstoreServer.Native.{
    Admission,
    Blocking,
    Codec,
    Commands,
    Lane,
    OutboundBudget,
    RequestContext,
    ResourceBudget,
    Session
  }

  alias FerricstoreServer.Native.Connection.{
    Chunks,
    FrameBuffer,
    InboundBudget,
    PreparedPubSubBatch,
    PubSubCoalescer,
    Responses
  }

  @op_goaway 0x000A
  @acl_reply_wait_ms 250
  @lane_messages [
    :native_lane_response,
    :native_lane_response_budgeted,
    :native_lane_responses,
    :native_lane_responses_budgeted,
    :native_lane_outbound_overflow,
    :native_lane_done,
    :native_lane_done_many,
    :native_lane_acl_settled
  ]
  @op_command_exec 0x0100
  @control_lane 0
  @flag_trace 0x01
  @flag_custom_payload 0x02
  @flag_compressed 0x08
  @flag_no_reply 0x10
  @flag_more_chunks 0x20
  @supported_request_flags Bitwise.bor(
                             Bitwise.bor(
                               Bitwise.bor(@flag_trace, @flag_custom_payload),
                               Bitwise.bor(@flag_no_reply, @flag_compressed)
                             ),
                             @flag_more_chunks
                           )
  @cleanup_state_key :native_connection_cleanup_state
  @cleanup_done_key :native_connection_cleanup_done
  @default_lane_barrier_timeout_ms 15_000
  @deferred_frame_metadata_bytes 64
  # Read-only and flow-control opcodes (PING, CLIENT.INFO, ROUTE, SHARDS,
  # BACKPRESSURE, OPTIONS, WINDOW_UPDATE, ROUTE_BATCH) change no state that
  # earlier frames depend on, so they answer without a cross-lane barrier.
  @transaction_behind_blocked_lane "ERR native transaction command cannot follow a pending blocking command on its lane"
  @queued_behind_parked_lane "ERR native command cannot join the transaction behind parked work on its lane; EXEC will abort"
  @transaction_with_parked_work "ERR native MULTI cannot start while blocking commands or parked lane work are pending on this connection"
  @unordered_control_opcodes [0x0003, 0x0005, 0x0006, 0x0007, 0x0008, 0x000B, 0x000D, 0x000F]
  # HELLO, PING, QUIT, GOAWAY, STARTUP and WINDOW_UPDATE open and keep a
  # connection and do constant work on it alone, so they skip the server-wide
  # execution budget. Lanes queue for execution slots under load, and a
  # fail-fast slot for these frames would refuse every new connection for as
  # long as the load lasts.
  @connection_protocol_opcodes [0x0001, 0x0003, 0x0009, 0x000A, 0x000C, 0x000D]

  defstruct [
    :socket,
    :transport,
    :client_id,
    :client_name,
    :created_at,
    :peer,
    :instance_ctx,
    :stats_counter,
    :max_frame_bytes,
    :max_lanes,
    :lane_max_queue,
    :max_inflight_per_connection,
    :max_inflight_per_lane,
    :max_queued_request_bytes_per_connection,
    :max_queued_request_bytes_per_lane,
    :response_chunk_bytes,
    :max_pending_chunks,
    :max_pending_chunk_bytes,
    :max_response_bytes,
    :max_outbound_bytes,
    :outbound_counter,
    :response_coalesce_max,
    :response_coalesce_bytes,
    :trusted_request_context_users,
    :command_state,
    :idle_timeout_ms,
    :resource_budget,
    :preauth_max_frame_bytes,
    :frame_assembly_timeout_ms,
    :lane_barrier_timeout_ms,
    :lane_idle_ms,
    :frame_assembly_deadline_ms,
    :chunk_assembly_deadline_ms,
    :inbound_buffer_token,
    compression: :none,
    buffer: %FrameBuffer{},
    lanes: %{},
    lane_idle_at: %{},
    lane_reap_timer: nil,
    chunk_buffers: %{},
    pending_chunk_bytes: 0,
    pending_chunk_metadata_bytes: 0,
    deferred_frame_metadata_bytes: 0,
    decoded_retained_bytes: 0,
    queued_request_bytes: 0,
    lane_queued_request_bytes: %{},
    inflight_total: 0,
    lane_inflight: %{},
    # The lanes that run a command which changes rights.
    acl_lanes: %{},
    deferred_inflight_total: 0,
    deferred_lane_inflight: %{},
    deferred_queued_request_bytes: 0,
    deferred_lane_queued_request_bytes: %{},
    event_subscriptions: MapSet.new(),
    flow_wake_subscription: nil,
    multi_state: :none,
    multi_queue: [],
    multi_queue_count: 0,
    multi_queue_bytes: 0,
    multi_queue_byte_limit: 32 * 1024 * 1024,
    multi_error: false,
    session_byte_token: nil,
    watched_keys: %{},
    watched_key_bytes: 0,
    watch_key_limit: 10_000,
    watch_key_byte_limit: 16 * 1024 * 1024,
    sandbox_namespace: nil,
    pubsub_channels: nil,
    pubsub_patterns: nil,
    pubsub_shard_channels: nil,
    pubsub_subscription_bytes: 0,
    pubsub_subscription_token: nil,
    max_pubsub_subscription_bytes: 16 * 1024 * 1024,
    blocked_requests: %{},
    blocked_lane_counts: %{},
    deferred_frames: %{},
    deferred_reply_total: 0,
    deferred_release_due: false,
    barrier_decode_continue: false,
    authenticated: false,
    require_auth: false,
    compact_flow_responses: false,
    compact_response_codecs: MapSet.new(),
    decode_paused: false,
    decode_pending: false,
    input_active: false,
    username: "default",
    acl_cache: nil,
    close_after_reply: false
  ]

  @impl true
  def start_link(ref, transport, opts) do
    pid = spawn_link(__MODULE__, :init, [ref, transport, opts])
    {:ok, pid}
  end

  @doc false
  def init(ref, transport, opts) do
    {:ok, socket} = :ranch.handshake(ref)

    if transport == :ranch_tcp and Responses.require_tls?() do
      send_native_error(
        socket,
        transport,
        "ERR TLS required: plaintext connections are not permitted"
      )

      safe_close(transport, socket)
    else
      case Admission.acquire() do
        {:ok, token} ->
          Process.delete(@cleanup_done_key)
          Process.delete(@cleanup_state_key)

          try do
            initialize_connection(socket, transport, opts)
          after
            cleanup_latest_connection()
            Admission.release(token)
            safe_close(transport, socket)
          end

        {:error, _reason} ->
          send_native_error(socket, transport, "ERR max number of clients reached")
          safe_close(transport, socket)
      end
    end
  end

  defp initialize_connection(socket, transport, opts) do
    max_frame_bytes =
      Map.get(opts, :max_frame_bytes) ||
        Application.get_env(:ferricstore, :native_max_frame_bytes, 16 * 1024 * 1024)

    max_frame_bytes = FrameBuffer.validate_max_frame_bytes!(max_frame_bytes)

    preauth_max_frame_bytes =
      opts
      |> Map.get(
        :preauth_max_frame_bytes,
        Application.get_env(:ferricstore, :native_unauthenticated_max_frame_bytes, 64 * 1024)
      )
      |> FrameBuffer.validate_max_frame_bytes!()
      |> min(max_frame_bytes)

    frame_assembly_timeout_ms =
      positive_timeout!(
        Application.get_env(:ferricstore, :native_frame_assembly_timeout_ms, 15_000),
        :native_frame_assembly_timeout_ms
      )

    response_chunk_bytes =
      Codec.effective_response_chunk_bytes(
        Application.get_env(:ferricstore, :native_response_chunk_bytes, 0),
        max_frame_bytes
      )

    max_response_bytes =
      positive_timeout!(
        Application.get_env(
          :ferricstore,
          :native_max_response_bytes,
          64 * 1024 * 1024
        ),
        :native_max_response_bytes
      )

    max_outbound_bytes =
      positive_timeout!(
        Map.get(opts, :max_outbound_bytes) ||
          Application.get_env(
            :ferricstore,
            :native_max_outbound_bytes_per_connection,
            max(max_response_bytes * 2, 128 * 1024 * 1024)
          ),
        :native_max_outbound_bytes_per_connection
      )

    :ok = transport.setopts(socket, active: :once)

    peer =
      case transport.peername(socket) do
        {:ok, addr} -> addr
        _ -> nil
      end

    case FerricstoreServer.Acl.check_protected_mode(peer) do
      {:error, reason} ->
        send_native_error(socket, transport, reason)

      :ok ->
        ctx = FerricStore.Instance.get(:default)
        client_id = Responses.generate_client_id()
        :ok = ConnRegistry.register(client_id, self(), %{username: "default"})

        try do
          state =
            %__MODULE__{
              socket: socket,
              transport: transport,
              client_id: client_id,
              client_name: nil,
              created_at: System.monotonic_time(:millisecond),
              peer: peer,
              instance_ctx: ctx,
              stats_counter: ctx.stats_counter,
              require_auth: Commands.default_requires_auth?(),
              acl_cache: FerricstoreServer.Connection.Auth.build_acl_cache("default"),
              trusted_request_context_users:
                Map.get(opts, :trusted_request_context_users) ||
                  RequestContext.configured_trusted_users(),
              max_frame_bytes: max_frame_bytes,
              resource_budget: Map.get(opts, :resource_budget, ResourceBudget),
              preauth_max_frame_bytes: preauth_max_frame_bytes,
              frame_assembly_timeout_ms: frame_assembly_timeout_ms,
              lane_barrier_timeout_ms: lane_barrier_timeout_ms(),
              lane_idle_ms: Application.get_env(:ferricstore, :native_lane_idle_ms, 5_000),
              multi_queue_byte_limit: min(max_frame_bytes * 2, 32 * 1024 * 1024),
              watch_key_byte_limit: min(max_frame_bytes, 16 * 1024 * 1024),
              max_pubsub_subscription_bytes:
                positive_timeout!(
                  Map.get(opts, :max_pubsub_subscription_bytes) ||
                    Application.get_env(
                      :ferricstore,
                      :native_max_pubsub_subscription_bytes_per_connection,
                      16 * 1024 * 1024
                    ),
                  :native_max_pubsub_subscription_bytes_per_connection
                ),
              max_lanes:
                Map.get(opts, :max_lanes) ||
                  Application.get_env(:ferricstore, :native_max_lanes_per_connection, 1024),
              lane_max_queue:
                Map.get(opts, :lane_max_queue) ||
                  Application.get_env(:ferricstore, :native_lane_max_queue, 1024),
              max_inflight_per_connection:
                Application.get_env(:ferricstore, :native_max_inflight_per_connection, 4096),
              max_inflight_per_lane:
                Application.get_env(:ferricstore, :native_max_inflight_per_lane, 1024),
              max_queued_request_bytes_per_connection:
                positive_timeout!(
                  Map.get(opts, :max_queued_request_bytes_per_connection) ||
                    Application.get_env(
                      :ferricstore,
                      :native_max_queued_request_bytes_per_connection,
                      max(FrameBuffer.frame_bytes(max_frame_bytes), 64 * 1024 * 1024)
                    ),
                  :native_max_queued_request_bytes_per_connection
                ),
              max_queued_request_bytes_per_lane:
                positive_timeout!(
                  Map.get(opts, :max_queued_request_bytes_per_lane) ||
                    Application.get_env(
                      :ferricstore,
                      :native_max_queued_request_bytes_per_lane,
                      max(FrameBuffer.frame_bytes(max_frame_bytes), 32 * 1024 * 1024)
                    ),
                  :native_max_queued_request_bytes_per_lane
                ),
              response_chunk_bytes: response_chunk_bytes,
              max_pending_chunks:
                Application.get_env(:ferricstore, :native_max_pending_chunks, 1024),
              max_pending_chunk_bytes:
                Application.get_env(
                  :ferricstore,
                  :native_max_pending_chunk_bytes,
                  64 * 1024 * 1024
                ),
              max_response_bytes: max_response_bytes,
              max_outbound_bytes: max_outbound_bytes,
              outbound_counter: OutboundBudget.new_counter(),
              response_coalesce_max:
                normalized_response_coalesce_max(
                  Application.get_env(:ferricstore, :native_response_coalesce_max, 64)
                ),
              response_coalesce_bytes:
                normalized_response_coalesce_bytes(
                  Application.get_env(
                    :ferricstore,
                    :native_response_coalesce_bytes,
                    8 * 1024 * 1024
                  )
                ),
              idle_timeout_ms: Application.get_env(:ferricstore, :native_idle_timeout_ms, 90_000)
            }
            |> refresh_command_state()
            |> remember_connection_state()

          ConnRegistry.update(state.client_id, self(), Commands.summary(state))
          loop(state)
        after
          ConnRegistry.unregister(client_id, self())
        end
    end
  end

  def loop(%__MODULE__{} = state) do
    state = state |> maybe_release_idle_lane_deferrals() |> remember_connection_state()

    if state.close_after_reply or connection_deadline_expired?(state) do
      cleanup_connection(state)
      state.transport.close(state.socket)
    else
      receive_connection_messages(state)
    end
  end

  defp receive_connection_messages(%__MODULE__{socket: socket, transport: transport} = state) do
    case arm_input(state) do
      {:ok, state} ->
        receive_timeout = connection_receive_timeout(state)

        receive do
          message ->
            dispatch_connection_message(state, message)
        after
          receive_timeout ->
            cleanup_connection(state)
            transport.close(socket)
        end

      {:error, _reason, state} ->
        cleanup_connection(state)
        transport.close(socket)
    end
  end

  defp arm_input(%__MODULE__{decode_paused: true} = state), do: {:ok, state}
  defp arm_input(%__MODULE__{input_active: true} = state), do: {:ok, state}

  defp arm_input(state), do: activate_input(state)

  defp activate_input(%__MODULE__{socket: socket, transport: transport} = state) do
    case transport.setopts(socket, active: :once) do
      :ok -> {:ok, %{state | input_active: true}}
      {:error, reason} -> {:error, reason, state}
    end
  end

  defp mark_input_consumed(state), do: %{state | input_active: false}

  defp dispatch_connection_message(
         %__MODULE__{socket: socket, transport: transport} = state,
         message
       ) do
    case message do
      {:tcp, ^socket, data} ->
        handle_data(mark_input_consumed(state), data)

      {:ssl, ^socket, data} ->
        handle_data(mark_input_consumed(state), data)

      :native_decode_continue ->
        decode_buffer(%{state | decode_pending: false})

      {:tcp_passive, ^socket} ->
        loop(mark_input_consumed(state))

      {:ssl_passive, ^socket} ->
        loop(mark_input_consumed(state))

      {:tcp_closed, ^socket} ->
        cleanup_connection(state)

      {:tcp_error, ^socket, _reason} ->
        cleanup_connection(state)
        transport.close(socket)

      {:ssl_closed, ^socket} ->
        cleanup_connection(state)

      {:ssl_error, ^socket, _reason} ->
        cleanup_connection(state)
        transport.close(socket)

      :client_kill ->
        cleanup_connection(state)
        transport.close(socket)

      :native_reap_idle_lanes ->
        state = %{state | lane_reap_timer: nil}
        state = reap_idle_lanes(state, state.lane_idle_ms)
        loop(schedule_lane_reap(state))

      {:native_goaway, payload} ->
        native_send(state, Responses.encode_event(state, @op_goaway, payload), :event)
        loop(state)

      {:native_topology_changed, payload} ->
        maybe_send_event(
          state,
          "TOPOLOGY_CHANGED",
          Map.merge(Responses.topology_payload(), payload)
        )

        loop(state)

      {:flow_claim_due_wake, :ready} ->
        state = Commands.refresh_flow_wake_subscription(state)
        maybe_send_event(state, "FLOW_WAKE", Commands.flow_wake_event_payload(state))
        loop(state)

      {:pubsub_message, _channel, _message, %OutboundBudget{}} = event ->
        send_pubsub_events(state, event)

      {:pubsub_message, _channel, _message} = event ->
        send_pubsub_events(state, event)

      {:pubsub_messages, channel, messages, %OutboundBudget{} = lease} ->
        send_pubsub_batch(state, channel, messages, lease, nil)

      {:pubsub_messages, channel, messages} ->
        send_pubsub_batch(state, channel, messages, nil, nil)

      {:pubsub_messages, channel, messages, %PreparedPubSubBatch{} = prepared, lease}
      when is_nil(lease) or is_struct(lease, OutboundBudget) ->
        send_pubsub_batch(state, channel, messages, lease, prepared)

      {:pubsub_pmessage, _pattern, _channel, _message, %OutboundBudget{}} = event ->
        send_pubsub_events(state, event)

      {:pubsub_pmessage, _pattern, _channel, _message} = event ->
        send_pubsub_events(state, event)

      {:pubsub_smessage, _channel, _message, %OutboundBudget{}} = event ->
        send_pubsub_events(state, event)

      {:pubsub_smessage, _channel, _message} = event ->
        send_pubsub_events(state, event)

      {:native_blocking_done, _meta, _pid} = message ->
        dispatch_blocking_message(state, message)

      {:native_blocking_response_budgeted, _meta, _pid, _status, _value, %OutboundBudget{}} =
          message ->
        dispatch_blocking_message(state, message)

      {:native_blocking_outbound_overflow, _meta, _pid} = message ->
        dispatch_blocking_message(state, message)

      {:native_blocking_response, _meta, _pid, _status, _value} = message ->
        dispatch_blocking_message(state, message)

      {:DOWN, _monitor_ref, :process, _pid, _reason} = message ->
        dispatch_blocking_message(state, message)

      {:acl_invalidate, username, _revision} ->
        handle_acl_invalidation(state, username)

      _other ->
        case handle_lane_message(state, message) do
          {:handled, state} ->
            loop(state)

          {:overflow, state, lane_id, done_count, request_bytes} ->
            state = finish_inflight(state, lane_id, done_count, request_bytes)
            cleanup_connection(state)
            transport.close(socket)

          :unhandled ->
            loop(state)
        end
    end
  end

  defp idle_receive_timeout(%__MODULE__{inflight_total: inflight}) when inflight > 0,
    do: :infinity

  defp idle_receive_timeout(%__MODULE__{idle_timeout_ms: timeout})
       when is_integer(timeout) and timeout > 0,
       do: timeout

  defp idle_receive_timeout(_state), do: :infinity

  defp connection_receive_timeout(state) do
    state
    |> frame_assembly_timeout()
    |> min_timeout(chunk_assembly_timeout(state))
    |> min_timeout(idle_receive_timeout(state))
  end

  defp frame_assembly_timeout(%{frame_assembly_deadline_ms: deadline})
       when is_integer(deadline) do
    max(deadline - System.monotonic_time(:millisecond), 0)
  end

  defp frame_assembly_timeout(_state), do: :infinity

  defp chunk_assembly_timeout(%{chunk_assembly_deadline_ms: deadline})
       when is_integer(deadline) do
    max(deadline - System.monotonic_time(:millisecond), 0)
  end

  defp chunk_assembly_timeout(_state), do: :infinity

  defp connection_deadline_expired?(state) do
    now_ms = System.monotonic_time(:millisecond)

    deadline_expired?(state.frame_assembly_deadline_ms, now_ms) or
      deadline_expired?(state.chunk_assembly_deadline_ms, now_ms)
  end

  defp deadline_expired?(deadline, now_ms) when is_integer(deadline), do: deadline <= now_ms
  defp deadline_expired?(_deadline, _now_ms), do: false

  defp min_timeout(:infinity, timeout), do: timeout
  defp min_timeout(timeout, :infinity), do: timeout
  defp min_timeout(left, right), do: min(left, right)

  defp handle_acl_invalidation(state, username) do
    if Responses.acl_invalidation_affects_session?(state, username) do
      refreshed_state = end_session_rights(state, username)
      cleanup_connection(refreshed_state)
      state.transport.close(state.socket)
    else
      loop(state)
    end
  end

  # Nothing the session has queued or running goes on under its old rights,
  # except a command that is changing them (ACL SETUSER, ACL LOAD): without its
  # reply the client cannot know whether the change was made.
  defp end_session_rights(state, username) do
    stop_requests(%{state | lanes: Map.drop(state.lanes, Map.keys(state.acl_lanes))})
    deadline = System.monotonic_time(:millisecond) + @acl_reply_wait_ms

    # A reply on its own, not with those the other lanes have ready.
    %{state | response_coalesce_max: 0}
    |> send_acl_change_replies(deadline)
    |> notify_acl_invalidated(username)
  end

  defp send_acl_change_replies(%{acl_lanes: lanes} = state, _deadline) when lanes == %{},
    do: state

  defp send_acl_change_replies(%{acl_lanes: lanes} = state, deadline) do
    receive do
      message
      when is_tuple(message) and elem(message, 0) in @lane_messages and
             is_map_key(lanes, elem(message, 1)) ->
        case handle_lane_message(state, message) do
          {:handled, state} -> send_acl_change_replies(state, deadline)
          _overflow -> state
        end
    after
      max(deadline - System.monotonic_time(:millisecond), 0) -> state
    end
  end

  defp notify_acl_invalidated(state, username) do
    refreshed_state = FerricstoreServer.Connection.Auth.maybe_refresh_acl_cache(state, username)
    ConnRegistry.update(refreshed_state.client_id, self(), Commands.summary(refreshed_state))

    maybe_send_event(refreshed_state, "AUTH_INVALIDATED", %{
      username: Responses.invalidated_username(username),
      session_username: refreshed_state.username,
      authenticated: refreshed_state.authenticated,
      reconnect: true
    })

    refreshed_state
  end

  defp handle_data(state, data) do
    frame_limit = Chunks.logical_frame_limit(state)

    case FrameBuffer.append(
           state.buffer,
           data,
           frame_limit,
           inbound_buffer_limit(state)
         ) do
      {:incomplete, buffer} ->
        case put_inbound_buffer(state, buffer) do
          {:ok, state} -> loop(state)
          {:error, _reason} -> close_for_inbound_budget(state)
        end

      {:ready, buffer} ->
        case put_inbound_buffer(state, buffer) do
          {:ok, state} -> decode_buffer(state)
          {:error, _reason} -> close_for_inbound_budget(state)
        end

      {:error, :buffer_limit} ->
        send_native_error(
          state.socket,
          state.transport,
          "ERR native client buffer exceeded limit"
        )

        cleanup_connection(state)
        state.transport.close(state.socket)
    end
  end

  defp decode_buffer(state) do
    decode_started_us = monotonic_us()
    buffer = FrameBuffer.materialize(state.buffer)
    frame_limit = Chunks.logical_frame_limit(state)

    case Codec.decode_frames(buffer, frame_limit) do
      {:ok, frames, rest, continuation} ->
        decode_us = monotonic_us() - decode_started_us
        next_buffer = FrameBuffer.from_binary(rest, frame_limit)
        decoded_bytes = Enum.reduce(frames, 0, &(frame_memory_bytes(&1) + &2))
        state = %{state | decoded_retained_bytes: state.decoded_retained_bytes + decoded_bytes}

        case put_inbound_buffer(state, next_buffer) do
          {:error, _reason} ->
            close_for_inbound_budget(state)

          {:ok, state} ->
            state = update_decode_backpressure(state, continuation)
            {responses, state} = dispatch_frames(frames, state, [], decode_us)

            case responses do
              [] -> :ok
              _ -> native_send(state, Enum.reverse(responses), :response)
            end

            if state.close_after_reply do
              cleanup_connection(state)
              state.transport.close(state.socket)
            else
              loop(state)
            end
        end

      {:error, reason} ->
        send_native_error(state.socket, state.transport, reason)
        cleanup_connection(state)
        state.transport.close(state.socket)
    end
  end

  defp update_decode_backpressure(state, :more) do
    state = pause_input(state)

    if state.decode_pending do
      state
    else
      send(self(), :native_decode_continue)
      %{state | decode_pending: true}
    end
  end

  defp update_decode_backpressure(state, :done), do: resume_input(state)

  defp pause_input(%{decode_paused: true} = state), do: state

  defp pause_input(state) do
    state.transport.setopts(state.socket, active: false)
    %{state | decode_paused: true, input_active: false}
  end

  defp resume_input(%{decode_paused: false} = state), do: state
  defp resume_input(state), do: %{state | decode_paused: false}

  defp inbound_buffer_limit(state),
    do:
      min(
        FrameBuffer.max_buffer_bytes(),
        FrameBuffer.frame_bytes(Chunks.logical_frame_limit(state))
      )

  defp put_inbound_buffer(state, buffer) do
    stats = FrameBuffer.stats(buffer)
    deadline = next_frame_assembly_deadline(state, stats)
    state = %{state | buffer: buffer, frame_assembly_deadline_ms: deadline}

    case InboundBudget.resize(
           state.resource_budget,
           state.inbound_buffer_token,
           retained_inbound_bytes(state, stats)
         ) do
      {:ok, token} ->
        {:ok, %{state | inbound_buffer_token: token}}

      {:error, _reason} = error ->
        error
    end
  end

  defp resize_inbound_accounting(state) do
    stats = FrameBuffer.stats(state.buffer)

    case InboundBudget.resize(
           state.resource_budget,
           state.inbound_buffer_token,
           retained_inbound_bytes(state, stats)
         ) do
      {:ok, token} -> {:ok, %{state | inbound_buffer_token: token}}
      {:error, _reason} = error -> error
    end
  end

  defp retained_inbound_bytes(state, buffer_stats) do
    FrameBuffer.retained_bytes(buffer_stats) +
      state.decoded_retained_bytes +
      state.queued_request_bytes +
      Chunks.retained_metadata_bytes(state) +
      state.deferred_frame_metadata_bytes
  end

  defp discard_decoded_frame(state, decoded_bytes) do
    state = %{
      state
      | decoded_retained_bytes: max(state.decoded_retained_bytes - decoded_bytes, 0)
    }

    case resize_inbound_accounting(state) do
      {:ok, state} -> state
      {:error, _reason} -> state
    end
  end

  defp next_frame_assembly_deadline(_state, %{buffered_bytes: 0}), do: nil
  defp next_frame_assembly_deadline(_state, %{complete?: true}), do: nil

  defp next_frame_assembly_deadline(%{frame_assembly_deadline_ms: deadline}, _stats)
       when is_integer(deadline),
       do: deadline

  defp next_frame_assembly_deadline(state, _stats) do
    System.monotonic_time(:millisecond) + state.frame_assembly_timeout_ms
  end

  defp close_for_inbound_budget(state) do
    send_native_error(
      state.socket,
      state.transport,
      "ERR native global inbound buffer limit exceeded"
    )

    cleanup_connection(state)
    state.transport.close(state.socket)
  end

  defp dispatch_frames(frames, state, responses, decode_us) do
    dispatch_frames(frames, state, responses, decode_us, %{})
  end

  defp dispatch_frames([], state, responses, _decode_us, lane_batches) do
    flush_lane_batches(lane_batches)
    {responses, state}
  end

  # Deferred frames have already passed framing and chunk validation. Re-enter
  # the prepared-frame dispatcher directly when their blocking dependency has
  # completed; decoding them again could mutate chunk state twice.
  defp dispatch_frames(
         [{:native_deferred_frame, frame, decoded_bytes, request_bytes} | rest],
         state,
         responses,
         decode_us,
         lane_batches
       ) do
    case deferred_frame_key(state, frame) do
      nil ->
        state = release_deferred_admission(state, lane_id(frame), request_bytes)

        dispatch_prepared_frame(
          frame,
          rest,
          state,
          responses,
          decode_us,
          decoded_bytes,
          lane_batches
        )

      key ->
        case defer_frame(
               state,
               key,
               {:native_deferred_frame, frame, decoded_bytes, request_bytes},
               decoded_bytes,
               decoded_bytes,
               request_bytes,
               :already_reserved
             ) do
          {:ok, state} ->
            dispatch_frames(rest, state, responses, decode_us, lane_batches)

          {:error, state} ->
            dispatch_deferred_budget_failure(state, responses, decode_us, lane_batches)
        end
    end
  end

  defp dispatch_frames(
         [{:native_deferred_error, frame, reason, decoded_bytes, request_bytes} | rest],
         state,
         responses,
         decode_us,
         lane_batches
       ) do
    case deferred_frame_key(state, frame) do
      nil ->
        state = release_deferred_admission(state, lane_id(frame), request_bytes)

        dispatch_prepared_error(
          frame,
          reason,
          rest,
          state,
          responses,
          decode_us,
          decoded_bytes,
          lane_batches
        )

      key ->
        case defer_frame(
               state,
               key,
               {:native_deferred_error, frame, reason, decoded_bytes, request_bytes},
               decoded_bytes,
               decoded_bytes,
               request_bytes,
               :already_reserved
             ) do
          {:ok, state} ->
            dispatch_frames(rest, state, responses, decode_us, lane_batches)

          {:error, state} ->
            dispatch_deferred_budget_failure(state, responses, decode_us, lane_batches)
        end
    end
  end

  defp dispatch_frames(
         [{:native_deferred_reply, frame, status, value} | rest],
         state,
         responses,
         decode_us,
         lane_batches
       ) do
    state = %{state | deferred_reply_total: max(state.deferred_reply_total - 1, 0)}

    if deferred_frame_key(state, frame) != nil or lane_busy?(state, lane_id(frame)) do
      case defer_reply(state, frame, status, value) do
        {:ok, state} ->
          dispatch_frames(rest, state, responses, decode_us, lane_batches)

        {:error, state} ->
          dispatch_deferred_budget_failure(state, responses, decode_us, lane_batches)
      end
    else
      response = maybe_encode_response(frame, state, status, value)

      dispatch_frames(
        rest,
        state,
        maybe_prepend_response(frame, response, responses),
        decode_us,
        lane_batches
      )
    end
  end

  defp dispatch_frames([raw_frame | rest], state, responses, decode_us, lane_batches) do
    decoded_bytes = frame_memory_bytes(raw_frame)

    case prepare_frame(raw_frame, state) do
      {:ok, frame, state} ->
        case deferred_frame_key(state, frame) do
          nil ->
            dispatch_prepared_frame(
              frame,
              rest,
              state,
              responses,
              decode_us,
              decoded_bytes,
              lane_batches
            )

          key when is_integer(key) ->
            if state.multi_state == :queuing or transaction_frame?(frame) do
              # Running it after the parked work would apply connection-wide
              # transaction state out of stream order; refuse it in lane order.
              # A command that cannot join an open transaction aborts it.
              state = discard_decoded_frame(state, decoded_bytes)

              {state, reason} =
                if state.multi_state == :queuing,
                  do: {%{state | multi_error: true}, @queued_behind_parked_lane},
                  else: {state, @transaction_behind_blocked_lane}

              defer_parked_reply(
                frame,
                rest,
                state,
                responses,
                decode_us,
                lane_batches,
                :error,
                reason
              )
            else
              defer_parked_frame(
                frame,
                rest,
                state,
                responses,
                decode_us,
                decoded_bytes,
                lane_batches,
                key
              )
            end
        end

      {:error, reason, state} ->
        case deferred_frame_key(state, raw_frame) do
          nil ->
            dispatch_prepared_error(
              raw_frame,
              reason,
              rest,
              state,
              responses,
              decode_us,
              decoded_bytes,
              lane_batches
            )

          _key ->
            state = discard_decoded_frame(state, decoded_bytes)

            defer_parked_reply(
              raw_frame,
              rest,
              state,
              responses,
              decode_us,
              lane_batches,
              :bad_request,
              reason
            )
        end

      {:pending, state} ->
        state = %{
          state
          | decoded_retained_bytes: max(state.decoded_retained_bytes - decoded_bytes, 0)
        }

        # Retaining many small chunks can grow metadata even as decoded bytes
        # shrink. Admission failure must close now, not wait for another read.
        case resize_inbound_accounting(state) do
          {:ok, state} ->
            dispatch_frames(rest, state, responses, decode_us, lane_batches)

          {:error, _reason} ->
            dispatch_frames(
              [],
              %{state | close_after_reply: true},
              responses,
              decode_us,
              lane_batches
            )
        end
    end
  end

  defp defer_parked_frame(
         frame,
         rest,
         state,
         responses,
         decode_us,
         decoded_bytes,
         lane_batches,
         key
       ) do
    retained_bytes = max(decoded_bytes, frame_memory_bytes(frame))
    request_bytes = deferred_queue_request_bytes(state, frame)

    case reserve_deferred_admission(state, key, request_bytes) do
      {:ok, state} ->
        case defer_frame(
               state,
               key,
               {:native_deferred_frame, frame, retained_bytes, request_bytes},
               decoded_bytes,
               retained_bytes,
               request_bytes,
               :already_reserved
             ) do
          {:ok, state} ->
            dispatch_frames(rest, state, responses, decode_us, lane_batches)

          {:error, state} ->
            dispatch_deferred_budget_failure(state, responses, decode_us, lane_batches)
        end

      {:error, state} ->
        # Over the lane or connection queue limits: reject in lane order, as an
        # unparked frame would be, instead of closing the connection.
        state = discard_decoded_frame(state, decoded_bytes)

        defer_parked_reply(
          frame,
          rest,
          state,
          responses,
          decode_us,
          lane_batches,
          :busy,
          parked_queue_full(key)
        )
    end
  end

  defp defer_parked_reply(frame, rest, state, responses, decode_us, lane_batches, status, value) do
    case defer_reply(state, frame, status, value) do
      {:ok, state} ->
        dispatch_frames(rest, state, responses, decode_us, lane_batches)

      {:error, state} ->
        dispatch_deferred_budget_failure(state, responses, decode_us, lane_batches)
    end
  end

  defp parked_queue_full(lane_id) do
    %{
      "code" => "lane_queue_full",
      "message" => "ERR native lane queue is full behind pending lane work",
      "scope" => "lane",
      "lane_id" => lane_id,
      "retry_after_ms" => 10
    }
  end

  defp transaction_frame?(frame) do
    opcode(frame) == @op_command_exec and
      match?({:ok, _}, transaction_command_name(frame))
  end

  defp transaction_command_name(frame) do
    with {:ok, command} <- Codec.peek_command_name(flags(frame), body(frame)),
         command = String.upcase(command),
         true <- Session.transaction_command?(command) do
      {:ok, command}
    else
      _other -> :error
    end
  end

  defp dispatch_prepared_frame(
         frame,
         rest,
         state,
         responses,
         decode_us,
         decoded_bytes,
         lane_batches
       ) do
    # Classify once: peeking the command name is per-frame hot-path work.
    session_kind = native_session_kind(frame, state)
    session? = session_kind != nil

    if lane_gated_synchronous_frame?(state, frame, session_kind) do
      defer_lane_synchronous_frame(
        frame,
        rest,
        state,
        responses,
        decode_us,
        decoded_bytes,
        lane_batches,
        session?
      )
    else
      dispatch_prepared_frame_now(
        frame,
        rest,
        state,
        responses,
        decode_us,
        decoded_bytes,
        lane_batches,
        session?
      )
    end
  end

  # Blocking commands on a busy data lane wait behind that lane's earlier work
  # without blocking the connection; other lanes keep dispatching. Transaction
  # and pubsub session commands change connection-wide state that later frames
  # on every lane must observe in stream order, so they keep the synchronous
  # lane barrier.
  defp lane_gated_synchronous_frame?(state, frame, :blocking),
    do: lane_id(frame) > @control_lane and lane_busy?(state, lane_id(frame))

  defp lane_gated_synchronous_frame?(_state, _frame, _session_kind), do: false

  defp lane_busy?(state, lane_id), do: is_map_key(state.lane_inflight, lane_id)

  defp defer_lane_synchronous_frame(
         frame,
         rest,
         state,
         responses,
         decode_us,
         decoded_bytes,
         lane_batches,
         session?
       ) do
    lane_id = lane_id(frame)
    retained_bytes = max(decoded_bytes, frame_memory_bytes(frame))
    request_bytes = deferred_queue_request_bytes(state, frame)

    case reserve_deferred_admission(state, lane_id, request_bytes) do
      {:ok, state} ->
        case defer_frame(
               state,
               lane_id,
               {:native_deferred_frame, frame, retained_bytes, request_bytes},
               decoded_bytes,
               retained_bytes,
               request_bytes,
               :already_reserved
             ) do
          {:ok, state} ->
            dispatch_frames(rest, state, responses, decode_us, lane_batches)

          {:error, state} ->
            dispatch_deferred_budget_failure(state, responses, decode_us, lane_batches)
        end

      {:error, state} ->
        # Deferral admission is full: wait on the lane barrier instead.
        dispatch_prepared_frame_now(
          frame,
          rest,
          state,
          responses,
          decode_us,
          decoded_bytes,
          lane_batches,
          session?
        )
    end
  end

  defp dispatch_prepared_frame_now(
         frame,
         rest,
         state,
         responses,
         decode_us,
         decoded_bytes,
         lane_batches,
         session?
       ) do
    cond do
      state.multi_state == :queuing and opcode(frame) != @op_command_exec ->
        state = discard_decoded_frame(state, decoded_bytes)

        case synchronize_before_synchronous_frame(state, lane_batches, frame) do
          {:ok, state} ->
            response =
              maybe_encode_response(
                frame,
                state,
                :bad_request,
                "ERR native MULTI requires COMMAND_EXEC frames until EXEC or DISCARD"
              )

            dispatch_frames(
              rest,
              state,
              maybe_prepend_response(frame, response, responses),
              decode_us
            )

          {:error, reason, state} ->
            dispatch_barrier_failure(frame, state, responses, decode_us, reason)
        end

      opcode(frame) in @unordered_control_opcodes ->
        state = discard_decoded_frame(state, decoded_bytes)
        dispatch_control_frame(frame, rest, state, responses, decode_us, lane_batches)

      Commands.control_opcode?(opcode(frame)) ->
        state = discard_decoded_frame(state, decoded_bytes)

        case synchronize_before_synchronous_frame(state, lane_batches, frame) do
          {:ok, state} ->
            dispatch_control_frame(frame, rest, state, responses, decode_us)

          {:error, reason, state} ->
            dispatch_barrier_failure(frame, state, responses, decode_us, reason)
        end

      session? ->
        state = discard_decoded_frame(state, decoded_bytes)

        case synchronize_before_synchronous_frame(state, lane_batches, frame) do
          {:ok, state} ->
            dispatch_native_session_frame(frame, rest, state, responses, decode_us)

          {:error, reason, state} ->
            dispatch_barrier_failure(frame, state, responses, decode_us, reason)
        end

      lane_id(frame) == @control_lane ->
        response =
          maybe_encode_response(
            frame,
            state,
            :bad_request,
            "ERR native data commands cannot use control lane 0"
          )

        dispatch_frames(
          rest,
          discard_decoded_frame(state, decoded_bytes),
          maybe_prepend_response(frame, response, responses),
          decode_us,
          lane_batches
        )

      true ->
        {state, responses} = flush_pending_responses(state, responses)

        dispatch_data_frame(
          frame,
          rest,
          state,
          responses,
          decode_us,
          decoded_bytes,
          lane_batches
        )
    end
  end

  defp dispatch_prepared_error(
         frame,
         reason,
         rest,
         state,
         responses,
         decode_us,
         decoded_bytes,
         lane_batches
       ) do
    dispatch_ordered_error(
      frame,
      rest,
      state,
      responses,
      decode_us,
      decoded_bytes,
      lane_batches,
      :bad_request,
      reason
    )
  end

  defp dispatch_deferred_budget_failure(state, responses, decode_us, lane_batches) do
    dispatch_frames(
      [],
      %{state | close_after_reply: true},
      responses,
      decode_us,
      lane_batches
    )
  end

  defp dispatch_control_frame(frame, rest, state, responses, decode_us, lane_batches \\ %{}) do
    case execute_control_frame(frame, state) do
      {:reply, response, state} ->
        if state.close_after_reply do
          flush_lane_batches(lane_batches)
          {maybe_prepend_response(frame, response, responses), state}
        else
          dispatch_frames(
            rest,
            state,
            maybe_prepend_response(frame, response, responses),
            decode_us,
            lane_batches
          )
        end
    end
  end

  defp execute_control_frame(frame, state) do
    if opcode(frame) in @connection_protocol_opcodes do
      run_control_frame(frame, state)
    else
      execute_governed_control_frame(frame, state)
    end
  end

  defp execute_governed_control_frame(frame, state) do
    budget = state.resource_budget

    case ResourceBudget.acquire(budget, :executions, self(), 1) do
      {:ok, token} ->
        try do
          run_control_frame(frame, state)
        after
          ResourceBudget.release_async(budget, token)
        end

      {:error, {:limit, :executions}} ->
        {:reply,
         maybe_encode_response(
           frame,
           state,
           :busy,
           "ERR native global execution limit exceeded"
         ), state}

      {:error, _reason} ->
        {:reply,
         maybe_encode_response(frame, state, :busy, "ERR native resource budget unavailable"),
         state}
    end
  end

  defp run_control_frame(frame, state) do
    case Codec.decode_body(opcode(frame), flags(frame), body(frame)) do
      {:ok, payload} ->
        Commands.mark_command_seen(state)
        previous_state = state
        {status, value, state} = Commands.execute(opcode(frame), payload, state)
        :ok = Session.refresh_pubsub_delivery_capability(previous_state, state)
        state = refresh_command_state_and_lanes(state)
        {:reply, maybe_encode_response(frame, state, status, value), state}

      {:error, reason} ->
        {:reply, maybe_encode_response(frame, state, :bad_request, reason), state}
    end
  end

  defp dispatch_native_session_frame(frame, rest, state, responses, decode_us) do
    case Codec.decode_body(opcode(frame), flags(frame), body(frame)) do
      {:ok, payload} ->
        Commands.mark_command_seen(state)

        case dispatch_native_session_payload(frame, payload, state) do
          {:reply, status, value, state} ->
            state = refresh_command_state_and_lanes(state)
            response = maybe_encode_response(frame, state, status, value)

            dispatch_frames(
              rest,
              state,
              maybe_prepend_response(frame, response, responses),
              decode_us
            )

          {:blocked, state} ->
            state = refresh_command_state_and_lanes(state)
            # The worker may reply during a later barrier wait, so send earlier
            # responses now rather than let its reply overtake them.
            {state, responses} = flush_pending_responses(state, responses)
            dispatch_frames(rest, state, responses, decode_us)
        end

      {:error, reason} ->
        response = maybe_encode_response(frame, state, :bad_request, reason)

        dispatch_frames(
          rest,
          state,
          maybe_prepend_response(frame, response, responses),
          decode_us
        )
    end
  end

  defp dispatch_native_session_payload(frame, payload, state) do
    case Session.prepare_authorized(payload, state) do
      {:ok, prepared} ->
        cond do
          state.multi_state == :queuing ->
            {status, value, state} = execute_native_session_prepared(prepared, state)
            {:reply, status, value, state}

          prepared.command == "MULTI" and
              (map_size(state.blocked_requests) > 0 or map_size(state.deferred_frames) > 0) ->
            # A transaction must not overlap parked lane work: frames sent before
            # MULTI would replay inside it, and frames sent after could not join it.
            {:reply, :error, @transaction_with_parked_work, state}

          Blocking.blocking_command?(prepared.command) ->
            case reserve_inflight(state, lane_id(frame)) do
              {:ok, state} ->
                meta = %{
                  opcode: opcode(frame),
                  lane_id: lane_id(frame),
                  request_id: request_id(frame),
                  no_reply: no_reply?(frame)
                }

                case Blocking.start_prepared(prepared, state, meta) do
                  {:ok, pid, monitor_ref} ->
                    {:blocked, put_blocked_request(state, pid, monitor_ref, meta)}

                  {:error, status, reason} ->
                    {:reply, status, reason, finish_inflight(state, lane_id(frame))}
                end

              {:error, reason} ->
                {:reply, :busy, reason, state}
            end

          Session.session_command?(prepared.command) ->
            {status, value, state} = execute_native_session_prepared(prepared, state)
            {:reply, status, value, state}

          true ->
            {:reply, :bad_request, "ERR native command is not a session command", state}
        end

      {:error, status, reason} ->
        {:reply, status, reason, Session.flag_transaction(state)}

      {:error, reason} ->
        {:reply, :bad_request, reason, Session.flag_transaction(state)}
    end
  end

  defp no_reply?(frame), do: Bitwise.band(flags(frame), @flag_no_reply) != 0

  defp execute_native_session_prepared(
         %PreparedCommand{command: command} = prepared,
         state
       )
       when command in ["EXEC", "WATCH"] do
    budget = state.resource_budget

    case ResourceBudget.acquire(budget, :executions, self(), 1) do
      {:ok, token} ->
        try do
          Session.execute_prepared(prepared, state)
        after
          ResourceBudget.release_async(budget, token)
        end

      {:error, {:limit, :executions}} ->
        {:busy, "ERR native global execution limit exceeded", state}

      {:error, _reason} ->
        {:busy, "ERR native resource budget unavailable", state}
    end
  end

  defp execute_native_session_prepared(%PreparedCommand{} = prepared, state),
    do: Session.execute_prepared(prepared, state)

  defp maybe_encode_response(frame, state, status, value) do
    if no_reply?(frame) do
      nil
    else
      Responses.encode_response(
        state,
        opcode(frame),
        lane_id(frame),
        request_id(frame),
        status,
        value
      )
    end
  end

  defp maybe_prepend_response(_frame, nil, responses), do: responses
  defp maybe_prepend_response(_frame, response, responses), do: [response | responses]

  # nil for data frames; :session while MULTI is queuing or for transaction and
  # pubsub commands; :blocking for lane-local blocking commands.
  defp native_session_kind(frame, state) do
    cond do
      opcode(frame) != @op_command_exec -> nil
      state.multi_state == :queuing -> :session
      true -> native_session_payload_kind(frame)
    end
  end

  defp native_session_payload_kind(frame) do
    case Codec.peek_command_name(flags(frame), body(frame)) do
      {:ok, command} ->
        command = String.upcase(command)

        cond do
          Blocking.blocking_command?(command) -> :blocking
          Session.session_command?(command) -> :session
          true -> nil
        end

      _invalid_or_non_session ->
        nil
    end
  end

  defp dispatch_data_frame(
         frame,
         rest,
         state,
         responses,
         decode_us,
         decoded_bytes,
         lane_batches
       ) do
    route_started_us = trace_started_us(frame)

    case reserve_inflight(state, lane_id(frame)) do
      {:error, reason} ->
        dispatch_ordered_error(
          frame,
          rest,
          state,
          responses,
          decode_us,
          decoded_bytes,
          lane_batches,
          :busy,
          reason
        )

      {:ok, state} ->
        dispatch_data_frame_reserved(
          frame,
          rest,
          state,
          responses,
          decode_us,
          route_started_us,
          decoded_bytes,
          lane_batches
        )
    end
  end

  defp dispatch_data_frame_reserved(
         frame,
         rest,
         state,
         responses,
         decode_us,
         route_started_us,
         decoded_bytes,
         lane_batches
       ) do
    case ensure_lane(state, lane_id(frame)) do
      {:ok, lane_pid, state} ->
        if lane_backlog_full?(state, lane_id(frame)) do
          dispatch_ordered_error(
            frame,
            rest,
            state,
            responses,
            decode_us,
            decoded_bytes,
            lane_batches,
            :busy,
            %{
              "code" => "lane_queue_full",
              "message" => "ERR native lane queue is full",
              "scope" => "lane",
              "lane_id" => lane_id(frame),
              "retry_after_ms" => 10
            },
            finish_inflight?: true
          )
        else
          case reserve_queued_request(state, frame, decoded_bytes) do
            {:ok, state, request_bytes} ->
              accounted_frame =
                frame
                |> maybe_trace_frame(decode_us, route_started_us)
                |> Lane.account_frame(request_bytes)

              lane_batches =
                add_lane_batch(
                  lane_batches,
                  lane_id(frame),
                  lane_pid,
                  accounted_frame
                )

              dispatch_frames(rest, state, responses, decode_us, lane_batches)

            {:error, reason, state} ->
              dispatch_ordered_error(
                frame,
                rest,
                state,
                responses,
                decode_us,
                0,
                lane_batches,
                :busy,
                reason,
                finish_inflight?: true
              )
          end
        end

      {:error, reason, state} ->
        dispatch_ordered_error(
          frame,
          rest,
          state,
          responses,
          decode_us,
          decoded_bytes,
          lane_batches,
          :busy,
          reason,
          finish_inflight?: true
        )
    end
  end

  defp dispatch_ordered_error(
         frame,
         rest,
         state,
         responses,
         decode_us,
         decoded_bytes,
         lane_batches,
         status,
         value,
         opts \\ []
       ) do
    state = discard_decoded_frame(state, decoded_bytes)

    state =
      if Keyword.get(opts, :finish_inflight?, false) do
        finish_inflight(state, lane_id(frame))
      else
        state
      end

    if reply_deferrable?(state, frame) do
      case defer_reply(state, frame, status, value) do
        {:ok, state} ->
          dispatch_frames(rest, state, responses, decode_us, lane_batches)

        {:error, state} ->
          dispatch_deferred_budget_failure(state, responses, decode_us, lane_batches)
      end
    else
      case synchronize_before_synchronous_frame(state, lane_batches, frame) do
        {:ok, state} ->
          response = maybe_encode_response(frame, state, status, value)

          dispatch_frames(
            rest,
            state,
            maybe_prepend_response(frame, response, responses),
            decode_us
          )

        {:error, reason, state} ->
          dispatch_barrier_failure(frame, state, responses, decode_us, reason)
      end
    end
  end

  # A rejection on a busy data lane is queued behind that lane's earlier work.
  # Pending replies are bounded; past the bound the barrier is the backpressure.
  defp reply_deferrable?(state, frame) do
    lane_id = lane_id(frame)

    lane_id > @control_lane and lane_busy?(state, lane_id) and
      not Commands.control_opcode?(opcode(frame)) and
      state.deferred_reply_total < state.max_inflight_per_connection
  end

  defp defer_reply(state, frame, status, value) do
    entry = {:native_deferred_reply, put_elem(frame, 4, ""), status, value}

    state = %{
      state
      | deferred_frames:
          Map.update(state.deferred_frames, lane_id(frame), [entry], &[entry | &1]),
        deferred_reply_total: state.deferred_reply_total + 1,
        deferred_frame_metadata_bytes:
          state.deferred_frame_metadata_bytes + @deferred_frame_metadata_bytes
    }

    case resize_inbound_accounting(state) do
      {:ok, state} -> {:ok, state}
      {:error, _reason} -> {:error, state}
    end
  end

  defp add_lane_batch(lane_batches, lane_id, lane_pid, frame) do
    Map.update(lane_batches, lane_id, {lane_pid, [frame]}, fn {_existing_pid, frames} ->
      {lane_pid, [frame | frames]}
    end)
  end

  defp flush_lane_batches(lane_batches) do
    Enum.each(lane_batches, fn {_lane_id, {lane_pid, frames}} ->
      Lane.enqueue_many(lane_pid, Enum.reverse(frames))
    end)
  end

  defp synchronize_before_synchronous_frame(state, lane_batches, frame) do
    flush_lane_batches(lane_batches)

    # One deadline bounds the whole synchronous frame, not each lane in turn.
    deadline = lane_barrier_deadline(state)

    result =
      if lane_id(frame) == @control_lane or Commands.control_opcode?(opcode(frame)) do
        synchronize_control_frame(state, deadline)
      else
        await_lane_barriers(state, [lane_id(frame)], deadline)
      end

    replay_barrier_decode_continue(result)
  end

  defp replay_barrier_decode_continue({:ok, %{barrier_decode_continue: true} = state}) do
    send(self(), :native_decode_continue)
    {:ok, %{state | barrier_decode_continue: false}}
  end

  defp replay_barrier_decode_continue({:error, reason, %{barrier_decode_continue: true} = state}) do
    send(self(), :native_decode_continue)
    {:error, reason, %{state | barrier_decode_continue: false}}
  end

  defp replay_barrier_decode_continue(result), do: result

  # Control frames follow every earlier frame, including lane-local work deferred
  # behind busy lanes. Work behind a blocking command stays deferred, as before.
  defp synchronize_control_frame(state, deadline) do
    case await_lane_barriers(state, Map.keys(state.lanes), deadline) do
      {:ok, state} ->
        if Enum.any?(
             Map.keys(state.deferred_frames),
             &(not deferred_dependency_active?(state, &1))
           ) do
          state = release_idle_lane_deferrals(state)

          if state.close_after_reply do
            {:error, "ERR native deferred lane work could not be admitted", state}
          else
            synchronize_control_frame(state, deadline)
          end
        else
          {:ok, state}
        end

      {:error, _reason, _state} = error ->
        error
    end
  end

  defp await_lane_barriers(state, lane_ids, deadline) do
    Enum.reduce_while(lane_ids, {:ok, state}, fn lane_id, {:ok, state} ->
      case await_lane_barrier(state, lane_id, deadline) do
        {:ok, state} ->
          {:cont, {:ok, state}}

        {:error, reason, state} ->
          {:halt, {:error, reason, state}}
      end
    end)
  end

  defp await_lane_barrier(state, lane_id, deadline) do
    # Inflight is reserved before lane dispatch and released only after the
    # connection writes those responses, so an idle lane has nothing to order.
    # Blocking workers hold no lane actor work; their dependent frames are
    # deferred until completion, so barriers never wait on them.
    case Map.get(state.lanes, lane_id) do
      pid when is_pid(pid) and is_map_key(state.lane_inflight, lane_id) ->
        monitor_ref = Process.monitor(pid)
        barrier_ref = Lane.barrier(pid)

        try do
          case arm_input(state) do
            {:ok, state} ->
              wait_for_lane_barrier(state, lane_id, barrier_ref, monitor_ref, deadline)

            {:error, reason, state} ->
              {:error,
               "ERR native connection receive failed while waiting for lane #{lane_id}: #{inspect(reason)}",
               state}
          end
        after
          demonitor_lane(monitor_ref)
        end

      _idle_or_missing ->
        {:ok, state}
    end
  end

  # Take every message in arrival order instead of selectively receiving
  # barrier messages: a selective receive rescans everything left behind
  # (pubsub under load) on each wakeup and delays its delivery until the
  # barrier ends.
  defp wait_for_lane_barrier(state, lane_id, barrier_ref, monitor_ref, deadline) do
    timeout = max(deadline - System.monotonic_time(:millisecond), 0)

    if timeout == 0 do
      {:error, lane_barrier_timeout_error(lane_id), state}
    else
      receive do
        message ->
          handle_barrier_message(state, lane_id, barrier_ref, monitor_ref, deadline, message)
      after
        timeout ->
          {:error, lane_barrier_timeout_error(lane_id), state}
      end
    end
  end

  defp handle_barrier_message(state, lane_id, barrier_ref, monitor_ref, deadline, message) do
    socket = state.socket

    wait = fn state ->
      wait_for_lane_barrier(state, lane_id, barrier_ref, monitor_ref, deadline)
    end

    case message do
      {:native_lane_barrier, ^lane_id, ^barrier_ref} ->
        {:ok, state}

      {:native_blocking_done, _meta, _pid} ->
        continue_blocking_barrier(state, lane_id, barrier_ref, monitor_ref, deadline, message)

      {:native_blocking_response_budgeted, _meta, _pid, _status, _value, %OutboundBudget{}} ->
        continue_blocking_barrier(state, lane_id, barrier_ref, monitor_ref, deadline, message)

      {:native_blocking_outbound_overflow, _meta, _pid} ->
        continue_blocking_barrier(state, lane_id, barrier_ref, monitor_ref, deadline, message)

      {:native_blocking_response, _meta, _pid, _status, _value} ->
        continue_blocking_barrier(state, lane_id, barrier_ref, monitor_ref, deadline, message)

      {tag, ^socket, data} when tag in [:tcp, :ssl] ->
        continue_lane_barrier_data(state, lane_id, barrier_ref, monitor_ref, deadline, data)

      {tag, ^socket} when tag in [:tcp_passive, :ssl_passive] ->
        continue_lane_barrier_input(
          mark_input_consumed(state),
          lane_id,
          barrier_ref,
          monitor_ref,
          deadline
        )

      {tag, ^socket} when tag in [:tcp_closed, :ssl_closed] ->
        {:error, "ERR native connection closed while waiting for lane #{lane_id}", state}

      {tag, ^socket, reason} when tag in [:tcp_error, :ssl_error] ->
        {:error,
         "ERR native connection failed while waiting for lane #{lane_id}: #{inspect(reason)}",
         state}

      :client_kill ->
        {:error, "ERR native connection stopped while waiting for lane #{lane_id}", state}

      {:acl_invalidate, username, _revision} ->
        if Responses.acl_invalidation_affects_session?(state, username) do
          {:error,
           "ERR native connection authorization changed while waiting for lane #{lane_id}",
           end_session_rights(state, username)}
        else
          wait.(state)
        end

      {:DOWN, ^monitor_ref, :process, _pid, reason} ->
        {:error, lane_barrier_down_error(lane_id, reason), state}

      {:DOWN, _monitor_ref, :process, _pid, _reason} ->
        continue_blocking_barrier(state, lane_id, barrier_ref, monitor_ref, deadline, message)

      :native_decode_continue ->
        # Decoding resumes after the barrier; replay the trigger then.
        wait.(%{state | barrier_decode_continue: true})

      :native_reap_idle_lanes ->
        # Lanes are not stopped during a barrier; check again later.
        wait.(schedule_lane_reap(%{state | lane_reap_timer: nil}))

      {:native_goaway, payload} ->
        native_send(state, Responses.encode_event(state, @op_goaway, payload), :event)
        wait.(state)

      {:native_topology_changed, payload} ->
        maybe_send_event(
          state,
          "TOPOLOGY_CHANGED",
          Map.merge(Responses.topology_payload(), payload)
        )

        wait.(state)

      {:flow_claim_due_wake, :ready} ->
        state = Commands.refresh_flow_wake_subscription(state)
        maybe_send_event(state, "FLOW_WAKE", Commands.flow_wake_event_payload(state))
        wait.(state)

      event when elem(event, 0) in [:pubsub_message, :pubsub_pmessage, :pubsub_smessage] ->
        # Pubsub is not ordered with any lane; deliver it now, coalesced as in
        # the main loop. A non-pubsub message ends the batch and is handled next.
        case deliver_pubsub_events(state, event) do
          {:ok, nil} ->
            wait.(state)

          {:ok, next} ->
            handle_barrier_message(state, lane_id, barrier_ref, monitor_ref, deadline, next)

          :error ->
            {:error, "ERR native pubsub delivery failed while waiting for lane #{lane_id}", state}
        end

      {:pubsub_messages, _channel, _messages, _lease_or_prepared} = batch ->
        barrier_pubsub_batch(state, lane_id, batch, wait)

      {:pubsub_messages, _channel, _messages} = batch ->
        barrier_pubsub_batch(state, lane_id, batch, wait)

      {:pubsub_messages, _channel, _messages, %PreparedPubSubBatch{}, _lease} = batch ->
        barrier_pubsub_batch(state, lane_id, batch, wait)

      _lane_or_other ->
        continue_lane_barrier(state, lane_id, barrier_ref, monitor_ref, deadline, message)
    end
  end

  defp barrier_pubsub_batch(state, lane_id, batch, wait) do
    case deliver_pubsub_batch_message(state, batch) do
      :ok ->
        wait.(state)

      :error ->
        {:error, "ERR native pubsub delivery failed while waiting for lane #{lane_id}", state}
    end
  end

  defp continue_lane_barrier_data(state, lane_id, barrier_ref, monitor_ref, deadline, data) do
    state = mark_input_consumed(state)

    case buffer_barrier_data(state, data) do
      {:ok, state, true} ->
        # A complete frame is buffered: leave further input in the socket until
        # the barrier ends and the frame is decoded (backpressure).
        state = schedule_barrier_decode(state)
        wait_for_lane_barrier(state, lane_id, barrier_ref, monitor_ref, deadline)

      {:ok, state, false} ->
        deadline = min_lane_deadline(deadline, state.frame_assembly_deadline_ms)
        deadline = min_lane_deadline(deadline, state.chunk_assembly_deadline_ms)
        continue_lane_barrier_input(state, lane_id, barrier_ref, monitor_ref, deadline)

      {:error, reason, state} ->
        {:error, reason, state}
    end
  end

  defp continue_lane_barrier_input(state, lane_id, barrier_ref, monitor_ref, deadline) do
    case arm_input(state) do
      {:ok, state} ->
        wait_for_lane_barrier(state, lane_id, barrier_ref, monitor_ref, deadline)

      {:error, reason, state} ->
        {:error,
         "ERR native connection receive failed while waiting for lane #{lane_id}: #{inspect(reason)}",
         state}
    end
  end

  defp buffer_barrier_data(state, data) do
    frame_limit = Chunks.logical_frame_limit(state)

    case FrameBuffer.append(
           state.buffer,
           data,
           frame_limit,
           inbound_buffer_limit(state)
         ) do
      {:incomplete, buffer} ->
        put_barrier_inbound_buffer(state, buffer, false)

      {:ready, buffer} ->
        put_barrier_inbound_buffer(state, buffer, true)

      {:error, :buffer_limit} ->
        {:error, "ERR native client buffer exceeded limit", state}
    end
  end

  defp put_barrier_inbound_buffer(state, buffer, ready?) do
    case put_inbound_buffer(state, buffer) do
      {:ok, state} -> {:ok, state, ready?}
      {:error, _reason} -> {:error, "ERR native global inbound buffer limit exceeded", state}
    end
  end

  defp schedule_barrier_decode(%{decode_pending: true} = state), do: state

  defp schedule_barrier_decode(state) do
    send(self(), :native_decode_continue)
    %{state | decode_pending: true}
  end

  defp continue_lane_barrier(state, lane_id, barrier_ref, monitor_ref, deadline, message) do
    case handle_lane_message(state, message) do
      {:handled, state} ->
        wait_for_lane_barrier(state, lane_id, barrier_ref, monitor_ref, deadline)

      {:overflow, state, response_lane_id, _done_count, _request_bytes} ->
        {:error, lane_barrier_outbound_error(response_lane_id), state}

      :unhandled ->
        wait_for_lane_barrier(state, lane_id, barrier_ref, monitor_ref, deadline)
    end
  end

  defp continue_blocking_barrier(state, lane_id, barrier_ref, monitor_ref, deadline, message) do
    case handle_blocking_message(state, message) do
      {:handled, state} ->
        if state.close_after_reply do
          {:error, "ERR native blocking response could not be delivered", state}
        else
          wait_for_lane_barrier(state, lane_id, barrier_ref, monitor_ref, deadline)
        end

      {:close, state} ->
        {:error, "ERR native blocking response could not be delivered", state}

      :unhandled ->
        wait_for_lane_barrier(state, lane_id, barrier_ref, monitor_ref, deadline)
    end
  end

  defp blocked_request_for_lane?(%{blocked_requests: blocked_requests}, _lane_id)
       when map_size(blocked_requests) == 0,
       do: false

  # Indexed by lane: this runs for every frame while any request is blocked.
  defp blocked_request_for_lane?(state, lane_id) when is_integer(lane_id),
    do: is_map_key(state.blocked_lane_counts, lane_id)

  defp blocked_request_for_lane?(_state, _lane_id), do: false

  defp deferred_frame_key(
         %{blocked_requests: blocked_requests, deferred_frames: deferred_frames},
         _frame
       )
       when map_size(blocked_requests) == 0 and map_size(deferred_frames) == 0,
       do: nil

  defp deferred_frame_key(state, frame) do
    lane_id = lane_id(frame)

    if lane_id > @control_lane and
         (is_map_key(state.deferred_frames, lane_id) or
            blocked_request_for_lane?(state, lane_id)),
       do: lane_id
  end

  defp deferred_queue_request_bytes(_state, frame), do: frame_memory_bytes(frame)

  defp defer_frame(
         state,
         key,
         entry,
         raw_bytes,
         retained_bytes,
         request_bytes,
         admission
       )
       when is_integer(raw_bytes) and raw_bytes >= 0 and is_integer(retained_bytes) and
              retained_bytes >= 0 and is_integer(request_bytes) and request_bytes >= 0 do
    admission_result =
      case admission do
        :reserve -> reserve_deferred_admission(state, key, request_bytes)
        :already_reserved -> {:ok, state}
      end

    case admission_result do
      {:ok, state} ->
        deferred_frames = Map.update(state.deferred_frames, key, [entry], &[entry | &1])

        state = %{
          state
          | deferred_frames: deferred_frames,
            deferred_frame_metadata_bytes:
              state.deferred_frame_metadata_bytes + @deferred_frame_metadata_bytes,
            decoded_retained_bytes:
              state.decoded_retained_bytes + max(retained_bytes - raw_bytes, 0)
        }

        case resize_inbound_accounting(state) do
          {:ok, state} -> {:ok, remember_connection_state(state)}
          {:error, _reason} -> {:error, state}
        end

      {:error, state} ->
        {:error, state}
    end
  end

  defp reserve_deferred_admission(state, lane_id, request_bytes) do
    deferred_lane_inflight = Map.get(state.deferred_lane_inflight, lane_id, 0)
    deferred_lane_bytes = Map.get(state.deferred_lane_queued_request_bytes, lane_id, 0)
    inflight_total = state.inflight_total + state.deferred_inflight_total
    lane_inflight = Map.get(state.lane_inflight, lane_id, 0) + deferred_lane_inflight
    queued_bytes = state.queued_request_bytes + state.deferred_queued_request_bytes
    lane_bytes = Map.get(state.lane_queued_request_bytes, lane_id, 0) + deferred_lane_bytes

    cond do
      inflight_total >= state.max_inflight_per_connection ->
        {:error, state}

      lane_inflight >= state.max_inflight_per_lane ->
        {:error, state}

      queued_bytes + request_bytes > state.max_queued_request_bytes_per_connection ->
        {:error, state}

      lane_bytes + request_bytes > state.max_queued_request_bytes_per_lane ->
        {:error, state}

      true ->
        {:ok,
         %{
           state
           | deferred_inflight_total: state.deferred_inflight_total + 1,
             deferred_lane_inflight:
               Map.put(state.deferred_lane_inflight, lane_id, deferred_lane_inflight + 1),
             deferred_queued_request_bytes: state.deferred_queued_request_bytes + request_bytes,
             deferred_lane_queued_request_bytes:
               put_deferred_lane_bytes(
                 state.deferred_lane_queued_request_bytes,
                 lane_id,
                 deferred_lane_bytes + request_bytes
               )
         }}
    end
  end

  defp put_deferred_lane_bytes(lane_bytes, _lane_id, 0), do: lane_bytes

  defp put_deferred_lane_bytes(lane_bytes, lane_id, bytes),
    do: Map.put(lane_bytes, lane_id, bytes)

  defp release_deferred_admission(state, lane_id, request_bytes)
       when is_integer(request_bytes) and request_bytes >= 0 do
    deferred_lane_inflight = Map.get(state.deferred_lane_inflight, lane_id, 0)
    deferred_lane_inflight = max(deferred_lane_inflight - 1, 0)

    deferred_lane_inflight_map =
      if deferred_lane_inflight == 0 do
        Map.delete(state.deferred_lane_inflight, lane_id)
      else
        Map.put(state.deferred_lane_inflight, lane_id, deferred_lane_inflight)
      end

    deferred_lane_bytes = Map.get(state.deferred_lane_queued_request_bytes, lane_id, 0)
    deferred_lane_bytes = max(deferred_lane_bytes - request_bytes, 0)

    deferred_lane_bytes_map =
      if deferred_lane_bytes == 0 do
        Map.delete(state.deferred_lane_queued_request_bytes, lane_id)
      else
        Map.put(state.deferred_lane_queued_request_bytes, lane_id, deferred_lane_bytes)
      end

    %{
      state
      | deferred_inflight_total: max(state.deferred_inflight_total - 1, 0),
        deferred_lane_inflight: deferred_lane_inflight_map,
        deferred_queued_request_bytes:
          max(state.deferred_queued_request_bytes - request_bytes, 0),
        deferred_lane_queued_request_bytes: deferred_lane_bytes_map
    }
  end

  defp release_deferred_frames(state, lane_id), do: drain_deferred_frames(state, lane_id)

  defp drain_deferred_frames(state, key) do
    case Map.pop(state.deferred_frames, key) do
      {nil, _deferred_frames} ->
        state

      {entries, deferred_frames} ->
        if deferred_dependency_active?(state, key) do
          state
        else
          entry_count = length(entries)

          state =
            %{state | deferred_frames: deferred_frames}
            |> Map.update!(
              :deferred_frame_metadata_bytes,
              &max(&1 - entry_count * @deferred_frame_metadata_bytes, 0)
            )

          case resize_inbound_accounting(state) do
            {:ok, state} ->
              {responses, state} =
                dispatch_frames(Enum.reverse(entries), state, [], 0)

              case responses do
                [] ->
                  remember_connection_state(state)

                _ ->
                  native_send(state, Enum.reverse(responses), :response)
                  remember_connection_state(state)
              end

            {:error, _reason} ->
              %{state | close_after_reply: true}
          end
        end
    end
  end

  defp deferred_dependency_active?(state, lane_id),
    do: lane_busy?(state, lane_id) or blocked_request_for_lane?(state, lane_id)

  # Deferred lanes become runnable only when a lane goes idle or a blocking
  # request finishes; skip the scan for unrelated traffic.
  defp mark_deferred_release_due(%{deferred_frames: deferred_frames} = state, lane_id)
       when is_map_key(deferred_frames, lane_id),
       do: %{state | deferred_release_due: true}

  defp mark_deferred_release_due(state, _lane_id), do: state

  defp maybe_release_idle_lane_deferrals(%{deferred_release_due: true} = state),
    do: release_idle_lane_deferrals(%{state | deferred_release_due: false})

  defp maybe_release_idle_lane_deferrals(state), do: state

  defp release_idle_lane_deferrals(%{deferred_frames: deferred_frames} = state)
       when map_size(deferred_frames) == 0,
       do: state

  defp release_idle_lane_deferrals(state) do
    state.deferred_frames
    |> Map.keys()
    |> Enum.sort()
    |> Enum.reduce(state, fn lane_id, state ->
      if state.close_after_reply, do: state, else: drain_deferred_frames(state, lane_id)
    end)
  end

  defp handle_lane_message(state, message) do
    case message do
      {:native_lane_response, lane_id, iodata, request_bytes} ->
        {:handled, send_lane_responses(state, lane_id, iodata, 1, request_bytes)}

      {:native_lane_response, lane_id, iodata} ->
        {:handled, send_lane_responses(state, lane_id, iodata)}

      {:native_lane_response_budgeted, lane_id, iodata, request_bytes, lease} ->
        {:handled, send_lane_response_budgeted(state, lane_id, iodata, request_bytes, lease)}

      {:native_lane_responses, lane_id, iodata_list, done_count, request_bytes} ->
        {:handled, send_lane_responses(state, lane_id, iodata_list, done_count, request_bytes)}

      {:native_lane_responses, lane_id, iodata_list, done_count} ->
        {:handled, send_lane_responses(state, lane_id, iodata_list, done_count)}

      {:native_lane_responses_budgeted, lane_id, iodata_list, done_count, request_bytes, lease} ->
        {:handled,
         send_lane_responses_budgeted(
           state,
           lane_id,
           iodata_list,
           done_count,
           request_bytes,
           lease
         )}

      {:native_lane_outbound_overflow, lane_id, done_count, request_bytes} ->
        {:overflow, state, lane_id, done_count, request_bytes}

      {:native_lane_done, lane_id, request_bytes} ->
        {:handled, finish_inflight(state, lane_id, 1, request_bytes)}

      {:native_lane_done, lane_id} ->
        {:handled, finish_inflight(state, lane_id)}

      {:native_lane_done_many, lane_id, done_count, request_bytes} ->
        {:handled, finish_inflight(state, lane_id, done_count, request_bytes)}

      {:native_lane_done_many, lane_id, done_count} ->
        {:handled, finish_inflight(state, lane_id, done_count)}

      {:native_lane_acl_change, lane_id} ->
        {:handled, %{state | acl_lanes: Map.put(state.acl_lanes, lane_id, true)}}

      {:native_lane_acl_settled, lane_id} ->
        {:handled, %{state | acl_lanes: Map.delete(state.acl_lanes, lane_id)}}

      _other ->
        :unhandled
    end
  end

  defp dispatch_blocking_message(state, message) do
    case handle_blocking_message(state, message) do
      {:handled, state} ->
        if state.close_after_reply do
          cleanup_connection(state)
          state.transport.close(state.socket)
        else
          loop(state)
        end

      {:close, state} ->
        close_for_outbound_failure(state)

      :unhandled ->
        loop(state)
    end
  end

  defp handle_blocking_message(state, message) do
    case message do
      {:native_blocking_done, _meta, pid} ->
        case take_blocked_request(state, pid) do
          {nil, _state} ->
            :unhandled

          {request, state} ->
            Process.demonitor(request.monitor_ref, [:flush])
            state = finish_inflight(state, request.lane_id)
            {:handled, release_deferred_frames(state, request.lane_id)}
        end

      {:native_blocking_response_budgeted, _meta, pid, status, value, %OutboundBudget{} = lease} ->
        case take_blocked_request(state, pid) do
          {nil, _state} ->
            OutboundBudget.release(lease)
            acknowledge_blocking_outbound_release(pid, lease)
            :unhandled

          {request, state} ->
            Process.demonitor(request.monitor_ref, [:flush])
            state = finish_inflight(state, request.lane_id)
            result = send_guarded_blocking_response(state, request, status, value, lease)
            acknowledge_blocking_outbound_release(pid, lease)

            case result do
              :ok -> {:handled, release_deferred_frames(state, request.lane_id)}
              {:error, _reason} -> {:close, state}
            end
        end

      {:native_blocking_outbound_overflow, _meta, pid} ->
        case take_blocked_request(state, pid) do
          {nil, _state} ->
            :unhandled

          {request, state} ->
            Process.demonitor(request.monitor_ref, [:flush])
            {:close, finish_inflight(state, request.lane_id)}
        end

      {:native_blocking_response, _meta, pid, status, value} ->
        case take_blocked_request(state, pid) do
          {nil, _state} ->
            :unhandled

          {request, state} ->
            Process.demonitor(request.monitor_ref, [:flush])
            state = finish_inflight(state, request.lane_id)
            maybe_send_blocking_response(state, request, status, value)
            {:handled, release_deferred_frames(state, request.lane_id)}
        end

      {:DOWN, monitor_ref, :process, pid, reason} ->
        case Map.get(state.blocked_requests, pid) do
          %{monitor_ref: ^monitor_ref} ->
            {request, state} = take_blocked_request(state, pid)
            state = finish_inflight(state, request.lane_id)

            maybe_send_blocking_response(
              state,
              request,
              :error,
              "ERR native blocking command terminated: #{inspect(reason)}"
            )

            {:handled, release_deferred_frames(state, request.lane_id)}

          _missing_or_stale ->
            :unhandled
        end

      _other ->
        :unhandled
    end
  end

  defp flush_pending_responses(state, []), do: {state, []}

  defp flush_pending_responses(state, responses) do
    native_send(state, Enum.reverse(responses), :response)
    {state, []}
  end

  defp dispatch_barrier_failure(_frame, state, responses, decode_us, _reason) do
    # The frame that failed to cross the barrier must not overtake unresolved
    # work from the same lane. Close after any already-ordered responses.
    dispatch_frames(
      [],
      %{state | close_after_reply: true},
      responses,
      decode_us
    )
  end

  defp demonitor_lane(monitor_ref) do
    Process.demonitor(monitor_ref)

    receive do
      {:DOWN, ^monitor_ref, :process, _pid, _reason} -> :ok
    after
      0 -> :ok
    end
  end

  defp lane_barrier_timeout_ms do
    case Application.get_env(
           :ferricstore,
           :native_lane_barrier_timeout_ms,
           @default_lane_barrier_timeout_ms
         ) do
      timeout when is_integer(timeout) and timeout > 0 -> timeout
      _invalid -> @default_lane_barrier_timeout_ms
    end
  end

  defp lane_barrier_deadline(state) do
    timeout_ms = state.lane_barrier_timeout_ms || @default_lane_barrier_timeout_ms
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    deadline = min_lane_deadline(deadline, state.frame_assembly_deadline_ms)
    min_lane_deadline(deadline, state.chunk_assembly_deadline_ms)
  end

  defp min_lane_deadline(deadline, candidate) when is_integer(candidate),
    do: min(deadline, candidate)

  defp min_lane_deadline(deadline, _missing), do: deadline

  defp lane_barrier_timeout_error(lane_id),
    do: "ERR native lane #{lane_id} completion barrier timed out"

  defp lane_barrier_down_error(lane_id, reason),
    do: "ERR native lane #{lane_id} terminated before completion: #{inspect(reason)}"

  defp lane_barrier_outbound_error(lane_id),
    do: "ERR native lane #{lane_id} outbound response budget exceeded"

  defp reserve_queued_request(state, frame, decoded_bytes) do
    request_bytes = frame_memory_bytes(frame)
    lane_id = lane_id(frame)
    normal_lane_bytes = Map.get(state.lane_queued_request_bytes, lane_id, 0)

    lane_bytes =
      normal_lane_bytes +
        if state.deferred_queued_request_bytes == 0 do
          0
        else
          Map.get(state.deferred_lane_queued_request_bytes, lane_id, 0)
        end

    cond do
      state.queued_request_bytes + state.deferred_queued_request_bytes + request_bytes >
          state.max_queued_request_bytes_per_connection ->
        {:error, queued_request_limit_error(:connection, lane_id),
         discard_decoded_frame(state, decoded_bytes)}

      lane_bytes + request_bytes > state.max_queued_request_bytes_per_lane ->
        {:error, queued_request_limit_error(:lane, lane_id),
         discard_decoded_frame(state, decoded_bytes)}

      true ->
        next_state = %{
          state
          | decoded_retained_bytes: max(state.decoded_retained_bytes - decoded_bytes, 0),
            queued_request_bytes: state.queued_request_bytes + request_bytes,
            lane_queued_request_bytes:
              Map.put(state.lane_queued_request_bytes, lane_id, normal_lane_bytes + request_bytes)
        }

        case resize_inbound_accounting(next_state) do
          {:ok, next_state} ->
            {:ok, next_state, request_bytes}

          {:error, _reason} ->
            {:error, queued_request_limit_error(:server, lane_id),
             discard_decoded_frame(state, decoded_bytes)}
        end
    end
  end

  defp queued_request_limit_error(scope, lane_id) do
    {code, message, retry_after_ms} =
      case scope do
        :connection ->
          {"queued_request_bytes_exceeded",
           "ERR native connection queued request byte limit exceeded", 10}

        :lane ->
          {"queued_request_bytes_exceeded", "ERR native lane queued request byte limit exceeded",
           10}

        :server ->
          {"global_inbound_bytes_exceeded", "ERR native global inbound byte limit exceeded", 10}
      end

    %{
      "code" => code,
      "message" => message,
      "scope" => Atom.to_string(scope),
      "lane_id" => lane_id,
      "retry_after_ms" => retry_after_ms
    }
  end

  defp prepare_frame(frame, state) do
    with :ok <- validate_request_id(frame),
         :ok <- validate_request_flags(frame, state),
         {:ready, frame, state} <- Chunks.reassemble(frame, state),
         {:ok, frame} <- Chunks.maybe_uncompress(frame, state),
         :ok <- Chunks.validate_logical_size(frame, state) do
      {:ok, frame, state}
    else
      {:pending, state} -> {:pending, state}
      {:error, reason, state} -> {:error, reason, state}
      {:error, reason} -> {:error, reason, state}
    end
  end

  defp validate_request_id(frame) do
    if request_id(frame) == 0 do
      {:error, "ERR native request_id 0 is reserved for server events"}
    else
      :ok
    end
  end

  defp validate_request_flags(frame, state) do
    cond do
      Bitwise.band(flags(frame), @flag_trace) != 0 and not native_trace_enabled?() ->
        {:error, "ERR native trace flag is disabled"}

      Bitwise.band(flags(frame), @flag_compressed) != 0 and state.compression != :zlib ->
        {:error, "ERR native compressed frames are not supported before compression negotiation"}

      Bitwise.band(flags(frame), Bitwise.bnot(@supported_request_flags)) != 0 ->
        {:error, "ERR native request uses unsupported flags"}

      true ->
        :ok
    end
  end

  defp cleanup_connection(state) do
    unless Process.get(@cleanup_done_key, false) do
      Process.put(@cleanup_done_key, true)
      _cleared_state = Session.clear(state)
      Ferricstore.Flow.ClaimWaiters.cleanup(self())
      Ferricstore.Commands.Stream.cleanup_stream_waiters(self())
      InboundBudget.release(state.resource_budget, state.inbound_buffer_token)

      stop_requests(state)
      ConnRegistry.unregister(state.client_id, self())
    end

    :ok
  end

  defp stop_requests(state) do
    Enum.each(state.blocked_requests, fn {_pid, %{pid: pid}} ->
      Process.exit(pid, :shutdown)
    end)

    Enum.each(state.lanes, fn {_lane_id, pid} -> Lane.stop(pid) end)
  end

  defp cleanup_latest_connection do
    case Process.get(@cleanup_state_key) do
      %__MODULE__{} = state -> cleanup_connection(state)
      _missing -> :ok
    end
  end

  defp remember_connection_state(%__MODULE__{} = state) do
    Process.put(@cleanup_state_key, state)
    state
  end

  defp put_blocked_request(state, pid, monitor_ref, meta) do
    request = meta |> Map.put(:pid, pid) |> Map.put(:monitor_ref, monitor_ref)

    lane_counts = Map.update(state.blocked_lane_counts, meta.lane_id, 1, &(&1 + 1))

    state
    |> put_in([Access.key(:blocked_requests), pid], request)
    |> Map.put(:blocked_lane_counts, lane_counts)
    |> remember_connection_state()
  end

  defp take_blocked_request(state, pid) do
    case Map.pop(state.blocked_requests, pid) do
      {nil, _blocked_requests} ->
        {nil, state}

      {request, blocked_requests} ->
        lane_counts =
          case Map.fetch!(state.blocked_lane_counts, request.lane_id) do
            1 -> Map.delete(state.blocked_lane_counts, request.lane_id)
            count -> Map.put(state.blocked_lane_counts, request.lane_id, count - 1)
          end

        state = %{state | blocked_requests: blocked_requests, blocked_lane_counts: lane_counts}
        {request, mark_deferred_release_due(state, request.lane_id)}
    end
  end

  defp maybe_send_blocking_response(_state, %{no_reply: true}, _status, _value), do: :ok

  defp maybe_send_blocking_response(state, request, status, value) do
    native_send(
      state,
      Responses.encode_response(
        state,
        request.opcode,
        request.lane_id,
        request.request_id,
        status,
        value
      ),
      :response
    )
  end

  defp send_native_error(socket, transport, reason) do
    native_send(socket, transport, Codec.encode_response(0, 0, 0, :error, reason), :error)
  end

  defp safe_close(transport, socket) do
    transport.close(socket)
  rescue
    _error -> :ok
  catch
    _kind, _reason -> :ok
  end

  defp native_send(%__MODULE__{} = state, iodata, phase) do
    native_send(state.socket, state.transport, iodata, phase)
  end

  defp native_send(socket, transport, iodata, phase) do
    Send.send(socket, transport, iodata, phase, %{protocol: :native})
  end

  defp lane_id({lane_id, _opcode, _request_id, _flags, _body}), do: lane_id
  defp opcode({_lane_id, opcode, _request_id, _flags, _body}), do: opcode
  defp request_id({_lane_id, _opcode, request_id, _flags, _body}), do: request_id
  defp flags({_lane_id, _opcode, _request_id, flags, _body}), do: flags
  defp body({_lane_id, _opcode, _request_id, _flags, body}), do: body
  defp frame_memory_bytes(frame), do: FrameBuffer.retained_frame_bytes(byte_size(body(frame)))

  defp trace?(frame), do: Bitwise.band(flags(frame), @flag_trace) != 0

  defp native_trace_enabled?,
    do: Application.get_env(:ferricstore, :native_trace_enabled, false)

  defp trace_started_us(frame) do
    if trace?(frame), do: monotonic_us()
  end

  defp maybe_trace_frame(frame, _decode_us, nil), do: frame

  defp maybe_trace_frame(frame, decode_us, route_started_us) do
    now_us = monotonic_us()

    {:native_trace, frame,
     %{
       "server_decode_us" => decode_us,
       "server_route_us" => now_us - route_started_us,
       "server_lane_enqueue_us" => now_us
     }}
  end

  defp monotonic_us, do: System.monotonic_time(:microsecond)

  defp positive_timeout!(timeout, _name) when is_integer(timeout) and timeout > 0, do: timeout

  defp positive_timeout!(timeout, name) do
    raise ArgumentError, "#{name} must be a positive integer, got: #{inspect(timeout)}"
  end

  defp normalized_response_coalesce_max(value) when is_integer(value), do: max(value, 1)
  defp normalized_response_coalesce_max(_invalid), do: 1

  defp normalized_response_coalesce_bytes(value) when is_integer(value), do: value
  defp normalized_response_coalesce_bytes(_invalid), do: 0

  defp ensure_lane(state, lane_id) do
    case Map.fetch(state.lanes, lane_id) do
      {:ok, pid} ->
        {:ok, pid, state}

      :error when map_size(state.lanes) >= state.max_lanes ->
        {:error,
         %{
           "code" => "max_lanes_exceeded",
           "message" => "ERR native max lanes per connection exceeded",
           "scope" => "connection",
           "retry_after_ms" => 10
         }, state}

      :error ->
        start_lane(state, lane_id, :reap_idle_on_limit)
    end
  end

  # When the server-wide lane budget is full, this connection's own idle lanes
  # are stopped to make room before the new lane is refused.
  defp start_lane(state, lane_id, retry) do
    case Lane.start_link(self(), lane_id, state.command_state) do
      {:ok, pid} ->
        state = %{state | lanes: Map.put(state.lanes, lane_id, pid)}
        {:ok, pid, remember_connection_state(state)}

      {:error, {:limit, :lanes}} ->
        reaped = reap_idle_lanes(state, 0)

        if retry == :reap_idle_on_limit and map_size(reaped.lanes) < map_size(state.lanes) do
          start_lane(reaped, lane_id, :no_retry)
        else
          {:error,
           %{
             "code" => "global_lane_limit_exceeded",
             "message" => "ERR native global lane limit exceeded",
             "scope" => "server",
             "retry_after_ms" => 10
           }, reaped}
        end

      {:error, _reason} ->
        {:error,
         %{
           "code" => "resource_budget_unavailable",
           "message" => "ERR native resource budget unavailable",
           "scope" => "server",
           "retry_after_ms" => 10
         }, state}
    end
  end

  # A lane with nothing in flight, queued, deferred or blocked holds only its
  # process and its server-wide lane slot; its next frame starts a new lane.
  defp mark_lane_idle(%{lane_idle_ms: idle_ms} = state, lane_id)
       when is_integer(idle_ms) and is_map_key(state.lanes, lane_id) do
    state = %{
      state
      | lane_idle_at: Map.put(state.lane_idle_at, lane_id, System.monotonic_time(:millisecond))
    }

    schedule_lane_reap(state)
  end

  defp mark_lane_idle(state, _lane_id), do: state

  defp schedule_lane_reap(%{lane_reap_timer: nil, lane_idle_ms: idle_ms} = state)
       when is_integer(idle_ms) and map_size(state.lane_idle_at) > 0 do
    %{state | lane_reap_timer: Process.send_after(self(), :native_reap_idle_lanes, idle_ms)}
  end

  defp schedule_lane_reap(state), do: state

  defp reap_idle_lanes(%{multi_state: :none} = state, min_idle_ms) do
    now = System.monotonic_time(:millisecond)

    {lanes, idle_at} =
      Enum.reduce(state.lane_idle_at, {state.lanes, state.lane_idle_at}, fn
        {lane_id, idle_since}, {lanes, idle_at} ->
          cond do
            not idle_lane?(state, lane_id) ->
              {lanes, Map.delete(idle_at, lane_id)}

            now - idle_since >= min_idle_ms ->
              Lane.retire(Map.fetch!(lanes, lane_id))
              {Map.delete(lanes, lane_id), Map.delete(idle_at, lane_id)}

            true ->
              {lanes, idle_at}
          end
      end)

    if map_size(lanes) == map_size(state.lanes) do
      %{state | lane_idle_at: idle_at}
    else
      remember_connection_state(%{state | lanes: lanes, lane_idle_at: idle_at})
    end
  end

  defp reap_idle_lanes(state, _min_idle_ms), do: state

  defp idle_lane?(state, lane_id) do
    is_map_key(state.lanes, lane_id) and
      not is_map_key(state.lane_inflight, lane_id) and
      not is_map_key(state.deferred_lane_inflight, lane_id) and
      not is_map_key(state.lane_queued_request_bytes, lane_id) and
      not is_map_key(state.blocked_lane_counts, lane_id) and
      not is_map_key(state.deferred_frames, lane_id)
  end

  defp refresh_command_state_and_lanes(state) do
    old_command_state = state.command_state
    state = refresh_command_state(state)

    if state.command_state != old_command_state do
      Enum.each(state.lanes, fn {_lane_id, pid} ->
        Lane.update_command_state(pid, state.command_state)
      end)
    end

    state
  end

  defp lane_backlog_full?(state, lane_id) do
    is_integer(state.lane_max_queue) and state.lane_max_queue >= 0 and
      Map.get(state.lane_inflight, lane_id, 0) +
        if state.deferred_inflight_total == 0 do
          0
        else
          Map.get(state.deferred_lane_inflight, lane_id, 0)
        end > state.lane_max_queue
  end

  defp refresh_command_state(state) do
    command_state = %{
      client_id: state.client_id,
      client_name: state.client_name,
      created_at: state.created_at,
      peer: state.peer,
      instance_ctx: state.instance_ctx,
      stats_counter: state.stats_counter,
      authenticated: state.authenticated,
      require_auth: state.require_auth,
      username: state.username,
      acl_cache: state.acl_cache,
      trusted_request_context_users: state.trusted_request_context_users,
      event_subscriptions: state.event_subscriptions,
      flow_wake_subscription: state.flow_wake_subscription,
      multi_state: state.multi_state,
      multi_queue: state.multi_queue,
      multi_queue_count: state.multi_queue_count,
      multi_queue_bytes: state.multi_queue_bytes,
      multi_queue_byte_limit: state.multi_queue_byte_limit,
      multi_error: state.multi_error,
      session_byte_token: state.session_byte_token,
      watched_keys: state.watched_keys,
      watched_key_bytes: state.watched_key_bytes,
      watch_key_limit: state.watch_key_limit,
      watch_key_byte_limit: state.watch_key_byte_limit,
      sandbox_namespace: state.sandbox_namespace,
      pubsub_channels: state.pubsub_channels,
      pubsub_patterns: state.pubsub_patterns,
      pubsub_shard_channels: state.pubsub_shard_channels,
      pubsub_subscription_bytes: state.pubsub_subscription_bytes,
      pubsub_subscription_token: state.pubsub_subscription_token,
      max_pubsub_subscription_bytes: state.max_pubsub_subscription_bytes,
      compression: state.compression,
      compact_flow_responses: state.compact_flow_responses,
      compact_response_codecs: state.compact_response_codecs,
      max_frame_bytes: state.max_frame_bytes,
      response_chunk_bytes: state.response_chunk_bytes,
      max_response_bytes: state.max_response_bytes,
      max_outbound_bytes: state.max_outbound_bytes,
      outbound_counter: state.outbound_counter,
      resource_budget: state.resource_budget,
      close_after_reply: false
    }

    %{state | command_state: command_state}
  end

  defp reserve_inflight(state, lane_id) do
    regular_lane_count = Map.get(state.lane_inflight, lane_id, 0)

    lane_count =
      regular_lane_count +
        if state.deferred_inflight_total == 0 do
          0
        else
          Map.get(state.deferred_lane_inflight, lane_id, 0)
        end

    cond do
      state.inflight_total + state.deferred_inflight_total >=
          state.max_inflight_per_connection ->
        {:error,
         %{
           "code" => "flow_control_window_exhausted",
           "message" => "ERR native connection inflight window exhausted",
           "scope" => "connection",
           "retry_after_ms" => 1
         }}

      lane_count >= state.max_inflight_per_lane ->
        {:error,
         %{
           "code" => "flow_control_window_exhausted",
           "message" => "ERR native lane inflight window exhausted",
           "scope" => "lane",
           "lane_id" => lane_id,
           "retry_after_ms" => 1
         }}

      true ->
        {:ok,
         %{
           state
           | inflight_total: state.inflight_total + 1,
             lane_inflight: Map.put(state.lane_inflight, lane_id, regular_lane_count + 1)
         }}
    end
  end

  defp finish_inflight(state, lane_id), do: finish_inflight(state, lane_id, 1)
  defp finish_inflight(state, lane_id, count), do: finish_inflight(state, lane_id, count, 0)

  defp finish_inflight(state, lane_id, count, request_bytes) do
    lane_count = max(Map.get(state.lane_inflight, lane_id, 0) - count, 0)

    lane_inflight =
      if lane_count == 0,
        do: Map.delete(state.lane_inflight, lane_id),
        else: Map.put(state.lane_inflight, lane_id, lane_count)

    state = %{
      state
      | inflight_total: max(state.inflight_total - count, 0),
        lane_inflight: lane_inflight
    }

    state =
      if lane_count == 0,
        do: state |> mark_deferred_release_due(lane_id) |> mark_lane_idle(lane_id),
        else: state

    release_queued_request_bytes(state, lane_id, request_bytes)
  end

  defp release_queued_request_bytes(state, _lane_id, 0), do: state

  defp release_queued_request_bytes(state, lane_id, request_bytes)
       when is_integer(request_bytes) and request_bytes > 0 do
    lane_bytes = Map.get(state.lane_queued_request_bytes, lane_id, 0)
    released_bytes = min(request_bytes, lane_bytes)
    remaining_lane_bytes = lane_bytes - released_bytes

    lane_queued_request_bytes =
      if remaining_lane_bytes == 0 do
        Map.delete(state.lane_queued_request_bytes, lane_id)
      else
        Map.put(state.lane_queued_request_bytes, lane_id, remaining_lane_bytes)
      end

    state = %{
      state
      | queued_request_bytes: max(state.queued_request_bytes - released_bytes, 0),
        lane_queued_request_bytes: lane_queued_request_bytes
    }

    case resize_inbound_accounting(state) do
      {:ok, state} -> state
      {:error, _reason} -> state
    end
  end

  defp maybe_send_event(state, event, payload) do
    if MapSet.member?(state.event_subscriptions, event) do
      native_send(
        state,
        Responses.encode_event(
          state,
          Commands.event_opcode(),
          %{
            event: event,
            payload: payload,
            at_ms: System.system_time(:millisecond)
          }
        ),
        :event
      )
    end

    :ok
  end

  defp send_pubsub_events(state, first_event) do
    case deliver_pubsub_events(state, first_event) do
      {:ok, next_message} -> continue_after_pubsub_events(state, next_message)
      :error -> close_for_outbound_failure(state)
    end
  end

  # Returns the first non-pubsub message the coalescer pulled, if any, so the
  # caller handles it next in arrival order.
  defp deliver_pubsub_events(state, first_event) do
    {events, next_message} =
      PubSubCoalescer.collect(
        first_event,
        state.response_coalesce_max,
        state.response_coalesce_bytes
      )

    case prepare_pubsub_events(state, events) do
      {:ok, frames, leases} ->
        result =
          try do
            native_send(state, Enum.reverse(frames), :event)
          after
            release_pubsub_leases(leases)
          end

        case result do
          :ok -> {:ok, next_message}
          {:error, _reason} -> :error
        end

      {:error, leases} ->
        release_pubsub_leases(leases)
        :error
    end
  end

  defp continue_after_pubsub_events(state, nil), do: loop(state)

  defp continue_after_pubsub_events(state, barrier),
    do: dispatch_connection_message(state, barrier)

  defp send_pubsub_batch(state, channel, messages, lease, prepared) do
    case deliver_pubsub_batch(state, channel, messages, lease, prepared) do
      :ok -> loop(state)
      :error -> close_for_outbound_failure(state)
    end
  end

  defp deliver_pubsub_batch_message(state, {:pubsub_messages, channel, messages}),
    do: deliver_pubsub_batch(state, channel, messages, nil, nil)

  defp deliver_pubsub_batch_message(
         state,
         {:pubsub_messages, channel, messages, %OutboundBudget{} = lease}
       ),
       do: deliver_pubsub_batch(state, channel, messages, lease, nil)

  defp deliver_pubsub_batch_message(
         state,
         {:pubsub_messages, channel, messages, %PreparedPubSubBatch{} = prepared, lease}
       ),
       do: deliver_pubsub_batch(state, channel, messages, lease, prepared)

  defp deliver_pubsub_batch_message(_state, _unknown), do: :error

  defp deliver_pubsub_batch(state, channel, messages, lease, prepared) do
    encoded =
      if pubsub_batch_codec_selected?(state) do
        safe_encode_guarded_pubsub_batch(state, channel, messages, prepared)
      else
        descriptors = Enum.map(messages, &{:message, channel, &1})
        safe_encode_guarded_pubsub_events(state, descriptors)
      end

    case encoded do
      {:ok, frames} ->
        case ensure_pubsub_batch_iodata(lease, frames) do
          {:ok, lease} ->
            result =
              try do
                native_send(state, frames, :event)
              after
                OutboundBudget.release(lease)
              end

            case result do
              :ok -> :ok
              {:error, _reason} -> :error
            end

          {:error, _reason} ->
            OutboundBudget.release(lease)
            :error
        end

      {:error, _reason} ->
        OutboundBudget.release(lease)
        :error
    end
  end

  defp ensure_pubsub_batch_iodata(nil, _iodata), do: {:ok, nil}

  defp ensure_pubsub_batch_iodata(%OutboundBudget{} = lease, iodata),
    do: OutboundBudget.ensure_iodata(lease, iodata)

  defp prepare_pubsub_events(state, events) do
    descriptors = Enum.map(events, &pubsub_event_descriptor/1)

    case safe_encode_guarded_pubsub_events(state, descriptors) do
      {:ok, frames} -> ensure_pubsub_event_frames(events, frames, [], [])
      {:error, _reason} -> {:error, pubsub_event_leases(events)}
    end
  end

  defp ensure_pubsub_event_frames([], [], frames, leases), do: {:ok, frames, leases}

  defp ensure_pubsub_event_frames([event | events], [iodata | frames], prepared, leases) do
    lease = pubsub_event_lease(event)

    case ensure_pubsub_event_iodata(lease, iodata) do
      {:ok, lease} ->
        leases = if lease == nil, do: leases, else: [lease | leases]
        ensure_pubsub_event_frames(events, frames, [iodata | prepared], leases)

      {:error, _reason} ->
        {:error, leases ++ pubsub_event_leases([event | events])}
    end
  end

  defp pubsub_event_descriptor({:pubsub_message, channel, message}),
    do: {:message, channel, message}

  defp pubsub_event_descriptor({:pubsub_message, channel, message, _lease}),
    do: {:message, channel, message}

  defp pubsub_event_descriptor({:pubsub_pmessage, pattern, channel, message}),
    do: {:pmessage, pattern, channel, message}

  defp pubsub_event_descriptor({:pubsub_pmessage, pattern, channel, message, _lease}),
    do: {:pmessage, pattern, channel, message}

  defp pubsub_event_descriptor({:pubsub_smessage, channel, message}),
    do: {:smessage, channel, message}

  defp pubsub_event_descriptor({:pubsub_smessage, channel, message, _lease}),
    do: {:smessage, channel, message}

  defp pubsub_event_lease({:pubsub_message, _channel, _message, lease}), do: lease

  defp pubsub_event_lease({:pubsub_pmessage, _pattern, _channel, _message, lease}), do: lease

  defp pubsub_event_lease({:pubsub_smessage, _channel, _message, lease}), do: lease

  defp pubsub_event_lease(_unbudgeted), do: nil

  defp ensure_pubsub_event_iodata(nil, _iodata), do: {:ok, nil}

  defp ensure_pubsub_event_iodata(%OutboundBudget{} = lease, iodata) do
    OutboundBudget.ensure_iodata(lease, iodata)
  end

  defp pubsub_event_leases(events) do
    Enum.flat_map(events, fn
      {:pubsub_message, _channel, _message, %OutboundBudget{} = lease} -> [lease]
      {:pubsub_pmessage, _pattern, _channel, _message, %OutboundBudget{} = lease} -> [lease]
      {:pubsub_smessage, _channel, _message, %OutboundBudget{} = lease} -> [lease]
      _unbudgeted -> []
    end)
  end

  defp release_pubsub_leases([]), do: :ok
  defp release_pubsub_leases([lease]), do: OutboundBudget.release(lease)
  defp release_pubsub_leases(leases), do: OutboundBudget.release_many(leases)

  defp safe_encode_guarded_pubsub_events(state, descriptors) do
    {:ok,
     Responses.encode_pubsub_events(
       state,
       Commands.event_opcode(),
       descriptors,
       System.system_time(:millisecond)
     )}
  rescue
    error -> {:error, error}
  catch
    kind, reason -> {:error, {kind, reason}}
  end

  defp safe_encode_guarded_pubsub_batch(state, channel, messages, nil) do
    {:ok,
     Responses.encode_pubsub_message_batch(
       state,
       Commands.event_opcode(),
       channel,
       messages,
       System.system_time(:millisecond)
     )}
  rescue
    error -> {:error, error}
  catch
    kind, reason -> {:error, {kind, reason}}
  end

  defp safe_encode_guarded_pubsub_batch(
         state,
         _channel,
         _messages,
         %PreparedPubSubBatch{} = prepared
       ) do
    {:ok,
     Responses.encode_prepared_pubsub_message_batch(
       state,
       Commands.event_opcode(),
       prepared
     )}
  rescue
    error -> {:error, error}
  catch
    kind, reason -> {:error, {kind, reason}}
  end

  defp pubsub_batch_codec_selected?(state) do
    state
    |> Map.get(:compact_response_codecs, MapSet.new())
    |> MapSet.member?("pubsub_batch_v1")
  end

  defp close_for_outbound_failure(state) do
    cleanup_connection(state)
    state.transport.close(state.socket)
  end

  defp send_guarded_blocking_response(state, request, status, value, lease) do
    case safe_encode_guarded_blocking_response(state, request, status, value) do
      {:ok, iodata} ->
        case OutboundBudget.ensure_iodata(lease, iodata) do
          {:ok, lease} ->
            try do
              native_send(state, iodata, :response)
            after
              OutboundBudget.release(lease)
            end

          {:error, reason} ->
            OutboundBudget.release(lease)
            {:error, reason}
        end

      {:error, reason} ->
        OutboundBudget.release(lease)
        {:error, reason}
    end
  end

  defp safe_encode_guarded_blocking_response(state, request, status, value) do
    {:ok,
     Responses.encode_response(
       state,
       request.opcode,
       request.lane_id,
       request.request_id,
       status,
       value
     )}
  rescue
    error -> {:error, error}
  catch
    kind, reason -> {:error, {kind, reason}}
  end

  defp acknowledge_blocking_outbound_release(pid, %OutboundBudget{resource_token: token}) do
    send(pid, {:native_blocking_outbound_released, token})
    :ok
  end

  defp send_lane_responses(state, lane_id, iodata) do
    send_lane_responses(state, lane_id, [iodata], 1, 0, [])
  end

  defp send_lane_responses(state, lane_id, iodata_list, done_count) do
    send_lane_responses(state, lane_id, iodata_list, done_count, 0, [])
  end

  defp send_lane_responses(state, lane_id, iodata_list, done_count, request_bytes) do
    send_lane_responses(state, lane_id, iodata_list, done_count, request_bytes, [])
  end

  defp send_lane_response_budgeted(state, lane_id, iodata, request_bytes, lease) do
    send_lane_responses(state, lane_id, [iodata], 1, request_bytes, [lease])
  end

  defp send_lane_responses_budgeted(
         state,
         lane_id,
         iodata,
         done_count,
         request_bytes,
         lease
       ) do
    send_lane_responses(state, lane_id, iodata, done_count, request_bytes, [lease])
  end

  defp send_lane_responses(
         state,
         lane_id,
         iodata_list,
         done_count,
         request_bytes,
         leases
       ) do
    state = finish_inflight(state, lane_id, done_count, request_bytes)
    responses = Enum.reverse(iodata_list)

    {state, responses, leases} =
      collect_ready_lane_responses(
        state,
        responses,
        done_count,
        Responses.coalesce_iodata_size(state, responses),
        leases
      )

    try do
      native_send(state, Enum.reverse(responses), :response)
    after
      Enum.each(leases, &OutboundBudget.release/1)
    end

    state
  end

  defp collect_ready_lane_responses(state, acc, scanned, bytes, leases) do
    cond do
      scanned >= state.response_coalesce_max ->
        {state, acc, leases}

      Responses.coalesce_bytes_reached?(state, bytes) ->
        {state, acc, leases}

      true ->
        receive do
          {:native_lane_response_budgeted, lane_id, iodata, request_bytes, lease} ->
            state = finish_inflight(state, lane_id, 1, request_bytes)

            collect_ready_lane_responses(
              state,
              [iodata | acc],
              scanned + 1,
              Responses.coalesce_add_iodata_size(state, bytes, iodata),
              [lease | leases]
            )

          {:native_lane_response, lane_id, iodata, request_bytes} ->
            state = finish_inflight(state, lane_id, 1, request_bytes)

            collect_ready_lane_responses(
              state,
              [iodata | acc],
              scanned + 1,
              Responses.coalesce_add_iodata_size(state, bytes, iodata),
              leases
            )

          {:native_lane_response, lane_id, iodata} ->
            state = finish_inflight(state, lane_id)

            collect_ready_lane_responses(
              state,
              [iodata | acc],
              scanned + 1,
              Responses.coalesce_add_iodata_size(state, bytes, iodata),
              leases
            )

          {:native_lane_responses_budgeted, lane_id, iodata_list, done_count, request_bytes,
           lease} ->
            state = finish_inflight(state, lane_id, done_count, request_bytes)

            collect_ready_lane_responses(
              state,
              Enum.reverse(iodata_list) ++ acc,
              scanned + done_count,
              Responses.coalesce_add_iodata_size(state, bytes, iodata_list),
              [lease | leases]
            )

          {:native_lane_responses, lane_id, iodata_list, done_count, request_bytes} ->
            state = finish_inflight(state, lane_id, done_count, request_bytes)

            collect_ready_lane_responses(
              state,
              Enum.reverse(iodata_list) ++ acc,
              scanned + done_count,
              Responses.coalesce_add_iodata_size(state, bytes, iodata_list),
              leases
            )

          {:native_lane_responses, lane_id, iodata_list, done_count} ->
            state = finish_inflight(state, lane_id, done_count)

            collect_ready_lane_responses(
              state,
              Enum.reverse(iodata_list) ++ acc,
              scanned + done_count,
              Responses.coalesce_add_iodata_size(state, bytes, iodata_list),
              leases
            )

          {:native_lane_done, lane_id, request_bytes} ->
            state = finish_inflight(state, lane_id, 1, request_bytes)
            collect_ready_lane_responses(state, acc, scanned + 1, bytes, leases)

          {:native_lane_done, lane_id} ->
            state = finish_inflight(state, lane_id)
            collect_ready_lane_responses(state, acc, scanned + 1, bytes, leases)

          {:native_lane_done_many, lane_id, done_count, request_bytes} ->
            state = finish_inflight(state, lane_id, done_count, request_bytes)
            collect_ready_lane_responses(state, acc, scanned + done_count, bytes, leases)

          {:native_lane_done_many, lane_id, done_count} ->
            state = finish_inflight(state, lane_id, done_count)
            collect_ready_lane_responses(state, acc, scanned + done_count, bytes, leases)
        after
          0 -> {state, acc, leases}
        end
    end
  end
end
