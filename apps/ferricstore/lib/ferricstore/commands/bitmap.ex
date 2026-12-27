defmodule Ferricstore.Commands.Bitmap do
  alias Ferricstore.Commands.Bitmap.Args
  alias Ferricstore.Commands.Bitmap.Bits
  alias Ferricstore.Commands.Bitmap.Destination
  alias Ferricstore.Store.DiskAdmission
  alias Ferricstore.Store.Ops
  alias Ferricstore.Store.ReadResult

  @moduledoc """
  Handles Redis bitmap commands: SETBIT, GETBIT, BITCOUNT, BITPOS, BITOP.
  Each handler takes the uppercased command name, a list of string arguments,
  and an injected store map. Returns plain Elixir terms — the connection layer
  handles wire encoding.

  Bitmap commands operate on string values at the bit level. Bits are numbered
  from the most significant bit (MSB) of the first byte: bit 0 is the MSB of
  byte 0 (value 128), bit 7 is the LSB of byte 0 (value 1), bit 8 is the MSB
  of byte 1, and so on. This matches Redis bit ordering.

  Since FerricStore uses an append-only Bitcask storage engine, all write
  operations (SETBIT, BITOP) perform a read-modify-write cycle.

  ## Supported commands

    * `SETBIT key offset value` — set or clear the bit at `offset`; returns old bit
    * `GETBIT key offset` — returns the bit value at `offset`
    * `BITCOUNT key [start end [BYTE|BIT]]` — count set bits in a range
    * `BITPOS key bit [start [end [BYTE|BIT]]]` — find first 0 or 1 bit
    * `BITOP operation destkey key [key ...]` — bitwise AND/OR/XOR/NOT
  """

  import Bitwise

  @bitcount_chunk_bytes 64 * 1024

  @doc """
  Handles a bitmap command.

  ## Parameters

    - `cmd` - Uppercased command name (e.g. `"SETBIT"`, `"GETBIT"`)
    - `args` - List of string arguments
    - `store` - Injected store map with `get`, `put` callbacks

  ## Returns

  Plain Elixir term: integer, or `{:error, message}`.
  """
  @spec handle(binary(), [binary()], map()) :: term()
  def handle(cmd, args, store)

  # ---------------------------------------------------------------------------
  # SETBIT key offset value
  # ---------------------------------------------------------------------------

  def handle("SETBIT", [key, offset_str, bit_str], store) do
    with :ok <- Destination.ensure_string_key(key, store),
         {:ok, offset} <- Args.parse_non_negative_integer(offset_str, "bit offset"),
         :ok <- Args.check_bit_offset(offset),
         {:ok, bit_val} <- Args.parse_bit_value(bit_str),
         :ok <- validate_setbit_target_size(store, offset) do
      case setbit_noop_from_store(store, key, offset, bit_val) do
        {:ok, old_bit} -> old_bit
        {:error, _reason} = error -> error
        :unknown -> setbit_rewrite(key, offset, bit_val, store)
      end
    end
  end

  def handle("SETBIT", _args, _store) do
    {:error, "ERR wrong number of arguments for 'setbit' command"}
  end

  # ---------------------------------------------------------------------------
  # GETBIT key offset
  # ---------------------------------------------------------------------------

  def handle("GETBIT", [key, offset_str], store) do
    with :ok <- Destination.ensure_string_key(key, store),
         {:ok, offset} <- Args.parse_non_negative_integer(offset_str, "bit offset"),
         :ok <- Args.check_bit_offset(offset) do
      byte_index = div(offset, 8)

      case byte_index_outside_value?(store, key, byte_index) do
        true -> 0
        false -> getbit_from_byte(store, key, byte_index, offset)
        {:error, _reason} = error -> error
      end
    end
  end

  def handle("GETBIT", _args, _store) do
    {:error, "ERR wrong number of arguments for 'getbit' command"}
  end

  # ---------------------------------------------------------------------------
  # BITCOUNT key [start end [BYTE|BIT]]
  # ---------------------------------------------------------------------------

  def handle("BITCOUNT", [key], store) do
    with :ok <- Destination.ensure_string_key(key, store) do
      case bitcount_all_from_store(store, key) do
        {:ok, count} ->
          count

        {:error, _reason} = error ->
          error

        :unknown ->
          with {:ok, current} <- read_string_or_empty(store, key) do
            Bits.popcount(current)
          end
      end
    end
  end

  def handle("BITCOUNT", [key, start_str, end_str | rest], store) do
    mode = Args.parse_bitcount_mode(rest)

    with :ok <- Destination.ensure_string_key(key, store),
         {:ok, mode} <- mode,
         {:ok, start_idx} <- Args.parse_integer(start_str),
         {:ok, end_idx} <- Args.parse_integer(end_str) do
      if bitcount_range_empty_without_value?(store, key, mode, start_idx, end_idx) do
        0
      else
        case bitcount_range_from_store(store, key, mode, start_idx, end_idx) do
          {:ok, count} ->
            count

          {:error, _reason} = error ->
            error

          :unknown ->
            with {:ok, current} <- read_string_or_empty(store, key) do
              case mode do
                :byte -> Bits.bitcount_byte_range(current, start_idx, end_idx)
                :bit -> Bits.bitcount_bit_range(current, start_idx, end_idx)
              end
            end
        end
      end
    end
  end

  def handle("BITCOUNT", [], _store) do
    {:error, "ERR wrong number of arguments for 'bitcount' command"}
  end

  def handle("BITCOUNT", [_key, _start], _store) do
    {:error, "ERR syntax error"}
  end

  # ---------------------------------------------------------------------------
  # BITPOS key bit [start [end [BYTE|BIT]]]
  # ---------------------------------------------------------------------------

  def handle("BITPOS", [key, bit_str], store) do
    with :ok <- Destination.ensure_string_key(key, store),
         {:ok, bit_val} <- Args.parse_bitpos_bit(bit_str) do
      case bitpos_all_from_store(store, key, bit_val) do
        {:ok, pos} ->
          pos

        {:error, _reason} = error ->
          error

        :unknown ->
          bitpos_read(store, key, bit_val, fn current ->
            Bits.bitpos_byte_range(current, bit_val, 0, byte_size(current) - 1, false)
          end)
      end
    end
  end

  def handle("BITPOS", [key, bit_str, start_str], store) do
    with :ok <- Destination.ensure_string_key(key, store),
         {:ok, bit_val} <- Args.parse_bitpos_bit(bit_str),
         {:ok, start_idx} <- Args.parse_integer(start_str) do
      case bitpos_byte_range_from_size(store, key, bit_val, start_idx, nil, false) do
        {:ok, result} ->
          result

        {:error, _reason} = error ->
          error

        :unknown ->
          case bitpos_byte_range_from_store(store, key, bit_val, start_idx, nil, false) do
            {:ok, result} ->
              result

            {:error, _reason} = error ->
              error

            :unknown ->
              bitpos_read(store, key, bit_val, fn current ->
                len = byte_size(current)
                start_resolved = Bits.resolve_index(start_idx, len)
                Bits.bitpos_byte_range(current, bit_val, start_resolved, len - 1, false)
              end)
          end
      end
    end
  end

  def handle("BITPOS", [key, bit_str, start_str, end_str | rest], store) do
    mode = Args.parse_bitcount_mode(rest)

    with :ok <- Destination.ensure_string_key(key, store),
         {:ok, mode} <- mode,
         {:ok, bit_val} <- Args.parse_bitpos_bit(bit_str),
         {:ok, start_idx} <- Args.parse_integer(start_str),
         {:ok, end_idx} <- Args.parse_integer(end_str) do
      case mode do
        :byte ->
          case bitpos_byte_range_from_size(store, key, bit_val, start_idx, end_idx, true) do
            {:ok, result} ->
              result

            {:error, _reason} = error ->
              error

            :unknown ->
              case bitpos_byte_range_from_store(store, key, bit_val, start_idx, end_idx, true) do
                {:ok, result} ->
                  result

                {:error, _reason} = error ->
                  error

                :unknown ->
                  bitpos_read(store, key, bit_val, fn current ->
                    len = byte_size(current)
                    s = Bits.resolve_index(start_idx, len)
                    e = Bits.resolve_index(end_idx, len)
                    Bits.bitpos_byte_range(current, bit_val, s, e, true)
                  end)
              end
          end

        :bit ->
          case bitpos_bit_range_from_size(store, key, start_idx, end_idx) do
            {:ok, result} ->
              result

            {:error, _reason} = error ->
              error

            :unknown ->
              case bitpos_bit_range_from_store(store, key, bit_val, start_idx, end_idx) do
                {:ok, result} ->
                  result

                {:error, _reason} = error ->
                  error

                :unknown ->
                  bitpos_bit_range_value(store, key, bit_val, start_idx, end_idx)
              end
          end
      end
    end
  end

  def handle("BITPOS", [], _store) do
    {:error, "ERR wrong number of arguments for 'bitpos' command"}
  end

  def handle("BITPOS", [_key], _store) do
    {:error, "ERR wrong number of arguments for 'bitpos' command"}
  end

  # ---------------------------------------------------------------------------
  # BITOP operation destkey key [key ...]
  # ---------------------------------------------------------------------------

  def handle("BITOP", [op_str, destkey | source_keys], store) when source_keys != [] do
    op = String.upcase(op_str)

    DiskAdmission.admit(store, [destkey], fn ->
      with {:ok, result} <- execute_bitop(op, source_keys, store) do
        write_bitop_result(store, destkey, result)
      end
    end)
  end

  def handle("BITOP", _args, _store) do
    {:error, "ERR wrong number of arguments for 'bitop' command"}
  end

  @spec handle_ast(term(), map()) :: term()
  def handle_ast(ast, store)

  # Redis's errors for a SETBIT or GETBIT offset or bit it cannot use (the
  # parsed form reached an internal "unsupported AST" error for them).
  def handle_ast({:setbit, _key, offset, _bit}, _store)
      when not (is_integer(offset) and offset >= 0),
      do: {:error, "ERR bit offset is not an integer or out of range"}

  def handle_ast({:setbit, _key, _offset, bit}, _store) when bit not in [0, 1],
    do: {:error, "ERR bit is not an integer or out of range"}

  def handle_ast({:getbit, _key, offset}, _store) when not (is_integer(offset) and offset >= 0),
    do: {:error, "ERR bit offset is not an integer or out of range"}

  def handle_ast({:bitcount, _key, {:error, reason}}, _store), do: {:error, reason}
  def handle_ast({:bitpos, _key, {:error, reason}}, _store), do: {:error, reason}
  def handle_ast({:bitpos, _key, _bit, {:error, reason}}, _store), do: {:error, reason}
  def handle_ast({:bitop, {:error, reason}}, _store), do: {:error, reason}

  def handle_ast({:setbit, key, offset, bit_val}, store)
      when is_integer(offset) and offset >= 0 and bit_val in [0, 1] do
    with :ok <- Destination.ensure_string_key(key, store),
         :ok <- Args.check_bit_offset(offset),
         :ok <- validate_setbit_target_size(store, offset) do
      case setbit_noop_from_store(store, key, offset, bit_val) do
        {:ok, old_bit} -> old_bit
        {:error, _reason} = error -> error
        :unknown -> setbit_rewrite(key, offset, bit_val, store)
      end
    end
  end

  def handle_ast({:getbit, key, offset}, store) when is_integer(offset) and offset >= 0 do
    with :ok <- Destination.ensure_string_key(key, store),
         :ok <- Args.check_bit_offset(offset) do
      byte_index = div(offset, 8)

      case byte_index_outside_value?(store, key, byte_index) do
        true -> 0
        false -> getbit_from_byte(store, key, byte_index, offset)
        {:error, _reason} = error -> error
      end
    end
  end

  def handle_ast({:getbit, _key, _offset}, _store),
    do: {:error, "ERR bit offset is not an integer or out of range"}

  def handle_ast({:bitcount, key}, store) do
    with :ok <- Destination.ensure_string_key(key, store) do
      case bitcount_all_from_store(store, key) do
        {:ok, count} ->
          count

        {:error, _reason} = error ->
          error

        :unknown ->
          with {:ok, current} <- read_string_or_empty(store, key) do
            Bits.popcount(current)
          end
      end
    end
  end

  def handle_ast({:bitcount, key, {start_idx, end_idx, mode}}, store)
      when is_integer(start_idx) and is_integer(end_idx) and mode in [:byte, :bit] do
    with :ok <- Destination.ensure_string_key(key, store) do
      if bitcount_range_empty_without_value?(store, key, mode, start_idx, end_idx) do
        0
      else
        case bitcount_range_from_store(store, key, mode, start_idx, end_idx) do
          {:ok, count} ->
            count

          {:error, _reason} = error ->
            error

          :unknown ->
            with {:ok, current} <- read_string_or_empty(store, key) do
              case mode do
                :byte -> Bits.bitcount_byte_range(current, start_idx, end_idx)
                :bit -> Bits.bitcount_bit_range(current, start_idx, end_idx)
              end
            end
        end
      end
    end
  end

  def handle_ast({:bitpos, key, bit_val, :all}, store) when bit_val in [0, 1] do
    with :ok <- Destination.ensure_string_key(key, store) do
      case bitpos_all_from_store(store, key, bit_val) do
        {:ok, pos} ->
          pos

        {:error, _reason} = error ->
          error

        :unknown ->
          bitpos_read(store, key, bit_val, fn current ->
            Bits.bitpos_byte_range(current, bit_val, 0, byte_size(current) - 1, false)
          end)
      end
    end
  end

  def handle_ast({:bitpos, key, bit_val, {:start, start_idx}}, store)
      when bit_val in [0, 1] and is_integer(start_idx) do
    with :ok <- Destination.ensure_string_key(key, store) do
      case bitpos_byte_range_from_size(store, key, bit_val, start_idx, nil, false) do
        {:ok, result} ->
          result

        {:error, _reason} = error ->
          error

        :unknown ->
          case bitpos_byte_range_from_store(store, key, bit_val, start_idx, nil, false) do
            {:ok, result} ->
              result

            {:error, _reason} = error ->
              error

            :unknown ->
              bitpos_read(store, key, bit_val, fn current ->
                len = byte_size(current)
                start_resolved = Bits.resolve_index(start_idx, len)
                Bits.bitpos_byte_range(current, bit_val, start_resolved, len - 1, false)
              end)
          end
      end
    end
  end

  def handle_ast({:bitpos, key, bit_val, {start_idx, end_idx, mode}}, store)
      when bit_val in [0, 1] and is_integer(start_idx) and is_integer(end_idx) and
             mode in [:byte, :bit] do
    with :ok <- Destination.ensure_string_key(key, store) do
      case mode do
        :byte ->
          case bitpos_byte_range_from_size(store, key, bit_val, start_idx, end_idx, true) do
            {:ok, result} ->
              result

            {:error, _reason} = error ->
              error

            :unknown ->
              case bitpos_byte_range_from_store(store, key, bit_val, start_idx, end_idx, true) do
                {:ok, result} ->
                  result

                {:error, _reason} = error ->
                  error

                :unknown ->
                  bitpos_read(store, key, bit_val, fn current ->
                    len = byte_size(current)
                    s = Bits.resolve_index(start_idx, len)
                    e = Bits.resolve_index(end_idx, len)
                    Bits.bitpos_byte_range(current, bit_val, s, e, true)
                  end)
              end
          end

        :bit ->
          case bitpos_bit_range_from_size(store, key, start_idx, end_idx) do
            {:ok, result} ->
              result

            {:error, _reason} = error ->
              error

            :unknown ->
              case bitpos_bit_range_from_store(store, key, bit_val, start_idx, end_idx) do
                {:ok, result} ->
                  result

                {:error, _reason} = error ->
                  error

                :unknown ->
                  bitpos_bit_range_value(store, key, bit_val, start_idx, end_idx)
              end
          end
      end
    end
  end

  # A destination that is also a source is read and then written back, which
  # undid a SETBIT to it in between. Then, where it can, BITOP runs as a
  # one-command transaction, applied by the shard with nothing in between.
  def handle_ast({:bitop, op, destkey, source_keys} = ast, store)
      when op in [:band, :bor, :bxor, :bnot] and is_list(source_keys) and source_keys != [] do
    if destkey in source_keys do
      # Below level 5 a transaction keeps an empty result instead of deleting it.
      case Ferricstore.Transaction.SingleCommand.run(store, "BITOP", bitop_args(ast), level: 5) do
        :fallback -> bitop_here(op, destkey, source_keys, store)
        result -> result
      end
    else
      bitop_here(op, destkey, source_keys, store)
    end
  end

  def handle_ast(_ast, _store), do: {:error, "ERR unsupported bitmap command AST"}

  defp bitop_here(op, destkey, source_keys, store) do
    DiskAdmission.admit(store, [destkey], fn ->
      with {:ok, result} <- execute_bitop_ast(op, source_keys, store) do
        write_bitop_result(store, destkey, result)
      end
    end)
  end

  defp bitop_args({:bitop, op, destkey, source_keys}) do
    name = %{band: "AND", bor: "OR", bxor: "XOR", bnot: "NOT"} |> Map.fetch!(op)
    [name, destkey | source_keys]
  end

  # ===========================================================================
  # Private helpers
  # ===========================================================================

  defp validate_setbit_target_size(store, offset) do
    target_size = div(offset, 8) + 1

    case configured_value_size_limit(store) do
      limit when is_integer(limit) and target_size > limit ->
        {:error, "ERR value too large (#{target_size} bytes, max #{limit} bytes)"}

      _within_limit_or_unknown ->
        :ok
    end
  end

  defp configured_value_size_limit(%{max_value_size: limit})
       when is_integer(limit) and limit > 0,
       do: limit

  defp configured_value_size_limit(%{__instance_ctx__: ctx}),
    do: configured_value_size_limit(ctx)

  defp configured_value_size_limit(%{instance_ctx: ctx}),
    do: configured_value_size_limit(ctx)

  defp configured_value_size_limit(_store), do: :unknown

  defp byte_index_outside_value?(store, key, byte_index) do
    case Destination.metadata_value_size(store, key) do
      {:error, {:storage_read_failed, _reason}} = failure -> ReadResult.command_error(failure)
      size when is_integer(size) -> byte_index >= size
      _ -> false
    end
  end

  defp byte_at(store, key, byte_index) do
    case Ops.getrange(store, key, byte_index, byte_index) do
      {:error, {:storage_read_failed, _reason}} = failure -> ReadResult.command_error(failure)
      <<byte>> -> byte
      _ -> nil
    end
  end

  defp getbit_from_byte(store, key, byte_index, offset) do
    case byte_at(store, key, byte_index) do
      {:error, _reason} = error ->
        error

      nil ->
        0

      byte ->
        bit_position = 7 - rem(offset, 8)
        byte >>> bit_position &&& 1
    end
  end

  defp setbit_noop_from_store(store, key, offset, bit_val) do
    byte_index = div(offset, 8)

    with size when is_integer(size) and byte_index < size <-
           setbit_noop_candidate_size(store, key),
         byte when is_integer(byte) <- byte_at(store, key, byte_index) do
      bit_position = 7 - rem(offset, 8)
      old_bit = byte >>> bit_position &&& 1

      if old_bit == bit_val, do: {:ok, old_bit}, else: :unknown
    else
      {:error, {:storage_read_failed, _reason}} = failure -> ReadResult.command_error(failure)
      {:error, _reason} = error -> error
      _ -> :unknown
    end
  end

  defp setbit_noop_candidate_size(%FerricStore.Instance{} = store, key) do
    case Ferricstore.Store.Router.get_keydir_file_ref(store, key) do
      {:ok, {_fid, _offset, value_size}} -> value_size
      {:error, {:storage_read_failed, _reason}} = failure -> ReadResult.command_error(failure)
      :miss -> :unknown
    end
  end

  defp setbit_noop_candidate_size(%{value_size: value_size}, key) when is_function(value_size, 1),
    do: value_size.(key)

  defp setbit_noop_candidate_size(_store, _key), do: :unknown

  # On the instance the bit changes in one replicated entry that reads the
  # value, flips the bit and keeps the TTL, as FerricStore.setbit/3 does.
  # Reading here and writing the whole value back let concurrent clients
  # setting different bits overwrite each other's. Inside MULTI the handler
  # runs in the state machine and keeps rewriting the value.
  defp setbit_rewrite(key, offset, bit_val, %FerricStore.Instance{} = ctx),
    do: Ferricstore.Store.Router.setbit(ctx, key, offset, bit_val)

  defp setbit_rewrite(key, offset, bit_val, store) do
    case Ops.get_meta(store, key) do
      {:error, {:storage_read_failed, _reason}} = failure ->
        ReadResult.command_error(failure)

      nil ->
        rewrite_setbit_value(key, offset, bit_val, store, <<>>, 0)

      {value, exp} ->
        rewrite_setbit_value(key, offset, bit_val, store, value, exp)
    end
  end

  defp rewrite_setbit_value(key, offset, bit_val, store, current, expire_at_ms) do
    byte_index = div(offset, 8)
    # Extend the binary with zero bytes if needed
    extended = Bits.extend_binary(current, byte_index + 1)

    # Read the old bit
    old_byte = :binary.at(extended, byte_index)
    bit_position = 7 - rem(offset, 8)
    old_bit = old_byte >>> bit_position &&& 1

    # Set the new bit
    new_byte =
      case bit_val do
        1 -> old_byte ||| 1 <<< bit_position
        0 -> old_byte &&& Bitwise.bnot(1 <<< bit_position)
      end

    # Replace the byte in the binary
    <<prefix::binary-size(^byte_index), _old::8, suffix::binary>> = extended
    new_value = <<prefix::binary, new_byte::8, suffix::binary>>

    write_setbit_result(store, key, new_value, expire_at_ms, old_bit)
  end

  defp write_setbit_result(store, key, value, expire_at_ms, old_bit) do
    case Ops.put(store, key, value, expire_at_ms) do
      :ok -> old_bit
      {:error, _} = error -> error
    end
  end

  # As in Redis, an empty result deletes the destination, whatever it held.
  # A MULTI transaction does so only at feature level 5: older releases store
  # an empty string there, and every replica runs the transaction.
  defp write_bitop_result(store, destkey, <<>>) do
    if Ops.level_5_writes?(store),
      do: delete_bitop_destination(store, destkey),
      else: write_bitop_value(store, destkey, <<>>)
  end

  defp write_bitop_result(store, destkey, result), do: write_bitop_value(store, destkey, result)

  defp delete_bitop_destination(store, destkey) do
    case Destination.bitop_compound_destination_type(destkey, store) do
      {:error, {:storage_read_failed, _reason}} = failure ->
        ReadResult.command_error(failure)

      nil ->
        case Ops.delete(store, destkey) do
          {:error, _} = error -> error
          _deleted -> 0
        end

      _type ->
        with :ok <- Destination.clear_compound_data_structure(destkey, store), do: 0
    end
  end

  defp write_bitop_value(store, destkey, result) do
    case Destination.bitop_compound_destination_type(destkey, store) do
      {:error, {:storage_read_failed, _reason}} = failure ->
        ReadResult.command_error(failure)

      nil ->
        case Ops.put(store, destkey, result, 0) do
          :ok -> byte_size(result)
          {:error, _} = error -> error
        end

      type ->
        case Destination.compound_destination_backup(destkey, type, store) do
          {:ok, backup} -> replace_compound_bitop_destination(store, destkey, result, backup)
          {:error, {:storage_read_failed, _reason}} = failure -> ReadResult.command_error(failure)
        end
    end
  end

  defp replace_compound_bitop_destination(store, destkey, result, backup) do
    case Destination.clear_compound_data_structure(destkey, store) do
      :ok ->
        case Ops.put(store, destkey, result, 0) do
          :ok ->
            byte_size(result)

          {:error, _} = error ->
            Destination.restore_bitop_destination(store, destkey, backup, error)
        end

      {:error, _} = error ->
        Destination.restore_bitop_destination(store, destkey, backup, error)
    end
  end

  defp bitcount_range_empty_without_value?(_store, _key, _mode, start_idx, end_idx)
       when start_idx >= 0 and end_idx >= 0 and start_idx > end_idx,
       do: true

  defp bitcount_range_empty_without_value?(store, key, :byte, start_idx, _end_idx)
       when start_idx >= 0 do
    case Destination.metadata_value_size(store, key) do
      size when is_integer(size) -> start_idx >= size
      _ -> false
    end
  end

  defp bitcount_range_empty_without_value?(store, key, :bit, start_idx, _end_idx)
       when start_idx >= 0 do
    case Destination.metadata_value_size(store, key) do
      size when is_integer(size) -> start_idx >= size * 8
      _ -> false
    end
  end

  defp bitcount_range_empty_without_value?(_store, _key, _mode, _start_idx, _end_idx), do: false

  defp bitcount_all_from_store(store, key) do
    case Destination.metadata_value_size(store, key) do
      {:error, {:storage_read_failed, _reason}} = failure ->
        ReadResult.command_error(failure)

      0 ->
        {:ok, 0}

      size when is_integer(size) and size > 0 ->
        bitcount_all_chunks(store, key, size, 0, 0)

      _unknown_or_missing ->
        :unknown
    end
  end

  defp bitcount_all_chunks(_store, _key, size, offset, acc) when offset >= size,
    do: {:ok, acc}

  defp bitcount_all_chunks(store, key, size, offset, acc) do
    last = min(offset + @bitcount_chunk_bytes - 1, size - 1)
    expected_size = last - offset + 1

    case Ops.getrange(store, key, offset, last) do
      {:error, {:storage_read_failed, _reason}} = failure ->
        ReadResult.command_error(failure)

      slice when is_binary(slice) and byte_size(slice) == expected_size ->
        bitcount_all_chunks(store, key, size, last + 1, acc + Bits.popcount(slice))

      _missing_or_short ->
        :unknown
    end
  end

  defp bitpos_all_from_store(store, key, bit_val) do
    case Destination.metadata_value_size(store, key) do
      {:error, {:storage_read_failed, _reason}} = failure ->
        ReadResult.command_error(failure)

      # An existing empty string has no bit; a missing key (nil) reads as
      # clear bits below.
      0 ->
        {:ok, -1}

      size when is_integer(size) and size > 0 ->
        bitpos_all_chunks(store, key, bit_val, size, 0)

      _unknown_or_missing ->
        :unknown
    end
  end

  defp bitpos_all_chunks(_store, _key, 0, size, offset) when offset >= size,
    do: {:ok, size * 8}

  defp bitpos_all_chunks(_store, _key, 1, size, offset) when offset >= size,
    do: {:ok, -1}

  defp bitpos_all_chunks(store, key, bit_val, size, offset) do
    last = min(offset + @bitcount_chunk_bytes - 1, size - 1)
    expected_size = last - offset + 1

    case Ops.getrange(store, key, offset, last) do
      {:error, {:storage_read_failed, _reason}} = failure ->
        ReadResult.command_error(failure)

      slice when is_binary(slice) and byte_size(slice) == expected_size ->
        case Bits.scan_bytes_for_bit(slice, bit_val, 0, byte_size(slice) - 1) do
          pos when pos >= 0 -> {:ok, offset * 8 + pos}
          -1 -> bitpos_all_chunks(store, key, bit_val, size, last + 1)
        end

      _missing_or_short ->
        :unknown
    end
  end

  defp bitcount_range_from_store(store, key, :byte, start_idx, end_idx) do
    with size when is_integer(size) <- Destination.metadata_value_size(store, key),
         {:ok, start_byte, end_byte} <- resolve_range(start_idx, end_idx, size) do
      bitcount_byte_range_chunks(store, key, start_byte, end_byte, 0)
    else
      {:error, {:storage_read_failed, _reason}} = failure -> ReadResult.command_error(failure)
      {:error, _reason} = error -> error
      :empty -> {:ok, 0}
      _ -> :unknown
    end
  end

  defp bitcount_range_from_store(store, key, :bit, start_idx, end_idx) do
    with size when is_integer(size) <- Destination.metadata_value_size(store, key),
         total_bits = size * 8,
         {:ok, start_bit, end_bit} <- resolve_range(start_idx, end_idx, total_bits) do
      start_byte = div(start_bit, 8)
      end_byte = div(end_bit, 8)
      bitcount_bit_range_chunks(store, key, start_byte, end_byte, start_bit, end_bit, 0)
    else
      {:error, {:storage_read_failed, _reason}} = failure -> ReadResult.command_error(failure)
      {:error, _reason} = error -> error
      :empty -> {:ok, 0}
      _ -> :unknown
    end
  end

  defp bitcount_bit_range_chunks(
         _store,
         _key,
         offset,
         end_byte,
         _start_bit,
         _end_bit,
         acc
       )
       when offset > end_byte,
       do: {:ok, acc}

  defp bitcount_bit_range_chunks(store, key, offset, end_byte, start_bit, end_bit, acc) do
    last = min(offset + @bitcount_chunk_bytes - 1, end_byte)
    expected_size = last - offset + 1

    case Ops.getrange(store, key, offset, last) do
      {:error, {:storage_read_failed, _reason}} = failure ->
        ReadResult.command_error(failure)

      slice when is_binary(slice) and byte_size(slice) == expected_size ->
        chunk_start_bit = offset * 8
        local_start_bit = max(start_bit - chunk_start_bit, 0)
        local_end_bit = min(end_bit - chunk_start_bit, byte_size(slice) * 8 - 1)
        count = Bits.bitcount_bit_range(slice, local_start_bit, local_end_bit)

        bitcount_bit_range_chunks(
          store,
          key,
          last + 1,
          end_byte,
          start_bit,
          end_bit,
          acc + count
        )

      _missing_or_short ->
        :unknown
    end
  end

  defp bitcount_byte_range_chunks(_store, _key, offset, end_byte, acc) when offset > end_byte,
    do: {:ok, acc}

  defp bitcount_byte_range_chunks(store, key, offset, end_byte, acc) do
    last = min(offset + @bitcount_chunk_bytes - 1, end_byte)
    expected_size = last - offset + 1

    case Ops.getrange(store, key, offset, last) do
      {:error, {:storage_read_failed, _reason}} = failure ->
        ReadResult.command_error(failure)

      slice when is_binary(slice) and byte_size(slice) == expected_size ->
        bitcount_byte_range_chunks(store, key, last + 1, end_byte, acc + Bits.popcount(slice))

      _missing_or_short ->
        :unknown
    end
  end

  defp resolve_range(_start_idx, _end_idx, len) when len <= 0, do: :empty

  defp resolve_range(start_idx, end_idx, len) do
    start_resolved = Bits.resolve_index(start_idx, len)
    end_resolved = Bits.resolve_index(end_idx, len)

    if start_resolved > end_resolved or start_resolved >= len or end_resolved < 0 do
      :empty
    else
      {:ok, max(start_resolved, 0), min(end_resolved, len - 1)}
    end
  end

  defp bitpos_byte_range_from_size(store, key, _bit_val, start_idx, end_idx, _explicit_end) do
    case Destination.metadata_value_size(store, key) do
      {:error, {:storage_read_failed, _reason}} = failure ->
        ReadResult.command_error(failure)

      size when is_integer(size) ->
        start_resolved = Bits.resolve_index(start_idx, size)
        end_resolved = if end_idx == nil, do: size - 1, else: Bits.resolve_index(end_idx, size)
        start_byte = max(start_resolved, 0)
        end_byte = min(end_resolved, size - 1)

        cond do
          start_byte > end_byte or start_byte >= size ->
            {:ok, -1}

          true ->
            :unknown
        end

      _ ->
        :unknown
    end
  end

  defp bitpos_bit_range_from_size(store, key, start_idx, end_idx) do
    case Destination.metadata_value_size(store, key) do
      {:error, {:storage_read_failed, _reason}} = failure ->
        ReadResult.command_error(failure)

      size when is_integer(size) ->
        total_bits = size * 8
        start_resolved = Bits.resolve_index(start_idx, total_bits)
        end_resolved = Bits.resolve_index(end_idx, total_bits)
        start_bit = max(start_resolved, 0)
        end_bit = min(end_resolved, total_bits - 1)

        if start_bit > end_bit or start_bit >= total_bits do
          {:ok, -1}
        else
          :unknown
        end

      _ ->
        :unknown
    end
  end

  defp bitpos_byte_range_from_store(store, key, bit_val, start_idx, end_idx, explicit_end) do
    with size when is_integer(size) <- Destination.metadata_value_size(store, key),
         end_idx <- if(end_idx == nil, do: size - 1, else: end_idx),
         {:ok, start_byte, end_byte} <- resolve_range(start_idx, end_idx, size) do
      bitpos_byte_range_chunks(store, key, bit_val, start_byte, end_byte, size, explicit_end)
    else
      {:error, {:storage_read_failed, _reason}} = failure ->
        ReadResult.command_error(failure)

      {:error, _reason} = error ->
        error

      :empty ->
        case Destination.metadata_value_size(store, key) do
          {:error, {:storage_read_failed, _reason}} = failure ->
            ReadResult.command_error(failure)

          # A range that holds no byte answers -1 whatever the bit, as in Redis.
          size when is_integer(size) ->
            {:ok, -1}

          _ ->
            :unknown
        end

      _ ->
        :unknown
    end
  end

  # The search ran past the range without a match: looking for a clear bit
  # with no explicit end, the value counts as padded with zeros.
  defp bitpos_byte_range_chunks(_store, _key, bit_val, offset, end_byte, size, explicit_end)
       when offset > end_byte do
    {:ok, bitpos_not_found_result(bit_val, size, explicit_end)}
  end

  defp bitpos_byte_range_chunks(store, key, bit_val, offset, end_byte, size, explicit_end) do
    last = min(offset + @bitcount_chunk_bytes - 1, end_byte)
    expected_size = last - offset + 1

    case Ops.getrange(store, key, offset, last) do
      {:error, {:storage_read_failed, _reason}} = failure ->
        ReadResult.command_error(failure)

      slice when is_binary(slice) and byte_size(slice) == expected_size ->
        case Bits.scan_bytes_for_bit(slice, bit_val, 0, byte_size(slice) - 1) do
          pos when pos >= 0 ->
            {:ok, offset * 8 + pos}

          -1 ->
            bitpos_byte_range_chunks(
              store,
              key,
              bit_val,
              last + 1,
              end_byte,
              size,
              explicit_end
            )
        end

      _missing_or_short ->
        :unknown
    end
  end

  defp bitpos_not_found_result(0, size, false), do: size * 8
  defp bitpos_not_found_result(_bit_val, _size, _explicit_end), do: -1

  defp bitpos_bit_range_from_store(store, key, bit_val, start_idx, end_idx) do
    with size when is_integer(size) <- Destination.metadata_value_size(store, key),
         total_bits = size * 8,
         {:ok, start_bit, end_bit} <- resolve_range(start_idx, end_idx, total_bits) do
      start_byte = div(start_bit, 8)
      end_byte = div(end_bit, 8)
      bitpos_bit_range_chunks(store, key, bit_val, start_byte, end_byte, start_bit, end_bit)
    else
      {:error, {:storage_read_failed, _reason}} = failure ->
        ReadResult.command_error(failure)

      {:error, _reason} = error ->
        error

      :empty ->
        {:ok, -1}

      _ ->
        :unknown
    end
  end

  defp bitpos_bit_range_chunks(_store, _key, _bit_val, offset, end_byte, _start_bit, _end_bit)
       when offset > end_byte,
       do: {:ok, -1}

  defp bitpos_bit_range_chunks(store, key, bit_val, offset, end_byte, start_bit, end_bit) do
    last = min(offset + @bitcount_chunk_bytes - 1, end_byte)
    expected_size = last - offset + 1

    case Ops.getrange(store, key, offset, last) do
      {:error, {:storage_read_failed, _reason}} = failure ->
        ReadResult.command_error(failure)

      slice when is_binary(slice) and byte_size(slice) == expected_size ->
        chunk_start_bit = offset * 8
        local_start_bit = max(start_bit - chunk_start_bit, 0)
        local_end_bit = min(end_bit - chunk_start_bit, byte_size(slice) * 8 - 1)

        case Bits.bitpos_bit_range(slice, bit_val, local_start_bit, local_end_bit) do
          pos when pos >= 0 ->
            {:ok, chunk_start_bit + pos}

          -1 ->
            bitpos_bit_range_chunks(store, key, bit_val, last + 1, end_byte, start_bit, end_bit)
        end

      _missing_or_short ->
        :unknown
    end
  end

  # --- BITOP dispatch --------------------------------------------------------

  @spec execute_bitop(binary(), [binary()], map()) :: {:ok, binary()} | {:error, binary()}
  defp execute_bitop("NOT", [src_key], store) do
    with {:ok, src} <- read_source(src_key, store) do
      {:ok, Bits.bitop_not(src)}
    end
  end

  defp execute_bitop("NOT", _keys, _store) do
    {:error, "ERR BITOP NOT requires one and only one key"}
  end

  defp execute_bitop("AND", source_keys, store) do
    with :ok <- ensure_string_keys(source_keys, store) do
      case and_zero_result_from_missing_source(source_keys, store) do
        {:ok, result} -> {:ok, result}
        {:error, _reason} = error -> error
        :unknown -> read_sources_unchecked(source_keys, store, "AND")
      end
    end
  end

  defp execute_bitop(op, source_keys, store) when op in ~w(OR XOR) do
    with {:ok, values} <- read_sources(source_keys, store) do
      combine_bitop_sources(op, values)
    end
  end

  defp execute_bitop(_op, _keys, _store), do: {:error, "ERR syntax error"}

  defp execute_bitop_ast(:bnot, [src_key], store) do
    with {:ok, src} <- read_source(src_key, store) do
      {:ok, Bits.bitop_not(src)}
    end
  end

  defp execute_bitop_ast(:bnot, _keys, _store) do
    {:error, "ERR BITOP NOT requires one and only one key"}
  end

  defp execute_bitop_ast(:band, source_keys, store) do
    with :ok <- ensure_string_keys(source_keys, store) do
      case and_zero_result_from_missing_source(source_keys, store) do
        {:ok, result} -> {:ok, result}
        {:error, _reason} = error -> error
        :unknown -> read_sources_unchecked(source_keys, store, "AND")
      end
    end
  end

  defp execute_bitop_ast(op, source_keys, store) when op in [:bor, :bxor] do
    with {:ok, values} <- read_sources(source_keys, store) do
      combine_bitop_sources(op, values)
    end
  end

  defp read_sources(source_keys, store) do
    with :ok <- ensure_string_keys(source_keys, store) do
      values_from_batch_get(source_keys, store)
    end
  end

  defp read_sources_unchecked(source_keys, store, op) do
    with {:ok, values} <- values_from_batch_get(source_keys, store) do
      combine_bitop_sources(op, values)
    end
  end

  defp values_from_batch_get(source_keys, store) do
    values = Ops.batch_get(store, source_keys)

    case ReadResult.first_failure(values) do
      nil ->
        {:ok,
         Enum.map(values, fn
           nil -> <<>>
           value -> value
         end)}

      failure ->
        ReadResult.command_error(failure)
    end
  end

  defp combine_bitop_sources(op, values) do
    max_len = values |> Enum.map(&byte_size/1) |> Enum.max()
    padded = Enum.map(values, &Bits.pad_binary(&1, max_len))

    result =
      case op do
        "AND" -> Bits.bitop_combine(padded, &Bitwise.band/2)
        "OR" -> Bits.bitop_combine(padded, &Bitwise.bor/2)
        "XOR" -> Bits.bitop_combine(padded, &Bitwise.bxor/2)
        :bor -> Bits.bitop_combine(padded, &Bitwise.bor/2)
        :bxor -> Bits.bitop_combine(padded, &Bitwise.bxor/2)
      end

    {:ok, result}
  end

  defp and_zero_result_from_missing_source(source_keys, store) do
    case bitop_source_sizes(source_keys, store) do
      {:error, _reason} = error ->
        error

      :unknown ->
        :unknown

      sizes ->
        if Enum.any?(sizes, &is_nil/1) do
          max_size =
            sizes
            |> Enum.reject(&is_nil/1)
            |> Enum.max(fn -> 0 end)

          {:ok, :binary.copy(<<0>>, max_size)}
        else
          :unknown
        end
    end
  end

  defp bitop_source_sizes(source_keys, store) do
    Enum.reduce_while(source_keys, [], fn key, acc ->
      case Destination.metadata_value_size(store, key) do
        {:error, {:storage_read_failed, _reason}} = failure ->
          {:halt, ReadResult.command_error(failure)}

        :unknown ->
          {:halt, :unknown}

        size when is_integer(size) or is_nil(size) ->
          {:cont, [size | acc]}
      end
    end)
    |> case do
      {:error, _reason} = error -> error
      :unknown -> :unknown
      sizes -> Enum.reverse(sizes)
    end
  end

  defp ensure_string_keys(keys, store) do
    Enum.reduce_while(keys, :ok, fn key, :ok ->
      case Destination.ensure_string_key(key, store) do
        :ok -> {:cont, :ok}
        {:error, _reason} = error -> {:halt, error}
      end
    end)
  end

  defp read_source(key, store) do
    case Destination.ensure_string_key(key, store) do
      :ok -> read_string_or_empty(store, key)
      {:error, _reason} = error -> error
    end
  end

  defp bitpos_bit_range_value(store, key, bit_val, start_idx, end_idx) do
    bitpos_read(store, key, bit_val, fn current ->
      total_bits = byte_size(current) * 8
      s = Bits.resolve_index(start_idx, total_bits)
      e = Bits.resolve_index(end_idx, total_bits)
      Bits.bitpos_bit_range(current, bit_val, s, e)
    end)
  end

  # Redis reads a missing key as endless clear bits (the first 0 is at 0, and
  # there is no 1) and finds no bit in an empty string.
  defp bitpos_read(store, key, bit_val, search) do
    case Ops.get(store, key) do
      {:error, {:storage_read_failed, _reason}} = failure -> ReadResult.command_error(failure)
      nil -> if bit_val == 0, do: 0, else: -1
      "" -> -1
      current -> search.(current)
    end
  end

  defp read_string_or_empty(store, key) do
    case Ops.get(store, key) do
      {:error, {:storage_read_failed, _reason}} = failure -> ReadResult.command_error(failure)
      nil -> {:ok, <<>>}
      value -> {:ok, value}
    end
  end
end
