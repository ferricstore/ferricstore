defmodule Ferricstore.Commands.FlowSignalCommandTest do
  use ExUnit.Case, async: false
  @moduletag :flow
  @moduletag :global_state

  alias Ferricstore.Commands.Dispatcher
  alias Ferricstore.Test.{MockStore, ShardHelpers}

  setup_all do
    ShardHelpers.wait_shards_alive()
    :ok
  end

  setup do
    ShardHelpers.flush_all_keys()
    :ok
  end

  defp uid(prefix), do: "#{prefix}:#{System.unique_integer([:positive])}"

  test "dispatches Flow signal through Rust AST" do
    id = uid("signal-dispatch")

    assert "OK" =
             Dispatcher.dispatch(
               "FLOW.CREATE",
               [
                 id,
                 "TYPE",
                 "signal-dispatch",
                 "STATE",
                 "waiting_payment",
                 "PARTITION",
                 "tenant-a",
                 "RUN_AT",
                 "1000",
                 "NOW",
                 "1000"
               ],
               MockStore.make()
             )

    assert "OK" =
             Dispatcher.dispatch(
               "FLOW.SIGNAL",
               [
                 id,
                 "PARTITION",
                 "tenant-a",
                 "SIGNAL",
                 "payment_received",
                 "IDEMPOTENCY",
                 "stripe_evt_1",
                 "IF_STATE",
                 "manual_review",
                 "IF_STATE",
                 "waiting_payment",
                 "TRANSITION_TO",
                 "verify_payment",
                 "VALUE",
                 "payment_event",
                 "payment-bytes",
                 "RUN_AT",
                 "1250",
                 "NOW",
                 "1100"
               ],
               MockStore.make()
             )

    assert %{"state" => "verify_payment", "values" => %{"payment_event" => "payment-bytes"}} =
             Dispatcher.dispatch(
               "FLOW.GET",
               [id, "PARTITION", "tenant-a", "VALUE", "payment_event"],
               MockStore.make()
             )
  end

  test "FLOW.GET returns every value its VALUE options name" do
    id = uid("signal-values")

    assert "OK" =
             Dispatcher.dispatch(
               "FLOW.CREATE",
               [id, "TYPE", "signal-values", "STATE", "waiting", "NOW", "1000"],
               MockStore.make()
             )

    assert "OK" =
             Dispatcher.dispatch(
               "FLOW.SIGNAL",
               [
                 id,
                 "SIGNAL",
                 "ready",
                 "VALUE",
                 "tenant",
                 "acme",
                 "VALUE",
                 "rows",
                 "3",
                 "NOW",
                 "1100"
               ],
               MockStore.make()
             )

    assert %{"values" => %{"tenant" => "acme", "rows" => "3"}} =
             Dispatcher.dispatch(
               "FLOW.GET",
               [id, "VALUE", "tenant", "VALUE", "rows"],
               MockStore.make()
             )
  end

  test "FLOW.GET and FLOW.CLAIM_DUE leave out the values over VALUE_MAX_BYTES" do
    id = uid("value-limit")
    type = uid("value-limit-type")

    assert "OK" =
             Dispatcher.dispatch(
               "FLOW.CREATE",
               [id, "TYPE", type, "STATE", "queued", "RUN_AT", "1000", "NOW", "1000"],
               MockStore.make()
             )

    assert "OK" =
             Dispatcher.dispatch(
               "FLOW.SIGNAL",
               [id, "SIGNAL", "s", "VALUE", "small", "ok", "VALUE", "large", "0123456789"] ++
                 ["NOW", "1100"],
               MockStore.make()
             )

    options = ["VALUE", "small", "VALUE", "large", "VALUE_MAX_BYTES", "4"]

    flow = Dispatcher.dispatch("FLOW.GET", [id | options], MockStore.make())

    assert %{"values" => %{"small" => "ok"} = values, "value_omitted" => %{"large" => true}} =
             flow

    refute is_map_key(values, "large")

    assert [claimed] =
             Dispatcher.dispatch(
               "FLOW.CLAIM_DUE",
               [type, "WORKER", "w", "STATE", "queued", "NOW", "2000"] ++ options,
               MockStore.make()
             )

    assert %{"values" => %{"small" => "ok"} = values, "value_sizes" => %{"large" => 10}} = claimed
    refute is_map_key(values, "large")
  end
end
