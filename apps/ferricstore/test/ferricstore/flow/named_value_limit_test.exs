defmodule Ferricstore.Flow.NamedValueLimitTest do
  use ExUnit.Case, async: false
  @moduletag :flow

  alias Ferricstore.Flow.NamedValueReturn

  @large String.duplicate("x", 4_000)
  # Big enough to live in its own blob file, not in the row.
  @huge String.duplicate("y", 300_000)

  setup do
    n = System.unique_integer([:positive])
    {id, type, partition} = {"values-#{n}", "values-#{n}", "values-#{n}"}

    :ok =
      FerricStore.flow_create(id,
        type: type,
        state: "queued",
        partition_key: partition,
        values: %{"small" => "s", "large" => @large, "huge" => @huge}
      )

    {:ok, id: id, type: type, partition: partition}
  end

  test "FLOW.GET leaves out the values over value_max_bytes", ctx do
    get = fn opts -> FerricStore.flow_get(ctx.id, [partition_key: ctx.partition] ++ opts) end

    assert {:ok, %{values: %{"small" => "s", "large" => @large, "huge" => @huge}} = whole} =
             get.(values: true)

    refute Map.has_key?(whole, :value_omitted)

    assert {:ok, limited} = get.(values: true, value_max_bytes: 1_000)
    assert limited.values == %{"small" => "s"}
    assert limited.value_omitted == %{"large" => true, "huge" => true}
    assert %{"large" => large_size, "huge" => huge_size} = limited.value_sizes
    assert large_size >= 4_000 and huge_size >= 300_000

    assert {:ok, %{values: %{"large" => @large}} = named} =
             get.(values: ["large"], value_max_bytes: large_size)

    refute Map.has_key?(named, :value_omitted)

    assert {:ok, none} = get.(values: ["huge"], value_max_bytes: 0)
    refute Map.has_key?(none, :values)
    assert none.value_omitted == %{"huge" => true}

    # The limit alone asks for no value.
    assert {:ok, plain} = get.(value_max_bytes: 10)
    refute Map.has_key?(plain, :values)
    refute Map.has_key?(plain, :value_omitted)

    assert {:error, "ERR flow value_max_bytes must be a non-negative integer"} =
             get.(values: true, value_max_bytes: -1)
  end

  test "claims leave out the values over value_max_bytes", ctx do
    opts = [
      worker: "w",
      partition_key: ctx.partition,
      state: "queued",
      return: :records,
      values: ["small", "large"],
      value_max_bytes: 1_000
    ]

    assert {:ok, [record]} = FerricStore.flow_claim_due(ctx.type, opts)
    assert record.values == %{"small" => "s"}
    assert record.value_omitted == %{"large" => true}
    assert %{"large" => _size} = record.value_sizes
  end

  test "the options a claim batch repeats ask for the same values" do
    for opts <- [
          [],
          [values: true],
          [values: false],
          [values: ["a", "b"]],
          [values: true, value_max_bytes: 5],
          [values: ["a"], value_max_bytes: 0]
        ] do
      assert {:ok, wanted} = NamedValueReturn.options(opts)
      assert {:ok, ^wanted} = wanted |> NamedValueReturn.to_opts() |> NamedValueReturn.options()
    end

    assert {:error, _message} = NamedValueReturn.options(values: ["a", ""])
    assert {:error, _message} = NamedValueReturn.options(values: 1)
  end
end
