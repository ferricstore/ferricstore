defmodule Ferricstore.OperationalLimitsTest do
  use ExUnit.Case, async: true

  alias Ferricstore.OperationalLimits

  doctest Ferricstore.OperationalLimits

  @gib 1024 * 1024 * 1024

  test "derives memory and disk thresholds from supplied node capacity" do
    snapshot =
      OperationalLimits.snapshot(
        cpu_count: 16,
        shard_count: 16,
        memory_bytes: 64 * @gib,
        rss_bytes: 52 * @gib,
        disk: %{
          path: "/data",
          total_bytes: 1024 * @gib,
          available_bytes: 174 * @gib
        }
      )

    assert snapshot.cpu_count == 16
    assert snapshot.shard_count == 16
    assert snapshot.memory.level == :pressure
    assert snapshot.memory.thresholds.pressure == trunc(64 * @gib * 0.80)
    assert snapshot.memory.thresholds.reject == trunc(64 * @gib * 0.88)
    assert snapshot.disk.level == :pressure
    assert snapshot.disk.thresholds.pressure == trunc(1024 * @gib * 0.80)
    assert snapshot.disk.thresholds.reject == trunc(1024 * @gib * 0.90)
    assert snapshot.recommendations.shard_count == 16
    assert snapshot.recommendations.claim_batch_size == 500
    assert snapshot.recommendations.pipeline_depth == 50
  end

  test "classifies reject and panic levels by configurable ratios" do
    snapshot =
      OperationalLimits.snapshot(
        memory_bytes: 100,
        rss_bytes: 95,
        disk: %{total_bytes: 100, available_bytes: 4},
        rss_reject_ratio: 0.90,
        rss_panic_ratio: 0.94,
        disk_reject_ratio: 0.90,
        disk_panic_ratio: 0.95
      )

    assert snapshot.memory.level == :panic
    assert snapshot.disk.level == :panic
  end

  describe "count_store_share/3" do
    test "leaves a disk that FerricStore fills as it was" do
      disk = disk(1_800, 226)
      shared = OperationalLimits.count_store_share(disk, disk.used_bytes)

      assert shared.level == disk.level
      assert_in_delta shared.pressure_ratio, disk.used_ratio, 1.0e-9
    end

    test "leaves out what others store" do
      assert %{level: :pressure} = disk = disk(1_800, 226)

      assert %{level: :ok, pressure_ratio: ratio} =
               OperationalLimits.count_store_share(disk, @gib)

      assert ratio < 0.01
    end

    test "counts the data that must fit in the space left" do
      # 400 GiB of its own and 60 free: a merge of its files may need that room.
      assert %{level: :pressure} =
               OperationalLimits.count_store_share(disk(1_800, 60), 400 * @gib)

      assert %{level: :reject} = OperationalLimits.count_store_share(disk(1_800, 40), 400 * @gib)
    end

    test "judges little free space as on a disk of 64 GiB" do
      levels =
        for available <- [20, 19, 12, 6, 3] do
          OperationalLimits.count_store_share(disk(1_800, available), @gib).level
        end

      assert levels == [:ok, :warn, :pressure, :reject, :panic]
    end

    test "changes nothing for a disk of 64 GiB or less" do
      disk = disk(64, 6)
      assert OperationalLimits.count_store_share(disk, 0) == disk
    end

    test "goes by the whole disk again with a larger disk_ratio_max_bytes" do
      disk = disk(1_800, 90)

      assert OperationalLimits.count_store_share(disk, 0, disk_ratio_max_bytes: 1_800 * @gib) ==
               disk
    end
  end

  test "the store's bytes are those of its files, however deep, and not of what links name" do
    dir = Path.join(System.tmp_dir!(), "store-bytes-#{System.unique_integer([:positive])}")
    on_exit(fn -> File.rm_rf!(dir) end)
    File.mkdir_p!(Path.join(dir, "shard_0/log"))
    File.write!(Path.join(dir, "a"), String.duplicate("x", 10))
    File.write!(Path.join(dir, "shard_0/b"), String.duplicate("x", 200))
    for n <- 1..600, do: File.write!(Path.join(dir, "shard_0/log/#{n}"), "12345")
    File.ln_s!(Path.join(dir, "shard_0"), Path.join(dir, "link"))
    File.ln_s!(Path.join(dir, "shard_0/b"), Path.join(dir, "file_link"))

    assert Ferricstore.StoreDiskUsage.bytes(dir) == 10 + 200 + 600 * 5
    assert Ferricstore.StoreDiskUsage.bytes(Path.join(dir, "gone")) == 0
  end

  defp disk(total_gib, available_gib) do
    OperationalLimits.snapshot(
      disk: %{total_bytes: total_gib * @gib, available_bytes: available_gib * @gib},
      memory_bytes: 64 * @gib,
      rss_bytes: 1
    ).disk
  end
end
