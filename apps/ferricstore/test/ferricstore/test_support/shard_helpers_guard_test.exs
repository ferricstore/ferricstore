defmodule Ferricstore.TestSupport.ShardHelpersGuardTest do
  use ExUnit.Case, async: true

  test "flush_all_shards uses the ActiveFile registry for the current active log" do
    source = File.read!("test/support/shard_helpers.ex")

    assert source =~ "Ferricstore.Store.ActiveFile.get",
           "flush_all_shards/0 must fsync the currently published active file"

    refute source =~ ":ferricstore_active_file_path",
           "flush_all_shards/0 must not use the retired persistent_term active-file key"
  end

  # System.unique_integer/1 starts over in every VM, so two test runs on one
  # machine used the same directory and deleted each other's files.
  test "isolated data directories differ between two test runs" do
    name = Path.basename(Ferricstore.Test.ShardHelpers.isolated_data_dir())

    assert name =~ ~r/^ferricstore_isolated_\d+_[A-Za-z0-9_-]{16}$/
    refute name == Path.basename(Ferricstore.Test.ShardHelpers.isolated_data_dir())
  end
end
