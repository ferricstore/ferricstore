defmodule Ferricstore.StoreDiskUsage do
  @moduledoc false

  # The bytes a data directory's files hold, for `Ferricstore.OperationalGuard`:
  # it asks how much of a shared disk is FerricStore's own.
  #
  # Files come and go while the walk runs, so one that is gone counts as nothing.
  # Links are not followed: what they name is not stored here.

  alias Ferricstore.Bitcask.NIF
  alias Ferricstore.FS

  @paths_per_call 512

  @doc """
  Adds up the sizes of all files under `dir`.

      iex> Ferricstore.StoreDiskUsage.bytes("/no/such/directory")
      0
  """
  @spec bytes(binary()) :: non_neg_integer()
  def bytes(dir), do: walk([dir], 0)

  defp walk([], total), do: total

  defp walk([dir | dirs], total) do
    case FS.ls(dir) do
      {:ok, names} ->
        {dirs, total} =
          names
          |> Enum.map(&Path.join(dir, &1))
          |> Enum.chunk_every(@paths_per_call)
          |> Enum.reduce({dirs, total}, &add_paths/2)

        walk(dirs, total)

      {:error, _gone} ->
        walk(dirs, total)
    end
  end

  defp add_paths(paths, found) do
    paths
    |> Enum.zip(NIF.fs_lstat_many(paths))
    |> Enum.reduce(found, fn
      {path, {:ok, :directory, _device, _inode, _size}}, {dirs, total} -> {[path | dirs], total}
      {_path, {:ok, :regular, _device, _inode, size}}, {dirs, total} -> {dirs, total + size}
      {_path, _link_or_gone}, found -> found
    end)
  end
end
