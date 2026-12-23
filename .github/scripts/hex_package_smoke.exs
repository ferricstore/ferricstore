# Starts FerricStore from an unpacked Hex package and writes and reads one key,
# as a project that embeds the package does. Compiling the package is not
# enough: a module missing from it is only a compiler warning.
#
#     elixir hex_package_smoke.exs <unpacked package directory>

[package_dir] = System.argv()
data_dir = Path.join(System.tmp_dir!(), "ferricstore_hex_smoke_#{System.os_time()}")

Mix.install(
  [{:ferricstore, path: Path.expand(package_dir)}, {:rustler, "~> 0.38"}],
  config: [
    # The binaries of a version not yet released are not there to download.
    rustler_precompiled: [force_build: [ferricstore: true]],
    ferricstore: [data_dir: data_dir, shard_count: 2]
  ]
)

try do
  :ok = FerricStore.set("hex-package-smoke", "written")
  {:ok, "written"} = FerricStore.get("hex-package-smoke")
  guard = Process.whereis(Ferricstore.OperationalGuard)
  true = is_pid(guard)
  # Its first tasks run right after the start; a crash gives it a new pid.
  Process.sleep(2_000)
  ^guard = Process.whereis(Ferricstore.OperationalGuard)
  IO.puts("the packaged ferricstore #{Application.spec(:ferricstore, :vsn)} starts and serves")
after
  Application.stop(:ferricstore)
  File.rm_rf!(data_dir)
end
