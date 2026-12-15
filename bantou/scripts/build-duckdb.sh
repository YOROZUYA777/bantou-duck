#!/usr/bin/env bash
# Builds DuckDB from this checkout with the extensions bantou-duck links
# statically, and leaves what Cargo needs in bantou/dist/:
#   dist/lib/libduckdb_static.a   DuckDB, extensions, third-party libs, OpenSSL, curl, zlib in one archive
#   dist/loader/                  the generated static extension loader
#
# Needs: cmake, ninja, a C++17 compiler, python3 and vcpkg (VCPKG_ROOT). httpfs
# is linked only for its OpenSSL encryption: DuckDB's built-in mbedtls cannot
# write encrypted files securely. Networking stays off at runtime (see sandbox).
#
# After a rebuild run `cargo clean`: libduckdb-sys copies the archive into its
# rlib and does not notice the file changed.
set -euo pipefail

here="$(cd "$(dirname "$0")/.." && pwd)"
root="$(cd "$here/.." && pwd)"
: "${VCPKG_ROOT:?set VCPKG_ROOT to a vcpkg checkout}"

case "$(uname -s)-$(uname -m)" in
  Linux-x86_64)
    triplet="${VCPKG_TARGET_TRIPLET:-x64-linux}"
    # DuckDB's own musl switch: no jemalloc (it crashes in static musl
    # binaries) and musl-specific code paths.
    if [[ -e /lib/ld-musl-x86_64.so.1 ]]; then export DUCKDB_PLATFORM=linux_amd64_musl; fi
    ;;
  Darwin-arm64) triplet="${VCPKG_TARGET_TRIPLET:-arm64-osx}" ;;
  *) echo "unsupported host $(uname -s)-$(uname -m)" >&2; exit 1 ;;
esac

extensions="parquet;json;core_functions;httpfs"
build="$root/build/release"

cd "$root"
# Report the release (e.g. v2.0.1) instead of a dev version: the branch sits on
# a release tag plus our own commits.
describe="$(git describe --tags --abbrev=0 --match 'v[0-9]*')-0-g$(git rev-parse --short=10 HEAD)"
OVERRIDE_GIT_DESCRIBE="${describe}" \
GEN=ninja \
  VCPKG_TOOLCHAIN_PATH="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake" \
  VCPKG_TARGET_TRIPLET="$triplet" \
  BUILD_EXTENSIONS="parquet;json" \
  EXTENSION_CONFIGS=".github/config/extensions/httpfs.cmake" \
  DISABLE_UNITTESTS=1 \
  make release

# No httplib or loadable_extensions capabilities: the helper never fetches or
# loads extensions at runtime.
make static_extension_loader DUCKDB_CAPABILITIES=none STATICALLY_LINK_EXTENSIONS="$extensions"

dist="$here/dist"
rm -rf "$dist"
mkdir -p "$dist/lib" "$dist/loader"
cp "$build/static_extension_loader.c" "$dist/loader/"

vcpkg_lib="$build/vcpkg_installed/$triplet/lib"
archives=(
  "$build/extension/httpfs/libhttpfs_extension.a"
  "$build/extension/parquet/libparquet_extension.a"
  "$build/extension/json/libjson_extension.a"
  "$build/extension/core_functions/libcore_functions_extension.a"
  "$build/src/libduckdb_static.a"
)
for a in "$build"/third_party/*/libduckdb_*.a; do archives+=("$a"); done
archives+=("$vcpkg_lib/libcurl.a" "$vcpkg_lib/libssl.a" "$vcpkg_lib/libcrypto.a" "$vcpkg_lib/libz.a")

out="$dist/lib/libduckdb_static.a"
if [[ "$(uname -s)" == Darwin ]]; then
  libtool -static -o "$out" "${archives[@]}"
else
  { echo "create $out"; for a in "${archives[@]}"; do echo "addlib $a"; done; echo save; echo end; } | ar -M
fi
if [[ "${DUCKDB_PLATFORM:-}" == *musl ]] && ar t "$out" | grep -q jemalloc; then
  echo "jemalloc ended up in a musl build" >&2; exit 1
fi
ls -l "$out"
