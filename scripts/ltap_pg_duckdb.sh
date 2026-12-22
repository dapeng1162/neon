#!/usr/bin/env bash
# Build the optional plugin in a new PG17 prefix. Run from the repository root.
set -euo pipefail
if [[ $# != 1 && ! ( $# == 2 && ${2:-} == --guard ) ]]; then
    echo "usage: $0 new-prefix [--guard]" >&2
    exit 2
fi
prefix=$(realpath -m "${1:?pass a new destination for POSTGRES_DISTRIB_DIR}")
source_pg=$(realpath "${POSTGRES_DISTRIB_DIR:-pg_install}/v17")
patch_file=$(realpath scripts/ltap_pg17.patch)
build=$(mktemp -d)
trap 'rm -rf "$build"' EXIT
case "$(uname -m)" in
    aarch64)
        arch=arm64
        digest=811e8b4d0226f5e531f583aadc798070ffb33b350e3823be563a2ebeb2c68593 ;;
    x86_64)
        arch=amd64
        digest=e25502612fed533a243b61f23a2a574daad030e7e88906222a5f0ab30d06769e ;;
    *) echo "Expected Linux arm64 or amd64" >&2; exit 1 ;;
esac
mkdir "$prefix"
cp -a "$source_pg" "$prefix/v17"
pg="$prefix/v17/bin/pg_config"
lib=$("$pg" --pkglibdir)
share=$("$pg" --sharedir)
[[ $lib == "$prefix"/v17/* && $share == "$prefix"/v17/* ]]
grep -Fx '#define PG_VERSION_NUM 170005' "$("$pg" --includedir-server)/pg_config.h"

fetch() {
    if [[ -n ${LTAP_ARCHIVES:-} ]]; then
        cp "$LTAP_ARCHIVES/$1" "$build/$1"
    else
        curl --fail --location --silent --show-error --retry 3 "$2" -o "$build/$1"
    fi
    echo "$3  $build/$1" | sha256sum --check
}

fetch pg_duckdb-1.2.3.tar.gz https://codeload.github.com/duckdb/pg_duckdb/tar.gz/refs/tags/v1.2.3 \
    fb81eed92589cc94ccdcf4e74a60b4f2a729e8febe9ac79ca74e68c96a2c65a2
fetch duckdb-2.0.1.tar.gz https://codeload.github.com/duckdb/duckdb/tar.gz/8d78114e90a53823803660bf821f6073ac87da8c \
    09b5c7757b41427da38f001d80fb51726deffe9367cff92ac92210d8bbeb7dbe
artifact="duckdb-shared-libs-linux-$arch.tar.gz"
fetch "$artifact" "https://github.com/duckdb/duckdb/releases/download/v2.0.1/$artifact" "$digest"

cd "$build"
tar xzf pg_duckdb-1.2.3.tar.gz
cd pg_duckdb-1.2.3
tar xzf ../duckdb-2.0.1.tar.gz -C third_party/duckdb --strip-components=1
patch --fuzz=0 -p1 < "$patch_file"
if [[ ${2:-} == --guard ]]; then
    cp "${patch_file%/*}"/ltap_{guard.c,guard.h,report.c,cache.c,cache.h,batch.cpp} src/
    patch --fuzz=0 -p1 < "${patch_file%/*}/ltap_guard.patch"
fi
# Use the matching shared library instead of building DuckDB and its
# optional extensions or initializing Git submodules in the tarball.
out=third_party/duckdb/build/release/src
mkdir -p "$out"
tar xzf "../$artifact" -C "$out" libduckdb.so
# Keep PGXS and upstream C++ flags. Clear the Neon CI warning policy
# only for this third-party build, including its vendored PostgreSQL C.
make -s -j"${LTAP_JOBS:-4}" -o .git/modules/third_party/duckdb/HEAD \
    -o "$out/libduckdb.so" PG_CONFIG="$pg" PG_DUCKDB_VERSION=v1.2.3 COPT= pg_duckdb.so
install -m 755 pg_duckdb.so "$out/libduckdb.so" "$lib/"
install -m 644 pg_duckdb.control sql/pg_duckdb--*.sql "$share/extension/"
sha256sum "$lib/pg_duckdb.so" "$lib/libduckdb.so"
