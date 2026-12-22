#!/usr/bin/env bash
# Build PG17's XID test accelerator in an expendable copy of the release prefix.
set -euo pipefail

if [[ $# != 1 ]]; then
    echo "usage: $0 new-test-prefix" >&2
    exit 2
fi
prefix=$(realpath -m "$1")
source_pg=$(realpath "${POSTGRES_DISTRIB_DIR:-pg_install}/v17")
checkout=$(realpath "${LTAP_PG17_SOURCE:-vendor/postgres-v17}")
revision=$(git rev-parse HEAD:vendor/postgres-v17)
if [[ "$revision" != 1e01fcea2a6b38180021aa83e0051d95286d9096 ||
      "$(git -C "$checkout" rev-parse HEAD)" != "$revision" ||
      "$("$source_pg/bin/pg_config" --version)" != "PostgreSQL 17.5 ($revision)" ]]; then
    echo "Expected matching pinned PG17.5 source, gitlink and installation" >&2
    exit 1
fi
build=$(mktemp -d)
trap 'rm -rf "$build"' EXIT
module=src/test/modules/xid_wraparound
git -C "$checkout" archive "$revision" "$module" | tar -xf - -C "$build"

mkdir "$prefix"
cp -a "$source_pg" "$prefix/v17"
pg="$prefix/v17/bin/pg_config"
lib=$(realpath "$("$pg" --pkglibdir)")
share=$(realpath "$("$pg" --sharedir)/extension")
[[ "$lib" == "$prefix"/v17/* && "$share" == "$prefix"/v17/* ]]
# A relocated PGXS installation can still name the original build tree's
# ninstall.sh. Use the current checkout for this disposable module.
make -s -C "$build/$module" USE_PGXS=1 PG_CONFIG="$pg" \
    INSTALL="$PWD/scripts/ninstall.sh -C" install
sha256sum "$lib/xid_wraparound.so" "$share/xid_wraparound.control"
