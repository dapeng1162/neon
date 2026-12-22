#!/usr/bin/env bash
# Install only the version used by the isolated process restart regression.
set -euo pipefail
dir=$(realpath -m "${1:?provide an unused installation directory}")
mkdir "$dir"
case "$(uname -m)" in
  x86_64) arch=amd64; sha=61c8a132c6753cc6726ab6dcc761e0fb2ae2bf7310b1276e82427f4a33dc2a7b ;;
  aarch64) arch=arm64; sha=484a25e2fb6c845ca024b15ff81a7644fdea301aaa740cc36dd7ee4c327d24fe ;;
  *) echo "Expected Linux amd64 or arm64" >&2; exit 1 ;;
esac
file="linux_$arch.tar.gz"
if [[ -n ${LTAP_WEED_ARCHIVE:-} ]]; then
    cp "$LTAP_WEED_ARCHIVE" "$dir/$file"
else
    curl -fsSL --retry 3 "https://github.com/seaweedfs/seaweedfs/releases/download/4.07/$file" -o "$dir/$file"
fi
echo "$sha  $dir/$file" | sha256sum --check
tar -xzf "$dir/$file" -C "$dir" weed
"$dir/weed" version
