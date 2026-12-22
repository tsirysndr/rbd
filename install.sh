#!/bin/sh
# SPDX-License-Identifier: MIT
# Copyright (C) 2026 Tsiry Sandratraina
#
# Install rbd and rbd-wt from a GitHub release.
#   curl -fsSL https://raw.githubusercontent.com/tsirysndr/rbd/main/install.sh | sh
# Environment:
#   RBD_VERSION      release tag to install, for example v0.1.0 (default: latest)
#   RBD_INSTALL_DIR  where the binaries go (default: /usr/local/bin if writable,
#                    else ~/.local/bin)
set -eu

repo="tsirysndr/rbd"
version="${RBD_VERSION:-}"
dir="${RBD_INSTALL_DIR:-}"

case "$(uname -s)" in
Linux) os=unknown-linux-gnu ;;
Darwin) os=apple-darwin ;;
*) echo "rbd: no prebuilt binaries for $(uname -s); build with cargo instead" >&2; exit 1 ;;
esac
case "$(uname -m)" in
x86_64 | amd64) arch=x86_64 ;;
aarch64 | arm64) arch=aarch64 ;;
*) echo "rbd: no prebuilt binaries for $(uname -m); build with cargo instead" >&2; exit 1 ;;
esac
target="$arch-$os"

if [ -z "$version" ]; then
	version="$(curl -fsSL -H 'Accept: application/vnd.github+json' "https://api.github.com/repos/$repo/releases/latest" |
		sed -n 's/.*"tag_name": *"\([^"]*\)".*/\1/p' | head -n 1)"
	[ -n "$version" ] || { echo "rbd: could not find the latest release of $repo" >&2; exit 1; }
fi
name="rbd-${version#v}-$target"
base="https://github.com/$repo/releases/download/$version"

if [ -z "$dir" ]; then
	if [ -w /usr/local/bin ]; then dir=/usr/local/bin; else dir="$HOME/.local/bin"; fi
fi

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT INT TERM
echo "Downloading $name.tar.gz" >&2
curl -fsSL -o "$tmp/$name.tar.gz" "$base/$name.tar.gz"
curl -fsSL -o "$tmp/SHA256SUMS" "$base/SHA256SUMS"
expected="$(grep " $name.tar.gz\$" "$tmp/SHA256SUMS" | cut -d' ' -f1)"
[ -n "$expected" ] || { echo "rbd: $name.tar.gz is not in SHA256SUMS" >&2; exit 1; }
if command -v sha256sum >/dev/null 2>&1; then
	actual="$(sha256sum "$tmp/$name.tar.gz" | cut -d' ' -f1)"
else
	actual="$(shasum -a 256 "$tmp/$name.tar.gz" | cut -d' ' -f1)"
fi
[ "$actual" = "$expected" ] || { echo "rbd: checksum mismatch for $name.tar.gz" >&2; exit 1; }
tar -xzf "$tmp/$name.tar.gz" -C "$tmp"

mkdir -p "$dir"
for bin in rbd rbd-wt; do
	install -m 755 "$tmp/$name/$bin" "$dir/$bin"
done
echo "Installed rbd and rbd-wt $version into $dir" >&2
case ":$PATH:" in
*":$dir:"*) ;;
*) echo "Add $dir to your PATH" >&2 ;;
esac
