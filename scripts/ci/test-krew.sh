#!/usr/bin/env bash
# Linux amd64 packaging fixture: requires Python with PyYAML, Go >=1.23,
# curl, and the workspace's built xtask. Run --prepare once to populate the
# archive directory and Go module cache. The test itself needs no network.
set -euo pipefail
if [[ $# != 2 ]]; then
  echo "usage: $0 --prepare|PATH_TO_XTASK ARCHIVE_DIR" >&2
  exit 2
fi
if [[ $1 == --prepare ]]; then mkdir -p "$2"; fi
archives=$(realpath "$2")
repo=$(cd -- "$(dirname -- "$0")/../.." && pwd)
ci="$repo/scripts/ci"
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
export TMPDIR="$work/tmp"
mkdir -p "$TMPDIR" "$work/dist" "$work/bot" "$work/home"

# Keep this commit in sync with publish.yml's krew-release-bot action.
bot=3d9faef30a82761d610544f62afddca00993eef9
grep -Fq "uses: rajatjindal/krew-release-bot@$bot" "$repo/.github/workflows/publish.yml"
if [[ $1 == --prepare ]]; then
  curl -fsSL --retry 3 --connect-timeout 10 --max-time 60 "https://codeload.github.com/rajatjindal/krew-release-bot/tar.gz/$bot" -o "$archives/bot.tar.gz"
  curl -fsSL --retry 3 --connect-timeout 10 --max-time 60 https://github.com/kubernetes-sigs/krew/releases/download/v0.5.0/krew-linux_amd64.tar.gz -o "$archives/krew.tar.gz"
fi
printf '%s  %s\n' 596c4f507e48f30d399c502298f5f89ac2e749ae3c9a2bd82fed3f83a4b8e7a3 "$archives/bot.tar.gz" | sha256sum --check
tar -xzf "$archives/bot.tar.gz" -C "$work/bot" --strip-components=1
printf '%s  %s\n' 5d5a221fffdf331d1c5c68d9917530ecd102e0def5b5a6d62eeed1c404efb28a "$archives/krew.tar.gz" | sha256sum --check
export GOTOOLCHAIN=local GOWORK=off
if [[ $1 == --prepare ]]; then
  (cd "$work/bot" && go list -mod=readonly -deps "$ci/test-krew-render.go" >/dev/null)
  exit 0
fi
xtask=$(realpath "$1")
tar -xzf "$archives/krew.tar.gz" -C "$work" ./krew-linux_amd64

tag=v0.0.0-ci
archive="$work/dist/kaf_${tag}_linux_amd64.tar.gz"
printf '%s\n' '#!/bin/sh' 'echo kaf-krew-fixture' > "$work/kaf"
chmod +x "$work/kaf"
tar -czf "$archive" -C "$work" kaf -C "$repo" LICENSE
# Only Linux amd64 is installed here. The other assets get distinct bytes so
# incorrect checksums and routing are observable on every platform.
for suffix in linux_arm64.tar.gz darwin_universal.tar.gz windows_amd64.zip; do
  printf '%s\n' "$suffix" > "$work/dist/kaf_${tag}_$suffix"
done
for suffix in linux_amd64.AppImage darwin_universal.dmg; do
  printf '%s\n' "$suffix" > "$work/dist/kaf-desktop_${tag}_$suffix"
done
"$xtask" render --tag "$tag" --dist "$work/dist" --out "$work/rendered" --repo "$repo"
(cd "$work/dist" && sha256sum --check "$work/rendered/SHA256SUMS")
(
  cd "$work/bot"
  GOPROXY=off go run -mod=readonly "$ci/test-krew-render.go" \
    "$repo/packaging/krew/kaf.yaml" "$tag" "$work/dist" > "$work/bot.yaml"
)
python3 "$ci/test-krew.py" "$work/rendered/kaf.yaml" "$work/bot.yaml" "$tag" "$work/rendered/SHA256SUMS"

export HOME="$work/home" KREW_ROOT="$work/krew" KUBECONFIG="$work/config"
export XDG_CONFIG_HOME="$work/home/.config" XDG_CACHE_HOME="$work/home/.cache"
"$work/krew-linux_amd64" install --manifest="$work/rendered/kaf.yaml" --archive="$archive"
plugin="$KREW_ROOT/bin/kubectl-kaf"
cmp "$work/kaf" "$plugin"
test "$("$plugin")" = kaf-krew-fixture
