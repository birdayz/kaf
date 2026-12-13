#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 3 ]]; then
  echo 'Usage: update-tap.sh TAP_CHECKOUT RENDERED_DIR RELEASE_TAG' >&2
  exit 2
fi
tap=$(cd -- "$1" && pwd -P)
rendered=$2
tag=$3
root=$(git -C "$tap" rev-parse --show-toplevel)
if [[ "$tap" != "$root" ]]; then
  echo 'Pass the root of the tap checkout.' >&2
  exit 1
fi
branch=$(git -C "$tap" symbolic-ref HEAD)
status=$(git -C "$tap" status --porcelain --untracked-files=no)
if [[ -n "$status" ]]; then
  echo 'The tap checkout has tracked changes; use a clean checkout.' >&2
  exit 1
fi

# Replace the Go formula at the tap root, rather than adding a second definition.
mkdir -p "$tap/Casks"
cp -- "$rendered/kaf.rb" "$tap/kaf.rb"
cp -- "$rendered/kaf-desktop.rb" "$tap/Casks/kaf-desktop.rb"
git -C "$tap" add -- kaf.rb Casks/kaf-desktop.rb
if git -C "$tap" diff --cached --quiet -- kaf.rb Casks/kaf-desktop.rb; then
  echo 'tap already up to date'
  exit 0
else
  status=$?
  if [[ "$status" != 1 ]]; then
    exit "$status"
  fi
fi

git -C "$tap" -c user.name='github-actions[bot]' \
  -c user.email='41898282+github-actions[bot]@users.noreply.github.com' \
  commit -m "kaf $tag" -- kaf.rb Casks/kaf-desktop.rb
# Use the auth already configured on the tap checkout by actions/checkout.
git -C "$tap" push origin "HEAD:$branch"
