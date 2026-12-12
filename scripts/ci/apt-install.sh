#!/usr/bin/env bash
# CI packages come from Ubuntu. A hosted runner can also have unrelated
# feeds (e.g. packages.microsoft.com) whose outages break apt-get update.
# Limit both commands to the distribution sources, without editing the host
# or changing signature checks. Keep apt's defaults on older/local images.
set -euo pipefail

sudo=()
[ "$(id -u)" -eq 0 ] || sudo=(sudo)
apt=("${sudo[@]}" env DEBIAN_FRONTEND=noninteractive apt-get)
sources=/etc/apt/sources.list.d/ubuntu.sources
if [ -s "$sources" ]; then
  apt+=(-o "Dir::Etc::sourcelist=$sources" -o Dir::Etc::sourceparts=-)
fi
"${apt[@]}" update -qq
"${apt[@]}" install -y --no-install-recommends "$@"
