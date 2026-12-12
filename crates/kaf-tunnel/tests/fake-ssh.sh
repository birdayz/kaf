#!/usr/bin/env bash
# Stand in for ssh -W: one line each way through the test's TCP echo server.
set -eu
while [ "$#" -gt 0 ]; do
  case "$1" in
    -W) target=$2; shift 2 ;;
    --) dest=$2; shift 2 ;;
    *) shift ;;
  esac
done
if [ "$dest" = missing ]; then
  echo 'ssh: Could not resolve hostname missing: Name or service not known' >&2
  exit 255
fi
[ "$dest" = bastion ] || exit 255
[[ "$target" =~ ^127\.0\.0\.1:[0-9]+$ ]] || exit 255
exec 3<>"/dev/tcp/127.0.0.1/${target##*:}"
IFS= read -r line
printf '%s\n' "$line" >&3
IFS= read -r reply <&3
printf '%s\n' "$reply"
