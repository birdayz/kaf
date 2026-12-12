#!/bin/sh
# Sends keystrokes with wtype to the focused window of the (virtual) display: the TUI part of
# the recording. Usage: scripts/demo/keys.sh SECONDS_BEFORE_FIRST_KEY
sleep "$1"
k() { wtype "$@"; sleep "${KEY_DELAY:-0.55}"; }
k -k Down; k -k Down; k -k Down   # payments
k m                               # message browser, Avro decoded with the Schema Registry
sleep 1.8
k -k Up; k -k Up; k -k Up
sleep 0.8
k -k Escape; k -k Escape
k 2                               # consumer groups with lag
sleep 1.2
k -k Down
sleep 0.8
k 3                               # schemas
sleep 1.4
wtype q
