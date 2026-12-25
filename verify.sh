#!/bin/sh
# Use a fresh Compose project. This script stops only its broker for the outage drill.
set -eu
cd "$(dirname "$0")"
base="http://127.0.0.1:${API_PORT:-5089}"
sales() { curl -fsS --max-time 3 "$base/sales"; }
order() {
    status=$(curl -sS --max-time 5 -o /dev/null -w '%{http_code}' -X PUT \
        -H 'Content-Type: application/json' -d "{\"units\":$1}" \
        "$base/orders/61d2d117-8926-4d4d-ae2b-921653926a43")
    echo "PUT $1 units -> $status"
    [ "$status" = "$2" ]
}
wait_for_units() {
    i=0
    until [ "$(sales)" = "{\"units\":$1}" ]; do
        i=$((i + 1))
        if [ "$i" -ge 60 ]; then echo "Timed out waiting for $1 units" >&2; exit 1; fi
        sleep 1
    done
    echo "Projected units: $1"
}
wait_for_units 0
trap 'docker compose start broker >/dev/null' EXIT
docker compose stop broker
order 7 202
order 7 200
order 8 409
wait_for_units 0
docker compose start broker
trap - EXIT
wait_for_units 7
