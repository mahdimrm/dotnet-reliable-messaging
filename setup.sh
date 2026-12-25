#!/bin/sh
set -eu
cd "$(dirname "$0")"
if [ ! -e .env ]; then
    umask 077
    db=$(openssl rand -hex 24)
    broker=$(openssl rand -hex 24)
    printf 'DB_PASSWORD=%s\nBROKER_PASSWORD=%s\n' "$db" "$broker" > .env
fi
docker compose up --build --wait
