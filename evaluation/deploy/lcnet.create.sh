#!/usr/bin/env bash
# Create a Docker bridge network if it does not already exist.
# Usage: lcnet.create.sh [network-name]   (default: lcnet)
# Idempotent: existing networks are left untouched.
set -euo pipefail
NET="${1:-lcnet}"
docker network inspect "${NET}" >/dev/null 2>&1 || docker network create "${NET}"
