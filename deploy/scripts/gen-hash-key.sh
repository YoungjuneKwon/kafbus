#!/usr/bin/env bash
# Generate a high-entropy url-hash-key.
#
# The hash key is a path segment, not a credential: it keeps accidental requests
# and crawlers away from the real routes, while the requester token does the
# authentication. It still has to be long and random (at least 128 bits) and it
# must never be committed.
#
# Usage:
#   ./gen-hash-key.sh                 # print a new key
#   ./gen-hash-key.sh --write FILE    # write it to FILE with mode 600
#
# Rotation: generate a new key, update the gateway configuration, reload the
# gateway (SIGHUP reloads the token map; a hash key change needs a restart),
# then hand the new gateway URL to every agent. Old paths start returning 404
# as soon as the new key is live, so rotate when nothing is mid-conversation.

set -euo pipefail

write_to=""
if [[ "${1:-}" == "--write" ]]; then
  write_to="${2:?usage: $0 --write FILE}"
fi

key="$(openssl rand -base64 48 | tr -d '=+/' | cut -c1-48)"

if [[ -n "${write_to}" ]]; then
  umask 077
  printf '%s\n' "${key}" > "${write_to}"
  chmod 600 "${write_to}"
  echo "wrote a new url-hash-key to ${write_to}"
else
  printf '%s\n' "${key}"
fi
