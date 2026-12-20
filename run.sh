#!/usr/bin/env bash
# One command: build the frontend if needed, then run the meet server
# (SFU + signaling + lobby; TURN auto-launches coturn if it is on PATH,
# MEET_HTTPS=1 adds self-signed HTTPS - env passes straight through).
set -e
cd "$(dirname "$0")"

if [ ! -f frontend/dist/index.html ] && command -v npm >/dev/null 2>&1; then
  echo "frontend/dist missing - building frontend..."
  (cd frontend && { [ -d node_modules ] || npm install; } && npm run build)
fi

CARGO="$(command -v cargo || echo "$HOME/.cargo/bin/cargo")"
exec "$CARGO" run --release --bin meet-server -- "$@"
