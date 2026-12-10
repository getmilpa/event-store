#!/usr/bin/env bash
# Apache-2.0 · (c) Rodrigo Vicente - TeamX Agency
# Installed by Milpa Greenhouse family gates kit (decisions/0645).
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(git -C "$SCRIPT_DIR" rev-parse --show-toplevel 2>/dev/null)" || { echo "not inside a git checkout" >&2; exit 2; }
cd "$ROOT" || exit 2

failed=0

run_gate() {
  local script="$1"
  shift
  if [ ! -f "scripts/gates/$script" ]; then
    echo "FAIL  $script (missing)"
    failed=$((failed + 1))
    return
  fi
  if php "scripts/gates/$script" "$@" >/tmp/milpa-kit-gate.out 2>&1; then
    echo "PASS  $script"
  else
    echo "FAIL  $script"
    sed 's/^/      /' /tmp/milpa-kit-gate.out | tail -n 20
    failed=$((failed + 1))
  fi
}

if [ -n "${MILPA_IDENTITY_RANGE:-}" ]; then
  run_gate verify-commit-identity.php --allow-bots --range="$MILPA_IDENTITY_RANGE"
  run_gate verify-commit-message.php --range="$MILPA_IDENTITY_RANGE"
else
  run_gate verify-commit-identity.php --allow-bots --head
  run_gate verify-commit-message.php --head
fi
run_gate verify-strict-types.php
run_gate verify-license-headers.php
run_gate verify-hook-ci-parity.php

if [ "$failed" -gt 0 ]; then
  echo "BLOCKED: $failed gate(s) failed."
  exit 1
fi
echo "OK: every family gate passed."
exit 0
