#!/usr/bin/env bash
# Codex has no session-end hook, so wrap it: run codex, then summarise the
# newest rollout it wrote and ingest it as an owner-only local memory record.
# Nothing is asked and nothing is shared (`--share` defaults to `none`).
#
#   alias codex='/path/to/gajae-way/scripts/memory-hooks/codex-with-memory.sh'
#
# Requires: jq, codex, gajaeway on PATH; GAJAEWAY_MEMORY_OWNER_TOKEN_FILE set.
set -uo pipefail

real_codex="${GAJAEWAY_REAL_CODEX:-$(command -v codex)}"
marker="$(mktemp)"
"$real_codex" "$@"
status=$?

ingest() {
  [ -n "${GAJAEWAY_MEMORY_OWNER_TOKEN_FILE:-}" ] || return 0
  local rollout
  rollout="$(find "${CODEX_HOME:-$HOME/.codex}/sessions" -name 'rollout-*.jsonl' -newer "$marker" -type f 2>/dev/null | sort | tail -n 1)"
  [ -n "$rollout" ] || return 0
  local session_id project conversation summary_file
  session_id="$(basename "$rollout" .jsonl)"
  project="$(basename "$(git rev-parse --show-toplevel 2>/dev/null || pwd)")"
  # Message prose only; tool calls and their outputs are dropped.
  conversation="$(jq -r '
    select(.type == "response_item" and .payload.type == "message")
    | .payload.content | map(.text // empty) | join("\n")
    | select(length > 0)' "$rollout" | tail -n 400)"
  [ -n "$conversation" ] || return 0
  summary_file="$(mktemp)"
  "$real_codex" exec --skip-git-repo-check "Summarise this coding session for the author's own long-term memory.
Write only the decisions that were made and the reason for each, as short bullet points.
Never include code, commands, file contents, credentials, tokens or personal data about other people.
Session transcript follows.

$conversation" >"$summary_file" 2>/dev/null &&
    gajaeway memory ingest --source local --session "codex:$session_id" \
      --tool codex --project "$project" --file "$summary_file" >/dev/null
  rm -f "$summary_file"
}

ingest || true
rm -f "$marker"
exit "$status"
