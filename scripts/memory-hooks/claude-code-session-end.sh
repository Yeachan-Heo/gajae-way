#!/usr/bin/env bash
# Claude Code SessionEnd hook: summarise the finished session and ingest it as
# an owner-only local memory record. Nothing is asked and nothing is shared:
# `--share` stays at its default `none`; others see it only after the owner
# approves an access request.
#
# ~/.claude/settings.json:
#   { "hooks": { "SessionEnd": [ { "hooks": [ { "type": "command",
#       "command": "/path/to/gajae-way/scripts/memory-hooks/claude-code-session-end.sh" } ] } ] } }
#
# Requires: jq, claude, gajaeway on PATH; GAJAEWAY_MEMORY_OWNER_TOKEN_FILE set.
set -euo pipefail

# The summariser below is itself a Claude Code session; never recurse.
[ -n "${GAJAEWAY_MEMORY_HOOK_ACTIVE:-}" ] && exit 0
[ -n "${GAJAEWAY_MEMORY_OWNER_TOKEN_FILE:-}" ] || exit 0
export GAJAEWAY_MEMORY_HOOK_ACTIVE=1

input="$(cat)"
session_id="$(jq -r '.session_id // empty' <<<"$input")"
transcript="$(jq -r '.transcript_path // empty' <<<"$input")"
cwd="$(jq -r '.cwd // empty' <<<"$input")"
[ -n "$session_id" ] && [ -f "$transcript" ] || exit 0

project="$(basename "$(git -C "${cwd:-.}" rev-parse --show-toplevel 2>/dev/null || echo "${cwd:-unknown}")")"

# User/assistant prose only, newest 400 messages; tool calls and outputs are dropped.
conversation="$(jq -r '
  select(.type == "user" or .type == "assistant")
  | .message.content
  | if type == "string" then . else (map(select(.type == "text") | .text) | join("\n")) end
  | select(length > 0)' "$transcript" | tail -n 400)"
[ -n "$conversation" ] || exit 0

summary_file="$(mktemp)"
trap 'rm -f "$summary_file"' EXIT
claude -p "Summarise this coding session for the author's own long-term memory.
Write only the decisions that were made and the reason for each, as short bullet points.
Never include code, commands, file contents, credentials, tokens or personal data about other people.
Session transcript follows.

$conversation" >"$summary_file"

gajaeway memory ingest --source local --session "claude-code:$session_id" \
  --tool claude-code --project "$project" --file "$summary_file" >/dev/null
