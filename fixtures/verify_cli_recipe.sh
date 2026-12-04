#!/usr/bin/env bash
# Executable Phase 1 CLI verification recipe (fixture-only; no live provider).
#
# Drives the real compiled `symphony` binary against a disposable Git repo and the
# scripted Codex App Server fixture through:
#   preflight -> start -> status --json -> task add -> task show --json
#   -> logs --json -> task verify -> task done -> stop
# and asserts zero leaked processes. Exits 0 only if every step succeeds.
#
# Usage: fixtures/verify_cli_recipe.sh [path/to/symphony]
#   Default binary: target/debug/symphony (run `cargo build --workspace` first).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${1:-$ROOT/target/debug/symphony}"
SERVER="$ROOT/crates/symphony-cli/tests/e_codex_stdio.py"
[ -x "$BIN" ] || { echo "missing binary: $BIN (run cargo build --workspace)" >&2; exit 2; }
[ -f "$SERVER" ] || { echo "missing fixture: $SERVER" >&2; exit 2; }
PY="$(python3 -c 'import os,sys;print(os.path.realpath(sys.executable))')"

# Short path: Unix socket paths have a small length limit.
TMP="$(mktemp -d /tmp/sv-recipe.XXXXXX)"
TMP="$(cd "$TMP" && pwd -P)"
REPO="$TMP/repo"; STATE="$TMP/state"; WT="$TMP/wt"; CTL="$TMP/ctl"
SVC_PID=""
cleanup() {
  if [ -n "$SVC_PID" ] && kill -0 "$SVC_PID" 2>/dev/null; then
    "$BIN" --state-dir "$STATE" stop >/dev/null 2>&1 || true
    for _ in $(seq 1 100); do kill -0 "$SVC_PID" 2>/dev/null || break; sleep 0.05; done
    kill -0 "$SVC_PID" 2>/dev/null && kill "$SVC_PID" 2>/dev/null || true
  fi
  rm -rf "$TMP"
}
trap cleanup EXIT
step() { echo "== $*"; }
jq_py() { python3 -c "import json,sys;d=json.load(sys.stdin);print($1)"; }

step "disposable repo"
mkdir -p "$REPO"
export GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null
G=(git -c core.hooksPath=/dev/null -c core.fsmonitor=false -c user.name=Recipe -c user.email=recipe@example.invalid -C "$REPO")
"${G[@]}" init -q -b main
echo "# Disposable Repo" > "$REPO/README.md"
"${G[@]}" add README.md
"${G[@]}" commit -q -m "initial commit"

cat > "$TMP/WORKFLOW.md" <<EOF
---
tracker:
  kind: local
  required_labels: []
workspace:
  root: $WT
  base_ref: refs/heads/main
polling:
  interval_seconds: 1
agent:
  max_concurrent_agents: 1
  max_concurrent_agents_by_state:
    Open: 1
  max_turns: 4
  max_task_turns: 8
  max_failure_retries: 2
  retry_base_backoff_seconds: 1
  retry_max_backoff_seconds: 10
  inactivity_timeout_seconds: 30
  task_timeout_seconds: 300
codex:
  command:
    - $PY
    - $SERVER
    - write_ready
    - $CTL
    - $PY
  account_class: chatgpt
  model: gpt-6.2-sol
  effort: high
  profile: symphony-worktree
  approval_policy: on-request
verification:
  commands:
    - - /bin/sh
      - -c
      - test -f deliverable-1.txt
  timeout_seconds: 30
---
Task {{ issue.identifier }}: {{ issue.title }}
Attempt: {{ attempt }}
EOF
WF="$TMP/WORKFLOW.md"
S=("$BIN" --state-dir "$STATE")
cd "$REPO"

step "preflight"
"${S[@]}" preflight --workflow "$WF" --json | jq_py "'preflight ok' if d else 'empty'" >/dev/null

step "start (foreground service in background of this script)"
"${S[@]}" start --workflow "$WF" >"$TMP/service.log" 2>&1 &
SVC_PID=$!
for _ in $(seq 1 200); do
  r="$("${S[@]}" status --json 2>/dev/null | jq_py "d.get('service_running')" 2>/dev/null || true)"
  [ "$r" = "True" ] && break; sleep 0.05
done
[ "$r" = "True" ] || { echo "service not ready"; cat "$TMP/service.log"; exit 1; }

step "status --json"
"${S[@]}" status --json | jq_py "d['service_running']" | grep -qx True

step "task add"
ID="$("${S[@]}" task add --id recipe-1 --title "Recipe task" --json | jq_py "d['task']['id']")"
[ -n "$ID" ]

step "wait for verified HumanReview, task show --json"
state=""
for _ in $(seq 1 600); do
  state="$("${S[@]}" task show "$ID" --json | jq_py "d['journal_state']")"
  [ "$state" = "HumanReview" ] && break; sleep 0.05
done
[ "$state" = "HumanReview" ] || { echo "task ended in $state"; exit 1; }
"${S[@]}" task show "$ID" --json | jq_py "d['review']['passed']" | grep -qx True

step "logs --json"
"${S[@]}" logs "$ID" --json | jq_py "len(json.dumps(d))>2" | grep -qx True

step "task verify"
"${S[@]}" task verify "$ID" --json >/dev/null

step "task done"
"${S[@]}" task done "$ID" --json | jq_py "d['journal_state']" | grep -qx Done

step "stop"
"${S[@]}" stop --json >/dev/null
wait "$SVC_PID"; SVC_PID=""

step "teardown check (no leaked processes)"
if pgrep -f "$TMP" >/dev/null 2>&1; then
  echo "leaked processes referencing $TMP:"; pgrep -fl "$TMP"; exit 1
fi
echo "RECIPE OK"
