#!/usr/bin/env bash
# Stop the user's idle background programs that the evaluation does not need, to free RAM and swap.
#   ./free_memory.sh          stop them (SIGTERM, then SIGKILL after 10 s)
#   ./free_memory.sh --list   only show what would be stopped
# Only this user's processes outside containers: the kind node, the storage stack and MLflow stay.
set -uo pipefail
PATTERNS='chroma-mcp|gitnexus|chrome-headless-shell|ms-playwright|playwright/driver|opencla|dexter-site|node_modules/ty|typescript-language-server|sunmobileafrica|/app/extra/slack'
pids=()
while read -r pid args; do
  [ "$pid" = "$$" ] && continue
  grep -qE 'docker|containerd|kubepods|libpod' "/proc/$pid/cgroup" 2>/dev/null && continue
  pids+=("$pid"); printf '%-8s %s\n' "$pid" "${args:0:120}"
done < <(ps -u "$(id -u)" -o pid=,args= | grep -E "$PATTERNS" | grep -vE 'grep|free_memory')
echo "free_memory: ${#pids[@]} process(es)"
[ "${1:-}" = --list ] || [ ${#pids[@]} -eq 0 ] && exit 0
kill -TERM "${pids[@]}" 2>/dev/null; sleep 10; kill -KILL "${pids[@]}" 2>/dev/null
free -h | sed -n 1,3p
