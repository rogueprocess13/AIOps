#!/usr/bin/env bash
# Schedule the overnight #45 evaluation as a systemd user timer, with sleep blocked.
#   ./schedule.sh "2026-11-30 22:00"      schedule (any systemd OnCalendar time)
#   ./schedule.sh now                     start at once, detached from this terminal
#   ./schedule.sh status | stop
# Logs: journalctl --user -u aiops45-eval -f   and   agentic_aiops_architectures/out/<run_tag>/matrix.log
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
UNIT="${UNIT:-aiops45-eval}"   # a second job needs its own UNIT name

case "${1:-}" in
  status) systemctl --user list-timers "$UNIT*" --all; systemctl --user status "$UNIT" --no-pager || true; exit 0 ;;
  stop) systemctl --user stop "$UNIT.timer" "$UNIT.service" 2>/dev/null || true; exit 0 ;;
  "") echo "usage: $0 <time>|now|status|stop" >&2; exit 2 ;;
esac

# Keep the user manager (and the run) alive if the session logs out.
loginctl enable-linger "$USER" 2>/dev/null || true

when=()
[ "$1" = now ] || when=(--on-calendar="$1" --timer-property=AccuracySec=1s)
systemd-run --user --unit="$UNIT" "${when[@]}" \
  --property=KillMode=mixed --setenv=PATH="$PATH" --setenv=HOME="$HOME" \
  --setenv=KUBECONFIG="${KUBECONFIG:-$HOME/.kube/config}" \
  ${RUN_TAG:+--setenv=RUN_TAG="$RUN_TAG"} ${REPEATS:+--setenv=REPEATS="$REPEATS"} \
  ${AGENTS:+--setenv=AGENTS="$AGENTS"} ${FAULTS:+--setenv=FAULTS="$FAULTS"} \
  ${DEADLINE:+--setenv=DEADLINE="$DEADLINE"} ${FREE_MEMORY:+--setenv=FREE_MEMORY="$FREE_MEMORY"} \
  ${STORAGES:+--setenv=STORAGES="$STORAGES"} ${SILOED_TOOLS:+--setenv=SILOED_TOOLS="$SILOED_TOOLS"} \
  systemd-inhibit --what=sleep:idle:handle-lid-switch:handle-suspend-key --who="$UNIT" \
    --why="#45 overnight agent evaluation" --mode=block \
  "$HERE/run_matrix.sh"
echo "scheduled: $UNIT ($1). Check with: $0 status"
