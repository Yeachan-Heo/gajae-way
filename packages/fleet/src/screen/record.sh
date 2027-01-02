# Prints the stop counter a start request is tied to. Shared with stop.sh by the control lock.
set -eu

exec 8> "$HOME/.gajaeway-screen.control"
flock 8
stops="$(cat "$HOME/.gajaeway-screen.stops" 2>/dev/null || true)"
case "$stops" in
	''|*[!0-9]*) stops=0 ;;
esac
while [ "${stops#0}" != "$stops" ]; do stops="${stops#0}"; done
[ -n "$stops" ] || stops=0
printf '%s\n' "$stops"
