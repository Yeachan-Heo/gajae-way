# Ends the desktop and advances the stop counter, so an earlier start cannot launch it again.
set -eu

exec 8> "$HOME/.gajaeway-screen.control"
flock 8
stops="$(cat "$HOME/.gajaeway-screen.stops" 2>/dev/null || true)"
case "$stops" in
	''|*[!0-9]*) stops=0 ;;
esac
while [ "${stops#0}" != "$stops" ]; do stops="${stops#0}"; done
[ -n "$stops" ] || stops=0
stops=$((stops + 1))
tmp="$HOME/.gajaeway-screen.stops.$$"
printf '%s\n' "$stops" > "$tmp"
mv -f "$tmp" "$HOME/.gajaeway-screen.stops"
# The marker is from the old stop protocol; a new start must not be blocked by it.
rm -f "$HOME/.gajaeway-screen.off"
pkill -u "$(id -u)" -x "Xvnc|Xtigervnc" || true
