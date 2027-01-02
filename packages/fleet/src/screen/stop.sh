# Ends the desktop. The marker keeps an install that is still running from starting it later.
set -eu

MARK="$HOME/.gajaeway-screen.off"
# Stopping shares this lock with starting, but not with installing.
exec 8> "$HOME/.gajaeway-screen.control"
flock 8
: > "$MARK"
pkill -u "$(id -u)" -x "Xvnc|Xtigervnc" || true
