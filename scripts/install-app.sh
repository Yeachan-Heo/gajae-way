#!/bin/sh
# One-line installer for the gajae macOS app (Apple Silicon, macOS 14+).
# Usage:
#   curl -fsSL https://raw.githubusercontent.com/Yeachan-Heo/gajae-way/main/scripts/install-app.sh | sh
# Optional environment variables:
#   GAJAE_APP_DIR  — target directory (default: /Applications, or ~/Applications when that is not writable)
#   GAJAE_APP_URL  — archive to install (default: the latest GitHub release)
set -eu

URL="${GAJAE_APP_URL:-https://github.com/Yeachan-Heo/gajae-way/releases/latest/download/Gajae-macos-arm64.zip}"

[ "$(uname -s)" = Darwin ] && [ "$(sysctl -n hw.optional.arm64 2>/dev/null)" = 1 ] || {
	echo "the gajae app requires an Apple Silicon Mac" >&2
	exit 1
}
[ "$(sw_vers -productVersion | cut -d. -f1)" -ge 14 ] || { echo "the gajae app requires macOS 14 or later" >&2; exit 1; }

if [ -n "${GAJAE_APP_DIR:-}" ]; then
	DIR="$GAJAE_APP_DIR"
elif [ -w /Applications ]; then
	DIR=/Applications
else
	DIR="$HOME/Applications"
fi
mkdir -p "$DIR"

# Staged beside the destination, so the final move is a rename on one filesystem.
STAGE="$(mktemp -d "$DIR/.gajae-install-XXXXXX")"
cleanup() {
	# An interrupted swap puts the previous app back before its copy is deleted.
	if [ -e "$STAGE/previous.app" ] && [ ! -e "$DIR/Gajae.app" ]; then
		mv "$STAGE/previous.app" "$DIR/Gajae.app" || { echo "the previous app is kept in $STAGE" >&2; return; }
	fi
	rm -rf "$STAGE"
}
trap cleanup EXIT
trap 'exit 1' INT TERM

echo "Downloading the gajae app..."
curl -fL --retry 3 --progress-bar "$URL" -o "$STAGE/app.zip"
ditto -x -k "$STAGE/app.zip" "$STAGE"
codesign --verify --strict "$STAGE/Gajae.app"

# Quitting stops only the window; gajaes keep running.
if pgrep -qf "$DIR/Gajae.app/Contents/MacOS/Gajae"; then
	osascript -e 'quit app id "dev.gajaeway.app"' > /dev/null || true
	tries=0
	while pgrep -qf "$DIR/Gajae.app/Contents/MacOS/Gajae"; do
		tries=$((tries + 1))
		[ "$tries" -lt 20 ] || { echo "quit the gajae app and run this again" >&2; exit 1; }
		sleep 0.5
	done
fi
[ ! -e "$DIR/Gajae.app" ] || mv "$DIR/Gajae.app" "$STAGE/previous.app"
mv "$STAGE/Gajae.app" "$DIR/Gajae.app"

echo "Installed $DIR/Gajae.app"
open "$DIR/Gajae.app"
