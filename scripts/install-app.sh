#!/bin/sh
# One-line installer for the gajae macOS app (Apple Silicon, macOS 14+).
# Usage:
#   curl -fsSL https://raw.githubusercontent.com/Yeachan-Heo/gajae-way/main/scripts/install-app.sh | sh
# Optional environment variables:
#   GAJAE_APP_DIR  — target directory (default: /Applications, or ~/Applications when that is not writable)
#   GAJAE_APP_VERSION — release tag, e.g. v1.0.0-beta.1 (default: the latest stable release that
#                    has the app, or the newest beta while no stable release has it)
#   GAJAE_APP_URL  — archive to install instead
set -eu

REPO="Yeachan-Heo/gajae-way"
ASSET="Gajae-macos-arm64.zip"
if [ -n "${GAJAE_APP_URL:-}" ]; then
	URL="$GAJAE_APP_URL"
elif [ -n "${GAJAE_APP_VERSION:-}" ]; then
	URL="https://github.com/$REPO/releases/download/$GAJAE_APP_VERSION/$ASSET"
else
	URL="https://github.com/$REPO/releases/latest/download/$ASSET"
	# GitHub's "latest" never names a beta, so before the first stable app the newest release that has it is used.
	if ! curl -fsIL --retry 3 -o /dev/null "$URL" 2> /dev/null; then
		URL="$(curl -fsSL --retry 3 "https://api.github.com/repos/$REPO/releases?per_page=30" | grep -o "https://github.com/$REPO/releases/download/[^\"]*/$ASSET" | head -n 1)" || true
		[ -n "$URL" ] || { echo "no release with the gajae app was found; check the network and try again" >&2; exit 1; }
	fi
fi

[ "$(uname -s)" = Darwin ] && [ "$(sysctl -n hw.optional.arm64 2>/dev/null)" = 1 ] || {
	echo "the gajae app requires an Apple Silicon Mac" >&2
	exit 1
}
[ "$(sw_vers -productVersion | cut -d. -f1)" -ge 14 ] || { echo "the gajae app requires macOS 14 or later" >&2; exit 1; }

if [ -n "${GAJAE_APP_DIR:-}" ]; then
	DIR="$GAJAE_APP_DIR"
elif [ -e /Applications/Gajae.app ]; then
	# Updates the copy that is already there; a second one elsewhere would leave it outdated.
	DIR=/Applications
	[ -w "$DIR" ] || { echo "/Applications/Gajae.app cannot be updated without write access; run this from an administrator account" >&2; exit 1; }
elif [ -e "$HOME/Applications/Gajae.app" ]; then
	DIR="$HOME/Applications"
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
