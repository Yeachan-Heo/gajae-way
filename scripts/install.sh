#!/bin/sh
# One-line installer for gajae-way standalone binaries (no Bun or Docker required).
# Usage:
#   curl -fsSL https://raw.githubusercontent.com/Yeachan-Heo/gajae-way/main/scripts/install.sh | sh
# Optional environment variables:
#   GAJAEWAY_VERSION  — release tag (default: latest)
#   GAJAEWAY_BIN_DIR  — target bin directory (default: $HOME/.local/bin)
set -eu

REPO="Yeachan-Heo/gajae-way"
BIN_DIR="${GAJAEWAY_BIN_DIR:-$HOME/.local/bin}"
VERSION="${GAJAEWAY_VERSION:-latest}"

need_cmd() {
	if ! command -v "$1" >/dev/null 2>&1; then
		printf 'error: required command "%s" not found in PATH\n' "$1" >&2
		exit 1
	fi
}

need_cmd uname
need_cmd curl
need_cmd tar
need_cmd mktemp

OS_RAW="$(uname -s)"
ARCH_RAW="$(uname -m)"

case "$OS_RAW" in
	Darwin) PLATFORM="darwin" ;;
	Linux) PLATFORM="linux" ;;
	*)
		printf 'error: unsupported OS "%s" (supported: macOS Apple Silicon, Linux x64/arm64)\n' "$OS_RAW" >&2
		exit 1
		;;
esac

case "$ARCH_RAW" in
	arm64|aarch64) ARCH="arm64" ;;
	x86_64|amd64) ARCH="x64" ;;
	*)
		printf 'error: unsupported CPU architecture "%s"\n' "$ARCH_RAW" >&2
		exit 1
		;;
esac

if [ "$PLATFORM" = "darwin" ] && [ "$ARCH" = "x64" ]; then
	printf 'error: prebuilt macOS Intel binaries are not published; build from source with Bun >= 1.4.0:\n' >&2
	printf '  git clone https://github.com/%s.git && cd gajae-way && bun install && bun run build\n' "$REPO" >&2
	exit 1
fi

ARCHIVE="gajaeway-${PLATFORM}-${ARCH}.tar.gz"
if [ "$VERSION" = "latest" ]; then
	URL="https://github.com/${REPO}/releases/latest/download/${ARCHIVE}"
else
	URL="https://github.com/${REPO}/releases/download/${VERSION}/${ARCHIVE}"
fi

TMP_DIR="$(mktemp -d)"
STAGE_DIR=""
cleanup() {
	rm -rf "$TMP_DIR"
	if [ -n "$STAGE_DIR" ]; then
		rm -rf "$STAGE_DIR"
	fi
}
trap cleanup EXIT INT TERM

printf 'Downloading %s (%s)...\n' "$ARCHIVE" "$VERSION"
curl -fsSL "$URL" -o "$TMP_DIR/$ARCHIVE"

mkdir -p "$TMP_DIR/extract" "$BIN_DIR"
tar -xzf "$TMP_DIR/$ARCHIVE" -C "$TMP_DIR/extract"

# Stage beside the destination so the final move is an atomic rename on the
# same filesystem. Overwriting an executing binary in place fails with ETXTBSY
# on Linux. A fresh inode is staged, marked executable, then renamed over the
# destination.
STAGE_DIR="$(mktemp -d "$BIN_DIR/.gajaeway-install-XXXXXX")"

INSTALLED=0
for bin in gajaeway gajaeway-gateway gajaeway-slack gajaeway-discord gajaeway-telegram gajaeway-admin; do
	if [ -f "$TMP_DIR/extract/$bin" ]; then
		cp "$TMP_DIR/extract/$bin" "$STAGE_DIR/$bin"
		chmod 0755 "$STAGE_DIR/$bin"
		mv -f "$STAGE_DIR/$bin" "$BIN_DIR/$bin"
		INSTALLED=$((INSTALLED + 1))
	fi
done
if [ -f "$TMP_DIR/extract/package.json" ]; then
	cp "$TMP_DIR/extract/package.json" "$STAGE_DIR/package.json"
	mv -f "$STAGE_DIR/package.json" "$BIN_DIR/package.json"
fi

if [ "$INSTALLED" -eq 0 ] || [ ! -x "$BIN_DIR/gajaeway" ]; then
	printf 'error: archive %s did not contain expected gajae-way binaries\n' "$ARCHIVE" >&2
	exit 1
fi

if ! INSTALLED_VERSION="$("$BIN_DIR/gajaeway" --version)"; then
	printf 'error: installed binary %s failed verification (--version exited nonzero)\n' "$BIN_DIR/gajaeway" >&2
	exit 1
fi
printf '\nInstalled gajae-way %s (%d binaries) to %s\n' "$INSTALLED_VERSION" "$INSTALLED" "$BIN_DIR"

case ":${PATH:-}:" in
	*":$BIN_DIR:"*)
		;;
	*)
		printf '\nAdd %s to your PATH:\n' "$BIN_DIR"
		printf '  export PATH="%s:$PATH"\n' "$BIN_DIR"
		;;
esac

printf '\nNext step (90-second onboarding):\n'
printf '  gajaeway up --engine agy --open\n\n'
