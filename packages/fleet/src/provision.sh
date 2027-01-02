#!/bin/sh
# Installs gajae-way and the engine CLIs for the current user on a Debian/Ubuntu
# machine. Runs once in the base VM; every gajae is cloned from the result.
# No credential is present at this point, so none can leak into a clone.
set -eu

export DEBIAN_FRONTEND=noninteractive
# An interrupted earlier run can leave corrupt indexes that `update` keeps as current.
sudo rm -rf /var/lib/apt/lists/*
# By default `update` exits 0 when every index failed to download.
sudo apt-get update -q -o Acquire::Retries=5 -o APT::Update::Error-Mode=any
sudo apt-get install -y -q -o Acquire::Retries=5 --no-install-recommends ca-certificates curl git gh jq procps python3 ripgrep socat unzip

mkdir -p "$HOME/.local/bin"
export PATH="$HOME/.local/bin:$PATH"

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
# Applies to the curl calls inside the installers below as well: a stalled download
# is dropped after a minute and retried instead of hanging the whole setup.
cat > "$WORK/.curlrc" <<'EOF'
connect-timeout = 20
speed-limit = 1024
speed-time = 60
retry = 5
retry-all-errors
EOF
export CURL_HOME="$WORK"

if [ -n "${GAJAEWAY_PREBUILT:-}" ]; then
	cp -p "$GAJAEWAY_PREBUILT"/gajaeway* "$HOME/.local/bin/"
	if [ -f "$GAJAEWAY_PREBUILT/package.json" ]; then
		cp -p "$GAJAEWAY_PREBUILT/package.json" "$HOME/.local/bin/"
	fi
else
	curl -fsSL https://raw.githubusercontent.com/Yeachan-Heo/gajae-way/main/scripts/install.sh | sh
fi
# `gajaeway services install` installs the pinned gjc through bun.
curl -fsSL https://bun.sh/install | BUN_INSTALL="$HOME/.local" bash -s bun-v1.4.0
curl -fsSL https://claude.ai/install.sh | bash

case "$(uname -m)" in
	x86_64) CODEX_TARGET=x86_64-unknown-linux-musl ;;
	aarch64) CODEX_TARGET=aarch64-unknown-linux-musl ;;
	*) echo "unsupported architecture: $(uname -m)" >&2; exit 1 ;;
esac
# To a file, not a pipe: a retry would append to what tar has already read.
curl -fsSL "https://github.com/openai/codex/releases/latest/download/codex-${CODEX_TARGET}.tar.gz" -o "$WORK/codex.tar.gz"
tar -xzf "$WORK/codex.tar.gz" -C "$WORK"
install -m 755 "$WORK/codex-${CODEX_TARGET}" "$HOME/.local/bin/codex"

curl -fsSL https://antigravity.google/cli/install.sh | bash

# Clones must not share one machine identity; systemd fills an empty file on the next boot.
sudo truncate -s 0 /etc/machine-id

gajaeway --version
bun --version
claude --version
codex --version
agy --version
