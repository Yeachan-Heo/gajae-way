# Turns a fresh machine into a running gajae. Runs after services.sh.
# Usage: sh -s ENGINE NAME. An existing configuration and persona are kept.
set -eu

ENGINE="$1"
NAME="$2"

mkdir -p "$GAJAEWAY_HOME"
chmod 700 "$GAJAEWAY_HOME"
[ -f "$GAJAEWAY_HOME/workspace/SOUL.md" ] || gajaeway spawn --name "$NAME"
if [ ! -f "$GAJAEWAY_HOME/config.json" ]; then
	(
		umask 077
		if [ "$ENGINE" = gjc ]; then
			echo '{"schemaVersion": 1, "engine": "gjc"}'
		else
			jq -n --arg engine "$ENGINE" --arg executable "$(command -v "$ENGINE")" \
				'{schemaVersion: 1, engine: $engine, ($engine): {executable: $executable}}'
		fi > "$GAJAEWAY_HOME/config.json.tmp"
	)
	mv "$GAJAEWAY_HOME/config.json.tmp" "$GAJAEWAY_HOME/config.json"
fi
if [ "$ENGINE" = gjc ] && [ ! -f "$GAJAEWAY_HOME/broker/provision/manifest.json" ]; then
	# Installs the pinned gjc. The broker then needs a credential store to exist, and
	# `logout` is the gjc command that creates an empty one.
	gajaeway services install --bin-dir "$(dirname "$(command -v gajaeway)")"
	SEED="$(mktemp -d)"
	GJC_CODING_AGENT_DIR="$SEED" "$GAJAEWAY_HOME/gjc/current/bin/gjc" auth-broker logout anthropic
	gajaeway setup --broker-agent --from "$SEED"
	rm -rf "$SEED"
fi
restart_services
# A machine that loses power right after this would otherwise keep a half-written install.
sync
