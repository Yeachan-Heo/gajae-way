# Moves a gajae to another engine and keeps its persona, memory, history and messengers.
# Runs after services.sh, on machines with systemd. Usage: sh -s ENGINE.
set -eu

ENGINE="$1"
CONFIG="$GAJAEWAY_HOME/config.json"
BROKER="$GAJAEWAY_HOME/broker"
[ -d /run/systemd/system ] || { echo "the engine cannot be changed on this machine" >&2; exit 1; }
[ "$(jq -r '.engine // "gjc"' "$CONFIG")" != "$ENGINE" ] || { echo "already runs $ENGINE" >&2; exit 1; }

PREVIOUS="$(mktemp -d)"
cp -p "$CONFIG" "$PREVIOUS/config.json"
MANIFEST="$BROKER/provision/manifest.json"
if [ -f "$MANIFEST" ]; then cp -p "$MANIFEST" "$PREVIOUS/manifest.json"; fi
MOVED=
# Until the gateway has recorded the new engine, a failure goes back to the old one.
undo() {
	status=$?
	trap - EXIT
	if [ "$status" -ne 0 ]; then
		cp -p "$PREVIOUS/config.json" "$CONFIG"
		if [ -n "$MOVED" ]; then
			rm -f "$BROKER/agent"
			mv "$MOVED" "$SOURCE"
			if [ "$SOURCE" != "$BROKER/agent" ]; then ln -s "$SOURCE" "$BROKER/agent"; fi
		fi
		if [ -f "$PREVIOUS/manifest.json" ]; then cp -p "$PREVIOUS/manifest.json" "$MANIFEST"; fi
		restart_services > /dev/null 2>&1 || true
	fi
	rm -rf "$PREVIOUS"
	exit "$status"
}
trap undo EXIT

for unit in adapter-slack adapter-discord adapter-telegram gateway broker; do
	systemctl --user stop "gajaeway-$unit.service" 2> /dev/null || true
done

# The gateway never returns to a state directory it has left, so each move gets a new one.
STAMP="$(date +%s)"
umask 077
if [ "$ENGINE" = gjc ]; then
	TARGET="$BROKER/agent"
	if [ -e "$BROKER/agent" ]; then
		# The accounts come along. The old name stays as a link for everything that reads them.
		TARGET="$BROKER/agent-$STAMP"
		SOURCE="$(readlink -f "$BROKER/agent")"
		if [ -L "$BROKER/agent" ]; then rm "$BROKER/agent"; fi
		mv "$SOURCE" "$TARGET"
		MOVED="$TARGET"
		ln -s "$TARGET" "$BROKER/agent"
		# The broker refuses to start when this record names another directory.
		if [ -f "$MANIFEST" ]; then
			jq --arg dir "$TARGET" '.agentDir = $dir' "$MANIFEST" > "$MANIFEST.tmp"
			mv "$MANIFEST.tmp" "$MANIFEST"
		fi
	fi
	jq --arg dir "$TARGET" '.engine = "gjc" | del(.model) | .gjc = ((.gjc // {}) + {agentDir: $dir})' "$CONFIG" > "$CONFIG.tmp"
else
	TARGET="$BROKER/$ENGINE-$STAMP"
	mkdir -p "$TARGET"
	jq --arg engine "$ENGINE" --arg executable "$(command -v "$ENGINE")" --arg dir "$TARGET" \
		'.engine = $engine | del(.model) | .[$engine] = ((.[$engine] // {}) + {executable: $executable, stateDir: $dir})' \
		"$CONFIG" > "$CONFIG.tmp"
fi
mv "$CONFIG.tmp" "$CONFIG"

if [ "$ENGINE" = gjc ] && [ ! -f "$BROKER/provision/manifest.json" ]; then provision_gjc; fi
gajaeway-gateway cutover --agent-dir "$TARGET" > /dev/null
trap - EXIT
rm -rf "$PREVIOUS"
restart_services
sync
