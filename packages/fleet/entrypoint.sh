#!/bin/sh
# Pod supervisor: starts each service once its configuration exists and restarts
# it when it exits. Run under tini, which reaps orphans.

# Without the volume everything would look fine until the pod is replaced.
if ! grep -q ' /data ' /proc/mounts; then
	echo "no volume is mounted at /data; refusing to store a gajae in the container" >&2
	exit 1
fi

# The volume root is group-writable and setgid because of fsGroup, and directories
# inherit setgid. gjc refuses such directories, so the home is a private child.
mkdir -p "$HOME"
chmod u=rwx,go=,g-s "$HOME"
cd "$HOME" || exit 1
export GAJAEWAY_HOME="$HOME/.gajaeway"

if [ ! -s "$HOME/.machine-id" ]; then
	tr -d - < /proc/sys/kernel/random/uuid > "$HOME/.machine-id"
fi

# gjc judges a lock's owner by pid, which means nothing after a killed pod is replaced:
# the broker would wait on it forever. The StatefulSet runs one pod per volume and
# nothing has started yet, so any lock found here is stale.
rm -rf "$GAJAEWAY_HOME/broker/agent/sdk/broker.lock" "$GAJAEWAY_HOME/broker/agent/sdk/broker.startup.lock"

configured() {
	[ -f "$GAJAEWAY_HOME/$1" ]
}

# The same choice `gajaeway services install` makes: gjc needs its provisioned broker,
# and agy needs the shared server it attaches to unless that server is not ours to run.
broker_configured() {
	configured broker/provision/manifest.json || jq -e \
		'.engine == "agy" and .agy.serverMode != "embedded" and .agy.attachExternalServer != true' \
		"$GAJAEWAY_HOME/config.json" > /dev/null 2>&1
}

# Usage: supervise CONDITION COMMAND... CONDITION is split into words.
supervise() {
	ready="$1"
	shift
	child=
	trap 'trap "" TERM; [ -z "$child" ] || { kill -TERM "$child"; wait "$child"; }; exit 0' TERM
	while :; do
		if $ready; then
			"$@" &
			child=$!
			wait "$child"
		fi
		sleep 2 &
		child=$!
		wait "$child"
		child=
	done
}

BIN="$(dirname "$(command -v gajaeway)")"
# Collected explicitly: dash reports no jobs from inside a command substitution.
supervise broker_configured "$BIN/gajaeway-gateway" broker &
pids=$!
supervise "configured config.json" "$BIN/gajaeway-gateway" daemon &
pids="$pids $!"
for platform in slack discord telegram; do
	supervise "configured adapter-$platform.json" "$BIN/gajaeway-$platform" &
	pids="$pids $!"
done
trap 'trap "" TERM INT; kill -TERM $pids; wait; exit 0' TERM INT
wait
