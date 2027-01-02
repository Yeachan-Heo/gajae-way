# Prepended to the scripts that (re)start a gajae's services. A VM runs them as
# systemd user units; a pod runs them under entrypoint.sh, which starts whatever
# is configured and relaunches whatever exits.
export PATH="$HOME/.local/bin:$PATH"
export GAJAEWAY_HOME="$HOME/.gajaeway"
export XDG_RUNTIME_DIR="/run/user/$(id -u)"

# Installs the pinned gjc. The broker then needs a credential store to exist, and
# `logout` is the gjc command that creates an empty one.
provision_gjc() {
	gajaeway services install --bin-dir "$(dirname "$(command -v gajaeway)")"
	SEED="$(mktemp -d)"
	GJC_CODING_AGENT_DIR="$SEED" "$GAJAEWAY_HOME/gjc/current/bin/gjc" auth-broker logout anthropic
	gajaeway setup --broker-agent --from "$SEED"
	rm -rf "$SEED"
}

restart_services() {
	if [ ! -d /run/systemd/system ]; then
		pkill -TERM -u "$(id -u)" -f '/gajaeway-(gateway|slack|discord|telegram)( |$)' || true
		return 0
	fi
	# agy reads its saved login from a file only when it believes it runs over ssh; otherwise
	# it wants a desktop keyring. Services have neither, so they would never be signed in.
	mkdir -p "$HOME/.config/environment.d"
	echo 'SSH_CONNECTION=127.0.0.1 1 127.0.0.1 22' > "$HOME/.config/environment.d/50-gajae.conf"
	gajaeway services install --bin-dir "$(dirname "$(command -v gajaeway)")"
	systemctl --user daemon-reload
	if [ -f "$HOME/.config/systemd/user/gajaeway-broker.service" ]; then
		systemctl --user enable gajaeway-broker.service
		# Restarted too, because it reads broker.env and its model providers at startup.
		systemctl --user restart gajaeway-broker.service
	fi
	systemctl --user enable gajaeway-gateway.service
	systemctl --user restart gajaeway-gateway.service
	for platform in slack discord telegram; do
		if [ -f "$GAJAEWAY_HOME/adapter-$platform.json" ]; then
			systemctl --user enable "gajaeway-adapter-$platform.service"
			systemctl --user restart "gajaeway-adapter-$platform.service"
		fi
	done
}
