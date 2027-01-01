# Prepares a Linux server for gajaes over ssh: a single-node k3s, then a namespace.
# Usage: sh -s NAMESPACE. Rerunning is safe, and an existing k3s is used as it is.
set -eu

NAMESPACE="$1"

[ "$(uname -s)" = Linux ] || { echo "the server must run Linux" >&2; exit 1; }
command -v curl > /dev/null || { echo "the server needs curl" >&2; exit 1; }
if ! command -v sudo > /dev/null; then
	[ "$(id -u)" = 0 ] && command -v apt-get > /dev/null || { echo "the server needs sudo" >&2; exit 1; }
	apt-get update -q && apt-get install -y -q sudo
fi
sudo -n true || { echo "this user needs passwordless sudo on the server" >&2; exit 1; }

if ! command -v k3s > /dev/null; then
	# Gajaes only make outbound connections, so no ingress or load balancer is needed.
	INSTALLER="$(mktemp)"
	trap 'rm -f "$INSTALLER"' EXIT
	curl -fsSL --retry 3 https://get.k3s.io -o "$INSTALLER"
	INSTALL_K3S_EXEC="server --disable=traefik,servicelb,metrics-server" sh "$INSTALLER"
fi

# The node object appears a little after the service reports that it started.
tries=0
until sudo k3s kubectl wait --for=condition=Ready node --all --timeout=10s > /dev/null 2>&1; do
	tries=$((tries + 1))
	[ "$tries" -lt 60 ] || { echo "k3s did not become ready" >&2; exit 1; }
	sleep 2
done
sudo k3s kubectl get namespace "$NAMESPACE" > /dev/null 2>&1 || sudo k3s kubectl create namespace "$NAMESPACE"
