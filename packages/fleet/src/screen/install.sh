# Installs the desktop a person can watch and use, and its browser. Rerunning is safe.
# Needs root through sudo, so a pod gets this at image build and a VM on first use.
# BROWSERS is where Chromium goes; it must be the same when start.sh runs.
set -eu

BROWSERS="${BROWSERS:-/opt/gajae-browsers}"
# Opening the screen again while it installs waits for the first install, then finds it done.
exec 9> "$HOME/.gajaeway-screen.lock"
flock 9
# A start request is newer than any earlier stop, so its marker is cleared here.
exec 8> "$HOME/.gajaeway-screen.control"
flock 8
rm -f "$HOME/.gajaeway-screen.off"
exec 8>&-
if command -v Xvnc > /dev/null && command -v tint2 > /dev/null && [ -f "$BROWSERS/.complete" ]; then exit 0; fi

# Ubuntu's own background updates take the same lock. A file, because playwright runs apt too.
echo 'DPkg::Lock::Timeout "600";' | sudo tee /etc/apt/apt.conf.d/90gajae-wait > /dev/null
sudo apt-get update -q -o Acquire::Retries=5
sudo apt-get install -y -q -o Acquire::Retries=5 --no-install-recommends \
	tigervnc-standalone-server openbox tint2 feh xterm x11-xserver-utils fonts-noto-cjk fonts-inter
sudo env "PATH=$PATH" "PLAYWRIGHT_BROWSERS_PATH=$BROWSERS" bunx playwright@1.66.1 install --with-deps --no-shell chromium
sudo chmod -R a+rX "$BROWSERS"

# Ubuntu refuses the browser's own sandbox unless the program is allowed by name.
if [ -d /etc/apparmor.d ] && command -v apparmor_parser > /dev/null; then
	sudo tee /etc/apparmor.d/gajae-chromium > /dev/null <<EOF
abi <abi/4.0>,
include <tunables/global>
profile gajae-chromium $BROWSERS/chromium-*/chrome-linux*/chrome flags=(unconfined) {
  userns,
}
EOF
	if [ -d /sys/kernel/security/apparmor ]; then sudo apparmor_parser -r /etc/apparmor.d/gajae-chromium; fi
fi
sudo touch "$BROWSERS/.complete"
