# Starts whatever part of the desktop is not running. The wallpaper arrives on stdin.
# The display listens on a private socket only: no TCP port, hence no VNC password.
set -eu

RECORDED="${1:?the stop counter is required}"
BROWSERS="${BROWSERS:-/opt/gajae-browsers}"
DIR="$HOME/.gajaeway-screen"
export DISPLAY=:1
umask 077
# Two windows opening at once must not start two displays.
exec 9> "$HOME/.gajaeway-screen.lock"
flock 9
mkdir -p "$DIR/openbox" "$HOME/.themes/gajae/openbox-3" "$HOME/.local/share/applications"
cat > "$DIR/wallpaper.png"

# Detached, so they outlive the connection that started them, and without the lock.
launch() { setsid nohup "$@" > /dev/null 2>&1 < /dev/null 8>&- 9>&- & }
running() { pgrep -u "$(id -u)" -x "$1" > /dev/null; }

CHROME="$(find "$BROWSERS" -type f -name chrome -perm -u+x | sort | tail -n 1)"
cat > "$DIR/browser" <<EOF
#!/bin/sh
exec "$CHROME" --user-data-dir="$HOME/.gajaeway-browser" --no-first-run --no-default-browser-check --start-maximized "\$@"
EOF
chmod 700 "$DIR/browser"

cat > "$HOME/.themes/gajae/openbox-3/themerc" <<'EOF'
border.width: 1
window.active.border.color: #e6e3dc
window.inactive.border.color: #e6e3dc
padding.width: 10
padding.height: 7
window.client.padding.width: 0
window.handle.width: 0
window.active.title.bg: flat solid
window.active.title.bg.color: #ffffff
window.inactive.title.bg: flat solid
window.inactive.title.bg.color: #f4f2ec
window.active.label.bg: parentrelative
window.inactive.label.bg: parentrelative
window.active.label.text.color: #14171c
window.inactive.label.text.color: #6c6f75
window.active.button.*.bg: parentrelative
window.inactive.button.*.bg: parentrelative
window.active.button.*.image.color: #e5503a
window.inactive.button.*.image.color: #b9b6af
menu.items.bg: flat solid
menu.items.bg.color: #ffffff
menu.items.text.color: #14171c
menu.items.active.bg: flat solid
menu.items.active.bg.color: #e5503a
menu.items.active.text.color: #ffffff
EOF
cat > "$DIR/openbox/rc.xml" <<'EOF'
<?xml version="1.0"?>
<openbox_config xmlns="http://openbox.org/3.4/rc">
  <theme><name>gajae</name><titleLayout>LIMC</titleLayout><font place="ActiveWindow"><name>Inter</name><size>10</size><weight>bold</weight></font></theme>
  <desktops><number>1</number></desktops>
  <mouse><context name="Titlebar"><mousebind button="Left" action="Drag"><action name="Move"/></mousebind><mousebind button="Left" action="DoubleClick"><action name="ToggleMaximize"/></mousebind></context>
  <context name="Close"><mousebind button="Left" action="Click"><action name="Close"/></mousebind></context>
  <context name="Maximize"><mousebind button="Left" action="Click"><action name="ToggleMaximize"/></mousebind></context>
  <context name="Iconify"><mousebind button="Left" action="Click"><action name="Iconify"/></mousebind></context>
  <context name="Client"><mousebind button="Left" action="Press"><action name="Focus"/><action name="Raise"/></mousebind></context></mouse>
</openbox_config>
EOF
entry() { printf '[Desktop Entry]\nType=Application\nName=%s\nExec=%s\nIcon=%s\n' "$2" "$3" "$4" > "$HOME/.local/share/applications/gajae-$1.desktop"; }
ICON="$(find "$(dirname "$CHROME")" -name 'product_logo_*.png' | sort | tail -n 1)"
entry browser "Browser" "$DIR/browser" "${ICON:-web-browser}"
entry terminal "Terminal" "xterm -fa Monospace -fs 11 -bg #fffdf8 -fg #14171c -cr #e5503a" "/usr/share/pixmaps/xterm-color_48x48.xpm"
cat > "$DIR/tint2rc" <<EOF
rounded = 16
border_width = 0
background_color = #ffffff 96
rounded = 10
border_width = 0
background_color = #f4f2ec 100
panel_items = LTC
panel_size = 60% 46
panel_margin = 0 10
panel_padding = 12 6 10
panel_background_id = 1
panel_position = bottom center horizontal
strut_policy = follow_size
launcher_icon_size = 28
launcher_item_app = $HOME/.local/share/applications/gajae-browser.desktop
launcher_item_app = $HOME/.local/share/applications/gajae-terminal.desktop
taskbar_mode = single_desktop
task_text = 1
task_icon = 1
task_maximum_size = 180 34
task_padding = 8 4 6
task_font = Inter 9
task_font_color = #6c6f75 100
task_active_font_color = #14171c 100
task_active_background_id = 2
time1_format = %H:%M
time1_font = Inter Bold 10
clock_font_color = #14171c 100
EOF

# A stop advances the counter before this check, or waits for this lock to end.
exec 8> "$HOME/.gajaeway-screen.control"
flock 8
stops="$(cat "$HOME/.gajaeway-screen.stops" 2>/dev/null || true)"
case "$stops" in
	''|*[!0-9]*) stops=0 ;;
esac
while [ "${stops#0}" != "$stops" ]; do stops="${stops#0}"; done
[ -n "$stops" ] || stops=0
if [ "$stops" != "$RECORDED" ]; then
	echo gajae-screen:cancelled
	exit 0
fi
# Only older fleet processes read this marker. The screen is being opened, so it no longer applies.
rm -f "$HOME/.gajaeway-screen.off"

if ! running Xvnc && ! running Xtigervnc; then
	rm -f "$DIR/screen.sock" /tmp/.X1-lock /tmp/.X11-unix/X1
	launch Xvnc :1 -geometry 1280x800 -depth 24 -rfbport -1 -rfbunixpath "$DIR/screen.sock" -rfbunixmode 0600 \
		-SecurityTypes None -AlwaysShared -AcceptSetDesktopSize
	tries=0
	until [ -S "$DIR/screen.sock" ] && xset q > /dev/null 2>&1; do
		tries=$((tries + 1))
		[ "$tries" -lt 50 ] || { echo "the display did not start" >&2; exit 1; }
		sleep 0.2
	done
fi
feh --no-fehbg --bg-fill "$DIR/wallpaper.png"
running openbox || launch openbox --config-file "$DIR/openbox/rc.xml"
running tint2 || launch tint2 -c "$DIR/tint2rc"
echo gajae-screen:started
