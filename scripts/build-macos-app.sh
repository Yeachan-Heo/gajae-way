#!/bin/sh
# Builds dist/Gajae.app, dist/Gajae-macos-arm64.zip (for scripts/install-app.sh), and
# dist/Gajae-macos-arm64.dmg (for browser downloads): the fleet server, a pinned Lima,
# and a native window. Runs on Apple Silicon macOS.
#
# The default ad-hoc signature is enough for scripts/install-app.sh, because curl
# does not quarantine what it downloads. A browser download is quarantined, and
# Gatekeeper then wants a Developer ID signature (CODESIGN_IDENTITY) and a
# notarization ticket (NOTARY_PROFILE, a notarytool keychain profile).
set -eu

LIMA_VERSION=2.2.0
# Pinned here, so a replaced release asset is refused. For a new version, check the download with
# `gh attestation verify <archive> --repo lima-vm/lima` before changing this.
LIMA_SHA256=bbdef91774885a0d05f7b048c4eb89ae2bcf3a0c252ae7ca7934e63df76d93c3
IDENTITY="${CODESIGN_IDENTITY:--}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
APP="$ROOT/dist/Gajae.app"
RESOURCES="$APP/Contents/Resources"

[ "$(uname -sm)" = "Darwin arm64" ] || { echo "requires Apple Silicon macOS" >&2; exit 1; }

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

rm -rf "$APP"
mkdir -p "$APP/Contents/MacOS" "$RESOURCES/lima"

LIMA="lima-${LIMA_VERSION}-Darwin-arm64.tar.gz"
RELEASE="https://github.com/lima-vm/lima/releases/download/v${LIMA_VERSION}"
curl -fsSL --retry 3 -o "$TMP/$LIMA" "$RELEASE/$LIMA"
echo "$LIMA_SHA256  $TMP/$LIMA" | shasum -a 256 -c -
tar -xzf "$TMP/$LIMA" -C "$RESOURCES/lima"
# Optional helpers the app never runs (krunkit driver, MCP server). Notarization rejects
# a bundle that contains executables without a Developer ID signature.
rm -rf "$RESOURCES/lima/libexec"

cd "$ROOT"
bun build --compile --no-compile-autoload-dotenv --no-compile-autoload-bunfig \
	packages/fleet/src/main.ts --outfile "$RESOURCES/gajaeway-fleet"
swiftc -O -parse-as-library -target arm64-apple-macos14 \
	-o "$APP/Contents/MacOS/Gajae" packages/fleet/macos/Gajae.swift packages/fleet/macos/CopyWatch.swift

VERSION="$(bun -e 'console.log((await Bun.file("packages/cli/package.json").json()).version)')"
ICONSET="$TMP/icon.iconset"
mkdir "$ICONSET"
for size in 16 32 128 256 512; do
	sips -z "$size" "$size" assets/icon.png --out "$ICONSET/icon_${size}x${size}.png" >/dev/null
	sips -z $((size * 2)) $((size * 2)) assets/icon.png --out "$ICONSET/icon_${size}x${size}@2x.png" >/dev/null
done
iconutil -c icns "$ICONSET" -o "$RESOURCES/icon.icns"

cat > "$APP/Contents/Info.plist" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
	<key>CFBundleIdentifier</key><string>dev.gajaeway.app</string>
	<key>CFBundleName</key><string>Gajae</string>
	<key>CFBundleDisplayName</key><string>가재</string>
	<key>CFBundleExecutable</key><string>Gajae</string>
	<key>CFBundleIconFile</key><string>icon</string>
	<key>CFBundlePackageType</key><string>APPL</string>
	<key>CFBundleShortVersionString</key><string>${VERSION}</string>
	<key>CFBundleVersion</key><string>${VERSION}</string>
	<key>LSMinimumSystemVersion</key><string>14.0</string>
	<key>NSHighResolutionCapable</key><true/>
	<key>NSAppTransportSecurity</key><dict><key>NSAllowsLocalNetworking</key><true/></dict>
</dict></plist>
EOF

# limactl needs the virtualization entitlement, which re-signing would otherwise drop.
cat > "$TMP/vz.entitlements" <<'EOF'
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
	<key>com.apple.security.virtualization</key><true/>
	<key>com.apple.security.network.client</key><true/>
	<key>com.apple.security.network.server</key><true/>
</dict></plist>
EOF
# Bun's JavaScript engine needs JIT memory under the hardened runtime.
cat > "$TMP/bun.entitlements" <<'EOF'
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
	<key>com.apple.security.cs.allow-jit</key><true/>
	<key>com.apple.security.cs.allow-unsigned-executable-memory</key><true/>
</dict></plist>
EOF
# Notarization requires a secure timestamp, which an ad-hoc signature cannot carry.
[ "$IDENTITY" = - ] && TIMESTAMP=--timestamp=none || TIMESTAMP=--timestamp
codesign --force --options runtime "$TIMESTAMP" --sign "$IDENTITY" --entitlements "$TMP/vz.entitlements" "$RESOURCES/lima/bin/limactl"
codesign --force --options runtime "$TIMESTAMP" --sign "$IDENTITY" --entitlements "$TMP/bun.entitlements" "$RESOURCES/gajaeway-fleet"
codesign --force --options runtime "$TIMESTAMP" --sign "$IDENTITY" "$APP"
codesign --verify --strict "$APP"

ZIP="$ROOT/dist/Gajae-macos-arm64.zip"
DMG="$ROOT/dist/Gajae-macos-arm64.dmg"
rm -f "$ZIP" "$DMG"
if [ -n "${NOTARY_PROFILE:-}" ]; then
	ditto -c -k --keepParent "$APP" "$TMP/notarize.zip"
	xcrun notarytool submit "$TMP/notarize.zip" --keychain-profile "$NOTARY_PROFILE" --wait
	xcrun stapler staple "$APP"
fi
ditto -c -k --keepParent "$APP" "$ZIP"

# The app is stapled before it is copied, so it also opens offline once installed.
mkdir "$TMP/dmg"
ditto "$APP" "$TMP/dmg/Gajae.app"
ln -s /Applications "$TMP/dmg/Applications"
hdiutil create -quiet -volname Gajae -srcfolder "$TMP/dmg" -fs HFS+ -format UDZO "$DMG"
codesign --force "$TIMESTAMP" --sign "$IDENTITY" "$DMG"
if [ -n "${NOTARY_PROFILE:-}" ]; then
	xcrun notarytool submit "$DMG" --keychain-profile "$NOTARY_PROFILE" --wait
	xcrun stapler staple "$DMG"
fi
echo "$ZIP"
echo "$DMG"
