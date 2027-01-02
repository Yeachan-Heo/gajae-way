import AppKit
import WebKit

// Renders one page with the engine the app uses. Arguments: URL, output PNG, height, and any
// number of JavaScript steps that run before the picture is taken.
@MainActor
func capture() async {
	let arguments = CommandLine.arguments
	let frame = NSRect(x: 0, y: 0, width: 660, height: Double(arguments[3]) ?? 760)
	let view = WKWebView(frame: frame)
	let window = NSWindow(contentRect: frame.offsetBy(dx: -4000, dy: -4000), styleMask: [.borderless], backing: .buffered, defer: false)
	window.contentView = view
	window.orderBack(nil)
	view.load(URLRequest(url: URL(string: arguments[1])!))
	try? await Task.sleep(for: .seconds(3))
	for step in arguments.dropFirst(4) {
		_ = try? await view.evaluateJavaScript(step + "; 0")
		try? await Task.sleep(for: .seconds(1.5))
	}
	guard let image = try? await view.takeSnapshot(configuration: nil), let tiff = image.tiffRepresentation,
		let png = NSBitmapImageRep(data: tiff)?.representation(using: .png, properties: [:])
	else { exit(1) }
	do { try png.write(to: URL(fileURLWithPath: arguments[2])) } catch { exit(1) }
	exit(0)
}

MainActor.assumeIsolated {
	let app = NSApplication.shared
	app.setActivationPolicy(.accessory)
	Task { @MainActor in await capture() }
	app.run()
}
