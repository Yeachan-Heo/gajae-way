import AppKit
import WebKit

/// A window around the fleet server. The server holds all logic; quitting the app
/// stops only the control plane, and the gajaes keep running in their VMs.
@MainActor
final class AppDelegate: NSObject, NSApplicationDelegate, WKUIDelegate, WKNavigationDelegate, WKScriptMessageHandler {
	private let server = Process()
	private var window: NSWindow?
	private var output = ""
	private let copyWatch = CopyWatch()

	func applicationDidFinishLaunching(_: Notification) {
		NSApp.mainMenu = makeMenu()
		let resources = Bundle.main.resourceURL!
		server.executableURL = resources.appendingPathComponent("gajaeway-fleet")
		server.arguments = ["--no-open"]
		var environment = ProcessInfo.processInfo.environment
		// An app launched from Finder does not get the user's shell PATH.
		environment["PATH"] = "\(resources.path)/lima/bin:/usr/bin:/bin:/usr/sbin:/sbin"
		server.environment = environment
		let pipe = Pipe()
		server.standardOutput = pipe
		pipe.fileHandleForReading.readabilityHandler = { [weak self] handle in
			let data = handle.availableData
			if data.isEmpty { handle.readabilityHandler = nil }
			let text = String(decoding: data, as: UTF8.self)
			Task { @MainActor in self?.receive(text) }
		}
		server.terminationHandler = { _ in
			Task { @MainActor in
				let alert = NSAlert()
				alert.messageText = "가재 관리 프로그램이 종료됐어요. 앱을 다시 열어 주세요."
				alert.runModal()
				NSApp.terminate(nil)
			}
		}
		do { try server.run() } catch {
			server.terminationHandler = nil
			NSAlert(error: error).runModal()
			NSApp.terminate(nil)
		}
	}

	private func receive(_ text: String) {
		guard window == nil else { return }
		output += text
		guard let line = output.split(separator: "\n", omittingEmptySubsequences: true).first,
			output.contains("\n"), let url = URL(string: String(line)) else { return }
		let configuration = WKWebViewConfiguration()
		configuration.userContentController.add(self, name: "copied")
		let view = WKWebView(frame: .zero, configuration: configuration)
		view.uiDelegate = self
		view.navigationDelegate = self
		let created = NSWindow(
			contentRect: NSRect(x: 0, y: 0, width: 660, height: 760),
			styleMask: [.titled, .closable, .miniaturizable, .resizable, .fullSizeContentView], backing: .buffered,
			defer: false)
		created.title = "가재"
		created.titleVisibility = .hidden
		created.titlebarAppearsTransparent = true
		created.minSize = NSSize(width: 520, height: 480)
		created.isReleasedWhenClosed = false
		created.contentView = view
		created.center()
		created.makeKeyAndOrderFront(nil)
		window = created
		view.load(URLRequest(url: url))
		NSApp.activate(ignoringOtherApps: true)
	}

	/// The page names the value it waits for and is told when the person has copied it.
	func userContentController(_: WKUserContentController, didReceive message: WKScriptMessage) {
		guard message.frameInfo.securityOrigin.host == "127.0.0.1", let view = message.webView,
			let kind = message.body as? String else { return }
		copyWatch.start(kind) { value in
			view.callAsyncJavaScript(
				"window.copied(result)", arguments: ["result": ["kind": kind, "value": value]], in: nil, in: .page,
				completionHandler: nil)
			NSApp.activate(ignoringOtherApps: true)
		}
	}

	/// Sign-in pages belong in the user's own browser; Slack refuses an embedded one.
	func webView(
		_: WKWebView, createWebViewWith _: WKWebViewConfiguration, for action: WKNavigationAction,
		windowFeatures _: WKWindowFeatures
	) -> WKWebView? {
		if let url = action.request.url, url.scheme == "https" { NSWorkspace.shared.open(url) }
		return nil
	}

	func webView(_: WKWebView, decidePolicyFor action: WKNavigationAction) async -> WKNavigationActionPolicy {
		if action.targetFrame == nil { return .allow }
		return action.request.url?.host() == "127.0.0.1" ? .allow : .cancel
	}

	/// WKWebView answers `confirm()` with false unless the host shows the dialog.
	func webView(
		_: WKWebView, runJavaScriptConfirmPanelWithMessage message: String, initiatedByFrame _: WKFrameInfo
	) async -> Bool {
		let alert = NSAlert()
		alert.messageText = message
		alert.addButton(withTitle: "확인")
		alert.addButton(withTitle: "취소")
		return alert.runModal() == .alertFirstButtonReturn
	}

	/// Without an Edit menu, Cmd+V does not reach the web view.
	private func makeMenu() -> NSMenu {
		let main = NSMenu()
		let app = NSMenu()
		app.addItem(withTitle: "가재 종료", action: #selector(NSApplication.terminate(_:)), keyEquivalent: "q")
		let edit = NSMenu(title: "편집")
		edit.addItem(withTitle: "잘라내기", action: #selector(NSText.cut(_:)), keyEquivalent: "x")
		edit.addItem(withTitle: "복사", action: #selector(NSText.copy(_:)), keyEquivalent: "c")
		edit.addItem(withTitle: "붙여넣기", action: #selector(NSText.paste(_:)), keyEquivalent: "v")
		edit.addItem(withTitle: "모두 선택", action: #selector(NSText.selectAll(_:)), keyEquivalent: "a")
		for submenu in [app, edit] {
			let item = NSMenuItem()
			item.submenu = submenu
			main.addItem(item)
		}
		return main
	}

	func applicationShouldHandleReopen(_: NSApplication, hasVisibleWindows _: Bool) -> Bool {
		window?.makeKeyAndOrderFront(nil)
		return true
	}

	func applicationWillTerminate(_: Notification) {
		server.terminationHandler = nil
		if server.isRunning { server.terminate() }
	}
}

@main
enum Main {
	@MainActor static func main() {
		let delegate = AppDelegate()
		NSApplication.shared.delegate = delegate
		NSApplication.shared.setActivationPolicy(.regular)
		withExtendedLifetime(delegate) { NSApplication.shared.run() }
	}
}
