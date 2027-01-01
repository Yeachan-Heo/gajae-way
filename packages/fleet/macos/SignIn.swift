import AppKit
import WebKit

/// A window for Slack and Discord's own pages. It hands back exactly two things:
/// a token the person copies there, and the code Slack returns after approval.
@MainActor
final class SignIn: NSObject, NSWindowDelegate, WKNavigationDelegate, WKUIDelegate, WKScriptMessageHandler {
	private static let hosts = ["slack.com", "discord.com"]
	private static let tokens = [
		("slack-token", "slack.com", #"^xoxe[.-]\S+$"#),
		("discord-token", "discord.com", #"^[\w-]{20,}\.[\w-]{4,}\.[\w-]{20,}$"#),
	]
	/// Reports copies made by a page's Copy button as well as by Cmd+C.
	private static let script = """
		(() => {
			const report = (text) => webkit.messageHandlers.copied.postMessage(String(text));
			const clipboard = navigator.clipboard;
			if (clipboard) {
				const write = clipboard.writeText.bind(clipboard);
				clipboard.writeText = (text) => { report(text); return write(text); };
			}
			document.addEventListener("copy", () => {
				const field = document.activeElement;
				report(field && "selectionStart" in field && field.value
					? field.value.slice(field.selectionStart, field.selectionEnd) : document.getSelection());
			}, true);
		})();
		"""

	private let window: NSWindow
	private let view: WKWebView
	private let finish: ([String: String]) -> Void
	private var finished = false

	static func allows(_ url: URL) -> Bool {
		guard url.scheme == "https", let host = url.host() else { return false }
		return hosts.contains { host == $0 || host.hasSuffix(".\($0)") }
	}

	init(url: URL, finish: @escaping ([String: String]) -> Void) {
		self.finish = finish
		let configuration = WKWebViewConfiguration()
		configuration.userContentController.addUserScript(
			WKUserScript(source: Self.script, injectionTime: .atDocumentStart, forMainFrameOnly: false))
		view = WKWebView(frame: .zero, configuration: configuration)
		window = NSWindow(
			contentRect: NSRect(x: 0, y: 0, width: 1040, height: 760),
			styleMask: [.titled, .closable, .resizable], backing: .buffered, defer: false)
		super.init()
		configuration.userContentController.add(self, name: "copied")
		view.navigationDelegate = self
		view.uiDelegate = self
		window.title = url.host() ?? ""
		window.isReleasedWhenClosed = false
		window.delegate = self
		window.contentView = view
		window.center()
		window.makeKeyAndOrderFront(nil)
		view.load(URLRequest(url: url))
	}

	private func end(_ result: [String: String]) {
		guard !finished else { return }
		finished = true
		view.configuration.userContentController.removeScriptMessageHandler(forName: "copied")
		window.delegate = nil
		window.close()
		finish(result)
	}

	func windowWillClose(_: Notification) { end(["kind": "cancelled"]) }

	func userContentController(_: WKUserContentController, didReceive message: WKScriptMessage) {
		let host = message.frameInfo.securityOrigin.host
		guard let text = (message.body as? String)?.trimmingCharacters(in: .whitespacesAndNewlines) else { return }
		for (kind, domain, pattern) in Self.tokens
		where (host == domain || host.hasSuffix(".\(domain)")) && text.range(of: pattern, options: .regularExpression) != nil {
			return end(["kind": kind, "token": text])
		}
	}

	func webView(_: WKWebView, decidePolicyFor action: WKNavigationAction) async -> WKNavigationActionPolicy {
		guard let url = action.request.url, url.host() == "localhost", url.path() == "/gajae/slack" else { return .allow }
		let items = URLComponents(url: url, resolvingAgainstBaseURL: false)?.queryItems ?? []
		let value = { (name: String) in items.first { $0.name == name }?.value ?? "" }
		end(value("code").isEmpty ? ["kind": "cancelled"] : ["kind": "slack-code", "code": value("code"), "state": value("state")])
		return .cancel
	}

	/// Links that ask for a new window stay in this one.
	func webView(
		_ view: WKWebView, createWebViewWith _: WKWebViewConfiguration, for action: WKNavigationAction,
		windowFeatures _: WKWindowFeatures
	) -> WKWebView? {
		view.load(action.request)
		return nil
	}
}
