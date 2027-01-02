import AppKit

/// Waits for the person to copy one expected value in their own browser. It runs only
/// while a step asks for it, looks only at copies made after that, and reports nothing else.
@MainActor
final class CopyWatch {
	private static let patterns = [
		"slack-token": #"^xoxe[.-]\S+$"#,
		"slack-code": #"^https://localhost/gajae/slack\?\S+$"#,
		"discord-token": #"^[\w-]{20,}\.[\w-]{4,}\.[\w-]{20,}$"#,
	]
	private var task: Task<Void, Never>?

	func stop() {
		task?.cancel()
		task = nil
	}

	/// An unknown kind, such as the empty string, only stops the current watch.
	func start(_ kind: String, found: @escaping @MainActor (String) -> Void) {
		stop()
		guard let pattern = Self.patterns[kind] else { return }
		task = Task {
			let board = NSPasteboard.general
			var seen = board.changeCount
			while !Task.isCancelled {
				try? await Task.sleep(for: .milliseconds(400))
				guard !Task.isCancelled, board.changeCount != seen else { continue }
				seen = board.changeCount
				let text = board.string(forType: .string)?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
				guard text.range(of: pattern, options: .regularExpression) != nil else { continue }
				found(text)
				return
			}
		}
	}
}
