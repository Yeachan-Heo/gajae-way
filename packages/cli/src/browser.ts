/**
 * Best-effort cross-platform browser opener for guided OAuth / app-manifest setup.
 *
 * Refuses anything other than `https://` or loopback `http://` URLs so untrusted
 * strings can never reach OS URI handlers (e.g. `file://`, `javascript:`), and
 * never invokes a command shell (`cmd.exe` / `sh`) so URL query metacharacters
 * such as `&` cannot be interpreted as command separators.
 */

export type BrowserOpener = (url: string) => Promise<boolean>;

export function isSafeBrowserUrl(raw: string): boolean {
	try {
		const parsed = new URL(raw);
		if (parsed.protocol === "https:") return true;
		if (parsed.protocol === "http:") {
			return (
				parsed.hostname === "127.0.0.1" ||
				parsed.hostname === "localhost" ||
				parsed.hostname === "::1" ||
				parsed.hostname === "[::1]"
			);
		}
		return false;
	} catch {
		return false;
	}
}

export function browserOpenCommand(
	url: string,
	platform: NodeJS.Platform = process.platform,
): readonly string[] | undefined {
	if (!isSafeBrowserUrl(url)) return undefined;
	if (platform === "darwin") return ["open", url];
	// Use Windows's native shell URI dispatcher directly (never `cmd /c start`,
	// which interprets `&` in HTTPS query strings as a command separator).
	if (platform === "win32") return ["rundll32.exe", "url.dll,FileProtocolHandler", url];
	if (platform === "linux" || platform === "freebsd" || platform === "openbsd") return ["xdg-open", url];
	return undefined;
}

export async function openBrowserUrl(url: string, platform: NodeJS.Platform = process.platform): Promise<boolean> {
	const command = browserOpenCommand(url, platform);
	if (!command) return false;
	try {
		const child = Bun.spawn([...command], { stdin: "ignore", stdout: "ignore", stderr: "ignore" });
		const exitCode = await child.exited;
		return exitCode === 0;
	} catch {
		return false;
	}
}
