/**
 * Canonical `owner/repo` repository identity for monitor scope checks.
 *
 * Accepts git URLs (`https://host/owner/repo.git`), SCP-style remotes
 * (`git@host:owner/repo.git` or `host:owner/repo`), bare `owner/repo`, and
 * absolute local repository paths (whose last two segments are compared).
 * Returns a lowercased identity, or undefined when no full identity exists.
 */
export function normalizeRepositoryIdentity(value: string): string | undefined {
	const raw = value.trim();
	if (!raw || raw.includes("\0")) return undefined;
	const local = raw.startsWith("/") || raw.startsWith("\\") || /^[A-Za-z]:[\\/]/.test(raw) || raw.startsWith("~");
	if (local) return lastTwoRepositorySegments(raw.replace(/^~[\\/]?/, ""));
	if (raw.includes("://")) {
		try {
			return lastTwoRepositorySegments(new URL(raw).pathname);
		} catch {
			return undefined;
		}
	}
	const scp = /^(?:[^@\s/]+@)?([^:/\s]+):(.+)$/.exec(raw);
	if (scp) {
		const identity = lastTwoRepositorySegments(scp[2]!.replace(/^\/+/, ""));
		if (identity !== undefined) return identity;
	}
	return lastTwoRepositorySegments(raw);
}

function lastTwoRepositorySegments(value: string): string | undefined {
	const segments = value.split(/[\\/]+/).filter(Boolean);
	if (segments.length < 2) return undefined;
	const tail = segments.slice(-2);
	const repo = tail[1]!.replace(/\.git$/i, "");
	if (!repo || tail.some((segment) => segment === "." || segment === "..")) return undefined;
	return `${tail[0]}/${repo}`.toLowerCase();
}
