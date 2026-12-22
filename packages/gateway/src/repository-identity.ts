/**
 * Canonical repository identity for monitor scope checks.
 *
 * Accepts git URLs (`https://host/owner/repo.git`), SCP-style remotes
 * (`git@host:owner/repo.git` or `host:owner/repo`), bare `owner/repo` (including
 * nested namespaces such as `group/team/repo`), and absolute local repository
 * paths. Remote hosts are ignored for host-agnostic equality, but every
 * repository path segment is preserved so distinct nested namespaces cannot
 * collapse to the same identity. Remote owner/repo identities are lowercased;
 * absolute local filesystem paths preserve their case so case-distinct paths
 * stay distinct on case-sensitive filesystems. Returns undefined when no full
 * identity exists.
 */
export function normalizeRepositoryIdentity(value: string): string | undefined {
	const raw = value.trim();
	if (!raw || raw.includes("\0")) return undefined;
	const local = raw.startsWith("/") || raw.startsWith("\\") || /^[A-Za-z]:[\\/]/.test(raw) || raw.startsWith("~");
	if (local) return normalizeRepositoryPath(raw.replace(/^~[\\/]?/, ""), true);
	if (raw.includes("://")) {
		try {
			return normalizeRepositoryPath(new URL(raw).pathname);
		} catch {
			return undefined;
		}
	}
	const scp = /^(?:[^@\s/]+@)?([^:/\s]+):(.+)$/.exec(raw);
	if (scp) {
		const identity = normalizeRepositoryPath(scp[2]!.replace(/^\/+/, ""));
		if (identity !== undefined) return identity;
	}
	return normalizeRepositoryPath(raw);
}

function normalizeRepositoryPath(value: string, preserveCase = false): string | undefined {
	const segments = value.split(/[\\/]+/).filter(Boolean);
	if (segments.length < 2) return undefined;
	if (segments.some((segment) => segment === "." || segment === "..")) return undefined;
	const repo = segments[segments.length - 1]!.replace(/\.git$/i, "");
	if (!repo) return undefined;
	const identity = [...segments.slice(0, -1), repo].join("/");
	return preserveCase ? identity : identity.toLowerCase();
}

/**
 * Whether a local filesystem path ends with a canonical repository identity.
 * A simple `owner/repo` identity therefore compares against the path's final
 * two components, preserving the repository-less local-path contract, while a
 * nested identity requires its full namespace suffix. Local path components
 * compare case-sensitively, matching case-preserving local repository identity
 * normalization.
 */
export function repositoryPathMatchesIdentity(path: string, identity: string): boolean {
	const identitySegments = identity.split("/");
	if (identitySegments.length < 2) return false;
	const segments = path.split(/[\\/]+/).filter(Boolean);
	if (segments.length < identitySegments.length) return false;
	const tail = segments.slice(-identitySegments.length);
	if (tail.some((segment) => segment === "." || segment === "..")) return false;
	const repo = tail[tail.length - 1]!.replace(/\.git$/i, "");
	if (!repo) return false;
	return [...tail.slice(0, -1), repo].join("/") === identity;
}

/**
 * Repository tokens declared by a repo-followup monitor's name or event types.
 * Both `repo-followup-<token>` names and `repo-followup.<token>...` event types
 * are recognised; tokens lose trailing separators and `.git` suffixes.
 */
export function monitorRepoFollowupTokens(name: string, eventTypes: readonly string[]): string[] {
	const tokens: string[] = [];
	for (const candidate of [name, ...eventTypes]) {
		const nameMatch = /^repo-followup-(.+)$/i.exec(candidate);
		const eventMatch = /^repo-followup\.([^.]+)/i.exec(candidate);
		const token = (nameMatch?.[1] ?? eventMatch?.[1])
			?.trim()
			.replace(/[\\/]+$/, "")
			.replace(/\.git$/i, "");
		if (token) tokens.push(token);
	}
	return tokens;
}

/**
 * Whether a repo-followup token agrees with a canonical repository identity.
 * A full token must equal the normalized identity; a bare basename token must
 * equal its repository segment case-insensitively.
 */
export function repositoryTokenMatchesIdentity(token: string, identity: string): boolean {
	const tokenIdentity = normalizeRepositoryIdentity(token);
	if (tokenIdentity !== undefined) return tokenIdentity === identity;
	const slug = token
		.trim()
		.toLowerCase()
		.replace(/[\\/]+$/, "")
		.replace(/\.git$/i, "");
	return slug.length > 0 && !/[\\/]/.test(slug) && identity.split("/").pop()?.toLowerCase() === slug;
}
