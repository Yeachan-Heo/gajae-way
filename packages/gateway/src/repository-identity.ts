/**
 * Canonical repository identity for monitor scope checks.
 *
 * Accepts git URLs (`https://host/owner/repo.git`), SCP-style remotes
 * (`git@host:owner/repo.git` or `host:owner/repo`), bare `owner/repo` (including
 * nested namespaces such as `group/team/repo`), local repository paths
 * (`/srv/Acme/repo`, `~/Acme/repo`, Windows drives), and `file://` URLs.
 *
 * Identities are typed so distinct repositories cannot alias:
 * - Remote identities stay host-agnostic lowercase owner/repo with every path
 *   segment preserved (`acme/clawhip`, `group-a/team/repo`).
 * - Local paths, including `file://` URLs, carry the `Local:` kind prefix,
 *   preserve case, and can never equal a remote identity (remote normalization
 *   lowers every character, so it never emits the uppercase prefix).
 * Returns undefined when no full identity exists.
 */
export function normalizeRepositoryIdentity(value: string): string | undefined {
	const raw = value.trim();
	if (!raw || raw.includes("\0")) return undefined;
	if (raw.startsWith(LOCAL_IDENTITY_PREFIX)) {
		const path = normalizeRepositoryPath(raw.slice(LOCAL_IDENTITY_PREFIX.length), true);
		return path === undefined ? undefined : `${LOCAL_IDENTITY_PREFIX}${path}`;
	}
	const local = raw.startsWith("/") || raw.startsWith("\\") || /^[A-Za-z]:[\\/]/.test(raw) || raw.startsWith("~");
	if (local) {
		const path = normalizeRepositoryPath(raw.replace(/^~[\\/]?/, ""), true);
		return path === undefined ? undefined : `${LOCAL_IDENTITY_PREFIX}${path}`;
	}
	if (raw.includes("://")) {
		try {
			const url = new URL(raw);
			if (url.protocol === "file:") {
				const filePath = url.host && url.host !== "localhost" ? `${url.host}${url.pathname}` : url.pathname;
				const path = normalizeRepositoryPath(filePath, true);
				return path === undefined ? undefined : `${LOCAL_IDENTITY_PREFIX}${path}`;
			}
			return normalizeRepositoryPath(url.pathname);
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

const LOCAL_IDENTITY_PREFIX = "Local:";

function normalizeRepositoryPath(value: string, preserveCase = false): string | undefined {
	const segments = value.split(/[\\/]+/).filter(Boolean);
	if (segments.length < 2) return undefined;
	if (segments.some((segment) => segment === "." || segment === "..")) return undefined;
	const repo = segments[segments.length - 1]!.replace(/\.git$/i, "");
	if (!repo) return undefined;
	const identity = [...segments.slice(0, -1), repo].join("/");
	return preserveCase ? identity : identity.toLowerCase();
}

function parseRepositoryIdentity(
	identity: string,
): { readonly kind: "local" | "remote"; readonly path: string } | undefined {
	if (identity.startsWith(LOCAL_IDENTITY_PREFIX)) {
		const path = normalizeRepositoryPath(identity.slice(LOCAL_IDENTITY_PREFIX.length), true);
		return path === undefined ? undefined : { kind: "local", path };
	}
	const path = normalizeRepositoryPath(identity);
	return path === undefined ? undefined : { kind: "remote", path };
}

/**
 * Whether a local filesystem path ends with a canonical repository identity.
 * A simple `owner/repo` identity therefore compares against the path's final
 * two components, preserving the repository-less local-path contract, while a
 * nested identity requires its full namespace suffix. Local identity kinds
 * (`Local:...`, including file URLs) preserve case and are distinct from
 * remote identities; path components compare case-sensitively.
 */
export function repositoryPathMatchesIdentity(path: string, identity: string): boolean {
	const parsed = parseRepositoryIdentity(identity);
	if (!parsed) return false;
	const identitySegments = parsed.path.split("/");
	if (identitySegments.length < 2) return false;
	const segments = path.split(/[\\/]+/).filter(Boolean);
	if (segments.length < identitySegments.length) return false;
	const tail = segments.slice(-identitySegments.length);
	if (tail.some((segment) => segment === "." || segment === "..")) return false;
	const repo = tail[tail.length - 1]!.replace(/\.git$/i, "");
	if (!repo) return false;
	const candidate = [...tail.slice(0, -1), repo].join("/");
	return candidate === parsed.path;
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
 * A full token must equal the normalized (typed) identity; a bare basename
 * token must equal its repository segment case-insensitively.
 */
export function repositoryTokenMatchesIdentity(token: string, identity: string): boolean {
	const tokenIdentity = normalizeRepositoryIdentity(token);
	if (tokenIdentity !== undefined) return tokenIdentity === identity;
	const slug = token
		.trim()
		.toLowerCase()
		.replace(/[\\/]+$/, "")
		.replace(/\.git$/i, "");
	const parsed = parseRepositoryIdentity(identity);
	const basename = parsed?.path.split("/").pop()?.toLowerCase();
	return slug.length > 0 && !/[\\/]/.test(slug) && basename === slug;
}
