import { homedir } from "node:os";
import { fileURLToPath } from "node:url";

/**
 * Canonical repository identity for monitor scope checks.
 *
 * Accepts git URLs (`https://host/owner/repo.git`), SCP-style remotes
 * (`git@host:owner/repo.git` or `host:owner/repo`), bare `owner/repo` (including
 * nested namespaces such as `group/team/repo`), local repository paths
 * (`/srv/Acme/repo`, `~/Acme/repo`, Windows drives), and `file://` URLs.
 *
 * Identities are typed with internal prefixes that no valid raw input can
 * produce, so raw SCP hosts such as `Remote:/acme/repo` are never reinterpreted
 * as internal identity strings:
 * - Hosted remote identities carry the lowercase forge host
 *   (`:remote:github.com/acme/clawhip`) so two hosts never alias. Known
 *   case-insensitive providers (github.com, gitlab.com, bitbucket.org) fold the
 *   owner/repo path to lowercase; any other host preserves path case. Bare
 *   `owner/repo` tokens remain hostless (`:remote:/acme/clawhip`) and compare
 *   host-agnostically against a hosted identity with the same path.
 * - Local paths, including `file://` URLs and `~` expansion, carry the
 *   `:local:` kind prefix, preserve case and the literal final path component
 *   (including any `.git` suffix), and can never equal a remote identity.
 *   Separators are platform-aware: on POSIX only `/` separates local path
 *   segments and a backslash is a literal filename character; on win32 both
 *   `\` and `/` separate segments. A one-segment absolute local path such as
 *   `/repo` is a valid local identity; remote and bare-token identities still
 *   require owner/repository segments.
 * Returns undefined when no full identity exists.
 */
export function normalizeRepositoryIdentity(value: string): string | undefined {
	const raw = value.trim();
	if (!raw || raw.includes("\0")) return undefined;
	if (raw.startsWith(LOCAL_IDENTITY_PREFIX)) {
		const path = normalizeRepositoryPath(raw.slice(LOCAL_IDENTITY_PREFIX.length), {
			preserveCase: true,
			stripGitSuffix: false,
			kind: "local",
		});
		return path === undefined ? undefined : `${LOCAL_IDENTITY_PREFIX}${path}`;
	}
	if (raw.startsWith(REMOTE_IDENTITY_PREFIX)) {
		const parsed = parseRemoteIdentity(raw.slice(REMOTE_IDENTITY_PREFIX.length));
		return parsed === undefined ? undefined : formatRemoteIdentity(parsed.host, parsed.path);
	}
	if (raw.startsWith("~")) {
		const expanded = expandHome(raw);
		if (expanded === undefined) return undefined;
		const path = normalizeRepositoryPath(expanded, {
			preserveCase: true,
			stripGitSuffix: false,
			kind: "local",
		});
		return path === undefined ? undefined : `${LOCAL_IDENTITY_PREFIX}${path}`;
	}
	if (isLocalRepositoryPath(raw)) {
		const path = normalizeRepositoryPath(raw, {
			preserveCase: true,
			stripGitSuffix: false,
			kind: "local",
		});
		return path === undefined ? undefined : `${LOCAL_IDENTITY_PREFIX}${path}`;
	}
	if (raw.includes("://")) {
		try {
			const url = new URL(raw);
			if (url.protocol === "file:") {
				let filePath: string;
				try {
					filePath = fileURLToPath(url);
				} catch {
					return undefined;
				}
				const path = normalizeRepositoryPath(filePath, {
					preserveCase: true,
					stripGitSuffix: false,
					kind: "local",
				});
				return path === undefined ? undefined : `${LOCAL_IDENTITY_PREFIX}${path}`;
			}
			const host = url.host.toLowerCase() || undefined;
			const path = normalizeRepositoryPath(url.pathname, {
				preserveCase: !isCaseInsensitiveRemoteHost(host),
				stripGitSuffix: true,
				kind: "remote",
			});
			if (path === undefined) return undefined;
			return formatRemoteIdentity(host, path);
		} catch {
			return undefined;
		}
	}
	const scp = /^(?:[^@\s/]+@)?([^:/\s]+):(.+)$/.exec(raw);
	if (scp) {
		const host = scp[1]!.toLowerCase();
		const identity = normalizeRepositoryPath(scp[2]!.replace(/^\/+/, ""), {
			preserveCase: !isCaseInsensitiveRemoteHost(host),
			stripGitSuffix: true,
			kind: "remote",
		});
		if (identity !== undefined) return formatRemoteIdentity(host, identity);
		return undefined;
	}
	// Bare owner/repo inputs cannot contain a colon; rejecting one keeps the
	// internal `:`-prefixed typed identity space disjoint from raw inputs.
	if (raw.includes(":")) return undefined;
	const bare = normalizeRepositoryPath(raw, { preserveCase: true, stripGitSuffix: true, kind: "remote" });
	return bare === undefined ? undefined : formatRemoteIdentity(undefined, bare);
}

const LOCAL_IDENTITY_PREFIX = ":local:";
const REMOTE_IDENTITY_PREFIX = ":remote:";
/**
 * Forge hosts whose repository paths are documented to be case-insensitive.
 * Unknown hosts preserve path case so distinct case-sensitive repositories
 * never collapse into one disposal scope.
 */
const CASE_INSENSITIVE_REMOTE_HOSTS = new Set(["github.com", "gitlab.com", "bitbucket.org"]);

function isCaseInsensitiveRemoteHost(host: string | undefined): boolean {
	return host !== undefined && CASE_INSENSITIVE_REMOTE_HOSTS.has(host);
}

function isLocalRepositoryPath(value: string): boolean {
	if (value.startsWith("/")) return true;
	if (process.platform !== "win32") return false;
	return value.startsWith("\\") || /^[A-Za-z]:[\\/]/.test(value);
}

function localPathSeparatorPattern(): RegExp {
	return process.platform === "win32" ? /[\\/]+/ : /\/+/;
}

function expandHome(value: string): string | undefined {
	if (value === "~") return homedir();
	if (value.startsWith("~/") || (process.platform === "win32" && value.startsWith("~\\")))
		return `${homedir()}${value.slice(1)}`;
	return undefined;
}

function formatRemoteIdentity(host: string | undefined, path: string): string {
	return host === undefined ? `${REMOTE_IDENTITY_PREFIX}/${path}` : `${REMOTE_IDENTITY_PREFIX}${host}/${path}`;
}

function parseRemoteIdentity(body: string): { readonly host?: string; readonly path: string } | undefined {
	const trimmed = body.trim();
	if (trimmed.startsWith("/")) {
		const path = normalizeRepositoryPath(trimmed.slice(1), {
			preserveCase: true,
			stripGitSuffix: true,
			kind: "remote",
		});
		return path === undefined ? undefined : { path };
	}
	const slash = trimmed.indexOf("/");
	if (slash <= 0) return undefined;
	const host = trimmed.slice(0, slash).toLowerCase();
	const path = normalizeRepositoryPath(trimmed.slice(slash + 1), {
		preserveCase: !isCaseInsensitiveRemoteHost(host),
		stripGitSuffix: true,
		kind: "remote",
	});
	return path === undefined || !host ? undefined : { host, path };
}

function normalizeRepositoryPath(
	value: string,
	options: { readonly preserveCase: boolean; readonly stripGitSuffix: boolean; readonly kind: "local" | "remote" },
): string | undefined {
	const segments = value.split(options.kind === "local" ? localPathSeparatorPattern() : /[\\/]+/).filter(Boolean);
	if (segments.length < (options.kind === "local" ? 1 : 2)) return undefined;
	if (segments.some((segment) => segment === "." || segment === "..")) return undefined;
	let repo = segments[segments.length - 1]!;
	if (options.stripGitSuffix) {
		repo = repo.replace(/\.git$/i, "");
		if (!repo) return undefined;
	}
	const identity = [...segments.slice(0, -1), repo].join("/");
	return options.preserveCase ? identity : identity.toLowerCase();
}

type ParsedRepositoryIdentity =
	| { readonly kind: "local"; readonly path: string }
	| { readonly kind: "remote"; readonly host?: string; readonly path: string };

function parseRepositoryIdentity(identity: string): ParsedRepositoryIdentity | undefined {
	if (identity.startsWith(LOCAL_IDENTITY_PREFIX)) {
		const path = normalizeRepositoryPath(identity.slice(LOCAL_IDENTITY_PREFIX.length), {
			preserveCase: true,
			stripGitSuffix: false,
			kind: "local",
		});
		return path === undefined ? undefined : { kind: "local", path };
	}
	if (identity.startsWith(REMOTE_IDENTITY_PREFIX)) {
		const parsed = parseRemoteIdentity(identity.slice(REMOTE_IDENTITY_PREFIX.length));
		return parsed === undefined ? undefined : { kind: "remote", ...parsed };
	}
	const normalized = normalizeRepositoryIdentity(identity);
	if (normalized === undefined || normalized === identity) return undefined;
	return parseRepositoryIdentity(normalized);
}

/** Whether a canonical repository identity names an explicit remote host. */
export function repositoryIdentityIsHosted(identity: string): boolean {
	const parsed = parseRepositoryIdentity(identity);
	return parsed?.kind === "remote" && parsed.host !== undefined;
}

/** Whether two canonical repository identities name the same repository. */
export function repositoryIdentitiesMatch(left: string, right: string): boolean {
	const leftIdentity = normalizeRepositoryIdentity(left);
	const rightIdentity = normalizeRepositoryIdentity(right);
	if (leftIdentity === undefined || rightIdentity === undefined) return false;
	const leftParsed = parseRepositoryIdentity(leftIdentity);
	const rightParsed = parseRepositoryIdentity(rightIdentity);
	if (!leftParsed || !rightParsed) return false;
	if (leftParsed.kind === "local" || rightParsed.kind === "local") {
		return leftParsed.kind === "local" && rightParsed.kind === "local" && leftParsed.path === rightParsed.path;
	}
	if (leftParsed.path !== rightParsed.path) return false;
	// A bare owner/repo token carries no host and stays host-agnostic. Two
	// explicit hosts must agree so distinct forges never alias.
	return leftParsed.host === undefined || rightParsed.host === undefined || leftParsed.host === rightParsed.host;
}

/**
 * Whether a lane filesystem path matches a canonical repository identity.
 * Local identities compare the full normalized absolute path exactly so
 * distinct absolute checkouts never alias by suffix. A hosted remote identity
 * cannot be proven from a local filesystem path and never matches here; a
 * hostless `owner/repo` token remains root-independent and compares its
 * trailing repository path segments case-sensitively.
 */
export function repositoryPathMatchesIdentity(path: string, identity: string): boolean {
	const parsed = parseRepositoryIdentity(identity);
	if (!parsed) return false;
	if (parsed.kind === "local") return normalizeRepositoryIdentity(path) === `${LOCAL_IDENTITY_PREFIX}${parsed.path}`;
	if (parsed.host !== undefined) return false;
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
	if (tokenIdentity !== undefined) return repositoryIdentitiesMatch(tokenIdentity, identity);
	const slug = token
		.trim()
		.toLowerCase()
		.replace(/[\\/]+$/, "")
		.replace(/\.git$/i, "");
	const identityParsed = parseRepositoryIdentity(identity);
	const parsed = identityParsed ?? parseRepositoryIdentity(normalizeRepositoryIdentity(identity) ?? "");
	const basename = parsed?.path
		.split("/")
		.pop()
		?.replace(/\.git$/i, "")
		.toLowerCase();
	return slug.length > 0 && !/[\\/]/.test(slug) && basename === slug;
}
