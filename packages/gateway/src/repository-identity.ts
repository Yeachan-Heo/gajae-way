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
 *   `:local:` kind prefix, resolve `.` and `..` segments lexically while
 *   rejecting paths that escape the filesystem root, preserve case and the
 *   literal final path component (including any `.git` suffix), and can never
 *   equal a remote identity.
 *   Separators are platform-aware: on POSIX only `/` separates local path
 *   segments and a backslash is a literal filename character; on win32 both
 *   `\` and `/` separate segments. Windows root kinds stay distinct in the
 *   canonical path: drive-absolute paths keep their drive (`C:/repo`), UNC
 *   paths carry a `//server/share` marker (`//server/share/repo`), and paths
 *   rooted on the current drive carry a single leading `/`
 *   (`/server/share/repo`). Dot segments resolve without escaping the root
 *   (drive root depth 1, UNC share root depth 2). A one-segment absolute local
 *   path such as `/repo` is a valid local identity; remote and bare-token
 *   identities still require owner/repository segments.
 * Returns undefined when no full identity exists.
 */
export function normalizeRepositoryIdentity(
	value: string,
	platform: NodeJS.Platform = process.platform,
): string | undefined {
	const raw = value.trim();
	if (!raw || raw.includes("\0")) return undefined;
	if (raw.startsWith(LOCAL_IDENTITY_PREFIX)) {
		const path = normalizeLocalCanonicalPath(raw.slice(LOCAL_IDENTITY_PREFIX.length));
		return path === undefined ? undefined : `${LOCAL_IDENTITY_PREFIX}${path}`;
	}
	if (raw.startsWith(REMOTE_IDENTITY_PREFIX)) {
		const parsed = parseRemoteIdentity(raw.slice(REMOTE_IDENTITY_PREFIX.length));
		return parsed === undefined ? undefined : formatRemoteIdentity(parsed.host, parsed.path);
	}
	if (raw.startsWith("~")) {
		const expanded = expandHome(raw, platform);
		if (expanded === undefined) return undefined;
		const path = normalizeLocalPath(expanded, platform);
		return path === undefined ? undefined : `${LOCAL_IDENTITY_PREFIX}${path}`;
	}
	if (isLocalRepositoryPath(raw, platform)) {
		const path = normalizeLocalPath(raw, platform);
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
				const path = normalizeLocalPath(filePath, platform);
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

function isLocalRepositoryPath(value: string, platform: NodeJS.Platform): boolean {
	if (platform !== "win32") return value.startsWith("/");
	return value.startsWith("\\") || value.startsWith("/") || /^[A-Za-z]:[\\/]/.test(value);
}

function expandHome(value: string, platform: NodeJS.Platform): string | undefined {
	if (value === "~") return homedir();
	if (value.startsWith("~/") || (platform === "win32" && value.startsWith("~\\")))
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

type LocalRootKind = "posix" | "drive" | "unc" | "rooted";

function classifyLocalPath(
	value: string,
	platform: NodeJS.Platform,
): { readonly root: LocalRootKind; readonly body: string } | undefined {
	if (platform === "win32") {
		if (/^[\\/]{2}/.test(value)) return { root: "unc", body: value.slice(2) };
		if (value.startsWith("\\") || value.startsWith("/")) return { root: "rooted", body: value.slice(1) };
		if (/^[A-Za-z]:[\\/]/.test(value)) return { root: "drive", body: value };
		return undefined;
	}
	if (!value.startsWith("/")) return undefined;
	return { root: "posix", body: value.slice(1) };
}

function resolveLocalSegments(root: LocalRootKind, rawSegments: readonly string[]): string | undefined {
	if (root === "unc" && rawSegments.length < 2) return undefined;
	if (root === "drive" && !/^[A-Za-z]:$/.test(rawSegments[0] ?? "")) return undefined;
	if (root === "unc" && rawSegments.slice(0, 2).some((segment) => segment === "." || segment === ".."))
		return undefined;
	// Local paths resolve `.` and `..` lexically before comparison. Never
	// collapse an escaping `..` above the filesystem root into a shorter path.
	// A UNC share root is `\\server\share` (depth 2); a Windows drive root is
	// `C:` (depth 1); POSIX and drive-rooted paths have no fixed prefix segment.
	const rootDepth = root === "drive" ? 1 : root === "unc" ? 2 : 0;
	const resolved: string[] = [];
	for (const segment of rawSegments) {
		if (segment === ".") continue;
		if (segment === "..") {
			if (resolved.length <= rootDepth) return undefined;
			resolved.pop();
			continue;
		}
		resolved.push(segment);
	}
	if (resolved.length === 0) return undefined;
	const joined = resolved.join("/");
	if (root === "unc") return `//${joined}`;
	if (root === "rooted") return `/${joined}`;
	return joined;
}

function normalizeLocalPath(value: string, platform: NodeJS.Platform): string | undefined {
	const classified = classifyLocalPath(value, platform);
	if (!classified) return undefined;
	const rawSegments = classified.body.split(platform === "win32" ? /[\\/]+/ : /\/+/).filter(Boolean);
	return resolveLocalSegments(classified.root, rawSegments);
}

/**
 * Re-normalize an already canonical local path. Root markers are part of the
 * canonical encoding, so parsing does not depend on the current platform.
 */
function normalizeLocalCanonicalPath(body: string): string | undefined {
	if (!body) return undefined;
	let root: LocalRootKind;
	let rest: string;
	if (body.startsWith("//")) {
		root = "unc";
		rest = body.slice(2);
	} else if (body.startsWith("/")) {
		root = "rooted";
		rest = body.slice(1);
	} else if (/^[A-Za-z]:/.test(body)) {
		root = "drive";
		rest = body;
	} else {
		root = "posix";
		rest = body;
	}
	const rawSegments = rest.split("/").filter(Boolean);
	return resolveLocalSegments(root, rawSegments);
}

function normalizeRepositoryPath(
	value: string,
	options: { readonly preserveCase: boolean; readonly stripGitSuffix: boolean; readonly kind: "local" | "remote" },
	platform: NodeJS.Platform = process.platform,
): string | undefined {
	if (options.kind === "local") return normalizeLocalPath(value, platform);
	const segments = value.split(/[\\/]+/).filter(Boolean);
	if (segments.some((segment) => segment === "." || segment === "..")) return undefined;
	if (segments.length < 2) return undefined;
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

function parseRepositoryIdentity(
	identity: string,
	platform: NodeJS.Platform = process.platform,
): ParsedRepositoryIdentity | undefined {
	if (identity.startsWith(LOCAL_IDENTITY_PREFIX)) {
		const path = normalizeLocalCanonicalPath(identity.slice(LOCAL_IDENTITY_PREFIX.length));
		return path === undefined ? undefined : { kind: "local", path };
	}
	if (identity.startsWith(REMOTE_IDENTITY_PREFIX)) {
		const parsed = parseRemoteIdentity(identity.slice(REMOTE_IDENTITY_PREFIX.length));
		return parsed === undefined ? undefined : { kind: "remote", ...parsed };
	}
	const normalized = normalizeRepositoryIdentity(identity, platform);
	if (normalized === undefined || normalized === identity) return undefined;
	return parseRepositoryIdentity(normalized, platform);
}

/** Whether two canonical repository identities name the same repository. */
export function repositoryIdentitiesMatch(
	left: string,
	right: string,
	platform: NodeJS.Platform = process.platform,
): boolean {
	const leftIdentity = normalizeRepositoryIdentity(left, platform);
	const rightIdentity = normalizeRepositoryIdentity(right, platform);
	if (leftIdentity === undefined || rightIdentity === undefined) return false;
	const leftParsed = parseRepositoryIdentity(leftIdentity, platform);
	const rightParsed = parseRepositoryIdentity(rightIdentity, platform);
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
 * Only local identities can be proven from a local filesystem path: compare
 * the full normalized absolute path exactly so distinct checkouts never alias
 * by suffix. Hosted and hostless remote identities cannot be proven from a
 * filesystem path alone and never match here.
 */
export function repositoryPathMatchesIdentity(
	path: string,
	identity: string,
	platform: NodeJS.Platform = process.platform,
): boolean {
	const parsed = parseRepositoryIdentity(identity, platform);
	if (!parsed || parsed.kind !== "local") return false;
	return normalizeRepositoryIdentity(path, platform) === `${LOCAL_IDENTITY_PREFIX}${parsed.path}`;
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
export function repositoryTokenMatchesIdentity(
	token: string,
	identity: string,
	platform: NodeJS.Platform = process.platform,
): boolean {
	const tokenIdentity = normalizeRepositoryIdentity(token, platform);
	if (tokenIdentity !== undefined) return repositoryIdentitiesMatch(tokenIdentity, identity, platform);
	const slug = token
		.trim()
		.toLowerCase()
		.replace(/[\\/]+$/, "")
		.replace(/\.git$/i, "");
	const identityParsed = parseRepositoryIdentity(identity, platform);
	const parsed =
		identityParsed ?? parseRepositoryIdentity(normalizeRepositoryIdentity(identity, platform) ?? "", platform);
	const basename = parsed?.path
		.split("/")
		.pop()
		?.replace(/\.git$/i, "")
		.toLowerCase();
	return slug.length > 0 && !/[\\/]/.test(slug) && basename === slug;
}
