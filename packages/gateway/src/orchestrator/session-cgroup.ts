import { createHash, randomUUID } from "node:crypto";
import { constants } from "node:fs";
import { access, lstat, mkdir, readdir, readFile, realpath, rmdir, writeFile } from "node:fs/promises";
import { basename, dirname, isAbsolute, join, relative, resolve, sep } from "node:path";

/**
 * Durable identity of a per-session cgroup v2 directory. `path`, `dev`, and
 * `ino` are persisted by the session port so a restarted gateway can verify
 * that the boundary it created is still the same kernel object before it
 * terminates and proves it empty. `provenance` records that the boundary was
 * established at launch, before lane work could spawn writers; records from
 * retrospective enrollment are never written. `workerUid` and `workerGids`
 * record the hosted worker's credentials so containment proof can verify that
 * the worker cannot migrate itself to a sibling or ancestor cgroup.
 */
export interface SessionCgroupRecord {
	readonly version: 3;
	readonly path: string;
	readonly dev: number;
	readonly ino: number;
	readonly provenance: "launch";
	readonly workerUid: number;
	readonly workerGids: readonly number[];
}

export interface SessionCgroupScope {
	readonly envName: string;
	readonly envValue: string;
}

export interface SessionCgroupManagerOptions {
	readonly mountPoint?: string;
	readonly relativePath?: string;
	/** Explicit delegated cgroup directory outside the gateway's own cgroup. */
	readonly basePath?: string;
	readonly env?: NodeJS.ProcessEnv;
	readonly procRoot?: string;
	/** Platform under test; production discovery always reads `process.platform`. */
	readonly platform?: NodeJS.Platform;
	/** Test seam for delegation usability checks on synthetic cgroup fixtures. */
	readonly probeDelegation?: (basePath: string) => Promise<boolean>;
	readonly now?: () => number;
	readonly sleep?: (ms: number) => Promise<void>;
	readonly killTimeoutMs?: number;
	readonly killPollMs?: number;
	readonly maxMigrationPasses?: number;
}

/** Explicit delegated cgroup v2 directory outside the gateway's own cgroup boundary. */
export const SESSION_CGROUP_DIR_ENV = "GAJAEWAY_SESSION_CGROUP_DIR";
const GATEWAY_SERVICE_CGROUP = "gajaeway-gateway.service";
const BROKER_SERVICE_CGROUP = "gajaeway-broker.service";

export type SessionContainmentProvider = "cgroup" | "none";

/** Bounded capability reason; never carries host or path detail. */
export type SessionContainmentReason =
	| "cgroup"
	| "platform_without_cgroup"
	| "cgroup_v2_unavailable"
	| "provider_unsupported";

/**
 * Whether this host can prove an OS-enforced writer-containment boundary for a
 * work-lane session. Lane reclamation retains every eligible worktree while
 * `available` is false; an unavailable boundary is reported, never bypassed.
 */
export interface SessionContainmentStatus {
	readonly available: boolean;
	readonly provider: SessionContainmentProvider;
	readonly platform: NodeJS.Platform;
	readonly reason: SessionContainmentReason;
}

/** Capability of a discovered (or absent) boundary, for logs and `ops.cycle`. */
export function sessionContainmentStatus(
	manager: SessionCgroupManager | undefined,
	platform: NodeJS.Platform = process.platform,
): SessionContainmentStatus {
	if (manager === undefined) {
		return {
			available: false,
			provider: "none",
			platform,
			reason: platform === "linux" ? "cgroup_v2_unavailable" : "platform_without_cgroup",
		};
	}
	return { available: true, provider: "cgroup", platform, reason: "cgroup" };
}

const CGROUP_PROCS = "cgroup.procs";
const CGROUP_EVENTS = "cgroup.events";
const CGROUP_KILL = "cgroup.kill";
const SESSION_CGROUP_PREFIX = "gajaeway-session-";
const DEFAULT_KILL_TIMEOUT_MS = 5_000;
const DEFAULT_KILL_POLL_MS = 25;
const DEFAULT_MIGRATION_PASSES = 16;
const MAX_CGROUP_TREE_ENTRIES = 4_096;

/** Parses a persisted cgroup record; malformed records fail closed. */
export function parseSessionCgroupRecord(raw: string | undefined): SessionCgroupRecord | undefined {
	if (raw === undefined) return undefined;
	let value: unknown;
	try {
		value = JSON.parse(raw);
	} catch {
		return undefined;
	}
	if (typeof value !== "object" || value === null || Array.isArray(value)) return undefined;
	const record = value as Record<string, unknown>;
	const workerGids = record.workerGids;
	if (
		record.version !== 3 ||
		record.provenance !== "launch" ||
		typeof record.path !== "string" ||
		!isAbsolute(record.path) ||
		typeof record.dev !== "number" ||
		!Number.isFinite(record.dev) ||
		record.dev < 0 ||
		typeof record.ino !== "number" ||
		!Number.isFinite(record.ino) ||
		record.ino < 0 ||
		typeof record.workerUid !== "number" ||
		!Number.isSafeInteger(record.workerUid) ||
		record.workerUid < 0 ||
		!Array.isArray(workerGids) ||
		workerGids.length > MAX_CGROUP_TREE_ENTRIES ||
		!workerGids.every((gid): gid is number => typeof gid === "number" && Number.isSafeInteger(gid) && gid >= 0)
	)
		return undefined;
	return {
		version: 3,
		path: record.path,
		dev: record.dev,
		ino: record.ino,
		provenance: "launch",
		workerUid: record.workerUid,
		workerGids: [...workerGids],
	};
}

function decodePathField(value: string): string {
	return value.replace(/\\([0-7]{3})/g, (_match, code: string) => String.fromCharCode(Number.parseInt(code, 8)));
}

function parseSelfCgroupPath(raw: string): string | undefined {
	for (const line of raw.split(/\r?\n/)) {
		if (!line.startsWith("0::")) continue;
		const path = decodePathField(line.slice(3));
		if (!path.startsWith("/")) return undefined;
		const normalized = resolve("/", path);
		return normalized;
	}
	return undefined;
}

function parseCgroup2MountInfo(raw: string): { readonly mountPoint: string; readonly root: string } | undefined {
	for (const line of raw.split(/\r?\n/)) {
		const fields = line.split(" ");
		const separator = fields.indexOf("-");
		if (separator < 0 || separator + 1 >= fields.length) continue;
		if (fields[separator + 1] !== "cgroup2") continue;
		if (fields.length < 5) continue;
		const root = decodePathField(fields[3] ?? "");
		const mountPoint = decodePathField(fields[4] ?? "");
		if (!mountPoint.startsWith("/")) continue;
		return { root: resolve("/", root), mountPoint };
	}
	return undefined;
}

function relativeToMount(root: string, selfPath: string): string | undefined {
	if (root === "/") return selfPath;
	if (selfPath === root) return "/";
	if (!selfPath.startsWith(root.endsWith("/") ? root : `${root}${sep}`)) return undefined;
	return `/${selfPath.slice(root.length).replace(/^\/+/, "")}`;
}

function validCgroupPathWithin(base: string, target: string): boolean {
	const rel = relative(base, target);
	return rel.length > 0 && !rel.startsWith("..") && !isAbsolute(rel);
}

function isSameOrDescendant(ancestor: string, target: string): boolean {
	return target === ancestor || validCgroupPathWithin(ancestor, target);
}

async function resolveRealCgroupDir(path: string): Promise<string | undefined> {
	try {
		const stat = await lstat(path);
		if (!stat.isDirectory() || stat.isSymbolicLink()) return undefined;
		return await realpath(path);
	} catch {
		return undefined;
	}
}

function sessionCgroupName(identity: string): string {
	return `${SESSION_CGROUP_PREFIX}${createHash("sha256").update(identity, "utf8").digest("hex")}`;
}

/**
 * Verifies the discovered delegated directory can actually create and use a
 * session cgroup boundary, not merely that it exists. A directory without
 * writable cgroup interfaces (for example an unwritable cgroup.kill) cannot
 * provide containment or termination proof and is reported unavailable.
 */
async function cgroupDelegationUsable(basePath: string): Promise<boolean> {
	const probe = join(basePath, `gajaeway-probe-${process.pid}-${randomUUID()}`);
	try {
		await mkdir(probe, { mode: 0o700 });
		await access(join(probe, CGROUP_PROCS), constants.R_OK | constants.W_OK);
		await readFile(join(probe, CGROUP_EVENTS), "utf8");
		await writeFile(join(probe, CGROUP_KILL), "1\n", "utf8");
		return true;
	} catch {
		return false;
	} finally {
		await rmdir(probe).catch(() => undefined);
	}
}

type ProcStat = { readonly pid: number; readonly ppid: number; readonly state: string };

function parseProcStat(pid: number, raw: string): ProcStat | undefined {
	const close = raw.lastIndexOf(")");
	if (close < 0) return undefined;
	const fields = raw
		.slice(close + 2)
		.trim()
		.split(/\s+/);
	if (fields.length < 2) return undefined;
	const state = fields[0];
	const ppid = Number(fields[1]);
	if (state === undefined || state.length === 0 || !Number.isSafeInteger(ppid) || ppid < 0) return undefined;
	return { pid, ppid, state };
}

async function readProcStat(procRoot: string, pid: number): Promise<ProcStat | undefined> {
	try {
		const raw = await readFile(join(procRoot, String(pid), "stat"), "utf8");
		return parseProcStat(pid, raw);
	} catch (error) {
		const code = (error as NodeJS.ErrnoException | undefined)?.code;
		if (code === "ENOENT" || code === "ESRCH" || code === "ENOTDIR") return undefined;
		throw error;
	}
}

async function readProcessTable(
	procRoot: string,
): Promise<{ readonly stats: Map<number, ProcStat>; readonly children: Map<number, number[]> } | undefined> {
	let names: string[];
	try {
		names = await readdir(procRoot);
	} catch {
		return undefined;
	}
	const stats = new Map<number, ProcStat>();
	for (const name of names) {
		if (!/^\d+$/.test(name)) continue;
		const pid = Number(name);
		if (!Number.isSafeInteger(pid) || pid <= 0) continue;
		let stat: ProcStat | undefined;
		try {
			stat = await readProcStat(procRoot, pid);
		} catch {
			return undefined;
		}
		if (stat !== undefined) stats.set(pid, stat);
	}
	const children = new Map<number, number[]>();
	for (const stat of stats.values()) {
		if (stat.ppid <= 0) continue;
		const siblings = children.get(stat.ppid);
		if (siblings === undefined) children.set(stat.ppid, [stat.pid]);
		else siblings.push(stat.pid);
	}
	return { stats, children };
}

function descendantPids(children: ReadonlyMap<number, number[]>, rootPid: number): number[] {
	const found: number[] = [];
	const seen = new Set<number>([rootPid]);
	const queue = [...(children.get(rootPid) ?? [])];
	while (queue.length > 0) {
		const pid = queue.shift();
		if (pid === undefined || seen.has(pid)) continue;
		seen.add(pid);
		found.push(pid);
		for (const child of children.get(pid) ?? []) queue.push(child);
	}
	return found;
}

type ProcCredentials = { readonly uid: number; readonly gids: readonly number[] };

function parseProcIdFields(line: string, prefix: string): number[] | undefined {
	if (!line.startsWith(prefix)) return undefined;
	const fields = line.slice(prefix.length).trim().split(/\s+/);
	if (fields.length !== 4 || !fields.every((field) => /^\d+$/.test(field))) return undefined;
	const values = fields.map(Number);
	if (!values.every((value) => Number.isSafeInteger(value) && value >= 0)) return undefined;
	return values;
}

function parseProcCredentials(raw: string): ProcCredentials | undefined {
	let uid: number | undefined;
	const gids = new Set<number>();
	let sawGid = false;
	for (const line of raw.split(/\r?\n/)) {
		const uids = parseProcIdFields(line, "Uid:");
		if (uids !== undefined) {
			if (new Set(uids).size !== 1) return undefined;
			uid = uids[0];
			continue;
		}
		const lineGids = parseProcIdFields(line, "Gid:");
		if (lineGids !== undefined) {
			for (const gid of lineGids) gids.add(gid);
			sawGid = true;
			continue;
		}
		if (line.startsWith("Groups:")) {
			const value = line.slice("Groups:".length).trim();
			if (value.length > 0) {
				const fields = value.split(/\s+/);
				if (!fields.every((field) => /^\d+$/.test(field))) return undefined;
				for (const field of fields) {
					const gid = Number(field);
					if (!Number.isSafeInteger(gid) || gid < 0) return undefined;
					gids.add(gid);
				}
			}
			continue;
		}
		const cap = /^Cap(?:Inh|Prm|Eff|Amb):\s+([0-9a-fA-F]+)\s*$/.exec(line);
		if (cap !== null && /[1-9a-fA-F]/.test(cap[1] ?? "")) return undefined;
	}
	if (uid === undefined || !sawGid) return undefined;
	return { uid, gids: [...gids].sort((a, b) => a - b) };
}

async function readProcCredentials(procRoot: string, pid: number): Promise<ProcCredentials | undefined> {
	try {
		return parseProcCredentials(await readFile(join(procRoot, String(pid), "status"), "utf8"));
	} catch {
		return undefined;
	}
}

function sameGids(left: readonly number[], right: readonly number[]): boolean {
	return left.length === right.length && left.every((gid, index) => gid === right[index]);
}

async function scopeMatchingPids(
	procRoot: string,
	stats: ReadonlyMap<number, ProcStat>,
	scope: SessionCgroupScope,
): Promise<number[] | undefined> {
	const expected = `${scope.envName}=${scope.envValue}`;
	const matches: number[] = [];
	for (const stat of stats.values()) {
		if (stat.state.startsWith("Z")) continue;
		try {
			const raw = await readFile(join(procRoot, String(stat.pid), "environ"), "utf8");
			if (raw.split("\0").includes(expected)) matches.push(stat.pid);
		} catch (error) {
			const code = (error as NodeJS.ErrnoException | undefined)?.code;
			// Another UID's process, a process that exited mid-scan, or a
			// non-dumpable process that cannot carry our random scope marker.
			if (code === "ENOENT" || code === "ESRCH" || code === "EACCES" || code === "EINVAL" || code === "ENOTDIR")
				continue;
			return undefined;
		}
	}
	return matches;
}

function parsePopulated(events: string): number | undefined {
	const match = /^populated\s+(\d+)\s*$/m.exec(events);
	if (!match) return undefined;
	const value = Number(match[1]);
	return Number.isSafeInteger(value) ? value : undefined;
}

/**
 * Manages one dedicated cgroup v2 directory per broker-hosted work-lane
 * session. A host migrated into the directory once keeps every future child
 * there through ordinary Linux cgroup inheritance, including children that
 * setsid/daemonize, double-fork, clear their environment, chdir, and close
 * every inherited descriptor. Termination only proves session-wide writer
 * exclusion when the persisted worker identity cannot write the delegated
 * cgroupfs to migrate itself into a sibling or ancestor cgroup.
 */
export class SessionCgroupManager {
	readonly #mountPoint: string;
	readonly #basePath: string;
	readonly #selfBasePath: string | undefined;
	readonly #procRoot: string;
	readonly #now: () => number;
	readonly #sleep: (ms: number) => Promise<void>;
	readonly #killTimeoutMs: number;
	readonly #killPollMs: number;
	readonly #maxMigrationPasses: number;

	private constructor(
		mountPoint: string,
		basePath: string,
		procRoot: string,
		options: SessionCgroupManagerOptions,
		selfBasePath?: string,
	) {
		this.#mountPoint = mountPoint;
		this.#basePath = basePath;
		this.#selfBasePath = selfBasePath;
		this.#procRoot = procRoot;
		this.#now = options.now ?? (() => Date.now());
		this.#sleep = options.sleep ?? ((ms: number) => Bun.sleep(ms));
		this.#killTimeoutMs = options.killTimeoutMs ?? DEFAULT_KILL_TIMEOUT_MS;
		this.#killPollMs = options.killPollMs ?? DEFAULT_KILL_POLL_MS;
		this.#maxMigrationPasses = options.maxMigrationPasses ?? DEFAULT_MIGRATION_PASSES;
	}

	/**
	 * Discovers a delegated cgroup v2 directory strictly outside the gateway's
	 * own cgroup kill boundary: either an explicit `GAJAEWAY_SESSION_CGROUP_DIR`
	 * (`options.basePath`) or, for the generated `gajaeway-gateway.service` unit,
	 * the sibling `gajaeway-broker.service` cgroup. Never places persistent lane
	 * hosts inside the gateway's own cgroup (where `KillMode=mixed` would SIGKILL
	 * active hosts during a gateway-only restart). Returns undefined fail-closed
	 * when no safe delegated cgroup v2 boundary is usable.
	 */
	static async discover(options: SessionCgroupManagerOptions = {}): Promise<SessionCgroupManager | undefined> {
		const platform = options.platform ?? process.platform;
		// cgroup v2 is Linux-only: off Linux (the documented macOS LaunchAgent path)
		// discovery returns undefined so every caller fails closed.
		if (platform !== "linux" && options.mountPoint === undefined) return undefined;
		const procRoot = options.procRoot ?? "/proc";
		const env = options.env ?? process.env;
		const probeDelegation = options.probeDelegation ?? cgroupDelegationUsable;
		let mountPoint = options.mountPoint;
		let selfRelative: string | undefined;
		try {
			const [selfRaw, mountRaw] = await Promise.all([
				readFile(join(procRoot, "self", "cgroup"), "utf8"),
				mountPoint === undefined ? readFile(join(procRoot, "self", "mountinfo"), "utf8") : Promise.resolve(undefined),
			]);
			const selfPath = parseSelfCgroupPath(selfRaw);
			if (mountRaw !== undefined) {
				const mount = parseCgroup2MountInfo(mountRaw);
				if (selfPath === undefined || mount === undefined) return undefined;
				selfRelative = relativeToMount(mount.root, selfPath);
				if (selfRelative === undefined) return undefined;
				mountPoint = mount.mountPoint;
			} else if (selfPath !== undefined) {
				selfRelative = selfPath;
			}
		} catch {
			if (mountPoint === undefined) return undefined;
		}
		if (mountPoint === undefined) return undefined;
		const resolvedMount = resolve(mountPoint);
		const canonicalMount = await resolveRealCgroupDir(resolvedMount);
		if (canonicalMount === undefined) return undefined;
		const selfBasePath =
			selfRelative === undefined
				? undefined
				: resolve(resolvedMount, `.${selfRelative.startsWith("/") ? selfRelative : `/${selfRelative}`}`);
		const canonicalSelfBasePath =
			selfBasePath === undefined ? undefined : await realpath(selfBasePath).catch(() => selfBasePath);

		let candidateBase: string | undefined;
		if (options.relativePath !== undefined) {
			candidateBase = resolve(
				resolvedMount,
				`.${options.relativePath.startsWith("/") ? options.relativePath : `/${options.relativePath}`}`,
			);
		} else {
			const configured = (options.basePath ?? env[SESSION_CGROUP_DIR_ENV])?.trim();
			if (configured !== undefined && configured.length > 0) {
				if (!isAbsolute(configured)) return undefined;
				candidateBase = resolve(configured);
			} else if (selfBasePath !== undefined && basename(selfBasePath) === GATEWAY_SERVICE_CGROUP) {
				// Generated systemd layout: place lane-session cgroups inside the sibling
				// broker unit so a gateway-only restart (KillMode=mixed) preserves active
				// hosts while broker shutdown (KillMode=control-group) still reaps them.
				candidateBase = join(dirname(selfBasePath), BROKER_SERVICE_CGROUP);
			} else {
				return undefined;
			}
		}
		// Never place persistent lane hosts inside the gateway's own cgroup subtree.
		if (selfBasePath !== undefined && isSameOrDescendant(selfBasePath, candidateBase)) return undefined;
		const canonicalBase = await resolveRealCgroupDir(candidateBase);
		if (canonicalBase === undefined) return undefined;
		if (!validCgroupPathWithin(canonicalMount, canonicalBase) && canonicalBase !== canonicalMount) return undefined;
		if (canonicalSelfBasePath !== undefined && isSameOrDescendant(canonicalSelfBasePath, canonicalBase))
			return undefined;
		// The delegated directory must itself be a real cgroup v2 directory and
		// support the session boundary operations the manager later relies on.
		if (!(await probeDelegation(canonicalBase))) return undefined;
		return new SessionCgroupManager(canonicalMount, canonicalBase, procRoot, options, canonicalSelfBasePath);
	}

	get basePath(): string {
		return this.#basePath;
	}

	#sessionPath(identity: string): string {
		return join(this.#basePath, sessionCgroupName(identity));
	}

	/**
	 * Retires a proven session boundary after its lane is durably reclaimed. The
	 * exact persisted kernel object is re-verified and must be empty
	 * (`populated 0`, no members) before removal, so a replaced, populated, or
	 * concurrently recreated directory is never deleted. The caller keeps its
	 * durable record when this returns false and must retry later.
	 */
	async release(record: SessionCgroupRecord): Promise<boolean> {
		if (!(await this.#verifyRecord(record, true))) return false;
		let populated: number | undefined;
		let members: Set<number> | undefined;
		try {
			const [events, procs] = await Promise.all([
				readFile(join(record.path, CGROUP_EVENTS), "utf8"),
				this.#readMembers(record.path),
			]);
			populated = parsePopulated(events);
			members = procs;
		} catch {
			return false;
		}
		if (populated !== 0 || members === undefined || members.size !== 0) return false;
		try {
			await rmdir(record.path);
		} catch {
			return false;
		}
		return true;
	}

	async #verifyRecord(record: SessionCgroupRecord, requireKillWritable: boolean): Promise<boolean> {
		if (!isAbsolute(record.path) || !validCgroupPathWithin(this.#mountPoint, record.path)) return false;
		if (!validCgroupPathWithin(this.#basePath, record.path)) return false;
		if (this.#selfBasePath !== undefined && isSameOrDescendant(this.#selfBasePath, record.path)) return false;
		try {
			const stat = await lstat(record.path);
			if (!stat.isDirectory() || stat.isSymbolicLink()) return false;
			if (stat.dev !== record.dev || stat.ino !== record.ino) return false;
			const canonical = await realpath(record.path);
			if (!validCgroupPathWithin(this.#basePath, canonical)) return false;
			if (this.#selfBasePath !== undefined && isSameOrDescendant(this.#selfBasePath, canonical)) return false;
			await access(join(record.path, CGROUP_PROCS), constants.R_OK | constants.W_OK);
			await access(join(record.path, CGROUP_EVENTS), constants.R_OK);
			if (requireKillWritable) await access(join(record.path, CGROUP_KILL), constants.W_OK);
			return true;
		} catch {
			return false;
		}
	}

	/** Verifies that a persisted record still names the same delegated cgroup. */
	async verify(record: SessionCgroupRecord): Promise<boolean> {
		return await this.#verifyRecord(record, false);
	}

	#workerCanWrite(
		stat: { readonly uid: number; readonly gid: number; readonly mode: number },
		record: SessionCgroupRecord,
	): boolean {
		// A same-UID inode owner can chmod a cgroupfs entry back to writable, so
		// ownership alone is an escape capability even without a write bit set.
		if (stat.uid === record.workerUid) return true;
		if ((stat.mode & 0o002) !== 0) return true;
		if ((stat.mode & 0o020) !== 0 && record.workerGids.includes(stat.gid)) return true;
		return false;
	}

	/**
	 * Verifies that a hosted worker cannot migrate itself out of the session
	 * cgroup through cgroupfs. A same-UID delegated subtree is writable by the
	 * worker, so the boundary is refused fail-closed unless every cgroup
	 * directory outside the session subtree (and every cgroup.procs target) is
	 * unwritable by the worker identity. Migration within the session subtree is
	 * harmless because cgroup.kill terminates the whole subtree.
	 */
	async #verifyWriterIsolation(record: SessionCgroupRecord): Promise<boolean> {
		if (record.workerUid === 0) return false;
		const budget = { remaining: MAX_CGROUP_TREE_ENTRIES };
		try {
			return await this.#cgroupTreeDeniesWorker(record, this.#mountPoint, budget);
		} catch {
			return false;
		}
	}

	async #cgroupTreeDeniesWorker(
		record: SessionCgroupRecord,
		path: string,
		budget: { remaining: number },
	): Promise<boolean> {
		if (path === record.path) return true;
		if (budget.remaining-- <= 0) return false;
		let pathStat: Awaited<ReturnType<typeof lstat>>;
		try {
			pathStat = await lstat(path);
		} catch {
			return false;
		}
		if (!pathStat.isDirectory() || pathStat.isSymbolicLink()) return false;
		if (this.#workerCanWrite(pathStat, record)) return false;
		try {
			const procsStat = await lstat(join(path, CGROUP_PROCS));
			if (!procsStat.isFile() || procsStat.isSymbolicLink()) return false;
			if (this.#workerCanWrite(procsStat, record)) return false;
		} catch {
			return false;
		}
		let entries: readonly { readonly name: string; isDirectory(): boolean; isSymbolicLink(): boolean }[];
		try {
			entries = await readdir(path, { withFileTypes: true });
		} catch {
			return false;
		}
		for (const entry of entries) {
			if (entry.isSymbolicLink()) return false;
			if (!entry.isDirectory()) continue;
			if (!(await this.#cgroupTreeDeniesWorker(record, join(path, entry.name), budget))) return false;
		}
		return true;
	}

	async #ensureDirectory(
		identity: string,
		existing: SessionCgroupRecord | undefined,
		credentials: ProcCredentials,
	): Promise<SessionCgroupRecord | undefined> {
		if (existing !== undefined) {
			if (!(await this.#verifyRecord(existing, true))) return undefined;
			if (existing.workerUid !== credentials.uid || !sameGids(existing.workerGids, credentials.gids)) return undefined;
			return existing;
		}
		const path = this.#sessionPath(identity);
		try {
			const stat = await lstat(path);
			if (!stat.isDirectory() || stat.isSymbolicLink()) return undefined;
		} catch (error) {
			const code = (error as NodeJS.ErrnoException | undefined)?.code;
			if (code !== "ENOENT") return undefined;
			try {
				await mkdir(path, { mode: 0o700 });
			} catch (mkdirError) {
				if ((mkdirError as NodeJS.ErrnoException | undefined)?.code !== "EEXIST") return undefined;
			}
		}
		let stat: Awaited<ReturnType<typeof lstat>>;
		try {
			stat = await lstat(path);
		} catch {
			return undefined;
		}
		if (!stat.isDirectory() || stat.isSymbolicLink()) return undefined;
		const record: SessionCgroupRecord = {
			version: 3,
			path,
			dev: stat.dev,
			ino: stat.ino,
			provenance: "launch",
			workerUid: credentials.uid,
			workerGids: [...credentials.gids],
		};
		if (!(await this.#verifyRecord(record, true))) return undefined;
		return record;
	}

	async #readMembers(path: string): Promise<Set<number> | undefined> {
		try {
			const raw = await readFile(join(path, CGROUP_PROCS), "utf8");
			const members = new Set<number>();
			for (const line of raw.split(/\r?\n/)) {
				const trimmed = line.trim();
				if (trimmed.length === 0) continue;
				if (!/^\d+$/.test(trimmed)) return undefined;
				const pid = Number(trimmed);
				if (!Number.isSafeInteger(pid) || pid <= 0) return undefined;
				members.add(pid);
			}
			return members;
		} catch {
			return undefined;
		}
	}

	async isMember(record: SessionCgroupRecord, pid: number): Promise<boolean> {
		if (!(await this.verify(record))) return false;
		const members = await this.#readMembers(record.path);
		return members?.has(pid) === true;
	}

	async #movePid(path: string, pid: number): Promise<"moved" | "gone" | "error"> {
		try {
			await writeFile(join(path, CGROUP_PROCS), `${pid}\n`, "utf8");
			return "moved";
		} catch {
			const stat = await readProcStat(this.#procRoot, pid).catch(() => undefined);
			return stat === undefined ? "gone" : "error";
		}
	}

	/**
	 * Establishes the session's cgroup and migrates the host plus every
	 * currently attributable descendant into it. Returns undefined when the
	 * kernel boundary cannot be created, verified, or populated completely;
	 * callers must not record containment in that case.
	 */
	async contain(input: {
		readonly identity: string;
		readonly hostPid: number;
		readonly existing?: SessionCgroupRecord;
		readonly scope?: SessionCgroupScope;
	}): Promise<SessionCgroupRecord | undefined> {
		try {
			const { hostPid } = input;
			if (!Number.isSafeInteger(hostPid) || hostPid <= 1 || hostPid === process.pid) return undefined;
			const hostStat = await readProcStat(this.#procRoot, hostPid);
			if (hostStat === undefined || hostStat.state.startsWith("Z")) return undefined;
			const credentials = await readProcCredentials(this.#procRoot, hostPid);
			if (credentials === undefined) return undefined;
			const record = await this.#ensureDirectory(input.identity, input.existing, credentials);
			if (record === undefined) return undefined;
			const initialMembers = await this.#readMembers(record.path);
			if (initialMembers === undefined) return undefined;
			// A host already inside its verified boundary keeps every future child
			// inside by inheritance; no rewrite is needed on an idempotent rebind.
			if (input.existing !== undefined && initialMembers.has(hostPid)) return record;
			const movedHost = await this.#movePid(record.path, hostPid);
			if (movedHost !== "moved") return undefined;
			for (let pass = 0; pass < this.#maxMigrationPasses; pass++) {
				const table = await readProcessTable(this.#procRoot);
				if (table === undefined) return undefined;
				const members = await this.#readMembers(record.path);
				if (members === undefined) return undefined;
				const candidates = new Set<number>();
				for (const pid of descendantPids(table.children, hostPid)) candidates.add(pid);
				if (input.scope !== undefined) {
					const scoped = await scopeMatchingPids(this.#procRoot, table.stats, input.scope);
					if (scoped === undefined) return undefined;
					for (const pid of scoped) candidates.add(pid);
				}
				candidates.delete(process.pid);
				const remaining = [...candidates].filter((pid) => {
					if (members.has(pid)) return false;
					const stat = table.stats.get(pid);
					return stat !== undefined && !stat.state.startsWith("Z");
				});
				if (remaining.length === 0) {
					if (!(await this.verify(record))) return undefined;
					return record;
				}
				let progressed = false;
				for (const pid of remaining) {
					const outcome = await this.#movePid(record.path, pid);
					if (outcome === "moved") progressed = true;
					if (outcome === "error") return undefined;
				}
				if (!progressed) {
					// Candidates vanished between the snapshot and the move; retry the
					// snapshot once, but fail closed if no progress can be made.
					const after = await readProcessTable(this.#procRoot);
					if (after === undefined) return undefined;
					const stillPresent = remaining.some((pid) => {
						const stat = after.stats.get(pid);
						return stat !== undefined && !stat.state.startsWith("Z");
					});
					if (stillPresent) return undefined;
				}
			}
			return undefined;
		} catch {
			return undefined;
		}
	}

	/**
	 * Terminates every process in the cgroup with cgroup.kill and verifies via
	 * cgroup.events (`populated 0`) and an empty cgroup.procs that the kernel
	 * boundary is empty. Before terminating, the persisted worker identity must
	 * be unable to migrate out to any sibling or ancestor cgroup: individual
	 * cgroup emptiness is not session-wide writer exclusion when a same-UID
	 * worker can write the delegated cgroupfs. Any missing/unwritable
	 * interface or unproven escape boundary fails closed.
	 */
	async terminateAndVerify(record: SessionCgroupRecord): Promise<boolean> {
		if (!(await this.#verifyRecord(record, true))) return false;
		if (!(await this.#verifyWriterIsolation(record))) return false;
		try {
			await writeFile(join(record.path, CGROUP_KILL), "1\n", "utf8");
		} catch {
			return false;
		}
		const deadline = this.#now() + this.#killTimeoutMs;
		for (;;) {
			try {
				const [events, procs] = await Promise.all([
					readFile(join(record.path, CGROUP_EVENTS), "utf8"),
					this.#readMembers(record.path),
				]);
				if (parsePopulated(events) === 0 && procs !== undefined && procs.size === 0) {
					return await this.verify(record);
				}
			} catch {
				return false;
			}
			if (this.#now() >= deadline) return false;
			await this.#sleep(Math.min(this.#killPollMs, Math.max(1, deadline - this.#now())));
		}
	}
}

/** Deterministic session identity input for per-session cgroup naming. */
export function sessionCgroupIdentity(canonicalAgentDir: string, sessionId: string): string {
	return JSON.stringify([canonicalAgentDir, sessionId]);
}

/** Stable persisted metadata key for one authority + session cgroup record. */
export function sessionCgroupMetaKey(canonicalAgentDir: string, sessionId: string): string {
	return `work_session_cgroup:${createHash("sha256").update(sessionCgroupIdentity(canonicalAgentDir, sessionId), "utf8").digest("hex")}`;
}
