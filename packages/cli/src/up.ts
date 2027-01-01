import { randomUUID } from "node:crypto";
import { closeSync, openSync, readFileSync } from "node:fs";
import {
	access,
	chmod,
	constants as fsConstants,
	mkdir,
	readdir,
	readFile,
	rename,
	rm,
	rmdir,
	writeFile,
} from "node:fs/promises";
import { basename, delimiter, dirname, isAbsolute, join, resolve } from "node:path";
import {
	openProcessOwnershipHandle,
	type ProcessOwnershipHandle,
	parseUpStopControl,
	readUpStopControl,
	requestUpStopControl,
	resolveUpStopDirectory,
	tryLockFile,
	UP_STOP_DIRECTORY_ENV,
	UP_STOP_TOKEN_ENV,
	type UpStopControl,
	upStopSocketPath,
	upStopTokenPath,
} from "@gajae-gateway/home";
import { GajaewayClient } from "@gajae-gateway/sdk";
import {
	effectiveGatewaySocketPath,
	GatewaySocketPermissionDeniedError,
	gatewaySocketAcceptsConnections,
} from "./gateway-status";
import { readServiceEngineConfig } from "./services";
import { enabledAdapters, type RunSetupOptions, runSetup, SETUP_ENGINES, type SetupEngine, SetupError } from "./setup";
import { type RunSpawnOptions, runSpawn } from "./spawn";

export const UP_USAGE =
	"usage: gajaeway up [--engine gjc|agy] [--adapters slack,discord,telegram] [--owner ID[,ID...]] [--discord-app-id ID] [--from-env] [--open] [--skip-setup] [--skip-spawn] [--name NAME] [--lang en|ko] [--bin-dir DIR] [--home DIR] [--timeout-ms N]";

export interface ParsedUpArgs {
	readonly engine?: SetupEngine;
	readonly adapters?: string;
	readonly owners: readonly string[];
	readonly discordAppId?: string;
	readonly fromEnv: boolean;
	readonly open: boolean;
	readonly skipSetup: boolean;
	readonly skipSpawn: boolean;
	readonly employeeName?: string;
	readonly lang?: "en" | "ko";
	readonly binDir?: string;
	readonly home?: string;
	readonly timeoutMs: number;
}

export interface UpSpawnSpec {
	readonly cmd: string;
	readonly args: readonly string[];
	readonly env: NodeJS.ProcessEnv;
	readonly logPath: string;
	readonly cwd: string;
}

export interface GatewayProbeState {
	readonly live: boolean;
	readonly ready: boolean;
}

export interface UpSpawnedProcess {
	readonly pid: number;
	/** Release the detached child only after its PID record is durably persisted. */
	release(): void;
	/** Terminate the child and confirm it exited; used when PID registration fails. */
	terminate(): Promise<void>;
}

export interface TrackedUpProcess {
	readonly role: string;
	readonly pid: number;
	readonly cmd: string;
	readonly startedAt: string;
	/** OS-provided process start identity captured at launch (boot id + start ticks on Linux, lstart on Unix ps). */
	readonly startIdentity?: string;
	/** Gateway socket the up-managed daemon was started for (daemon records only). */
	readonly socket?: string;
	/** Ownership-bound stop endpoint for platforms without kernel pidfd support. */
	readonly stopControl?: UpStopControl;
}

export interface UpOptions extends Omit<RunSetupOptions, "home"> {
	readonly home: string;
	readonly socket?: string;
	readonly cwd?: string;
	readonly execPath?: string;
	/** Skip the setup check and assume config exists (can also be passed as `--skip-setup`). */
	readonly skipSetup?: boolean;
	/** Skip auto-running `gajaeway spawn` when `SOUL.md` is missing. */
	readonly skipSpawn?: boolean;
	/** Override daemon readiness poll timeout in ms (default 15,000). */
	readonly timeoutMs?: number;
	/** Override delay after starting broker before starting daemon (default 800ms). */
	readonly brokerSettleMs?: number;
	/** Override readiness probe interval (default 250ms). */
	readonly pollIntervalMs?: number;
	/** Test seam for running setup. */
	readonly runSetupFn?: (args: readonly string[], options: RunSetupOptions) => Promise<void>;
	/** Test seam for running employee spawn. */
	readonly runSpawnFn?: (args: readonly string[], options: RunSpawnOptions) => Promise<unknown>;
	/** Test seam for probing whether the gateway daemon socket is live and ready. A boolean is treated as both live and ready. */
	readonly probeGateway?: (socketPath: string) => Promise<GatewayProbeState | boolean> | GatewayProbeState | boolean;
	/** Test seam for reading connected client names from `gateway.status` (undefined = evidence unavailable). */
	readonly readConnectedClients?: (socketPath: string) => Promise<readonly string[] | undefined>;
	/** Test seam for spawning detached background processes; the handle stays owned until release() or terminate(). */
	readonly spawnDetached?: (spec: UpSpawnSpec) => Promise<UpSpawnedProcess | undefined> | UpSpawnedProcess | undefined;
	/** Test seam for reading an OS process start identity (used to detect PID reuse). */
	readonly readProcessStartIdentity?: (pid: number) => Promise<string | undefined> | string | undefined;
	/** Test seam for verifying a persisted PID still belongs to its recorded gajae-way process. */
	readonly verifyProcess?: (proc: TrackedUpProcess) => Promise<boolean> | boolean;
	/** Test seam for discovering up-launched processes that are missing from up-pids.json. */
	readonly findUntrackedProcesses?: (
		home: string,
	) => Promise<readonly TrackedUpProcess[]> | readonly TrackedUpProcess[];
	/** Test seam for checking kernel process ownership support; undefined selects stop-control launches. */
	readonly openProcessOwnershipHandle?: (pid: number) => ProcessOwnershipHandle | undefined;
	/** Test seam for sleeping. */
	readonly sleep?: (ms: number) => Promise<void>;
	/** Max ms to wait for another up/down holding the home lifecycle lock (default 60,000). */
	readonly lockTimeoutMs?: number;
	/** Poll interval while waiting for the home lifecycle lock (default 100ms). */
	readonly lockPollIntervalMs?: number;
}

export interface DownOptions {
	readonly home: string;
	readonly socket?: string;
	readonly log?: (line: string) => void;
	/** Test seam for sending graceful `gateway.shutdown` over the daemon socket. */
	readonly shutdownGateway?: (
		socketPath: string,
		expectedPid: number,
		expectedStartIdentity: string | undefined,
	) => Promise<boolean>;
	/** Test seam for reading an OS process start identity (used to detect PID reuse). */
	readonly readProcessStartIdentity?: (pid: number) => Promise<string | undefined> | string | undefined;
	/** Test seam for verifying a persisted PID still belongs to its recorded gajae-way process. */
	readonly verifyProcess?: (proc: TrackedUpProcess) => Promise<boolean> | boolean;
	/** Test seam for discovering up-launched processes that are missing from up-pids.json. */
	readonly findUntrackedProcesses?: (
		home: string,
	) => Promise<readonly TrackedUpProcess[]> | readonly TrackedUpProcess[];
	/** Test seam for probing whether a gateway socket is live (used to report unmanaged stacks). */
	readonly probeGateway?: (socketPath: string) => Promise<GatewayProbeState | boolean> | GatewayProbeState | boolean;
	/** Test seam for opening process ownership handles used to bind verification and signaling. */
	readonly openProcessOwnershipHandle?: (pid: number) => ProcessOwnershipHandle | undefined;
	/** Max ms to wait for an ownership-bound stop-control request (default 5,000). */
	readonly stopControlTimeoutMs?: number;
	/** Max ms to wait for signaled processes to exit before retaining their PID records (default 30,000). */
	readonly stopTimeoutMs?: number;
	/** Poll interval while waiting for verified process exit (default 250ms). */
	readonly pollIntervalMs?: number;
	/** Test seam for sleeping while waiting for process exit. */
	readonly sleep?: (ms: number) => Promise<void>;
	/** Max ms to wait for another up/down holding the home lifecycle lock (default 60,000). */
	readonly lockTimeoutMs?: number;
	/** Poll interval while waiting for the home lifecycle lock (default 100ms). */
	readonly lockPollIntervalMs?: number;
}

export interface DownResult {
	readonly daemonStopped: boolean;
	readonly stoppedPids: readonly TrackedUpProcess[];
	/** Signaled or held processes still verified alive at the bounded timeout; their PID records are retained. */
	readonly retainedPids: readonly TrackedUpProcess[];
	/** A live gateway socket was detected without any PID-tracked up-managed stack. */
	readonly unmanagedLive: boolean;
}

export interface UpResult {
	readonly alreadyRunning: boolean;
	readonly ranSetup: boolean;
	readonly ranSpawn: boolean;
	readonly adapters: readonly string[];
	readonly logsDir: string;
	readonly gatewayBinary: string;
}

const DEFAULT_UP_TIMEOUT_MS = 15_000;
const DEFAULT_BROKER_SETTLE_MS = 800;
const DEFAULT_POLL_INTERVAL_MS = 250;
/** `gajaeway down` waits this long for signaled processes to exit (broker shutdown grace is 20s). */
const DEFAULT_DOWN_STOP_TIMEOUT_MS = 30_000;
const DEFAULT_STOP_CONTROL_TIMEOUT_MS = 5_000;
/** Default wait for another up/down lifecycle lock holder; an interactive `up` setup can hold it longer. */
const DEFAULT_LIFECYCLE_LOCK_TIMEOUT_MS = 60_000;
const DEFAULT_LIFECYCLE_LOCK_POLL_INTERVAL_MS = 100;
const UP_LIFECYCLE_LOCK_FILENAME = "lifecycle.lock";
const UP_LIFECYCLE_LOCK_OWNER_FILENAME = "lifecycle.lock.owner";

interface LifecycleLockOwner {
	readonly pid: number;
	readonly operation: "up" | "down";
	readonly startedAt: string;
	readonly startIdentity?: string;
}

interface LifecycleLock extends AsyncDisposable {
	release(): Promise<void>;
}

export function parseUpArgs(args: readonly string[]): ParsedUpArgs {
	let engine: SetupEngine | undefined;
	let adapters: string | undefined;
	const owners: string[] = [];
	let discordAppId: string | undefined;
	let fromEnv = false;
	let open = false;
	let skipSetup = false;
	let skipSpawn = false;
	let employeeName: string | undefined;
	let lang: "en" | "ko" | undefined;
	let binDir: string | undefined;
	let home: string | undefined;
	let timeoutMs = DEFAULT_UP_TIMEOUT_MS;

	for (let i = 0; i < args.length; i++) {
		const flag = args[i] as string;
		if (flag === "--open") {
			open = true;
		} else if (flag === "--from-env") {
			fromEnv = true;
		} else if (flag === "--skip-setup") {
			skipSetup = true;
		} else if (flag === "--skip-spawn") {
			skipSpawn = true;
		} else if (flag === "--engine") {
			const value = args[++i]?.trim();
			if (!value || !(SETUP_ENGINES as readonly string[]).includes(value)) {
				throw new SetupError(`--engine expects one of ${SETUP_ENGINES.join(", ")}\n${UP_USAGE}`);
			}
			engine = value as SetupEngine;
		} else if (flag === "--adapters") {
			const value = args[++i]?.trim();
			if (!value || value.startsWith("--")) throw new SetupError(`--adapters expects a value\n${UP_USAGE}`);
			adapters = value;
		} else if (flag === "--owner") {
			const value = args[++i]?.trim();
			if (!value || value.startsWith("--")) throw new SetupError(`--owner expects an ID\n${UP_USAGE}`);
			owners.push(value);
		} else if (flag === "--discord-app-id") {
			const value = args[++i]?.trim();
			if (!value || value.startsWith("--")) throw new SetupError(`--discord-app-id expects an ID\n${UP_USAGE}`);
			discordAppId = value;
		} else if (flag === "--name") {
			const value = args[++i]?.trim();
			if (!value || value.startsWith("--")) throw new SetupError(`--name expects a name\n${UP_USAGE}`);
			employeeName = value;
		} else if (flag === "--lang") {
			const value = args[++i]?.trim();
			if (value !== "en" && value !== "ko") throw new SetupError(`--lang expects en or ko\n${UP_USAGE}`);
			lang = value;
		} else if (flag === "--bin-dir") {
			const value = args[++i]?.trim();
			if (!value || value.startsWith("--")) throw new SetupError(`--bin-dir expects a directory\n${UP_USAGE}`);
			binDir = value;
		} else if (flag === "--home") {
			const value = args[++i]?.trim();
			if (!value || value.startsWith("--") || !isAbsolute(value))
				throw new SetupError(`--home expects an absolute directory\n${UP_USAGE}`);
			home = value;
		} else if (flag === "--timeout-ms") {
			const raw = args[++i];
			const parsed = raw ? Number.parseInt(raw, 10) : Number.NaN;
			if (!Number.isFinite(parsed) || parsed < 1_000) {
				throw new SetupError(`--timeout-ms expects an integer >= 1000\n${UP_USAGE}`);
			}
			timeoutMs = parsed;
		} else {
			throw new SetupError(`unknown up option: ${flag}\n${UP_USAGE}`);
		}
	}

	return {
		...(engine ? { engine } : {}),
		...(adapters ? { adapters } : {}),
		owners,
		...(discordAppId ? { discordAppId } : {}),
		fromEnv,
		open,
		skipSetup,
		skipSpawn,
		...(employeeName ? { employeeName } : {}),
		...(lang ? { lang } : {}),
		...(binDir ? { binDir } : {}),
		...(home ? { home } : {}),
		timeoutMs,
	};
}

async function isExecutableFile(filePath: string): Promise<boolean> {
	try {
		await access(filePath, fsConstants.X_OK);
		return true;
	} catch {
		return false;
	}
}

async function fileExists(filePath: string): Promise<boolean> {
	try {
		await access(filePath);
		return true;
	} catch {
		return false;
	}
}

const PROJECT_ENV_FILES = [
	".env",
	".env.local",
	".env.development",
	".env.production",
	".env.test",
	".env.development.local",
	".env.production.local",
	".env.test.local",
];

function projectDotenvDeclares(
	cwd: string,
	env: NodeJS.ProcessEnv,
	selectors: readonly string[],
	options: { readonly requireEnvDefined?: boolean } = {},
): string | undefined {
	const wanted = new Set(selectors);
	const requireEnvDefined = options.requireEnvDefined !== false;
	const roots = new Set<string>([cwd, process.cwd()]);
	if (env.PWD) roots.add(env.PWD);
	for (const root of roots) {
		for (const file of PROJECT_ENV_FILES) {
			let text: string;
			try {
				text = readFileSync(join(root, file), "utf8");
			} catch (error) {
				if ((error as NodeJS.ErrnoException).code === "ENOENT") continue;
				throw error;
			}
			for (const match of text.matchAll(/^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=/gm)) {
				const name = match[1];
				if (name === undefined) continue;
				const key = process.platform === "win32" ? name.toUpperCase() : name;
				if (wanted.has(key) && (!requireEnvDefined || env[key] !== undefined)) return key;
			}
		}
	}
	return undefined;
}

/** Fail closed when a project dotenv could feed the companion executable selector. */
function assertTrustedBinDirEnvironment(cwd: string, env: NodeJS.ProcessEnv): void {
	if (!env.GAJAEWAY_BIN_DIR?.trim()) return;
	if (projectDotenvDeclares(cwd, env, ["GAJAEWAY_BIN_DIR"]) !== undefined) {
		throw new SetupError("Cannot trust project-declared GAJAEWAY_BIN_DIR; launch from a clean service directory");
	}
}

/** Fail closed when a project dotenv could feed the PATH used by setup, spawn, or launched children. */
function assertTrustedUpPathEnvironment(cwd: string, env: NodeJS.ProcessEnv): void {
	if (projectDotenvDeclares(cwd, env, ["PATH"]) !== undefined) {
		throw new SetupError("Cannot trust project-declared PATH; launch from a clean service directory");
	}
}

/** Fail closed when a project dotenv could redirect `up` to a project-controlled home. */
function assertTrustedUpHomeEnvironment(
	cwd: string,
	env: NodeJS.ProcessEnv,
	options: { readonly allowGajaewayHomeOverride?: boolean } = {},
): void {
	const selectors = options.allowGajaewayHomeOverride
		? ["HOME", "USERPROFILE"]
		: ["GAJAEWAY_HOME", "HOME", "USERPROFILE"];
	const declared = projectDotenvDeclares(cwd, env, selectors);
	if (declared !== undefined) {
		const override = declared === "GAJAEWAY_HOME" ? " or pass --home" : "";
		throw new SetupError(`Cannot trust project-declared ${declared}; launch from a clean service directory${override}`);
	}
}

/**
 * Resolves a sibling gajae-way executable in priority order:
 * 1. Explicit `--bin-dir` or `GAJAEWAY_BIN_DIR`
 * 2. Sibling of the currently running compiled `gajaeway` binary (`process.execPath`)
 * 3. Bare binary name resolved from `PATH`
 *
 * Never probes the invocation cwd: a `dist/` directory in an untrusted working
 * directory must not be able to hijack the trusted binaries `up` launches.
 * A project dotenv may not supply `GAJAEWAY_BIN_DIR`; an explicit `--bin-dir`
 * override stays trusted, while inherited env vars are rejected when a project
 * dotenv declares the selector as well. Bare names fall back to `PATH`, so fail
 * closed when a project dotenv could supply that lookup path.
 */
export async function resolveGajaewayBinary(
	name: string,
	options: {
		readonly binDir?: string;
		readonly env?: NodeJS.ProcessEnv;
		readonly execPath?: string;
		readonly cwd?: string;
	} = {},
): Promise<string> {
	const env = options.env ?? process.env;
	const cwd = options.cwd ?? process.cwd();
	if (!options.binDir?.trim()) {
		assertTrustedBinDirEnvironment(cwd, env);
	}
	for (const dir of gajaewayBinDirCandidates(options)) {
		const candidate = join(dir, name);
		if (await isExecutableFile(candidate)) return candidate;
	}
	if (!isAbsolute(name) && projectDotenvDeclares(cwd, env, ["PATH"], { requireEnvDefined: false }) !== undefined) {
		throw new SetupError(
			`Cannot trust project-declared PATH for bare ${name} resolution; launch from a clean service directory or pass --bin-dir`,
		);
	}
	return name;
}

function gajaewayBinDirCandidates(options: {
	readonly binDir?: string;
	readonly env?: NodeJS.ProcessEnv;
	readonly execPath?: string;
}): string[] {
	const dirs: string[] = [];
	const explicitDir = options.binDir?.trim() || options.env?.GAJAEWAY_BIN_DIR?.trim();
	if (explicitDir) dirs.push(resolve(explicitDir));
	const execPath = options.execPath ?? process.execPath;
	if (execPath && basename(execPath) === "gajaeway") {
		const siblingDir = dirname(execPath);
		if (!dirs.includes(siblingDir)) dirs.push(siblingDir);
	}
	return dirs;
}

function prependPathDir(searchPath: string | undefined, dir: string): string {
	if (searchPath === undefined || searchPath.length === 0) return dir;
	const entries = searchPath.split(delimiter);
	if (entries.includes(dir)) return searchPath;
	return [dir, ...entries].join(delimiter);
}

export function gatewayProbeStateFromStatus(status: {
	readonly readiness?: { readonly ready?: boolean };
}): GatewayProbeState {
	// A responding gateway is live even while its functional readiness is degraded
	// (for example during a held restart drain); only readiness.ready=true is ready.
	return { live: true, ready: status.readiness?.ready === true };
}

async function defaultProbeGateway(socketPath: string): Promise<GatewayProbeState> {
	if (!(await gatewaySocketAcceptsConnections(socketPath))) return { live: false, ready: false };
	let client: Awaited<ReturnType<typeof GajaewayClient.connectSocket>>;
	try {
		client = await GajaewayClient.connectSocket(socketPath, {
			requestTimeoutMs: 2_000,
			negotiationTimeoutMs: 2_000,
		});
	} catch {
		// The socket accepted a connection, so a failed handshake still means a live gateway.
		return { live: true, ready: false };
	}
	try {
		return gatewayProbeStateFromStatus(await client.status());
	} catch {
		// Connecting proves the socket answers, so a stalled or failed status request is a
		// live-but-unready gateway (not permission to start a competing daemon).
		return { live: true, ready: false };
	} finally {
		try {
			await client.close();
		} catch {
			// The socket may already be closed after a failed status request.
		}
	}
}

/**
 * Reads the connected client names reported by `gateway.status`. Returns `undefined`
 * when the status response is unavailable or omits a well-formed `clients` census,
 * so callers never mistake missing evidence for "no adapter is running".
 */
async function defaultReadConnectedClients(socketPath: string): Promise<readonly string[] | undefined> {
	try {
		const client = await GajaewayClient.connectSocket(socketPath, {
			requestTimeoutMs: 2_000,
			negotiationTimeoutMs: 2_000,
		});
		try {
			const status = await client.status();
			const clients = status.clients;
			if (!Array.isArray(clients)) return undefined;
			const names: string[] = [];
			for (const entry of clients) {
				if (typeof entry?.name !== "string" || entry.name.length === 0) return undefined;
				names.push(entry.name);
			}
			return names;
		} finally {
			await client.close();
		}
	} catch {
		return undefined;
	}
}

async function waitForChildExit(child: ReturnType<typeof Bun.spawn>, timeoutMs: number): Promise<boolean> {
	let timer: ReturnType<typeof setTimeout> | undefined;
	try {
		return await Promise.race([
			child.exited.then(() => true),
			new Promise<boolean>((resolveTimeout) => {
				timer = setTimeout(() => resolveTimeout(false), timeoutMs);
			}),
		]);
	} finally {
		if (timer !== undefined) clearTimeout(timer);
	}
}

function defaultSpawnDetached(spec: UpSpawnSpec): UpSpawnedProcess | undefined {
	const logFd = openSync(spec.logPath, "a", 0o600);
	let logFdClosed = false;
	const closeLogFd = () => {
		if (logFdClosed) return;
		logFdClosed = true;
		closeSync(logFd);
	};
	try {
		const child = Bun.spawn([spec.cmd, ...spec.args], {
			cwd: spec.cwd,
			env: spec.env,
			stdin: "ignore",
			stdout: logFd,
			stderr: logFd,
			detached: true,
		});
		if (typeof child.pid !== "number" || child.pid <= 0) {
			closeLogFd();
			return undefined;
		}
		const pid = child.pid;
		let released = false;
		let termination: Promise<void> | undefined;
		return {
			pid,
			release() {
				if (released) return;
				released = true;
				closeLogFd();
				child.unref();
			},
			terminate() {
				termination ??= (async () => {
					closeLogFd();
					try {
						child.kill("SIGTERM");
					} catch {
						// Already exited or not signalable.
					}
					if (await waitForChildExit(child, 5_000)) return;
					try {
						child.kill("SIGKILL");
					} catch {
						// Already exited or not signalable.
					}
					if (await waitForChildExit(child, 2_000)) return;
					throw new SetupError(`failed to terminate child pid=${pid} while rolling back PID registration`);
				})();
				return termination;
			},
		};
	} catch (error) {
		closeLogFd();
		throw error;
	}
}

const UP_PIDS_FILENAME = "up-pids.json";

async function writeTrackedPids(home: string, processes: readonly TrackedUpProcess[]): Promise<void> {
	const target = join(home, UP_PIDS_FILENAME);
	const tmp = join(home, `.${UP_PIDS_FILENAME}.tmp-${randomUUID()}`);
	await writeFile(tmp, `${JSON.stringify({ processes }, null, "\t")}\n`, { mode: 0o600 });
	await chmod(tmp, 0o600);
	await rename(tmp, target);
}

async function persistTrackedPids(home: string, processes: readonly TrackedUpProcess[]): Promise<void> {
	if (processes.length === 0) {
		await rm(join(home, UP_PIDS_FILENAME), { force: true });
		return;
	}
	await writeTrackedPids(home, processes);
}

async function readTrackedPids(home: string): Promise<TrackedUpProcess[]> {
	try {
		const raw = await readFile(join(home, UP_PIDS_FILENAME), "utf8");
		const parsed = JSON.parse(raw) as { processes?: unknown };
		if (!Array.isArray(parsed.processes)) return [];
		const tracked: TrackedUpProcess[] = [];
		for (const item of parsed.processes) {
			if (typeof item !== "object" || item === null) continue;
			const candidate = item as TrackedUpProcess;
			if (typeof candidate.role !== "string") continue;
			if (typeof candidate.pid !== "number" || !Number.isInteger(candidate.pid) || candidate.pid <= 1) continue;
			if (typeof candidate.cmd !== "string") continue;
			if (candidate.startIdentity !== undefined && typeof candidate.startIdentity !== "string") continue;
			if (candidate.socket !== undefined) {
				if (candidate.role !== "daemon") continue;
				if (typeof candidate.socket !== "string" || candidate.socket.length === 0) continue;
				if (!isAbsolute(candidate.socket)) continue;
			}
			const stopControl = parseUpStopControl(candidate.stopControl);
			const normalized: TrackedUpProcess & { stopControl?: unknown } = { ...candidate };
			if (stopControl === undefined) delete normalized.stopControl;
			else normalized.stopControl = stopControl;
			tracked.push(normalized);
		}
		return tracked;
	} catch {
		return [];
	}
}

async function readLifecycleLockOwner(ownerPath: string): Promise<LifecycleLockOwner | undefined> {
	try {
		const parsed = JSON.parse(await readFile(ownerPath, "utf8")) as {
			pid?: unknown;
			operation?: unknown;
			startedAt?: unknown;
			startIdentity?: unknown;
		};
		if (
			typeof parsed.pid === "number" &&
			Number.isSafeInteger(parsed.pid) &&
			parsed.pid > 1 &&
			(parsed.operation === "up" || parsed.operation === "down") &&
			typeof parsed.startedAt === "string" &&
			(parsed.startIdentity === undefined || typeof parsed.startIdentity === "string")
		) {
			return {
				pid: parsed.pid,
				operation: parsed.operation,
				startedAt: parsed.startedAt,
				...(parsed.startIdentity !== undefined ? { startIdentity: parsed.startIdentity } : {}),
			};
		}
	} catch {
		// Missing or malformed owner metadata is diagnostic only.
	}
	return undefined;
}

async function writeLifecycleLockOwner(ownerPath: string, owner: LifecycleLockOwner): Promise<void> {
	const tmp = join(dirname(ownerPath), `.${basename(ownerPath)}.tmp-${randomUUID()}`);
	try {
		await writeFile(tmp, `${JSON.stringify(owner)}\n`, { mode: 0o600 });
		await chmod(tmp, 0o600);
		await rename(tmp, ownerPath);
	} catch (error) {
		await rm(tmp, { force: true }).catch(() => {});
		throw error;
	}
}

async function lifecycleLockOwnerAlive(owner: LifecycleLockOwner): Promise<boolean> {
	if (!owner.startIdentity) return false;
	try {
		const current = await readProcessStartIdentity(owner.pid);
		if (!current || current !== owner.startIdentity) return false;
		return !(await isLinuxZombie(owner.pid));
	} catch {
		return false;
	}
}

async function acquireLifecycleLock(
	home: string,
	operation: "up" | "down",
	options: { readonly timeoutMs?: number; readonly pollIntervalMs?: number } = {},
): Promise<LifecycleLock> {
	const timeoutMs = Math.max(0, options.timeoutMs ?? DEFAULT_LIFECYCLE_LOCK_TIMEOUT_MS);
	const pollIntervalMs = Math.max(1, options.pollIntervalMs ?? DEFAULT_LIFECYCLE_LOCK_POLL_INTERVAL_MS);
	const lockPath = join(home, UP_LIFECYCLE_LOCK_FILENAME);
	const ownerPath = join(home, UP_LIFECYCLE_LOCK_OWNER_FILENAME);
	await mkdir(home, { recursive: true, mode: 0o700 });
	await chmod(home, 0o700);
	const deadline = Date.now() + timeoutMs;
	for (;;) {
		const fileLock = await tryLockFile(lockPath);
		if (fileLock) {
			let released = false;
			const release = async () => {
				if (released) return;
				released = true;
				try {
					await rm(ownerPath, { force: true });
				} finally {
					await fileLock.release();
				}
			};
			try {
				const startIdentity = await readProcessStartIdentity(process.pid);
				await writeLifecycleLockOwner(ownerPath, {
					pid: process.pid,
					operation,
					startedAt: new Date().toISOString(),
					...(startIdentity !== undefined ? { startIdentity } : {}),
				});
			} catch (error) {
				released = true;
				await fileLock.release().catch(() => {});
				throw error;
			}
			return { release, [Symbol.asyncDispose]: release };
		}
		const remainingMs = deadline - Date.now();
		if (remainingMs <= 0) {
			const owner = await readLifecycleLockOwner(ownerPath);
			const holder =
				owner && (await lifecycleLockOwnerAlive(owner))
					? `another gajaeway ${owner.operation} is in progress for home=${home} (pid=${owner.pid} since=${owner.startedAt})`
					: `another gajaeway up or down is in progress for home=${home} (lock=${lockPath})`;
			throw new Error(`gajaeway lifecycle lock timed out after ${timeoutMs}ms waiting for ${holder}`);
		}
		await new Promise<void>((resolveDelay) => setTimeout(resolveDelay, Math.min(pollIntervalMs, remainingMs)));
	}
}

function parseLinuxStartTime(stat: string): string | undefined {
	const closingParen = stat.lastIndexOf(")");
	if (closingParen < 0) return undefined;
	const fields = stat
		.slice(closingParen + 1)
		.trim()
		.split(/\s+/);
	return fields[19];
}

/**
 * Reads an OS-level start identity for `pid` that changes when the PID is reused
 * (Linux boot id + start ticks from `/proc/<pid>/stat`, or `ps lstart` elsewhere).
 */
async function readProcessStartIdentity(pid: number): Promise<string | undefined> {
	if (process.platform === "linux") {
		try {
			const [stat, bootId] = await Promise.all([
				readFile(`/proc/${pid}/stat`, "utf8"),
				readFile("/proc/sys/kernel/random/boot_id", "utf8"),
			]);
			const startTime = parseLinuxStartTime(stat);
			const boot = bootId.trim();
			if (startTime !== undefined && boot.length > 0) return `linux:${boot}:${startTime}`;
		} catch {
			// Fall through to ps for environments without /proc.
		}
	}
	try {
		const child = Bun.spawn(["ps", "-p", String(pid), "-o", "lstart="], {
			stdin: "ignore",
			stdout: "pipe",
			stderr: "ignore",
			env: { ...process.env, LC_ALL: "C" },
		});
		const [stdout, exitCode] = await Promise.all([new Response(child.stdout).text(), child.exited]);
		if (exitCode !== 0) return undefined;
		const start = stdout.trim();
		return start.length > 0 ? `ps:${start}` : undefined;
	} catch {
		return undefined;
	}
}

async function isLinuxZombie(pid: number): Promise<boolean> {
	if (process.platform !== "linux") return false;
	try {
		const stat = await readFile(`/proc/${pid}/stat`, "utf8");
		const closingParen = stat.lastIndexOf(")");
		if (closingParen < 0) return false;
		const state = stat.slice(closingParen + 1).trimStart()[0];
		return state === "Z";
	} catch {
		return false;
	}
}

/** Env marker attached to every child launched by `up` so a crashed registration can be reconciled. */
const UP_LAUNCH_MARKER_ENV = "GAJAEWAY_UP_LAUNCH";
/** BSD `ps` arguments that include each process's environment (`-E`) without width truncation. */
export const UNIX_UP_LAUNCH_PROCESS_TABLE_ARGS = ["-A", "-ww", "-E", "-o", "pid=,command="] as const;

export interface UpStopLaunchEndpoint {
	readonly directory: string;
}

export interface UpLaunchMarker {
	readonly home: string;
	readonly role: string;
	readonly cmd: string;
	readonly stopEndpoint?: UpStopLaunchEndpoint;
}

function encodeUpLaunchMarker(home: string, role: string, cmd: string, stopEndpoint?: UpStopLaunchEndpoint): string {
	return Buffer.from(
		JSON.stringify({ home: resolve(home), role, cmd, ...(stopEndpoint ? { stopEndpoint } : {}) }),
		"utf8",
	).toString("base64url");
}

function parseUpStopLaunchEndpoint(value: unknown): UpStopLaunchEndpoint | undefined {
	if (value === undefined) return undefined;
	if (typeof value !== "object" || value === null || Array.isArray(value)) return undefined;
	const candidate = value as { directory?: unknown; token?: unknown };
	if (candidate.token !== undefined) return undefined;
	if (typeof candidate.directory !== "string" || !isAbsolute(candidate.directory)) return undefined;
	return { directory: candidate.directory };
}

function decodeUpLaunchMarker(encoded: string): UpLaunchMarker | undefined {
	try {
		const parsed = JSON.parse(Buffer.from(encoded, "base64url").toString("utf8")) as Partial<UpLaunchMarker>;
		if (
			typeof parsed.home !== "string" ||
			!isAbsolute(parsed.home) ||
			typeof parsed.cmd !== "string" ||
			parsed.cmd.length === 0 ||
			typeof parsed.role !== "string" ||
			!(parsed.role === "broker" || parsed.role === "daemon" || /^adapter-[A-Za-z0-9_-]+$/.test(parsed.role))
		) {
			return undefined;
		}
		const stopEndpoint = parseUpStopLaunchEndpoint(parsed.stopEndpoint);
		if (parsed.stopEndpoint !== undefined && stopEndpoint === undefined) return undefined;
		return {
			home: resolve(parsed.home),
			role: parsed.role,
			cmd: parsed.cmd,
			...(stopEndpoint === undefined ? {} : { stopEndpoint }),
		};
	} catch {
		return undefined;
	}
}

function expectedLaunchArgs(role: string): readonly string[] {
	if (role === "broker") return ["broker"];
	if (role === "daemon") return ["daemon"];
	return [];
}

function escapeRegExp(value: string): string {
	return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

/**
 * Direct up-launched children have one exact command shape. This rejects marked descendants
 * that inherited the env marker (for example an agent shell running a nested gajaeway command).
 */
function matchesUpLaunchArgv(argv: readonly string[], marker: UpLaunchMarker): boolean {
	const index = argv.findIndex((arg) => {
		if (arg === marker.cmd) return true;
		if (isAbsolute(marker.cmd)) return isAbsolute(arg) && resolve(arg) === resolve(marker.cmd);
		return basename(arg) === basename(marker.cmd);
	});
	if (index < 0) return false;
	const expectedArgs = expectedLaunchArgs(marker.role);
	if (argv.length !== index + 1 + expectedArgs.length) return false;
	return expectedArgs.every((value, offset) => argv[index + 1 + offset] === value);
}

export function matchesUpLaunchCommandText(commandText: string, marker: UpLaunchMarker): boolean {
	const expectedCmd = escapeRegExp(marker.cmd);
	const prefix = isAbsolute(marker.cmd) ? `(?:^|\\s)${expectedCmd}` : `(?:^|[/\\s])${expectedCmd}`;
	const expectedArgs = expectedLaunchArgs(marker.role).map(escapeRegExp);
	const suffix = expectedArgs.length === 0 ? prefix : `${prefix}\\s+${expectedArgs.join("\\s+")}`;
	return new RegExp(`${suffix}$`).test(commandText.trim());
}

function trackedFromLaunchMarker(
	marker: UpLaunchMarker,
	pid: number,
	startIdentity: string,
	stopControl?: UpStopControl,
): TrackedUpProcess {
	return {
		role: marker.role,
		pid,
		cmd: marker.cmd,
		startedAt: new Date().toISOString(),
		startIdentity,
		...(stopControl === undefined ? {} : { stopControl }),
	};
}

async function readLinuxParentPid(pid: number): Promise<number | undefined> {
	try {
		const stat = await readFile(`/proc/${pid}/stat`, "utf8");
		const closingParen = stat.lastIndexOf(")");
		if (closingParen < 0) return undefined;
		const ppid = Number(
			stat
				.slice(closingParen + 1)
				.trim()
				.split(/\s+/)[1],
		);
		return Number.isSafeInteger(ppid) && ppid > 0 ? ppid : undefined;
	} catch {
		return undefined;
	}
}

async function linuxParentCarriesLaunchMarker(pid: number, prefix: string): Promise<boolean> {
	const ppid = await readLinuxParentPid(pid);
	if (ppid === undefined) return true;
	if (ppid <= 1 || ppid === process.pid) return false;
	try {
		const identityBefore = await readProcessStartIdentity(ppid);
		const parentEnviron = (await readFile(`/proc/${ppid}/environ`)).toString("utf8");
		const identityAfter = await readProcessStartIdentity(ppid);
		if (identityBefore === undefined || identityAfter !== identityBefore) return true;
		return parentEnviron.split("\0").some((item) => item.startsWith(prefix));
	} catch {
		return true;
	}
}

async function readLinuxLaunchMarker(
	pid: number,
): Promise<{ marker: UpLaunchMarker; startIdentity: string } | undefined> {
	const identityBefore = await readProcessStartIdentity(pid);
	if (identityBefore === undefined) return undefined;
	let cmdline: string;
	try {
		cmdline = (await readFile(`/proc/${pid}/cmdline`)).toString("utf8");
	} catch {
		return undefined;
	}
	// Cheap prefilter: only up-launched gajae-way processes carry the marker below.
	if (!cmdline.includes("gajaeway")) return undefined;
	let environRaw: string;
	try {
		environRaw = (await readFile(`/proc/${pid}/environ`)).toString("utf8");
	} catch {
		return undefined;
	}
	const prefix = `${UP_LAUNCH_MARKER_ENV}=`;
	const entry = environRaw.split("\0").find((item) => item.startsWith(prefix));
	if (entry === undefined) return undefined;
	const marker = decodeUpLaunchMarker(entry.slice(prefix.length));
	if (marker === undefined) return undefined;
	const argv = cmdline.split("\0").filter((part) => part.length > 0);
	if (!matchesUpLaunchArgv(argv, marker)) return undefined;
	if (await linuxParentCarriesLaunchMarker(pid, prefix)) return undefined;
	const identityAfter = await readProcessStartIdentity(pid);
	if (identityAfter !== identityBefore) return undefined;
	if (await isLinuxZombie(pid)) return undefined;
	return { marker, startIdentity: identityBefore };
}

function extractPsLaunchToken(text: string): string | undefined {
	const match = new RegExp(`(?:^|\\s)${UP_LAUNCH_MARKER_ENV}=([A-Za-z0-9_-]+)`).exec(text);
	return match?.[1];
}

export function parsePsLaunchProcesses(
	stdout: string,
	normalizedHome: string,
): Array<{ marker: UpLaunchMarker; pid: number; token: string }> {
	const matches: Array<{ marker: UpLaunchMarker; pid: number; token: string }> = [];
	for (const line of stdout.split("\n")) {
		const match = /^\s*(\d+)\s+(.*)$/.exec(line);
		if (match === null) continue;
		const pid = Number(match[1]);
		if (!Number.isSafeInteger(pid) || pid <= 1 || pid === process.pid) continue;
		const token = extractPsLaunchToken(match[2] ?? "");
		if (token === undefined) continue;
		const marker = decodeUpLaunchMarker(token);
		if (marker === undefined || marker.home !== normalizedHome) continue;
		matches.push({ marker, pid, token });
	}
	return matches;
}

async function runPsCommand(args: readonly string[]): Promise<string | undefined> {
	try {
		const child = Bun.spawn(["ps", ...args], {
			stdin: "ignore",
			stdout: "pipe",
			stderr: "ignore",
			env: { ...process.env, LC_ALL: "C" },
		});
		const [stdout, exitCode] = await Promise.all([new Response(child.stdout).text(), child.exited]);
		return exitCode === 0 ? stdout : undefined;
	} catch {
		return undefined;
	}
}

export async function psParentCarriesLaunchMarker(
	pid: number,
	deps: {
		readonly runPs?: (args: readonly string[]) => Promise<string | undefined>;
		readonly readStartIdentity?: (pid: number) => Promise<string | undefined> | string | undefined;
		readonly selfPid?: number;
	} = {},
): Promise<boolean> {
	const runPs = deps.runPs ?? runPsCommand;
	const readStartIdentity = deps.readStartIdentity ?? readProcessStartIdentity;
	const selfPid = deps.selfPid ?? process.pid;
	const ppidOutput = await runPs(["-p", String(pid), "-o", "ppid="]);
	if (ppidOutput === undefined) return true;
	const trimmedPpid = ppidOutput.trim();
	if (!/^\d+$/.test(trimmedPpid)) return true;
	const ppid = Number(trimmedPpid);
	if (!Number.isSafeInteger(ppid)) return true;
	if (ppid <= 1 || ppid === selfPid) return false;
	const identityBefore = await readStartIdentity(ppid);
	const parentLine = await runPs(["-p", String(ppid), "-ww", "-E", "-o", "command="]);
	const identityAfter = await readStartIdentity(ppid);
	if (identityBefore === undefined || identityAfter !== identityBefore) return true;
	if (parentLine === undefined) return true;
	return parentLine.includes(`${UP_LAUNCH_MARKER_ENV}=`);
}

/**
 * Finds up-launched children for `home` that carry the launch marker but are absent from
 * up-pids.json (for example after a crash between detach and durable PID registration).
 */
async function defaultFindUntrackedProcesses(home: string): Promise<TrackedUpProcess[]> {
	const normalizedHome = resolve(home);
	if (process.platform === "linux") {
		let entries: string[];
		try {
			entries = await readdir("/proc");
		} catch {
			return [];
		}
		const found: TrackedUpProcess[] = [];
		for (const entry of entries) {
			if (!/^\d+$/.test(entry)) continue;
			const pid = Number(entry);
			if (pid <= 1 || pid === process.pid) continue;
			const match = await readLinuxLaunchMarker(pid);
			if (match === undefined || match.marker.home !== normalizedHome) continue;
			const stopControl =
				match.marker.stopEndpoint === undefined
					? undefined
					: await readUpStopControl(match.marker.stopEndpoint.directory, pid);
			found.push(trackedFromLaunchMarker(match.marker, pid, match.startIdentity, stopControl));
		}
		return found;
	}
	const table = await runPsCommand(UNIX_UP_LAUNCH_PROCESS_TABLE_ARGS);
	if (table === undefined) return [];
	const found: TrackedUpProcess[] = [];
	for (const candidate of parsePsLaunchProcesses(table, normalizedHome)) {
		const identityBefore = await readProcessStartIdentity(candidate.pid);
		if (identityBefore === undefined) continue;
		const envLine = await runPsCommand(["-p", String(candidate.pid), "-ww", "-E", "-o", "command="]);
		if (envLine === undefined || extractPsLaunchToken(envLine) !== candidate.token) continue;
		const commandLine = await runPsCommand(["-p", String(candidate.pid), "-ww", "-o", "command="]);
		if (commandLine === undefined || !matchesUpLaunchCommandText(commandLine, candidate.marker)) continue;
		if (await psParentCarriesLaunchMarker(candidate.pid)) continue;
		const identityAfter = await readProcessStartIdentity(candidate.pid);
		if (identityAfter !== identityBefore) continue;
		const stopControl =
			candidate.marker.stopEndpoint === undefined
				? undefined
				: await readUpStopControl(candidate.marker.stopEndpoint.directory, candidate.pid);
		found.push(trackedFromLaunchMarker(candidate.marker, candidate.pid, identityBefore, stopControl));
	}
	return found;
}

async function defaultVerifyProcess(
	proc: TrackedUpProcess,
	readStartIdentity: (pid: number) => Promise<string | undefined> | string | undefined = readProcessStartIdentity,
): Promise<boolean> {
	if (!proc.startIdentity) return false;
	let currentIdentity: string | undefined;
	try {
		currentIdentity = await readStartIdentity(proc.pid);
	} catch {
		return false;
	}
	if (!currentIdentity || currentIdentity !== proc.startIdentity) return false;
	// A zombie has exited and no longer holds its lease even though /proc still lists its PID.
	if (await isLinuxZombie(proc.pid)) return false;
	try {
		const child = Bun.spawn(["ps", "-p", String(proc.pid), "-o", "command="], {
			stdin: "ignore",
			stdout: "pipe",
			stderr: "ignore",
		});
		const [stdout, exitCode] = await Promise.all([new Response(child.stdout).text(), child.exited]);
		if (exitCode !== 0) return false;
		const cmdline = stdout.trim();
		if (cmdline.length === 0) return false;
		const binName = basename(proc.cmd);
		if (binName.length > 0 && !cmdline.includes(binName)) return false;
		if (proc.role === "broker" && !/\bbroker\b/.test(cmdline)) return false;
		if (proc.role === "daemon" && !/\bdaemon\b/.test(cmdline)) return false;
		// Recheck the start identity after the command sample so a PID reuse during the
		// ps await cannot make the replacement look like the recorded process.
		const identityAfterCommand = await readStartIdentity(proc.pid);
		return identityAfterCommand === proc.startIdentity;
	} catch {
		return false;
	}
}

interface ProcessStopResult {
	readonly ok: boolean;
	readonly reason?: string;
}

interface ProcessStopBinding {
	stop(signal: NodeJS.Signals): Promise<ProcessStopResult>;
	close(): void;
}

function hasKernelProcessOwnership(openHandle: (pid: number) => ProcessOwnershipHandle | undefined): boolean {
	const handle = openHandle(process.pid);
	if (handle === undefined) return false;
	handle.close();
	return true;
}

async function waitForUpStopControlReady(
	control: UpStopControl,
	pid: number,
	timeoutMs: number,
	sleep: (ms: number) => Promise<void>,
): Promise<boolean> {
	const deadline = Date.now() + Math.max(1, timeoutMs);
	for (;;) {
		const remaining = deadline - Date.now();
		const ping = await requestUpStopControl(control, "ping", {
			expectedPid: pid,
			timeoutMs: Math.max(1, Math.min(250, remaining)),
		});
		if (ping.ok) return true;
		if (Date.now() >= deadline) return false;
		await sleep(Math.min(50, Math.max(1, deadline - Date.now())));
	}
}

/**
 * Binds a verified process before any stop action. On Linux the kernel pidfd pins
 * the process identity through the later signal. Where pidfd is unavailable, the
 * record's per-launch stop control authenticates a request to that exact instance;
 * a missing, unresponsive, or mismatched endpoint fails closed before anything is
 * stopped and never falls back to signaling by numeric PID.
 */
async function bindProcessForStop(
	proc: TrackedUpProcess,
	verifyProcess: (proc: TrackedUpProcess) => Promise<boolean> | boolean,
	openHandle: (pid: number) => ProcessOwnershipHandle | undefined,
	stopControlTimeoutMs: number,
): Promise<ProcessStopBinding | undefined> {
	const handle = openHandle(proc.pid);
	if (handle !== undefined) {
		try {
			if (await verifyProcess(proc)) {
				return {
					async stop(signal) {
						return { ok: handle.signal(signal) };
					},
					close() {
						handle.close();
					},
				};
			}
		} catch (error) {
			handle.close();
			throw error;
		}
		handle.close();
		return undefined;
	}
	if (!(await verifyProcess(proc))) return undefined;
	const control = proc.stopControl;
	if (control === undefined) {
		throw new SetupError(
			`refusing to signal ${proc.role} pid=${proc.pid}: atomic pidfd process binding is unavailable on ${process.platform} and the record has no ownership-bound stop control (written by an older version); stop the tracked process manually or use the installed service manager`,
		);
	}
	const ping = await requestUpStopControl(control, "ping", {
		expectedPid: proc.pid,
		timeoutMs: stopControlTimeoutMs,
	});
	if (!ping.ok) {
		if (!(await verifyProcess(proc))) return undefined;
		throw new SetupError(
			`refusing to signal ${proc.role} pid=${proc.pid}: ownership stop control at ${control.socketPath} did not confirm (${ping.reason ?? "unavailable"}); refusing to signal by PID; stop the tracked process manually or use the installed service manager`,
		);
	}
	return {
		async stop(signal) {
			if (signal !== "SIGTERM") return { ok: false, reason: `unsupported_signal_${signal}` };
			const response = await requestUpStopControl(control, "stop", {
				expectedPid: proc.pid,
				timeoutMs: stopControlTimeoutMs,
			});
			return {
				ok: response.ok,
				...(response.reason === undefined ? {} : { reason: response.reason }),
			};
		},
		close() {},
	};
}

async function defaultShutdownGateway(
	socketPath: string,
	expectedPid: number,
	expectedStartIdentity: string | undefined,
	readStartIdentity: (pid: number) => Promise<string | undefined> | string | undefined = readProcessStartIdentity,
): Promise<boolean> {
	// A legacy record without an OS start identity cannot prove which process generation the
	// socket peer belongs to, so do not send the RPC at all.
	if (!expectedStartIdentity) return false;
	try {
		const client = await GajaewayClient.connectSocket(socketPath, {
			requestTimeoutMs: 5_000,
			negotiationTimeoutMs: 2_000,
		});
		try {
			// Bind the shutdown RPC to the tracked daemon generation on this same connection:
			// if the socket is answered by a replacement gateway (for example after a
			// service-manager restart that reused the PID), either its reported PID or its
			// live OS start identity differs from the tracked daemon, so it is not shut down.
			const status = await client.status();
			if (status.pid !== expectedPid) return false;
			let peerIdentity: string | undefined;
			try {
				peerIdentity = await readStartIdentity(status.pid);
			} catch {
				return false;
			}
			if (peerIdentity === undefined || peerIdentity !== expectedStartIdentity) return false;
			await client.request("gateway.shutdown", {});
			return true;
		} finally {
			await client.close();
		}
	} catch {
		return false;
	}
}

/**
 * `gajaeway up`: One-command onboarding and startup for first-time and returning users.
 *
 * 1. Runs `gajaeway setup` if `config.json` is missing (forwarding `--engine`, `--open`, etc.;
 *    these setup flags are ignored when `config.json` already exists — run `gajaeway setup` then `up`).
 * 2. Runs `gajaeway spawn` if `workspace/SOUL.md` is missing so the employee starts with tailored persona files.
 * 3. Starts `gajaeway-gateway broker` when the configured engine uses one, `gajaeway-gateway daemon`,
 *    and all enabled adapters in detached mode with logs under `$GAJAEWAY_HOME/logs/`, waiting
 *    until the gateway socket reports healthy.
 */
export async function runUp(args: readonly string[] | UpOptions, maybeOptions?: UpOptions): Promise<UpResult> {
	const cliArgs: readonly string[] = Array.isArray(args) ? args : [];
	const options: UpOptions = Array.isArray(args) ? (maybeOptions as UpOptions) : (args as UpOptions);
	const parsed = parseUpArgs(cliArgs);

	const log = options.log ?? ((line: string) => console.log(line));
	const env = options.env ?? process.env;
	const cwd = options.cwd ?? process.cwd();
	const explicitHome = parsed.home;
	assertTrustedUpHomeEnvironment(cwd, env, { allowGajaewayHomeOverride: explicitHome !== undefined });
	assertTrustedUpPathEnvironment(cwd, env);
	const home = explicitHome ?? options.home;
	const sleep = options.sleep ?? ((ms: number) => new Promise<void>((r) => setTimeout(r, ms)));
	const rawProbeGateway = options.probeGateway ?? defaultProbeGateway;
	const probeGateway = async (socketPath: string): Promise<GatewayProbeState> => {
		const result = await rawProbeGateway(socketPath);
		if (typeof result === "boolean") return { live: result, ready: result };
		return { live: result.live, ready: result.live && result.ready };
	};
	const readConnectedClients = options.readConnectedClients ?? defaultReadConnectedClients;
	const spawnDetached = options.spawnDetached ?? defaultSpawnDetached;
	const readStartIdentity = options.readProcessStartIdentity ?? readProcessStartIdentity;
	const verifyProcess =
		options.verifyProcess ?? ((proc: TrackedUpProcess) => defaultVerifyProcess(proc, readStartIdentity));
	const findUntrackedProcesses = options.findUntrackedProcesses ?? defaultFindUntrackedProcesses;
	const openOwnershipHandle = options.openProcessOwnershipHandle ?? openProcessOwnershipHandle;
	const stopControlEnabled = !hasKernelProcessOwnership(openOwnershipHandle);
	let stopControlDirectory: string | undefined;
	const ensureStopControlDirectory = async (): Promise<string> => {
		stopControlDirectory ??= await resolveUpStopDirectory(home);
		return stopControlDirectory;
	};
	const setupRunner = options.runSetupFn ?? runSetup;
	const spawnRunner = options.runSpawnFn ?? runSpawn;

	const skipSetup = Boolean(options.skipSetup || parsed.skipSetup);
	const skipSpawn = Boolean(options.skipSpawn || parsed.skipSpawn);
	const timeoutMs = options.timeoutMs ?? parsed.timeoutMs;
	const brokerSettleMs = options.brokerSettleMs ?? DEFAULT_BROKER_SETTLE_MS;
	const pollIntervalMs = options.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;
	const binDir = parsed.binDir ?? options.binDir;

	const configPath = join(home, "config.json");
	const soulPath = join(home, "workspace", "SOUL.md");
	const logsDir = join(home, "logs");
	// Resolve the companion before setup/spawn can execute anything: a bare-name fallback
	// must fail closed on a project-dotenv PATH before any child is launched.
	const gatewayBinary = await resolveGajaewayBinary("gajaeway-gateway", {
		binDir,
		env,
		execPath: options.execPath,
		cwd,
	});
	let interruptedDuringRegistration: NodeJS.Signals | undefined;

	// Hold the lifecycle lock across setup/spawn and launch so a concurrent `down` waits for
	// this startup to finish (bounded by its lockTimeoutMs) instead of returning before the stack exists.
	const lock = await acquireLifecycleLock(home, "up", {
		timeoutMs: options.lockTimeoutMs,
		pollIntervalMs: options.lockPollIntervalMs,
	});
	try {
		let ranSetup = false;
		if (!skipSetup && !(await fileExists(configPath))) {
			log("No configuration found. Running setup...\n");
			const setupArgs: string[] = [];
			if (parsed.fromEnv) setupArgs.push("--from-env");
			if (parsed.engine) setupArgs.push("--engine", parsed.engine);
			if (parsed.adapters) setupArgs.push("--adapters", parsed.adapters);
			for (const owner of parsed.owners) setupArgs.push("--owner", owner);
			if (parsed.discordAppId) setupArgs.push("--discord-app-id", parsed.discordAppId);
			if (parsed.open) setupArgs.push("--open");
			await setupRunner(setupArgs, {
				home,
				env,
				fetch: options.fetch,
				prompter: options.prompter,
				openUrl: options.openUrl,
				binDir,
				runBrokerAgent: options.runBrokerAgent,
				log,
			});
			ranSetup = true;
			log("\n✓ Configuration saved.\n");
		}

		let ranSpawn = false;
		if (!skipSpawn && !(await fileExists(soulPath))) {
			const spawnArgs: string[] = [];
			if (parsed.employeeName) spawnArgs.push("--name", parsed.employeeName);
			if (parsed.lang) spawnArgs.push("--lang", parsed.lang);
			await spawnRunner(spawnArgs, { home, env, cwd, log });
			ranSpawn = true;
		}

		const configuredSocket = await effectiveGatewaySocketPath(home);
		let socket: string;
		if (options.socket !== undefined) {
			if (configuredSocket === undefined) {
				throw new SetupError(
					`cannot verify the configured gateway socket from ${configPath}; refusing --socket ${options.socket}`,
				);
			}
			if (resolve(options.socket) !== configuredSocket) {
				throw new SetupError(
					`--socket ${options.socket} does not match the configured gateway socket ${configuredSocket} from ${configPath}; configure socketPath or omit --socket`,
				);
			}
			socket = options.socket;
		} else {
			if (configuredSocket === undefined) {
				throw new SetupError(`cannot resolve the gateway socket from ${configPath}; fix socketPath or pass --socket`);
			}
			socket = configuredSocket;
		}
		const adapters = await enabledAdapters(home);

		let logsDirReady = false;
		const ensureLogsDir = async (): Promise<void> => {
			if (logsDirReady) return;
			await mkdir(logsDir, { recursive: true, mode: 0o700 });
			await chmod(logsDir, 0o700);
			logsDirReady = true;
		};

		const installedBinDir = isAbsolute(gatewayBinary)
			? dirname(gatewayBinary)
			: gajaewayBinDirCandidates({ binDir, env, execPath: options.execPath })[0];
		const dotenvDeclaresPath = projectDotenvDeclares(cwd, env, ["PATH"], { requireEnvDefined: false }) !== undefined;
		const childEnv: NodeJS.ProcessEnv = {
			...env,
			GAJAEWAY_HOME: home,
			...(installedBinDir !== undefined ? { PATH: prependPathDir(env.PATH, installedBinDir) } : {}),
		};
		// Never propagate a project-dotenv selector to the processes `up` launches.
		if (env.GAJAEWAY_BIN_DIR?.trim() && projectDotenvDeclares(cwd, env, ["GAJAEWAY_BIN_DIR"]) !== undefined)
			delete childEnv.GAJAEWAY_BIN_DIR;
		if (dotenvDeclaresPath) {
			if (installedBinDir !== undefined) childEnv.PATH = installedBinDir;
			else delete childEnv.PATH;
		}
		const existingTracked = await readTrackedPids(home);
		const initialAliveByRole = new Map<string, TrackedUpProcess>();
		let discardedStale = false;
		for (const prev of existingTracked) {
			if (await verifyProcess(prev)) {
				initialAliveByRole.set(prev.role, prev);
			} else {
				discardedStale = true;
			}
		}
		// Reconcile detached children that survived a crash between spawn and durable PID
		// registration. Only processes carrying this up launch marker are adopted.
		const adoptedByRole = new Map<string, TrackedUpProcess>();
		for (const candidate of await findUntrackedProcesses(home)) {
			if (initialAliveByRole.has(candidate.role)) continue;
			if (!(await verifyProcess(candidate))) continue;
			initialAliveByRole.set(candidate.role, candidate);
			adoptedByRole.set(candidate.role, candidate);
		}

		let gatewayProbe = await probeGateway(socket);
		// Revalidate the pre-probe snapshot: a recorded process may exit while the probe awaits.
		const diedDuringProbe = new Set<string>();
		const aliveByRole = new Map<string, TrackedUpProcess>();
		for (const [role, proc] of initialAliveByRole) {
			if (await verifyProcess(proc)) {
				aliveByRole.set(role, proc);
			} else {
				diedDuringProbe.add(role);
				discardedStale = true;
			}
		}
		// On a live gateway, preserve existing PID records except roles that were verified
		// alive before the probe and exited during it. Unreachable gateways rebuild from verified entries.
		const trackedByRole: Map<string, TrackedUpProcess> = gatewayProbe.live
			? new Map(existingTracked.filter((prev) => !diedDuringProbe.has(prev.role)).map((prev) => [prev.role, prev]))
			: new Map(aliveByRole);
		const adoptedPids = new Set([...adoptedByRole.values()].map((proc) => proc.pid));
		for (const [role, proc] of [...trackedByRole]) {
			if (!adoptedPids.has(proc.pid) || adoptedByRole.has(role)) continue;
			const verified = initialAliveByRole.get(role);
			if (verified?.pid === proc.pid && verified.startIdentity === proc.startIdentity) continue;
			trackedByRole.delete(role);
		}
		for (const [role, proc] of aliveByRole) {
			const tracked = trackedByRole.get(role);
			if (adoptedByRole.has(role) && (tracked?.pid !== proc.pid || tracked?.startIdentity !== proc.startIdentity))
				trackedByRole.set(role, proc);
		}
		if (adoptedByRole.size > 0 || diedDuringProbe.size > 0 || (!gatewayProbe.live && discardedStale)) {
			await persistTrackedPids(home, [...trackedByRole.values()]);
		}

		if (gatewayProbe.live && !gatewayProbe.ready) {
			// The socket answered, so the gateway is live (for example a held restart drain),
			// but readiness.ready=false means new persona dispatches are blocked. Wait for readiness
			// instead of reporting success or spawning a competing broker/daemon.
			const drainDeadline = Date.now() + timeoutMs;
			while (gatewayProbe.live && !gatewayProbe.ready && Date.now() < drainDeadline) {
				await sleep(Math.min(pollIntervalMs, Math.max(1, drainDeadline - Date.now())));
				gatewayProbe = await probeGateway(socket);
			}
			if (gatewayProbe.live && !gatewayProbe.ready) {
				throw new SetupError(
					`gateway is running but not ready (readiness.ready=false) within ${timeoutMs}ms; wait for its restart drain to finish or inspect ${join(logsDir, "daemon.log")}`,
				);
			}
			if (!gatewayProbe.live) {
				// The gateway disappeared while draining; reconcile tracking to verified processes only.
				trackedByRole.clear();
				for (const [role, proc] of aliveByRole) trackedByRole.set(role, proc);
				await persistTrackedPids(home, [...trackedByRole.values()]);
			}
		}

		const roleAlive = async (role: string): Promise<boolean> => {
			const proc = aliveByRole.get(role);
			if (!proc) return false;
			if (await verifyProcess(proc)) return true;
			aliveByRole.delete(role);
			if (trackedByRole.get(role)?.pid === proc.pid) {
				trackedByRole.delete(role);
				await persistTrackedPids(home, [...trackedByRole.values()]);
			}
			return false;
		};

		// Revalidate every verified role after the awaited readiness probes before using
		// it to suppress a launch or to report it as running.
		for (const role of [...aliveByRole.keys()]) {
			await roleAlive(role);
		}

		const registerSpawnedProcess = async (
			role: string,
			spawned: UpSpawnedProcess,
			cmd: string,
			stopControl?: UpStopControl,
		): Promise<void> => {
			let interrupted: NodeJS.Signals | undefined;
			let interruptionCleanup: Promise<void> | undefined;
			let pendingPersist: Promise<void> | undefined;
			let pendingEntry: TrackedUpProcess | undefined;
			let rejectInterrupted: ((error: Error) => void) | undefined;
			const interruptedPromise = new Promise<never>((_, reject) => {
				rejectInterrupted = reject;
			});
			const signalHandlers: Array<[NodeJS.Signals, () => void]> = [];
			const removeSignalHandlers = () => {
				for (const [signal, handler] of signalHandlers) process.off(signal, handler);
				signalHandlers.length = 0;
			};
			for (const signal of ["SIGINT", "SIGTERM", "SIGHUP", "SIGQUIT"] as const) {
				const handler = () => {
					if (interrupted) return;
					interrupted = signal;
					interruptedDuringRegistration = signal;
					interruptionCleanup = spawned.terminate();
					interruptionCleanup.catch(() => {});
					rejectInterrupted?.(
						new SetupError(`gajaeway up interrupted by ${signal} while registering ${role} pid=${spawned.pid}`),
					);
				};
				signalHandlers.push([signal, handler]);
				process.on(signal, handler);
			}
			const raceInterruption = <T>(promise: Promise<T>): Promise<T> => Promise.race([promise, interruptedPromise]);
			try {
				const startIdentity = await raceInterruption(Promise.resolve(readStartIdentity(spawned.pid)));
				if (startIdentity === undefined || startIdentity.length === 0) {
					throw new SetupError(
						`failed to read a stable start identity for ${role} pid=${spawned.pid}; refusing to leave an untracked child`,
					);
				}
				if (interrupted) {
					throw new SetupError(
						`gajaeway up interrupted by ${interrupted} while registering ${role} pid=${spawned.pid}`,
					);
				}
				if (stopControl !== undefined) {
					const ready = await raceInterruption(waitForUpStopControlReady(stopControl, spawned.pid, timeoutMs, sleep));
					if (!ready) {
						throw new SetupError(
							`failed to register ${role} pid=${spawned.pid}: ownership stop control did not become ready within ${timeoutMs}ms`,
						);
					}
					if (interrupted) {
						throw new SetupError(
							`gajaeway up interrupted by ${interrupted} while registering ${role} pid=${spawned.pid}`,
						);
					}
				}
				const entry: TrackedUpProcess = {
					role,
					pid: spawned.pid,
					cmd,
					startedAt: new Date().toISOString(),
					startIdentity,
					...(stopControl === undefined ? {} : { stopControl }),
				};
				pendingEntry = entry;
				const nextTracked = new Map(trackedByRole);
				nextTracked.set(role, entry);
				pendingPersist = persistTrackedPids(home, [...nextTracked.values()]);
				await raceInterruption(pendingPersist);
				if (interrupted) {
					throw new SetupError(
						`gajaeway up interrupted by ${interrupted} while registering ${role} pid=${spawned.pid}`,
					);
				}
				trackedByRole.set(role, entry);
				aliveByRole.set(role, entry);
				spawned.release();
			} catch (error) {
				const original = error instanceof Error ? error.message : String(error);
				let terminationError: unknown;
				try {
					if (interrupted) {
						await pendingPersist?.catch(() => {});
						await (interruptionCleanup ?? spawned.terminate());
						// Persist may have won the race with the interruption; overwrite it without the dead child.
						await persistTrackedPids(home, [...trackedByRole.values()]).catch(() => {});
					} else {
						await spawned.terminate();
					}
				} catch (caught) {
					terminationError = caught;
				}
				if (terminationError !== undefined && pendingEntry !== undefined) {
					// The child may still be alive; keep the best-effort tracking record so a
					// later `down` can verify and retry stopping it.
					const nextTracked = new Map(trackedByRole);
					nextTracked.set(role, pendingEntry);
					await persistTrackedPids(home, [...nextTracked.values()]).catch(() => {});
				}
				// Always release the handle so a termination failure cannot leave the CLI's
				// event loop pinned by an owned subprocess.
				spawned.release();
				if (terminationError !== undefined) {
					interruptedDuringRegistration = undefined;
					const termination = terminationError instanceof Error ? terminationError.message : String(terminationError);
					const reason = interrupted ? `interrupted by ${interrupted}` : original;
					throw new SetupError(
						`failed to register ${role} pid=${spawned.pid}: ${reason}; termination failed: ${termination}`,
					);
				}
				throw error;
			} finally {
				removeSignalHandlers();
			}
		};

		const spawnTracked = async (role: string, cmd: string, spec: UpSpawnSpec): Promise<boolean> => {
			const stopEndpoint = stopControlEnabled
				? { directory: await ensureStopControlDirectory(), token: randomUUID() }
				: undefined;
			const markedSpec: UpSpawnSpec = {
				...spec,
				env: {
					...spec.env,
					[UP_LAUNCH_MARKER_ENV]: encodeUpLaunchMarker(
						home,
						role,
						cmd,
						stopEndpoint === undefined ? undefined : { directory: stopEndpoint.directory },
					),
					...(stopEndpoint === undefined
						? {}
						: {
								[UP_STOP_DIRECTORY_ENV]: stopEndpoint.directory,
								[UP_STOP_TOKEN_ENV]: stopEndpoint.token,
							}),
				},
			};
			const spawnResult = spawnDetached(markedSpec);
			// Avoid an unnecessary microtask between the production spawn and signal-handler install.
			const spawned = spawnResult instanceof Promise ? await spawnResult : spawnResult;
			if (spawned === undefined) return false;
			const stopControl: UpStopControl | undefined =
				stopEndpoint === undefined
					? undefined
					: {
							socketPath: upStopSocketPath(stopEndpoint.directory, spawned.pid),
							token: stopEndpoint.token,
						};
			await registerSpawnedProcess(role, spawned, cmd, stopControl);
			return true;
		};

		const recordSpawnedDaemonSocket = async (): Promise<void> => {
			const daemonRecord = trackedByRole.get("daemon");
			if (!daemonRecord || !aliveByRole.has("daemon")) return;
			const normalizedSocket = resolve(socket);
			if (daemonRecord.socket === normalizedSocket) return;
			const updated: TrackedUpProcess = { ...daemonRecord, socket: normalizedSocket };
			trackedByRole.set("daemon", updated);
			aliveByRole.set("daemon", updated);
			await persistTrackedPids(home, [...trackedByRole.values()]);
		};

		const launchAdapter = async (adapter: string): Promise<boolean> => {
			const role = `adapter-${adapter}`;
			if (await roleAlive(role)) return true;
			await ensureLogsDir();
			const adapterBin = await resolveGajaewayBinary(`gajaeway-${adapter}`, {
				binDir,
				env,
				execPath: options.execPath,
				cwd,
			});
			return spawnTracked(role, adapterBin, {
				cmd: adapterBin,
				args: [],
				env: childEnv,
				logPath: join(logsDir, `adapter-${adapter}.log`),
				cwd,
			});
		};

		if (gatewayProbe.ready) {
			log("✓ gajae-way is already running.");
			const runningAdapters: string[] = [];
			const startedAdapters: string[] = [];
			const unconfirmedAdapters: string[] = [];
			let connectedClients: readonly string[] | undefined;
			let statusLoaded = false;
			for (const adapter of adapters) {
				const role = `adapter-${adapter}`;
				if (await roleAlive(role)) {
					runningAdapters.push(adapter);
					continue;
				}
				if (!statusLoaded) {
					statusLoaded = true;
					try {
						connectedClients = await readConnectedClients(socket);
					} catch {
						connectedClients = undefined;
					}
				}
				if (connectedClients?.includes(role)) {
					runningAdapters.push(adapter);
					continue;
				}
				// "Not connected" proves "not running" only for a stack this command started: an
				// adapter run by another supervisor may be alive and reconnecting. Without that
				// proof, or without a client census, refuse to risk a duplicate process.
				if (connectedClients === undefined || !(await roleAlive("daemon"))) {
					unconfirmedAdapters.push(adapter);
					continue;
				}
				if (await launchAdapter(adapter)) startedAdapters.push(adapter);
				else unconfirmedAdapters.push(adapter);
			}
			if (runningAdapters.length > 0) log(`✓ Running adapters: ${runningAdapters.join(", ")}`);
			if (startedAdapters.length > 0) log(`✓ Started adapters: ${startedAdapters.join(", ")}`);
			if (unconfirmedAdapters.length > 0) {
				log(`⚠ Could not confirm running adapter(s): ${unconfirmedAdapters.join(", ")}; not started.`);
			}
			log("\nNext:");
			log("  • Mention your employee in Slack, Discord, or Telegram");
			log("  • Check status: gajaeway status");
			log("  • Local chat:   gajaeway chat");
			log("  • Stop stack:   gajaeway down");
			return { alreadyRunning: true, ranSetup, ranSpawn, adapters, logsDir, gatewayBinary };
		}

		await ensureLogsDir();

		const brokerRequired = !(await readServiceEngineConfig(home)).skipBrokerUnit;
		// Reconcile any surviving detached processes (e.g. broker/adapters still alive after a daemon crash)
		// so restarting the stack never drops ownership or spawns duplicates of already-running roles.
		log(
			brokerRequired ? "Starting broker, gateway daemon, and adapters..." : "Starting gateway daemon and adapters...",
		);
		if (brokerRequired && !(await roleAlive("broker"))) {
			await spawnTracked("broker", gatewayBinary, {
				cmd: gatewayBinary,
				args: ["broker"],
				env: childEnv,
				logPath: join(logsDir, "broker.log"),
				cwd,
			});
			if (brokerSettleMs > 0) await sleep(brokerSettleMs);
		}

		let spawnedDaemon = false;
		const spawnDaemon = async (): Promise<void> => {
			if (
				await spawnTracked("daemon", gatewayBinary, {
					cmd: gatewayBinary,
					args: ["daemon"],
					env: childEnv,
					logPath: join(logsDir, "daemon.log"),
					cwd,
				})
			) {
				spawnedDaemon = true;
			}
		};
		if (!(await roleAlive("daemon"))) {
			await spawnDaemon();
		}

		const deadline = Date.now() + timeoutMs;
		let ready = false;
		let lastProbe = gatewayProbe;
		while (Date.now() <= deadline) {
			lastProbe = await probeGateway(socket);
			if (lastProbe.ready) {
				ready = true;
				break;
			}
			// A daemon adopted from a previous run can exit during readiness polling; reconcile
			// the dead record and replace it once instead of waiting on a vanished process.
			if (!spawnedDaemon && trackedByRole.has("daemon") && !(await roleAlive("daemon"))) {
				await spawnDaemon();
			}
			if (Date.now() >= deadline) break;
			await sleep(Math.min(pollIntervalMs, Math.max(0, deadline - Date.now())));
		}

		if (!ready) {
			const readinessDetail =
				lastProbe.live && !lastProbe.ready
					? "gateway responded but readiness.ready stayed false"
					: "gateway daemon did not become ready";
			const readinessLogs = brokerRequired
				? [join(logsDir, "broker.log"), join(logsDir, "daemon.log")]
				: [join(logsDir, "daemon.log")];
			throw new SetupError(
				`${readinessDetail} within ${timeoutMs}ms; inspect ${readinessLogs.join(" and ")} (run \`gajaeway down\` to clean up detached processes)`,
			);
		}

		// Only a daemon spawned by this invocation proves which socket it owns. Legacy or
		// reused records without a recorded socket keep using the down SIGTERM fallback.
		if (spawnedDaemon) await recordSpawnedDaemonSocket();

		for (const adapter of adapters) {
			await launchAdapter(adapter);
		}
		if (trackedByRole.size > 0) {
			await persistTrackedPids(home, [...trackedByRole.values()]);
		}

		log("\n✓ gajae-way is up!");
		log(`  Home:     ${home}`);
		log(`  Logs:     ${logsDir}`);
		if (adapters.length > 0) {
			log(`  Adapters: ${adapters.join(", ")}`);
		} else {
			log("  Adapters: none configured yet (run `gajaeway setup --open` to connect Slack/Discord/Telegram)");
		}
		log("\nNext:");
		log("  • Mention your employee in Slack, Discord, or Telegram");
		log("  • Check status: gajaeway status");
		log("  • Local chat:   gajaeway chat");
		log("  • Stop stack:   gajaeway down");

		return { alreadyRunning: false, ranSetup, ranSpawn, adapters, logsDir, gatewayBinary };
	} finally {
		const interruptedSignal = interruptedDuringRegistration;
		await lock.release();
		if (stopControlDirectory !== undefined) await rmdir(stopControlDirectory).catch(() => {});
		if (interruptedSignal !== undefined && process.listenerCount(interruptedSignal) === 0) {
			process.kill(process.pid, interruptedSignal);
		}
	}
}

/**
 * `gajaeway down`: Stops the detached stack started by `gajaeway up`
 * (graceful `gateway.shutdown` only for a verified up-owned daemon socket, plus pidfd SIGTERM
 * or ownership-bound stop-control requests for tracked processes).
 */
export async function runDown(options: DownOptions): Promise<DownResult> {
	const log = options.log ?? ((line: string) => console.log(line));
	const socket =
		options.socket ?? (await effectiveGatewaySocketPath(options.home)) ?? join(options.home, "gateway.sock");
	const readStartIdentity = options.readProcessStartIdentity ?? readProcessStartIdentity;
	const shutdownGateway =
		options.shutdownGateway ??
		((socketPath: string, expectedPid: number, expectedStartIdentity: string | undefined) =>
			defaultShutdownGateway(socketPath, expectedPid, expectedStartIdentity, readStartIdentity));
	const verifyProcess =
		options.verifyProcess ?? ((proc: TrackedUpProcess) => defaultVerifyProcess(proc, readStartIdentity));
	const findUntrackedProcesses = options.findUntrackedProcesses ?? defaultFindUntrackedProcesses;
	const rawProbeGateway = options.probeGateway ?? defaultProbeGateway;
	const probeGateway = async (socketPath: string): Promise<GatewayProbeState> => {
		const result = await rawProbeGateway(socketPath);
		if (typeof result === "boolean") return { live: result, ready: result };
		return { live: result.live, ready: result.live && result.ready };
	};
	const openOwnershipHandle = options.openProcessOwnershipHandle ?? openProcessOwnershipHandle;
	const sleep = options.sleep ?? ((ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms)));
	const stopTimeoutMs = Math.max(0, options.stopTimeoutMs ?? DEFAULT_DOWN_STOP_TIMEOUT_MS);
	const pollIntervalMs = Math.max(1, options.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS);
	const stopControlTimeoutMs = Math.max(1, options.stopControlTimeoutMs ?? DEFAULT_STOP_CONTROL_TIMEOUT_MS);

	const lock = await acquireLifecycleLock(options.home, "down", {
		timeoutMs: options.lockTimeoutMs,
		pollIntervalMs: options.lockPollIntervalMs,
	});
	const ownershipHandles = new Map<TrackedUpProcess, ProcessStopBinding>();
	const closeOwnershipHandles = () => {
		for (const handle of ownershipHandles.values()) handle.close();
		ownershipHandles.clear();
	};
	try {
		const tracked = await readTrackedPids(options.home);
		// Reconcile detached children that survived a crash between spawn and durable PID
		// registration, adopting only processes carrying this up launch marker.
		for (const candidate of await findUntrackedProcesses(options.home)) {
			const samePidIndexes = tracked.flatMap((proc, index) => (proc.pid === candidate.pid ? [index] : []));
			if (samePidIndexes.length === 0) {
				tracked.push(candidate);
				continue;
			}
			if (samePidIndexes.length === 1) {
				const existing = tracked[samePidIndexes[0] as number] as TrackedUpProcess;
				if (existing.role === candidate.role && existing.startIdentity === candidate.startIdentity) continue;
			}
			const samePidEntries = tracked.filter((proc) => proc.pid === candidate.pid);
			let keep = samePidEntries.find(
				(proc) => proc.role === candidate.role && proc.startIdentity === candidate.startIdentity,
			);
			if (keep === undefined) {
				for (const existing of samePidEntries) {
					if (await verifyProcess(existing)) {
						keep = existing;
						break;
					}
				}
			}
			const replacement = keep ?? candidate;
			for (let index = tracked.length - 1; index >= 0; index--) {
				if (tracked[index]?.pid === candidate.pid) tracked.splice(index, 1);
			}
			tracked.push(replacement);
		}
		// Bind every verified process before graceful shutdown or any signal, so a PID reused
		// while the stack drains cannot become a target.
		for (const proc of tracked) {
			const handle = await bindProcessForStop(proc, verifyProcess, openOwnershipHandle, stopControlTimeoutMs);
			if (handle !== undefined) ownershipHandles.set(proc, handle);
		}
		const managedDaemon = tracked.find((proc) => proc.role === "daemon");
		// Only send graceful shutdown to the socket recorded for this up-managed verified daemon;
		// an external service manager owns its gateway and is not shut down here.
		const daemonOwnsSocket =
			managedDaemon?.socket !== undefined &&
			resolve(managedDaemon.socket) === resolve(socket) &&
			ownershipHandles.has(managedDaemon) &&
			(await verifyProcess(managedDaemon));
		const daemonStopped =
			daemonOwnsSocket && managedDaemon !== undefined
				? await shutdownGateway(socket, managedDaemon.pid, managedDaemon.startIdentity)
				: false;
		const signaled: TrackedUpProcess[] = [];
		const deadline = Date.now() + stopTimeoutMs;
		const signalVerified = async (procs: readonly TrackedUpProcess[]): Promise<void> => {
			for (const proc of procs) {
				const handle = ownershipHandles.get(proc);
				if (handle === undefined) continue;
				if (!(await verifyProcess(proc))) {
					handle.close();
					ownershipHandles.delete(proc);
					continue;
				}
				const result = await handle.stop("SIGTERM");
				if (!result.ok) {
					if (!(await verifyProcess(proc))) {
						handle.close();
						ownershipHandles.delete(proc);
						continue;
					}
					handle.close();
					ownershipHandles.delete(proc);
					throw new SetupError(
						`could not signal ${proc.role} pid=${proc.pid}${result.reason === undefined ? "" : `: ${result.reason}`}`,
					);
				}
				handle.close();
				ownershipHandles.delete(proc);
				signaled.push(proc);
			}
		};
		// Wait for verified exit before dropping PID records so a following `up` cannot race a
		// still-running broker/daemon that holds its lease. Unverified records are stale; records
		// still verified alive at the bounded timeout stay tracked instead of being lost.
		const waitForExit = async (procs: readonly TrackedUpProcess[]): Promise<Set<TrackedUpProcess>> => {
			const pending = new Set(procs);
			while (pending.size > 0) {
				for (const proc of pending) {
					if (!(await verifyProcess(proc))) pending.delete(proc);
				}
				if (pending.size === 0 || Date.now() >= deadline) break;
				await sleep(Math.min(pollIntervalMs, Math.max(1, deadline - Date.now())));
			}
			return pending;
		};

		// Stop adapters and daemon first. The daemon drains after both the gateway.shutdown
		// acknowledgment and SIGTERM, and the broker host forwards SIGTERM to its process
		// group, so the broker must stay alive until the verified daemon has exited.
		await signalVerified([
			...tracked.filter((p) => p.role.startsWith("adapter-")),
			...tracked.filter((p) => p.role === "daemon"),
		]);
		const drainingDaemons = await waitForExit(signaled.filter((p) => p.role === "daemon"));
		const unsignaledAlive: TrackedUpProcess[] = [];
		if (drainingDaemons.size > 0) {
			for (const proc of tracked.filter((p) => p.role === "broker")) {
				if (await verifyProcess(proc)) unsignaledAlive.push(proc);
			}
		} else {
			await signalVerified(tracked.filter((p) => p.role === "broker"));
		}

		const pending = await waitForExit(signaled);
		const retainedPids = [...signaled.filter((p) => pending.has(p)), ...unsignaledAlive];
		const stoppedPids = signaled.filter((p) => !pending.has(p));
		await persistTrackedPids(options.home, retainedPids);
		for (const proc of stoppedPids) {
			if (proc.stopControl !== undefined) {
				await rm(proc.stopControl.socketPath, { force: true }).catch(() => {});
				await rm(upStopTokenPath(dirname(proc.stopControl.socketPath), proc.pid), { force: true }).catch(() => {});
			}
		}

		const stopped = [
			daemonStopped ? "gateway daemon" : undefined,
			...stoppedPids.map((p) => `${p.role} pid=${p.pid}`),
		].filter(Boolean);

		let unmanagedLive = false;
		if (retainedPids.length > 0) {
			if (stopped.length > 0) log(`✓ partially stopped (${stopped.join(", ")}).`);
			log(
				`⚠ gajaeway down timed out after ${stopTimeoutMs}ms waiting for exit: ${retainedPids
					.map((p) => `${p.role} pid=${p.pid}`)
					.join(", ")} (PID tracking retained).`,
			);
		} else if (stopped.length > 0) {
			log(`✓ gajae-way stopped (${stopped.join(", ")}).`);
		} else {
			try {
				unmanagedLive = (await probeGateway(socket)).live;
			} catch (error) {
				if (error instanceof GatewaySocketPermissionDeniedError) throw error;
				unmanagedLive = false;
			}
			if (unmanagedLive) {
				log(
					`⚠ gateway is live at ${socket} but this home has no PID-tracked up-managed stack (for example an upgraded pre-tracking stack or a service-manager-owned stack).`,
				);
				log(
					"  Refusing to signal or shut down unmanaged processes. Stop the supervisor-owned stack with its service manager (for example systemctl --user stop gajaeway-broker, or the matching launchd service labels on macOS), or run `gajaeway shutdown` to shut the gateway down over its socket, then stop any remaining broker/adapter processes manually.",
				);
			} else {
				log("gajaeway does not appear to be running (no up-managed stack).");
			}
		}

		return { daemonStopped, stoppedPids, retainedPids, unmanagedLive };
	} finally {
		closeOwnershipHandles();
		await lock.release();
	}
}
