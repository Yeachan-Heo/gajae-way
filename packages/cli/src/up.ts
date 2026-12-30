import { randomUUID } from "node:crypto";
import { openSync } from "node:fs";
import { access, chmod, constants as fsConstants, mkdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import { basename, delimiter, dirname, isAbsolute, join, resolve } from "node:path";
import { tryLockFile } from "@gajae-gateway/home";
import { GajaewayClient } from "@gajae-gateway/sdk";
import { effectiveGatewaySocketPath } from "./gateway-status";
import { enabledAdapters, type RunSetupOptions, runSetup, SETUP_ENGINES, type SetupEngine, SetupError } from "./setup";
import { type RunSpawnOptions, runSpawn } from "./spawn";

export const UP_USAGE =
	"usage: gajaeway up [--engine gjc|agy] [--adapters slack,discord,telegram] [--owner ID[,ID...]] [--discord-app-id ID] [--from-env] [--open] [--skip-setup] [--skip-spawn] [--name NAME] [--lang en|ko] [--bin-dir DIR] [--timeout-ms N]";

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
	readonly timeoutMs: number;
}

export interface UpSpawnSpec {
	readonly cmd: string;
	readonly args: readonly string[];
	readonly env: NodeJS.ProcessEnv;
	readonly logPath: string;
	readonly cwd: string;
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
	/** Test seam for probing whether the gateway daemon socket is ready. */
	readonly probeGateway?: (socketPath: string) => Promise<boolean>;
	/** Test seam for reading connected client names from `gateway.status` (undefined = evidence unavailable). */
	readonly readConnectedClients?: (socketPath: string) => Promise<readonly string[] | undefined>;
	/** Test seam for spawning detached background processes; returns the child PID when known. */
	readonly spawnDetached?: (spec: UpSpawnSpec) => Promise<number | undefined> | number | undefined;
	/** Test seam for reading an OS process start identity (used to detect PID reuse). */
	readonly readProcessStartIdentity?: (pid: number) => Promise<string | undefined> | string | undefined;
	/** Test seam for verifying a persisted PID still belongs to its recorded gajae-way process. */
	readonly verifyProcess?: (proc: TrackedUpProcess) => Promise<boolean> | boolean;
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
	readonly shutdownGateway?: (socketPath: string) => Promise<boolean>;
	/** Test seam for reading an OS process start identity (used to detect PID reuse). */
	readonly readProcessStartIdentity?: (pid: number) => Promise<string | undefined> | string | undefined;
	/** Test seam for verifying a persisted PID still belongs to its recorded gajae-way process. */
	readonly verifyProcess?: (proc: TrackedUpProcess) => Promise<boolean> | boolean;
	/** Test seam for sending signals to tracked PIDs. */
	readonly killPid?: (pid: number, signal: NodeJS.Signals) => void;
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

/**
 * Resolves a sibling gajae-way executable in priority order:
 * 1. Explicit `--bin-dir` or `GAJAEWAY_BIN_DIR`
 * 2. Sibling of the currently running compiled `gajaeway` binary (`process.execPath`)
 * 3. Bare binary name resolved from `PATH`
 *
 * Never probes the invocation cwd: a `dist/` directory in an untrusted working
 * directory must not be able to hijack the trusted binaries `up` launches.
 */
export async function resolveGajaewayBinary(
	name: string,
	options: {
		readonly binDir?: string;
		readonly env?: NodeJS.ProcessEnv;
		readonly execPath?: string;
	} = {},
): Promise<string> {
	for (const dir of gajaewayBinDirCandidates(options)) {
		const candidate = join(dir, name);
		if (await isExecutableFile(candidate)) return candidate;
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

async function defaultProbeGateway(socketPath: string): Promise<boolean> {
	try {
		const client = await GajaewayClient.connectSocket(socketPath, {
			requestTimeoutMs: 2_000,
			negotiationTimeoutMs: 2_000,
		});
		try {
			await client.status();
			return true;
		} finally {
			await client.close();
		}
	} catch {
		return false;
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

function defaultSpawnDetached(spec: UpSpawnSpec): number | undefined {
	const logFd = openSync(spec.logPath, "a", 0o600);
	const child = Bun.spawn([spec.cmd, ...spec.args], {
		cwd: spec.cwd,
		env: spec.env,
		stdin: "ignore",
		stdout: logFd,
		stderr: logFd,
		detached: true,
	});
	child.unref();
	return typeof child.pid === "number" && child.pid > 0 ? child.pid : undefined;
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
		return parsed.processes.filter((item): item is TrackedUpProcess => {
			if (typeof item !== "object" || item === null) return false;
			const candidate = item as TrackedUpProcess;
			if (typeof candidate.role !== "string") return false;
			if (typeof candidate.pid !== "number" || !Number.isInteger(candidate.pid) || candidate.pid <= 1) {
				return false;
			}
			if (typeof candidate.cmd !== "string") return false;
			if (candidate.startIdentity !== undefined && typeof candidate.startIdentity !== "string") return false;
			if (candidate.socket !== undefined) {
				if (candidate.role !== "daemon") return false;
				if (typeof candidate.socket !== "string" || candidate.socket.length === 0) return false;
				if (!isAbsolute(candidate.socket)) return false;
			}
			return true;
		});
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
		return true;
	} catch {
		return false;
	}
}

async function defaultShutdownGateway(socketPath: string): Promise<boolean> {
	try {
		const client = await GajaewayClient.connectSocket(socketPath, {
			requestTimeoutMs: 5_000,
			negotiationTimeoutMs: 2_000,
		});
		try {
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
 * 1. Runs `gajaeway setup` if `config.json` is missing (forwarding `--engine`, `--open`, etc.).
 * 2. Runs `gajaeway spawn` if `workspace/SOUL.md` is missing so the employee starts with tailored persona files.
 * 3. Starts `gajaeway-gateway broker`, `gajaeway-gateway daemon`, and all enabled adapters in detached mode
 *    with logs under `$GAJAEWAY_HOME/logs/`, waiting until the gateway socket reports healthy.
 */
export async function runUp(args: readonly string[] | UpOptions, maybeOptions?: UpOptions): Promise<UpResult> {
	const cliArgs: readonly string[] = Array.isArray(args) ? args : [];
	const options: UpOptions = Array.isArray(args) ? (maybeOptions as UpOptions) : (args as UpOptions);
	const parsed = parseUpArgs(cliArgs);

	const log = options.log ?? ((line: string) => console.log(line));
	const env = options.env ?? process.env;
	const cwd = options.cwd ?? process.cwd();
	const sleep = options.sleep ?? ((ms: number) => new Promise<void>((r) => setTimeout(r, ms)));
	const probeGateway = options.probeGateway ?? defaultProbeGateway;
	const readConnectedClients = options.readConnectedClients ?? defaultReadConnectedClients;
	const spawnDetached = options.spawnDetached ?? defaultSpawnDetached;
	const readStartIdentity = options.readProcessStartIdentity ?? readProcessStartIdentity;
	const verifyProcess =
		options.verifyProcess ?? ((proc: TrackedUpProcess) => defaultVerifyProcess(proc, readStartIdentity));
	const setupRunner = options.runSetupFn ?? runSetup;
	const spawnRunner = options.runSpawnFn ?? runSpawn;

	const skipSetup = Boolean(options.skipSetup || parsed.skipSetup);
	const skipSpawn = Boolean(options.skipSpawn || parsed.skipSpawn);
	const timeoutMs = options.timeoutMs ?? parsed.timeoutMs;
	const brokerSettleMs = options.brokerSettleMs ?? DEFAULT_BROKER_SETTLE_MS;
	const pollIntervalMs = options.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;
	const binDir = parsed.binDir ?? options.binDir;

	const configPath = join(options.home, "config.json");
	const soulPath = join(options.home, "workspace", "SOUL.md");
	const logsDir = join(options.home, "logs");

	// Hold the lifecycle lock across setup/spawn and launch so a concurrent `down` waits for
	// this startup to finish (bounded by its lockTimeoutMs) instead of returning before the stack exists.
	const lock = await acquireLifecycleLock(options.home, "up", {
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
				home: options.home,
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
			await spawnRunner(spawnArgs, { home: options.home, env, cwd, log });
			ranSpawn = true;
		}

		const gatewayBinary = await resolveGajaewayBinary("gajaeway-gateway", {
			binDir,
			env,
			execPath: options.execPath,
		});
		const configuredSocket = await effectiveGatewaySocketPath(options.home);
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
		const adapters = await enabledAdapters(options.home);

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
		const childEnv: NodeJS.ProcessEnv = {
			...env,
			GAJAEWAY_HOME: options.home,
			...(installedBinDir !== undefined ? { PATH: prependPathDir(env.PATH, installedBinDir) } : {}),
		};
		const existingTracked = await readTrackedPids(options.home);
		const aliveByRole = new Map<string, TrackedUpProcess>();
		let discardedStale = false;
		for (const prev of existingTracked) {
			if (await verifyProcess(prev)) {
				aliveByRole.set(prev.role, prev);
			} else {
				discardedStale = true;
			}
		}

		const gatewayHealthy = await probeGateway(socket);
		// On a healthy gateway, preserve every existing PID record; only verified records
		// count as running adapters. The restart path reconciles stale entries.
		const trackedByRole: Map<string, TrackedUpProcess> = gatewayHealthy
			? new Map(existingTracked.map((prev) => [prev.role, prev]))
			: new Map(aliveByRole);
		if (!gatewayHealthy && discardedStale) {
			await persistTrackedPids(options.home, [...trackedByRole.values()]);
		}

		const recordTracked = async (role: string, pid: number, cmd: string): Promise<void> => {
			const startIdentity = await readStartIdentity(pid);
			const entry: TrackedUpProcess = {
				role,
				pid,
				cmd,
				startedAt: new Date().toISOString(),
				...(startIdentity !== undefined ? { startIdentity } : {}),
			};
			trackedByRole.set(role, entry);
			aliveByRole.set(role, entry);
			await persistTrackedPids(options.home, [...trackedByRole.values()]);
		};

		const recordSpawnedDaemonSocket = async (): Promise<void> => {
			const daemonRecord = trackedByRole.get("daemon");
			if (!daemonRecord || !aliveByRole.has("daemon")) return;
			const normalizedSocket = resolve(socket);
			if (daemonRecord.socket === normalizedSocket) return;
			const updated: TrackedUpProcess = { ...daemonRecord, socket: normalizedSocket };
			trackedByRole.set("daemon", updated);
			aliveByRole.set("daemon", updated);
			await persistTrackedPids(options.home, [...trackedByRole.values()]);
		};

		const launchAdapter = async (adapter: string): Promise<boolean> => {
			const role = `adapter-${adapter}`;
			if (aliveByRole.has(role)) return true;
			await ensureLogsDir();
			const adapterBin = await resolveGajaewayBinary(`gajaeway-${adapter}`, {
				binDir,
				env,
				execPath: options.execPath,
			});
			const adapterPid = await spawnDetached({
				cmd: adapterBin,
				args: [],
				env: childEnv,
				logPath: join(logsDir, `adapter-${adapter}.log`),
				cwd,
			});
			if (adapterPid === undefined) return false;
			await recordTracked(role, adapterPid, adapterBin);
			return true;
		};

		if (gatewayHealthy) {
			log("✓ gajae-way is already running.");
			const runningAdapters: string[] = [];
			const startedAdapters: string[] = [];
			const unconfirmedAdapters: string[] = [];
			let connectedClients: readonly string[] | undefined;
			let statusLoaded = false;
			for (const adapter of adapters) {
				const role = `adapter-${adapter}`;
				if (aliveByRole.has(role)) {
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
				if (connectedClients === undefined || !aliveByRole.has("daemon")) {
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

		// Reconcile any surviving detached processes (e.g. broker/adapters still alive after a daemon crash)
		// so restarting the stack never drops ownership or spawns duplicates of already-running roles.
		log("Starting broker, gateway daemon, and adapters...");
		if (!trackedByRole.has("broker")) {
			const brokerPid = await spawnDetached({
				cmd: gatewayBinary,
				args: ["broker"],
				env: childEnv,
				logPath: join(logsDir, "broker.log"),
				cwd,
			});
			if (brokerPid !== undefined) {
				await recordTracked("broker", brokerPid, gatewayBinary);
			}
			if (brokerSettleMs > 0) await sleep(brokerSettleMs);
		}

		let spawnedDaemon = false;
		if (!trackedByRole.has("daemon")) {
			const daemonPid = await spawnDetached({
				cmd: gatewayBinary,
				args: ["daemon"],
				env: childEnv,
				logPath: join(logsDir, "daemon.log"),
				cwd,
			});
			if (daemonPid !== undefined) {
				await recordTracked("daemon", daemonPid, gatewayBinary);
				spawnedDaemon = true;
			}
		}

		const deadline = Date.now() + timeoutMs;
		let ready = false;
		while (Date.now() <= deadline) {
			if (await probeGateway(socket)) {
				ready = true;
				break;
			}
			if (Date.now() >= deadline) break;
			await sleep(Math.min(pollIntervalMs, Math.max(0, deadline - Date.now())));
		}

		if (!ready) {
			throw new SetupError(
				`gateway daemon did not become ready within ${timeoutMs}ms; inspect ${join(logsDir, "broker.log")} and ${join(logsDir, "daemon.log")} (run \`gajaeway down\` to clean up detached processes)`,
			);
		}

		// Only a daemon spawned by this invocation proves which socket it owns. Legacy or
		// reused records without a recorded socket keep using the down SIGTERM fallback.
		if (spawnedDaemon) await recordSpawnedDaemonSocket();

		for (const adapter of adapters) {
			await launchAdapter(adapter);
		}
		if (trackedByRole.size > 0) {
			await persistTrackedPids(options.home, [...trackedByRole.values()]);
		}

		log("\n✓ gajae-way is up!");
		log(`  Home:     ${options.home}`);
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
		await lock.release();
	}
}

/** Whether `up` started the daemon that is running for this home. */
export async function ownsRunningStack(home: string): Promise<boolean> {
	for (const proc of await readTrackedPids(home))
		if (proc.role === "daemon" && (await defaultVerifyProcess(proc, readProcessStartIdentity))) return true;
	return false;
}

/**
 * `gajaeway down`: Stops the detached stack started by `gajaeway up`
 * (graceful `gateway.shutdown` only for a verified up-owned daemon socket, plus SIGTERM for tracked processes).
 */
export async function runDown(options: DownOptions): Promise<DownResult> {
	const log = options.log ?? ((line: string) => console.log(line));
	const socket =
		options.socket ?? (await effectiveGatewaySocketPath(options.home)) ?? join(options.home, "gateway.sock");
	const shutdownGateway = options.shutdownGateway ?? defaultShutdownGateway;
	const readStartIdentity = options.readProcessStartIdentity ?? readProcessStartIdentity;
	const verifyProcess =
		options.verifyProcess ?? ((proc: TrackedUpProcess) => defaultVerifyProcess(proc, readStartIdentity));
	const killPid = options.killPid ?? ((pid: number, signal: NodeJS.Signals) => process.kill(pid, signal));
	const sleep = options.sleep ?? ((ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms)));
	const stopTimeoutMs = Math.max(0, options.stopTimeoutMs ?? DEFAULT_DOWN_STOP_TIMEOUT_MS);
	const pollIntervalMs = Math.max(1, options.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS);

	const lock = await acquireLifecycleLock(options.home, "down", {
		timeoutMs: options.lockTimeoutMs,
		pollIntervalMs: options.lockPollIntervalMs,
	});
	try {
		const tracked = await readTrackedPids(options.home);
		const daemon = tracked.find((proc) => proc.role === "daemon");
		// Only send graceful shutdown to the socket recorded for this up-managed verified daemon;
		// an external service manager owns its gateway and is not shut down here.
		const daemonOwnsSocket =
			daemon?.socket !== undefined && resolve(daemon.socket) === resolve(socket) && (await verifyProcess(daemon));
		const daemonStopped = daemonOwnsSocket ? await shutdownGateway(socket) : false;
		const signaled: TrackedUpProcess[] = [];
		const deadline = Date.now() + stopTimeoutMs;
		const signalVerified = async (procs: readonly TrackedUpProcess[]): Promise<void> => {
			for (const proc of procs) {
				if (!(await verifyProcess(proc))) continue;
				try {
					killPid(proc.pid, "SIGTERM");
					signaled.push(proc);
				} catch (error) {
					const code = (error as NodeJS.ErrnoException | undefined)?.code;
					if (code !== "ESRCH") throw error;
				}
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

		const stopped = [
			daemonStopped ? "gateway daemon" : undefined,
			...stoppedPids.map((p) => `${p.role} pid=${p.pid}`),
		].filter(Boolean);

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
			log("gajaeway does not appear to be running (no up-managed stack).");
		}

		return { daemonStopped, stoppedPids, retainedPids };
	} finally {
		await lock.release();
	}
}
