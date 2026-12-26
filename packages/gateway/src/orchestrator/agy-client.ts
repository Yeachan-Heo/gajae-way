import { accessSync, existsSync, constants as fsConstants, readFileSync, realpathSync, statSync } from "node:fs";
import { homedir } from "node:os";
import { isAbsolute, join, resolve } from "node:path";
import type { AgyServerMode } from "../config";
import { parseAgyModelsOutput } from "./agy-stream";
import {
	BROKER_RESPAWN_CHURN_THRESHOLD,
	BROKER_RESPAWN_WINDOW_MS,
	type BrokerGenerationListener,
	type BrokerStartupWedge,
	GjcCliUnavailableError,
	GjcCommandQueueTimeoutError,
	type SpawnFn,
} from "./broker";
import type { BrokerLivenessVerdict } from "./broker-liveness";
import { sanitizeDiagnostic } from "./rebind";
import type { RuntimeBrokerClient } from "./runtime-client";

/** Minimum agy CLI version that supports `agy server`, `--server`, and `stream-json`. */
export const MIN_AGY_VERSION = "1.6.0";
const COMMAND_TIMEOUT_MS = 30_000;
const DEFAULT_TURN_QUEUE_TIMEOUT_MS = 30 * 60_000;
const MIN_CLI_POOL = 4;
const MAX_CLI_POOL = 16;

export interface AgyCommandResult {
	readonly exitCode: number;
	readonly stdout: string;
	readonly stderr: string;
}

export interface AgyServerStatus {
	readonly active: boolean;
	readonly pid?: number;
	readonly raw: string;
}

/** Raised when a caller cancels a queued turn launch before it spawns. */
export class AgyTurnCancelledError extends Error {
	constructor() {
		super("agy turn launch cancelled");
		this.name = "AgyTurnCancelledError";
	}
}

export interface AgyClientOptions {
	readonly executable: string;
	/** Canonical state directory anchoring SQLite broker authority (`<home>/broker/agy`). */
	readonly stateDir: string;
	readonly gatewayHome?: string;
	readonly cwd?: string;
	readonly serverMode?: AgyServerMode;
	readonly spawn?: SpawnFn;
	readonly healthIntervalMs?: number;
	readonly healthProbeTimeoutMs?: number;
	readonly readinessAttempts?: number;
	readonly readinessDelayMs?: number;
	readonly reconnectBackoff?: { readonly initialMs?: number; readonly maxMs?: number };
	readonly maxPoolSize?: number;
	readonly liveOutageLimitMs?: number;
	readonly onLiveOutageExceeded?: (detail: string) => void;
	readonly onUnavailable?: (at: number) => void;
	readonly log?: (line: string) => void;
}

export type AgySpawnedProcess = ReturnType<SpawnFn>;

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

/** Fail closed when a project dotenv could feed the executable selector. */
function assertTrustedAgyEnvironment(cwd: string, env: NodeJS.ProcessEnv): void {
	const sensitive = new Set(["AGY_EXECUTABLE", "HOME", "USERPROFILE", "PATH"]);
	for (const root of new Set([cwd, process.cwd()])) {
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
				if (sensitive.has(key) && env[key] !== undefined) {
					throw new Error(`Cannot trust project-declared ${key}; launch from a clean service directory`);
				}
			}
		}
	}
}

function executablePath(candidate: string): string | undefined {
	if (!candidate || !isAbsolute(candidate) || !existsSync(candidate)) return undefined;
	let resolved: string;
	try {
		resolved = realpathSync(candidate);
	} catch {
		resolved = candidate;
	}
	try {
		if (!statSync(resolved).isFile()) return undefined;
		accessSync(resolved, fsConstants.X_OK);
		return resolved;
	} catch {
		return undefined;
	}
}

/**
 * Resolves the `agy` CLI executable from explicit config, trusted `AGY_EXECUTABLE`,
 * current PATH, or standard user install locations (`~/.local/bin/agy`).
 * Project dotenv declarations are rejected before their values can select a binary.
 */
export function resolveAgyExecutable(
	configured?: string,
	env: NodeJS.ProcessEnv = process.env,
	options: { readonly cwd?: string } = {},
): string {
	if (configured) {
		const resolved = executablePath(configured);
		if (!resolved) throw new Error(`agy executable is not an executable file: ${configured}`);
		return resolved;
	}
	assertTrustedAgyEnvironment(options.cwd ?? process.cwd(), env);
	const candidates: string[] = [];
	if (env.AGY_EXECUTABLE) candidates.push(env.AGY_EXECUTABLE);
	const fromPath = env.PATH !== undefined ? Bun.which("agy", { PATH: env.PATH }) : Bun.which("agy");
	if (fromPath) candidates.push(fromPath);
	const home = env.HOME || homedir();
	candidates.push(join(home, ".local", "bin", "agy"), "/usr/local/bin/agy", "/opt/homebrew/bin/agy");

	for (const candidate of candidates) {
		const resolved = executablePath(candidate);
		if (resolved) return resolved;
	}
	throw new Error(
		"agy executable could not be resolved; install Antigravity CLI (>= 1.6.0) or set config.agy.executable / AGY_EXECUTABLE",
	);
}

export function parseAgyVersion(output: string): string | undefined {
	return output.match(
		/\b(\d+\.\d+\.\d+(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?)\b/,
	)?.[1];
}

interface ParsedSemver {
	readonly major: number;
	readonly minor: number;
	readonly patch: number;
	readonly prerelease: readonly string[];
}

function parseSemver(version: string): ParsedSemver | undefined {
	const withoutBuild = version.split("+", 1)[0] ?? version;
	const hyphen = withoutBuild.indexOf("-");
	const core = hyphen >= 0 ? withoutBuild.slice(0, hyphen) : withoutBuild;
	const prereleaseText = hyphen >= 0 ? withoutBuild.slice(hyphen + 1) : "";
	const parts = core.split(".").map((part) => Number(part));
	if (parts.length !== 3 || parts.some((part) => !Number.isInteger(part) || part < 0)) return undefined;
	return {
		major: parts[0] as number,
		minor: parts[1] as number,
		patch: parts[2] as number,
		prerelease: prereleaseText ? prereleaseText.split(".") : [],
	};
}

export function compareSemver(left: string, right: string): number {
	const a = parseSemver(left);
	const b = parseSemver(right);
	if (!a || !b) return left.localeCompare(right);
	for (const key of ["major", "minor", "patch"] as const) {
		const diff = a[key] - b[key];
		if (diff !== 0) return diff;
	}
	if (a.prerelease.length === 0 && b.prerelease.length > 0) return 1;
	if (a.prerelease.length > 0 && b.prerelease.length === 0) return -1;
	const length = Math.max(a.prerelease.length, b.prerelease.length);
	for (let i = 0; i < length; i++) {
		const l = a.prerelease[i];
		const r = b.prerelease[i];
		if (l === undefined) return -1;
		if (r === undefined) return 1;
		if (l === r) continue;
		const lNumeric = /^\d+$/.test(l);
		const rNumeric = /^\d+$/.test(r);
		if (lNumeric && rNumeric) return Number(l) - Number(r);
		if (lNumeric) return -1;
		if (rNumeric) return 1;
		return l.localeCompare(r);
	}
	return 0;
}

/**
 * Parses `agy server status` output.
 * Inactive reports `Status: inactive`; active reports `Status: running` / `active` with optional PID.
 */
export function parseAgyServerStatus(exitCode: number, stdout: string, stderr: string): AgyServerStatus {
	const raw = `${stdout}\n${stderr}`.trim();
	if (exitCode !== 0) return { active: false, raw };
	const statusMatch = raw.match(/status\s*:\s*([a-z0-9_-]+)/i);
	const statusWord = statusMatch?.[1]?.toLowerCase();
	const active =
		statusWord !== undefined
			? statusWord === "running" || statusWord === "active" || statusWord === "online" || statusWord === "ready"
			: /\b(?:running|active|listening)\b/i.test(raw) && !/\b(?:inactive|stopped|not running)\b/i.test(raw);
	const pidMatch = raw.match(/\bpid\s*[:=]\s*(\d+)/i);
	const pid = pidMatch?.[1] ? Number.parseInt(pidMatch[1], 10) : undefined;
	return {
		active,
		...(pid !== undefined && Number.isSafeInteger(pid) && pid > 0 ? { pid } : {}),
		raw,
	};
}

function clampPoolSize(value: number | undefined): number {
	if (value === undefined || !Number.isFinite(value)) return MIN_CLI_POOL;
	return Math.max(MIN_CLI_POOL, Math.min(MAX_CLI_POOL, Math.trunc(value)));
}

function canonicalDir(path: string): string {
	const resolved = resolve(path);
	try {
		return realpathSync(resolved);
	} catch {
		return resolved;
	}
}

function delay(ms: number): Promise<void> {
	return new Promise((done) => setTimeout(done, ms));
}

async function terminateChild(child: AgySpawnedProcess, graceMs = 2_000): Promise<void> {
	try {
		child.kill("SIGTERM");
	} catch {
		/* already exited */
	}
	const settled = await Promise.race([
		child.exited.then(
			() => true,
			() => true,
		),
		delay(graceMs).then(() => false),
	]);
	if (settled) return;
	try {
		child.kill("SIGKILL");
	} catch {
		/* already exited */
	}
	await Promise.race([
		child.exited.then(
			() => true,
			() => true,
		),
		delay(1_000),
	]);
}

/**
 * RuntimeBrokerClient backed by the Antigravity CLI (`agy`) and its detached
 * shared local server (`agy server`). Manages health observation, bounded CLI
 * concurrency, model catalog listing, and tracked subprocess teardown.
 */
export class AgyClient implements RuntimeBrokerClient {
	readonly engine = "agy" as const;
	readonly executable: string;
	readonly agentDir: string;
	readonly serverMode: AgyServerMode;
	readonly #cwd: string;
	readonly #env: Record<string, string>;
	readonly #spawn: SpawnFn;
	readonly #options: AgyClientOptions;
	readonly #timeout: number;
	readonly #interval: number;
	readonly #initialBackoff: number;
	readonly #maxBackoff: number;
	readonly #liveOutageLimit: number;
	readonly #listeners = new Set<BrokerGenerationListener>();
	readonly #children = new Set<AgySpawnedProcess>();
	readonly #queue: Array<{
		priority: "interactive" | "background";
		resolve: () => void;
		reject: (error: Error) => void;
	}> = [];
	#maxPoolSize: number;
	#inflight = 0;
	#probeInFlight = false;
	readonly #probeWaiters: Array<() => void> = [];
	#generation = 0;
	#lastPid: number | undefined;
	#available = false;
	#stopped = false;
	#started = false;
	#epoch = 0;
	#failures = 0;
	#unavailableReason = "not observed";
	#outageSince: number | undefined;
	#liveOutageSince: number | undefined;
	#timer: ReturnType<typeof setTimeout> | undefined;
	#starting: Promise<void> | undefined;
	#version: string | undefined;
	#respawns: number[] = [];
	#onStartupWedge: ((wedge: BrokerStartupWedge) => void) | undefined;
	#reclaimIdleSlot: ((subcommand: string) => Promise<boolean>) | undefined;
	#reclaiming: Promise<boolean> | undefined;

	constructor(options: AgyClientOptions) {
		this.#options = options;
		if (!isAbsolute(options.executable)) throw new Error("agy executable must be an absolute path");
		if (!isAbsolute(options.stateDir)) throw new Error("agy stateDir must be an absolute path");
		this.executable = options.executable;
		this.agentDir = canonicalDir(options.stateDir);
		this.serverMode = options.serverMode ?? "attached";
		this.#cwd = resolve(options.cwd ?? process.cwd());
		this.#spawn = options.spawn ?? Bun.spawn.bind(Bun);
		this.#timeout = Math.max(1, Math.trunc(options.healthProbeTimeoutMs ?? COMMAND_TIMEOUT_MS));
		this.#interval = Math.max(1, Math.trunc(options.healthIntervalMs ?? 5_000));
		this.#initialBackoff = Math.max(1, Math.trunc(options.reconnectBackoff?.initialMs ?? 250));
		this.#maxBackoff = Math.max(this.#initialBackoff, Math.trunc(options.reconnectBackoff?.maxMs ?? 10_000));
		this.#liveOutageLimit = Math.max(1, Math.trunc(options.liveOutageLimitMs ?? 180_000));
		this.#maxPoolSize = clampPoolSize(options.maxPoolSize);

		const env: Record<string, string> = {};
		for (const [key, value] of Object.entries(process.env)) {
			if (typeof value === "string") env[key] = value;
		}
		if (options.gatewayHome) env.GAJAEWAY_HOME = resolve(options.gatewayHome);
		this.#env = env;
	}

	get generation(): number {
		return this.#generation;
	}

	get isAvailable(): boolean {
		return this.#available && !this.#stopped;
	}

	get runtimeVersion(): string | undefined {
		return this.#version;
	}

	get gjcVersion(): string | undefined {
		return this.#version;
	}

	outage(now = Date.now()): string | undefined {
		if (this.#outageSince === undefined) return undefined;
		return `broker_unavailable_for=${Math.max(0, Math.floor((now - this.#outageSince) / 1000))}s reason=${this.#unavailableReason}`;
	}

	recentRespawns(now = Date.now()): number {
		const floor = now - BROKER_RESPAWN_WINDOW_MS;
		const live = this.#respawns.findIndex((at) => at > floor);
		this.#respawns.splice(0, live < 0 ? this.#respawns.length : live);
		return this.#respawns.length;
	}

	respawnChurn(now = Date.now()): boolean {
		return this.recentRespawns(now) >= BROKER_RESPAWN_CHURN_THRESHOLD;
	}

	setMaxPoolSize(maxPoolSize: number | undefined): void {
		this.#maxPoolSize = clampPoolSize(maxPoolSize);
		this.#drainQueue();
	}

	get maxPoolSize(): number {
		return this.#maxPoolSize;
	}

	get hasQueuedWaiters(): boolean {
		return this.#queue.length > 0;
	}

	/**
	 * Registers the session transport's cross-session reclaimer for idle
	 * persistent workers. When every pool slot is held by resident workers, a
	 * new turn or command invokes it to retire one idle worker and free a slot
	 * instead of starving behind it until the queue timeout.
	 */
	setIdleSlotReclaimer(reclaimer: ((subcommand: string) => Promise<boolean>) | undefined): void {
		this.#reclaimIdleSlot = reclaimer;
	}

	onGeneration(listener: BrokerGenerationListener): () => void {
		this.#listeners.add(listener);
		return () => this.#listeners.delete(listener);
	}

	setOnStartupWedgeAlert(listener: (wedge: BrokerStartupWedge) => void): void {
		this.#onStartupWedge = listener;
	}

	async preflight(): Promise<void> {
		const versionResult = await this.runCommand(["--version"], { timeoutMs: this.#timeout });
		const detected = parseAgyVersion(`${versionResult.stdout}\n${versionResult.stderr}`);
		if (versionResult.exitCode !== 0 || !detected) {
			throw new Error("agy runtime preflight failed: invalid version response");
		}
		if (compareSemver(detected, MIN_AGY_VERSION) < 0) {
			throw new Error(`agy runtime preflight failed: requires agy >= ${MIN_AGY_VERSION}, found ${detected}`);
		}
		this.#version = detected;

		if (this.serverMode === "attached") {
			const status = await this.probeServerStatus();
			if (!status.active) {
				this.#noteUnavailable("agy_server_inactive");
				throw new GjcCliUnavailableError(
					`agy shared server is inactive (${sanitizeDiagnostic(status.raw) || "inactive"})`,
					"agy.server.status",
				);
			}
		}
	}

	async refreshVersion(): Promise<string | undefined> {
		const result = await this.runCommand(["--version"], { timeoutMs: this.#timeout, priority: "background" });
		const detected = parseAgyVersion(`${result.stdout}\n${result.stderr}`);
		if (result.exitCode === 0 && detected) this.#version = detected;
		return this.#version;
	}

	async listAvailableModels(): Promise<string[]> {
		const result = await this.runCommand(["models"], { timeoutMs: this.#timeout, priority: "background" });
		if (result.exitCode !== 0) throw new Error(`agy models exited ${result.exitCode}`);
		return parseAgyModelsOutput(result.stdout);
	}

	async probeServerStatus(): Promise<AgyServerStatus> {
		if (this.serverMode === "embedded") {
			return { active: true, pid: process.pid, raw: "Status: embedded" };
		}
		await this.#acquireProbeLane("server status");
		try {
			const result = await this.#execute(["server", "status"], this.#timeout);
			return parseAgyServerStatus(result.exitCode, result.stdout, result.stderr);
		} finally {
			this.#releaseProbeLane();
		}
	}

	async judgeLiveness(): Promise<BrokerLivenessVerdict> {
		if (this.serverMode === "embedded") {
			return { state: "live", pid: process.pid, heartbeatAt: Date.now() };
		}
		try {
			const status = await this.probeServerStatus();
			if (status.active) {
				return { state: "live", pid: status.pid ?? process.pid, heartbeatAt: Date.now() };
			}
			return { state: "absent" };
		} catch {
			return { state: "absent" };
		}
	}

	async start(): Promise<void> {
		if (this.#starting) return this.#starting;
		if (this.#started && !this.#stopped) return;
		this.#stopped = false;
		const epoch = ++this.#epoch;
		this.#starting = this.#start(epoch);
		try {
			await this.#starting;
		} finally {
			this.#starting = undefined;
		}
	}

	async #start(epoch: number): Promise<void> {
		const attempts = this.#options.readinessAttempts ?? 20;
		for (let i = 0; i < attempts && epoch === this.#epoch && !this.#stopped; i++) {
			if (await this.#observe(epoch)) {
				this.#started = true;
				this.#schedule(epoch);
				return;
			}
			if (i + 1 < attempts) await delay(this.#options.readinessDelayMs ?? 100);
		}
		throw new GjcCliUnavailableError("agy shared server is not ready", "agy.start");
	}

	async stop(): Promise<void> {
		this.#stopped = true;
		this.#started = false;
		this.#available = false;
		this.#outageSince = undefined;
		this.#liveOutageSince = undefined;
		++this.#epoch;
		if (this.#timer) clearTimeout(this.#timer);
		this.#timer = undefined;
		for (const waiter of this.#queue.splice(0)) {
			waiter.reject(new GjcCliUnavailableError("agy client stopped"));
		}
		for (const wake of this.#probeWaiters.splice(0)) wake();
		await Promise.allSettled([...this.#children].map((child) => terminateChild(child)));
	}

	/**
	 * Runs a short-lived agy CLI command under the bounded concurrency pool.
	 */
	async runCommand(
		args: readonly string[],
		options: {
			readonly timeoutMs?: number;
			readonly priority?: "interactive" | "background";
			readonly queueTimeoutMs?: number;
			readonly cwd?: string;
		} = {},
	): Promise<AgyCommandResult> {
		const timeoutMs = options.timeoutMs ?? COMMAND_TIMEOUT_MS;
		const priority = options.priority ?? "interactive";
		await this.#acquireSlot(priority, options.queueTimeoutMs ?? timeoutMs, args[0] ?? "agy");
		try {
			return await this.#execute(args, timeoutMs, options.cwd);
		} finally {
			this.#releaseSlot();
		}
	}

	async #execute(args: readonly string[], timeoutMs: number, cwd?: string): Promise<AgyCommandResult> {
		const subcommand = args[0] ?? "agy";
		if (this.#stopped) {
			throw new GjcCliUnavailableError("agy client stopped", subcommand);
		}
		const child = this.#spawn([this.executable, ...args], {
			cwd: cwd ?? this.#cwd,
			env: this.#env,
			stdin: "ignore",
			stdout: "pipe",
			stderr: "pipe",
		});
		this.#track(child);
		let timedOut = false;
		const timer = setTimeout(() => {
			timedOut = true;
			void terminateChild(child);
		}, timeoutMs);
		try {
			const [exitCode, stdout, stderr] = await Promise.all([
				child.exited,
				child.stdout instanceof ReadableStream ? new Response(child.stdout).text() : Promise.resolve(""),
				child.stderr instanceof ReadableStream ? new Response(child.stderr).text() : Promise.resolve(""),
			]);
			if (timedOut) {
				return { exitCode: 124, stdout, stderr: `${stderr}\nagy command timed out after ${timeoutMs}ms`.trim() };
			}
			return { exitCode, stdout, stderr };
		} finally {
			clearTimeout(timer);
		}
	}

	/**
	 * Health probes run in a dedicated single-slot lane instead of the shared
	 * pool. Persistent transport workers hold their pool slot for the resident
	 * worker's lifetime, so a saturated pool would queue every probe until it
	 * timed out and `#observe()` would report a healthy server as an outage. The
	 * lane admits at most one extra short-lived `agy server status` process.
	 */
	async #acquireProbeLane(subcommand: string): Promise<void> {
		while (this.#probeInFlight) {
			await new Promise<void>((resolveWait) => this.#probeWaiters.push(resolveWait));
			if (this.#stopped) {
				throw new GjcCliUnavailableError("agy client stopped", subcommand);
			}
		}
		if (this.#stopped) {
			throw new GjcCliUnavailableError("agy client stopped", subcommand);
		}
		this.#probeInFlight = true;
	}

	#releaseProbeLane(): void {
		this.#probeInFlight = false;
		this.#probeWaiters.shift()?.();
	}

	/**
	 * Spawns a streaming `agy` turn subprocess with piped stdin/stdout/stderr.
	 * Holds one shared pool slot for the child's lifetime and tracks it for clean
	 * teardown on `stop()`.
	 */
	async spawnTurn(
		args: readonly string[],
		options: {
			readonly cwd?: string;
			readonly env?: Record<string, string>;
			readonly unsetEnv?: readonly string[];
			readonly priority?: "interactive" | "background";
			readonly queueTimeoutMs?: number;
			/** Cancels the launch while it waits for a pool slot; never aborts a running turn. */
			readonly signal?: AbortSignal;
		} = {},
	): Promise<AgySpawnedProcess> {
		const priority = options.priority ?? "interactive";
		const queueTimeoutMs = options.queueTimeoutMs ?? DEFAULT_TURN_QUEUE_TIMEOUT_MS;
		await this.#acquireSlot(priority, queueTimeoutMs, "turn", options.signal);
		if (this.#stopped) {
			this.#releaseSlot();
			throw new GjcCliUnavailableError("agy client stopped", "turn");
		}
		if (options.signal?.aborted) {
			this.#releaseSlot();
			throw new AgyTurnCancelledError();
		}
		let child: AgySpawnedProcess;
		try {
			const env = { ...this.#env, ...options.env };
			for (const name of options.unsetEnv ?? []) delete env[name];
			child = this.#spawn([this.executable, ...args], {
				cwd: options.cwd ?? this.#cwd,
				env,
				stdin: "pipe",
				stdout: "pipe",
				stderr: "pipe",
			});
		} catch (error) {
			this.#releaseSlot();
			throw error;
		}
		this.#track(child, () => this.#releaseSlot());
		return child;
	}

	#track(child: AgySpawnedProcess, onExit?: () => void): void {
		this.#children.add(child);
		const finish = (): void => {
			this.#children.delete(child);
			onExit?.();
		};
		void child.exited.then(finish, finish);
	}

	async #acquireSlot(
		priority: "interactive" | "background",
		queueTimeoutMs: number,
		subcommand: string,
		signal?: AbortSignal,
	): Promise<void> {
		if (this.#stopped) {
			throw new GjcCliUnavailableError("agy client stopped", subcommand);
		}
		if (signal?.aborted) throw new AgyTurnCancelledError();
		if (this.#inflight >= this.#maxPoolSize && this.#queue.length === 0 && this.#reclaimIdleSlot) {
			while (
				this.#inflight >= this.#maxPoolSize &&
				this.#queue.length === 0 &&
				!this.#stopped &&
				this.#reclaimIdleSlot
			) {
				if (signal?.aborted) throw new AgyTurnCancelledError();
				let attempt = this.#reclaiming;
				if (attempt === undefined) {
					const reclaimer = this.#reclaimIdleSlot;
					attempt = reclaimer(subcommand).finally(() => {
						if (this.#reclaiming === attempt) this.#reclaiming = undefined;
					});
					this.#reclaiming = attempt;
				}
				let reclaimed = false;
				try {
					reclaimed = await attempt;
				} catch (error) {
					this.#log(
						`agy idle slot reclamation failed: ${sanitizeDiagnostic(error instanceof Error ? error.message : String(error))}`,
					);
				}
				if (!reclaimed) break;
			}
		}
		if (this.#stopped) {
			throw new GjcCliUnavailableError("agy client stopped", subcommand);
		}
		if (signal?.aborted) throw new AgyTurnCancelledError();
		if (this.#inflight < this.#maxPoolSize) {
			this.#inflight += 1;
			return;
		}
		const startedAt = Date.now();
		await new Promise<void>((resolveWait, rejectWait) => {
			let settled = false;
			let timer: ReturnType<typeof setTimeout> | undefined;
			const cleanup = (): void => {
				if (timer !== undefined) clearTimeout(timer);
				signal?.removeEventListener("abort", onAbort);
			};
			const settle = (): boolean => {
				if (settled) return false;
				settled = true;
				cleanup();
				return true;
			};
			const onAbort = (): void => {
				if (!settle()) return;
				const idx = this.#queue.indexOf(entry);
				if (idx >= 0) this.#queue.splice(idx, 1);
				rejectWait(new AgyTurnCancelledError());
			};
			const entry = {
				priority,
				resolve: () => {
					if (!settle()) return;
					this.#inflight += 1;
					resolveWait();
				},
				reject: (error: Error) => {
					if (!settle()) return;
					rejectWait(error);
				},
			};
			timer = setTimeout(() => {
				if (!settle()) return;
				const idx = this.#queue.indexOf(entry);
				if (idx >= 0) this.#queue.splice(idx, 1);
				rejectWait(
					new GjcCommandQueueTimeoutError(
						queueTimeoutMs,
						this.#queue.length,
						this.#inflight,
						this.#maxPoolSize,
						subcommand,
						Date.now() - startedAt,
						subcommand,
					),
				);
			}, queueTimeoutMs);
			signal?.addEventListener("abort", onAbort, { once: true });
			if (priority === "interactive") {
				const firstBg = this.#queue.findIndex((item) => item.priority === "background");
				if (firstBg >= 0) this.#queue.splice(firstBg, 0, entry);
				else this.#queue.push(entry);
			} else {
				this.#queue.push(entry);
			}
		});
	}

	#releaseSlot(): void {
		this.#inflight = Math.max(0, this.#inflight - 1);
		this.#drainQueue();
	}

	#drainQueue(): void {
		while (this.#inflight < this.#maxPoolSize && this.#queue.length > 0 && !this.#stopped) {
			const next = this.#queue.shift();
			next?.resolve();
		}
	}

	async #observe(epoch: number): Promise<boolean> {
		if (epoch !== this.#epoch || this.#stopped) return false;
		try {
			const status = await this.probeServerStatus();
			if (epoch !== this.#epoch || this.#stopped) return false;
			if (!status.active) {
				this.#noteUnavailable("agy_server_inactive");
				return false;
			}
			const wasAvailable = this.#available;
			const pidChanged = status.pid !== undefined && this.#lastPid !== undefined && status.pid !== this.#lastPid;
			if (status.pid !== undefined) this.#lastPid = status.pid;
			this.#available = true;
			this.#failures = 0;
			this.#outageSince = undefined;
			this.#liveOutageSince = undefined;
			this.#unavailableReason = "ok";
			if (!wasAvailable || pidChanged) {
				const prev = this.#generation;
				this.#generation += 1;
				if (prev > 0) this.#respawns.push(Date.now());
				for (const listener of this.#listeners) {
					try {
						listener(this.#generation);
					} catch (error) {
						this.#log(
							`agy generation listener failed: ${sanitizeDiagnostic(error instanceof Error ? error.message : String(error))}`,
						);
					}
				}
			}
			return true;
		} catch (error) {
			this.#noteUnavailable(
				sanitizeDiagnostic(error instanceof Error ? error.message : String(error)) || "probe_failed",
			);
			return false;
		}
	}

	#noteUnavailable(reason: string): void {
		const wasAvailable = this.#available;
		const now = Date.now();
		this.#available = false;
		this.#failures += 1;
		this.#unavailableReason = reason;
		if (this.#outageSince === undefined) this.#outageSince = now;
		if (wasAvailable) this.#liveOutageSince ??= now;
		this.#options.onUnavailable?.(now);
		if (this.#liveOutageSince !== undefined && now - this.#liveOutageSince >= this.#liveOutageLimit) {
			const elapsed = now - this.#liveOutageSince;
			this.#liveOutageSince = now;
			this.#options.onLiveOutageExceeded?.(`agy server unreachable for ${Math.floor(elapsed / 1000)}s`);
		}
		void this.#onStartupWedge;
	}

	#schedule(epoch: number): void {
		if (epoch !== this.#epoch || this.#stopped) return;
		const waitMs =
			this.#failures === 0
				? this.#interval
				: Math.min(this.#initialBackoff * 2 ** Math.min(this.#failures - 1, 10), this.#maxBackoff);
		this.#timer = setTimeout(() => {
			this.#timer = undefined;
			void this.#observe(epoch).finally(() => this.#schedule(epoch));
		}, waitMs);
		this.#timer.unref?.();
	}

	#log(line: string): void {
		(this.#options.log ?? console.error)(line);
	}
}
