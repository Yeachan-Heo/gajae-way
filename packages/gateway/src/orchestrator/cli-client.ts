import { accessSync, existsSync, constants as fsConstants, readFileSync, realpathSync, statSync } from "node:fs";
import { homedir } from "node:os";
import { isAbsolute, join, resolve } from "node:path";
import {
	CLI_ENGINE_SPECS,
	type CliEngine,
	parseCliEngineVersion,
	verifyCliEngineExecutable,
} from "@gajae-gateway/protocol";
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

const COMMAND_TIMEOUT_MS = 30_000;
const DEFAULT_TURN_QUEUE_TIMEOUT_MS = 30 * 60_000;
const MIN_CLI_POOL = 4;
const MAX_CLI_POOL = 256;

export interface CliCommandResult {
	readonly exitCode: number;
	readonly stdout: string;
	readonly stderr: string;
}

export interface CliServerStatus {
	readonly active: boolean;
	readonly pid?: number;
	readonly raw: string;
}

/** Runs one short-lived CLI command outside the shared turn pool. */
export type CliCommandRunner = (args: readonly string[]) => Promise<CliCommandResult>;

/** The runtime half of an engine: what the client needs besides launching turns. */
export interface CliRuntimeAdapter {
	readonly engine: CliEngine;
	/**
	 * Probes the CLI's shared server. Absent for a CLI without one: such an
	 * engine is available while its executable is, and has no broker process.
	 */
	readonly probeServer?: (run: CliCommandRunner) => Promise<CliServerStatus>;
	listModels(run: CliCommandRunner): Promise<string[]>;
}

/** Raised when a caller cancels a queued turn launch before it spawns. */
export class CliTurnCancelledError extends Error {
	constructor(engine: CliEngine) {
		super(`${engine} turn launch cancelled`);
		this.name = "CliTurnCancelledError";
	}
}

export interface CliClientOptions {
	readonly executable: string;
	/** Canonical state directory anchoring SQLite broker authority (`<home>/broker/<engine>`). */
	readonly stateDir: string;
	readonly gatewayHome?: string;
	readonly cwd?: string;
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

export type CliSpawnedProcess = ReturnType<SpawnFn>;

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
function assertTrustedEnvironment(executableEnv: string, cwd: string, env: NodeJS.ProcessEnv): void {
	const sensitive = new Set([executableEnv, "HOME", "USERPROFILE", "PATH"]);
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
 * Resolves an engine's CLI executable from explicit config, its trusted
 * environment variable (such as `AGY_EXECUTABLE`), current PATH, or the standard
 * install locations (such as `~/.local/bin/agy`).
 * Project dotenv declarations are rejected before their values can select a binary.
 */
export function resolveCliExecutable(
	engine: CliEngine,
	configured?: string,
	env: NodeJS.ProcessEnv = process.env,
	options: { readonly cwd?: string } = {},
): string {
	const { binary, executableEnv, productName, minVersion } = CLI_ENGINE_SPECS[engine];
	if (configured) {
		const resolved = executablePath(configured);
		if (!resolved) throw new Error(`${engine} executable is not an executable file: ${configured}`);
		return resolved;
	}
	assertTrustedEnvironment(executableEnv, options.cwd ?? process.cwd(), env);
	const candidates: string[] = [];
	const explicit = env[executableEnv];
	if (explicit) candidates.push(explicit);
	const fromPath = env.PATH !== undefined ? Bun.which(binary, { PATH: env.PATH }) : Bun.which(binary);
	if (fromPath) candidates.push(fromPath);
	const home = env.HOME || homedir();
	candidates.push(join(home, ".local", "bin", binary), `/usr/local/bin/${binary}`, `/opt/homebrew/bin/${binary}`);

	for (const candidate of candidates) {
		const resolved = executablePath(candidate);
		if (resolved) return resolved;
	}
	throw new Error(
		`${engine} executable could not be resolved; install ${productName} (>= ${minVersion}) or set config.${engine}.executable / ${executableEnv}`,
	);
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

async function terminateChild(child: CliSpawnedProcess, graceMs = 2_000): Promise<void> {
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
 * RuntimeBrokerClient backed by a vendor CLI (`agy`, `claude`, `codex`) and, for
 * agy, its detached shared server. Manages health observation, bounded CLI
 * concurrency, model catalog listing, and tracked subprocess teardown.
 */
export class CliClient implements RuntimeBrokerClient {
	readonly engine: CliEngine;
	readonly executable: string;
	readonly agentDir: string;
	readonly #adapter: CliRuntimeAdapter;
	readonly #cwd: string;
	readonly #env: Record<string, string>;
	readonly #spawn: SpawnFn;
	readonly #options: CliClientOptions;
	readonly #timeout: number;
	readonly #interval: number;
	readonly #initialBackoff: number;
	readonly #maxBackoff: number;
	readonly #liveOutageLimit: number;
	readonly #listeners = new Set<BrokerGenerationListener>();
	readonly #children = new Set<CliSpawnedProcess>();
	readonly #queue: Array<{
		priority: "interactive" | "background";
		backgroundTurn: boolean;
		resolve: () => void;
		reject: (error: Error) => void;
	}> = [];
	#maxPoolSize: number;
	#inflight = 0;
	#backgroundTurns = 0;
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
	#reclaimIdleSlot: ((backgroundOnly: boolean) => Promise<boolean>) | undefined;
	#reclaiming: { readonly backgroundOnly: boolean; readonly attempt: Promise<boolean> } | undefined;

	constructor(options: CliClientOptions, adapter: CliRuntimeAdapter) {
		this.#options = options;
		this.#adapter = adapter;
		this.engine = adapter.engine;
		if (!isAbsolute(options.executable)) throw new Error(`${this.engine} executable must be an absolute path`);
		if (!isAbsolute(options.stateDir)) throw new Error(`${this.engine} stateDir must be an absolute path`);
		this.executable = options.executable;
		this.agentDir = canonicalDir(options.stateDir);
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
	setIdleSlotReclaimer(reclaimer: ((backgroundOnly: boolean) => Promise<boolean>) | undefined): void {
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
		const verification = await verifyCliEngineExecutable(
			this.engine,
			async (args, timeoutMs) => {
				const result = await this.runCommand(args, { timeoutMs });
				if (
					result.exitCode === 124 &&
					result.stderr.includes(`${this.engine} command timed out after ${timeoutMs}ms`)
				) {
					return { state: "timeout" };
				}
				return { state: "answered", exitCode: result.exitCode, stdout: result.stdout, stderr: result.stderr };
			},
			{ timeoutMs: this.#timeout },
		);
		if (!verification.ok) {
			throw new Error(`${this.engine} runtime preflight failed: ${verification.error}`);
		}
		this.#version = verification.version;

		if (this.#adapter.probeServer) {
			const status = await this.probeServerStatus();
			if (!status.active) {
				this.#noteUnavailable(`${this.engine}_server_inactive`);
				throw new GjcCliUnavailableError(
					`${this.engine} shared server is inactive (${sanitizeDiagnostic(status.raw) || "inactive"})`,
					`${this.engine}.server.status`,
				);
			}
		}
	}

	async refreshVersion(): Promise<string | undefined> {
		const result = await this.runCommand(["--version"], { timeoutMs: this.#timeout, priority: "background" });
		const detected = parseCliEngineVersion(this.engine, `${result.stdout}\n${result.stderr}`);
		if (result.exitCode === 0 && detected) this.#version = detected;
		return this.#version;
	}

	async listAvailableModels(): Promise<string[]> {
		return await this.#adapter.listModels((args) =>
			this.runCommand(args, { timeoutMs: this.#timeout, priority: "background" }),
		);
	}

	async probeServerStatus(): Promise<CliServerStatus> {
		const { probeServer } = this.#adapter;
		if (!probeServer) {
			// No server to ask: the engine can serve turns as long as its executable can run.
			const active = executablePath(this.executable) !== undefined;
			return { active, pid: process.pid, raw: active ? "Status: serverless" : "executable unavailable" };
		}
		await this.#acquireProbeLane("server status");
		try {
			return await probeServer((args) => this.#execute(args, this.#timeout));
		} finally {
			this.#releaseProbeLane();
		}
	}

	async judgeLiveness(): Promise<BrokerLivenessVerdict> {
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
		throw new GjcCliUnavailableError(`${this.engine} runtime is not ready`, `${this.engine}.start`);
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
			waiter.reject(new GjcCliUnavailableError(`${this.engine} client stopped`));
		}
		for (const wake of this.#probeWaiters.splice(0)) wake();
		await Promise.allSettled([...this.#children].map((child) => terminateChild(child)));
	}

	/**
	 * Runs a short-lived CLI command under the bounded concurrency pool.
	 */
	async runCommand(
		args: readonly string[],
		options: {
			readonly timeoutMs?: number;
			readonly priority?: "interactive" | "background";
			readonly queueTimeoutMs?: number;
			readonly cwd?: string;
		} = {},
	): Promise<CliCommandResult> {
		const timeoutMs = options.timeoutMs ?? COMMAND_TIMEOUT_MS;
		const priority = options.priority ?? "interactive";
		await this.#acquireSlot(priority, options.queueTimeoutMs ?? timeoutMs, args[0] ?? this.engine);
		try {
			return await this.#execute(args, timeoutMs, options.cwd);
		} finally {
			this.#releaseSlot();
		}
	}

	async #execute(args: readonly string[], timeoutMs: number, cwd?: string): Promise<CliCommandResult> {
		const subcommand = args[0] ?? this.engine;
		if (this.#stopped) {
			throw new GjcCliUnavailableError(`${this.engine} client stopped`, subcommand);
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
				return {
					exitCode: 124,
					stdout,
					stderr: `${stderr}\n${this.engine} command timed out after ${timeoutMs}ms`.trim(),
				};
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
	 * lane admits at most one extra short-lived server status process.
	 */
	async #acquireProbeLane(subcommand: string): Promise<void> {
		while (this.#probeInFlight) {
			await new Promise<void>((resolveWait) => this.#probeWaiters.push(resolveWait));
			if (this.#stopped) {
				throw new GjcCliUnavailableError(`${this.engine} client stopped`, subcommand);
			}
		}
		if (this.#stopped) {
			throw new GjcCliUnavailableError(`${this.engine} client stopped`, subcommand);
		}
		this.#probeInFlight = true;
	}

	#releaseProbeLane(): void {
		this.#probeInFlight = false;
		this.#probeWaiters.shift()?.();
	}

	/**
	 * Spawns a streaming turn subprocess with piped stdin/stdout/stderr.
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
	): Promise<CliSpawnedProcess> {
		const priority = options.priority ?? "interactive";
		const queueTimeoutMs = options.queueTimeoutMs ?? DEFAULT_TURN_QUEUE_TIMEOUT_MS;
		const backgroundTurn = priority === "background";
		await this.#acquireSlot(priority, queueTimeoutMs, "turn", options.signal, backgroundTurn);
		if (this.#stopped) {
			this.#releaseSlot(backgroundTurn);
			throw new GjcCliUnavailableError(`${this.engine} client stopped`, "turn");
		}
		if (options.signal?.aborted) {
			this.#releaseSlot(backgroundTurn);
			throw new CliTurnCancelledError(this.engine);
		}
		let child: CliSpawnedProcess;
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
			this.#releaseSlot(backgroundTurn);
			throw error;
		}
		this.#track(child, () => this.#releaseSlot(backgroundTurn));
		return child;
	}

	#track(child: CliSpawnedProcess, onExit?: () => void): void {
		this.#children.add(child);
		const finish = (): void => {
			this.#children.delete(child);
			onExit?.();
		};
		void child.exited.then(finish, finish);
	}

	/**
	 * Background turns hold a slot for their whole run, so they may use at most
	 * half of the pool; short background commands only queue behind interactive work.
	 */
	#backgroundTurnsFull(): boolean {
		return this.#backgroundTurns >= Math.ceil(this.#maxPoolSize / 2);
	}

	#hasCapacity(backgroundTurn: boolean): boolean {
		return this.#inflight < this.#maxPoolSize && !(backgroundTurn && this.#backgroundTurnsFull());
	}

	/** True when retiring an idle resident worker would admit this caller next. */
	#canReclaimFor(backgroundTurn: boolean): boolean {
		if (this.#stopped || !this.#reclaimIdleSlot) return false;
		// An idle background resident still holds its share, so retiring one admits this turn.
		if (backgroundTurn && this.#backgroundTurnsFull()) return !this.#queue.some((entry) => entry.backgroundTurn);
		if (this.#inflight < this.#maxPoolSize) return false;
		return this.#queue.every((entry) => entry.backgroundTurn && this.#backgroundTurnsFull());
	}

	#takeSlot(backgroundTurn: boolean): void {
		this.#inflight += 1;
		if (backgroundTurn) this.#backgroundTurns += 1;
	}

	async #acquireSlot(
		priority: "interactive" | "background",
		queueTimeoutMs: number,
		subcommand: string,
		signal?: AbortSignal,
		backgroundTurn = false,
	): Promise<void> {
		if (this.#stopped) {
			throw new GjcCliUnavailableError(`${this.engine} client stopped`, subcommand);
		}
		if (signal?.aborted) throw new CliTurnCancelledError(this.engine);
		while (this.#canReclaimFor(backgroundTurn)) {
			if (signal?.aborted) throw new CliTurnCancelledError(this.engine);
			const reclaimer = this.#reclaimIdleSlot;
			if (!reclaimer) break;
			const backgroundOnly = backgroundTurn && this.#backgroundTurnsFull();
			const current = this.#reclaiming;
			if (current && current.backgroundOnly !== backgroundOnly) {
				// It looks at other residents, so its answer says nothing about this caller's.
				await current.attempt.catch(() => undefined);
				continue;
			}
			let attempt = current?.attempt;
			if (attempt === undefined) {
				attempt = reclaimer(backgroundOnly).finally(() => {
					if (this.#reclaiming?.attempt === attempt) this.#reclaiming = undefined;
				});
				this.#reclaiming = { backgroundOnly, attempt };
			}
			let reclaimed = false;
			try {
				reclaimed = await attempt;
			} catch (error) {
				this.#log(
					`${this.engine} idle slot reclamation failed: ${sanitizeDiagnostic(error instanceof Error ? error.message : String(error))}`,
				);
			}
			if (!reclaimed) break;
		}
		if (this.#stopped) {
			throw new GjcCliUnavailableError(`${this.engine} client stopped`, subcommand);
		}
		if (signal?.aborted) throw new CliTurnCancelledError(this.engine);
		if (this.#hasCapacity(backgroundTurn)) {
			this.#takeSlot(backgroundTurn);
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
				rejectWait(new CliTurnCancelledError(this.engine));
			};
			const entry = {
				priority,
				backgroundTurn,
				resolve: () => {
					if (!settle()) return;
					this.#takeSlot(backgroundTurn);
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

	#releaseSlot(backgroundTurn = false): void {
		this.#inflight = Math.max(0, this.#inflight - 1);
		if (backgroundTurn) this.#backgroundTurns = Math.max(0, this.#backgroundTurns - 1);
		this.#drainQueue();
	}

	#drainQueue(): void {
		while (!this.#stopped) {
			const index = this.#queue.findIndex((entry) => this.#hasCapacity(entry.backgroundTurn));
			if (index < 0) return;
			const [next] = this.#queue.splice(index, 1);
			next?.resolve();
		}
	}

	async #observe(epoch: number): Promise<boolean> {
		if (epoch !== this.#epoch || this.#stopped) return false;
		try {
			const status = await this.probeServerStatus();
			if (epoch !== this.#epoch || this.#stopped) return false;
			if (!status.active) {
				this.#noteUnavailable(
					this.#adapter.probeServer ? `${this.engine}_server_inactive` : `${this.engine}_executable_unavailable`,
				);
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
							`${this.engine} generation listener failed: ${sanitizeDiagnostic(error instanceof Error ? error.message : String(error))}`,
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
			this.#options.onLiveOutageExceeded?.(`${this.engine} server unreachable for ${Math.floor(elapsed / 1000)}s`);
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
