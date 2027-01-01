import { randomUUID } from "node:crypto";
import { constants } from "node:fs";
import { access, mkdir, readFile, readlink, realpath, rename, stat, writeFile } from "node:fs/promises";
import { homedir } from "node:os";
import { basename, dirname, isAbsolute, join } from "node:path";
import { performance } from "node:perf_hooks";
import {
	acquireLease,
	formatBrokerCredentialWarning,
	homeLayout,
	type Lease,
	LeaseHeldError,
	type LeaseName,
	leaseHeld,
	readLeaseOwner,
} from "@gajae-gateway/home";
import { type CycleGateObservation, ProtocolError } from "@gajae-gateway/protocol";
import { GajaewayClient } from "@gajae-gateway/sdk";

import { flipGjcPin } from "./gjc-install";
import { assertTrustedProjectEnvironment, projectDotenvSuppliesEnvironmentValue } from "./project-dotenv";
import {
	adapterConfigPath,
	BROKER_UNIT,
	currentPlatform,
	launchAgentBootstrapCommand,
	launchAgentPlistPath,
	readServiceEngineConfig,
	removeStaleServices,
	restartOrder,
	restartStackCommands,
	retireBrokerService,
	type ServicePlatform,
	serviceSpecs,
	systemdUnitDir,
	systemdUnitName,
	systemdUnitPath,
} from "./services";
import { readPinnedGjcVersion } from "./update";

/**
 * `gajaeway ops restart-stack` (issue #54).
 *
 * The sequence runs in a detached supervisor (its own session, so the caller's
 * process group and the service manager's job kill do not reach it). Before
 * restarting any service, the supervisor asks the live gateway to hold new
 * persona dispatches and waits for accepted turns to finish delivery. It then
 * verifies every service against its deployed binary and records a receipt
 * under `$GAJAEWAY_HOME` that the next turn reads with `--status`.
 */

export type RestartStepResult = "pending" | "ok" | "stale" | "failed" | "skipped";
export type RestartState = "queued" | "running" | "ok" | "stale" | "failed" | "indeterminate";

export interface RestartDrainLease {
	readonly superseded: AbortSignal;
	assertActive(): Promise<void>;
	/** Re-check terminal delivery acknowledgements without broker-dependent actor drain. */
	assertTerminalDeliveries?(): Promise<void>;
	cancel(): Promise<void>;
	close(): Promise<void>;
}

export type RestartTrigger = "update" | "manual";

/** Active gate attribution reported by the post-restart ops.cycle check. */
export interface RestartBlockedGate {
	readonly gate: string;
	/** First-observed active timestamp, from persisted gate observations when available. */
	readonly observedSince: string;
	/** Elapsed milliseconds from observedSince; sampled age, not proven continuous downtime. */
	readonly elapsedMs: number;
	readonly basis: "sampled" | "first-seen-during-check";
}

export type RestartCycleOutcome = "healthy" | "settled" | "blocked";

/** Result of the bounded post-restart ops.cycle gate check. */
export interface RestartCycleVerification {
	readonly outcome: RestartCycleOutcome;
	readonly waitedMs: number;
	readonly polls: number;
	readonly initiallyBlocked: readonly RestartBlockedGate[];
	readonly blocked: readonly RestartBlockedGate[];
	readonly error?: string;
}

/** Minimal gate projection consumed from ops.cycle (newer gateways include observations). */
export interface CycleGateSnapshot {
	readonly phase?: string;
	readonly gates: readonly string[];
	readonly gateObservations?: readonly CycleGateObservation[];
	readonly generatedAt?: string;
}

export type CycleGateProbe = (socketPath: string) => Promise<CycleGateSnapshot>;

export interface WaitForCycleGatesOptions {
	readonly probe: CycleGateProbe;
	readonly socketPath: string;
	readonly settleMs: number;
	readonly pollMs: number;
	/** Wall-clock ms used for gate attribution timestamps and first-seen ages. */
	readonly now?: () => number;
	/** Monotonic ms used for the settle deadline, remaining time, and waitedMs. */
	readonly monotonicNow?: () => number;
	readonly sleep?: (ms: number) => Promise<void>;
}

export interface RestartStep {
	readonly label: string;
	/** The final service-manager command; update broker receipts separately record agent sync. */
	command?: readonly string[];
	exitStatus?: number;
	result: RestartStepResult;
	pid?: number;
	processStartedAt?: string;
	binary?: string;
	binaryModifiedAt?: string;
	agentSync?: {
		readonly command: readonly string[];
		readonly exitStatus: number;
		readonly error?: string;
		/** Operator reauthentication notice when rotating OAuth providers were filtered during migration. */
		readonly credentialNotice?: string;
	};
	detail?: string;
	/** Broker recovery state: recovered (stop + restore succeeded), recovery_required (restore failed or not attempted), or not_attempted (conditions not met). */
	brokerRecoveryState?: "recovered" | "recovery_required" | "not_attempted";
	/** Reason for recovery state, if recovery_required or not_attempted. */
	brokerRecoveryReason?: string;
}

export interface RestartReceipt {
	readonly id: string;
	readonly trigger: RestartTrigger;
	state: RestartState;
	/** A live Gateway accepted this drain and must remain fenced across its own restart. */
	drainPrepared?: boolean;
	/** The replacement gateway holds an inherited drain that has not yet been cancelled; startup and recovery honor this even when state is failed. */
	drainReleasePending?: boolean;
	/** The supervisor confirmed cancellation of this restart drain; startup must not inherit it even while the sequence is still running. */
	drainReleased?: boolean;
	readonly platform: ServicePlatform;
	readonly requestedAt: string;
	supervisorPid?: number;
	finishedAt?: string;
	/** Explicit installed bin directory passed by the launcher and trusted by its worker. */
	binDir?: string;
	/** Explicit launchd directory passed by the launcher and trusted by its worker. */
	launchAgentsDir?: string;
	/** Explicit gjc version to pin passed by the launcher and trusted by its worker. */
	gjcVersionToPinAfterBrokerRestart?: string;
	/** Why the sequence never ran, e.g. the supervisor could not be started. */
	detail?: string;
	/** Warning for a safe, narrowly-scoped transition from a pre-drain gateway release. */
	warning?: string;
	/** Post-restart ops.cycle gate verification and settle outcome. */
	cycle?: RestartCycleVerification;
	readonly steps: RestartStep[];
}

/** The main PID reported by the service manager. */
export interface ServiceProcess {
	readonly pid: number;
}

export interface CommandRunnerOptions {
	readonly allowFailure?: boolean;
	readonly signal?: AbortSignal;
}
export type CommandRunner = (
	command: readonly string[],
	options?: CommandRunnerOptions,
) => number | PromiseLike<number>;
export type ServiceProbe = (label: string) => Promise<ServiceProcess | undefined>;
export type IsServiceInstalled = (label: string) => Promise<boolean>;

interface RestartDrainOptions {
	readonly mode?: "prepare" | "reattach";
	onIndeterminate?: () => Promise<void>;
	onSocketUnavailable?: (code: string) => void;
}

/** The trigger is explicit so only update receipts synchronize provisioned agent state. */
export interface RunRestartOptions {
	readonly home: string;
	readonly id: string;
	/** Gateway socket override passed through the detached supervisor. */
	readonly gatewaySocketPath?: string;
	/** For update trigger, the new gjc version to pin after broker restart succeeds. */
	readonly gjcVersionToPinAfterBrokerRestart?: string;
	/** Test seam for the gateway's durable persona-turn drain. */
	readonly prepareRestartDrain?: (
		socketPath: string,
		restartId: string,
		trigger: RestartTrigger,
		options?: RestartDrainOptions,
	) => Promise<RestartDrainLease | undefined>;
	readonly trigger?: RestartTrigger;
	readonly platform?: ServicePlatform;
	readonly uid?: number;
	readonly runner?: CommandRunner;
	/** Maximum time a service command may keep the restart drain before it is cancelled. */
	readonly commandTimeoutMs?: number;
	readonly probe?: ServiceProbe;
	/** Checks if a service is installed; if not provided, defaults to checking the service manager's files. */
	readonly isServiceInstalled?: IsServiceInstalled;
	/** Epoch ms modification time of a deployed binary. */
	readonly binaryModifiedAt?: (path: string) => Promise<number>;
	readonly now?: () => number;
	/** Test seam for the monotonic cycle settle clock; defaults to performance.now(). */
	readonly monotonicNow?: () => number;
	readonly sleep?: (ms: number) => Promise<void>;
	/** How long one service may take to come back verified; covers the gateway's ordered shutdown. */
	readonly verifyTimeoutMs?: number;
	readonly pollMs?: number;
	/** Environment variables; used to determine systemd unit dir on linux. Defaults to process.env. */
	readonly env?: NodeJS.ProcessEnv;
	/** LaunchAgents directory on darwin. Defaults to ~/Library/LaunchAgents. */
	readonly launchAgentsDir?: string;
	readonly binDir?: string;
	readonly unitDir?: string;
	/**
	 * Bounded post-restart settle window (ms) for ops.cycle gates after all
	 * services verify. Defaults to RESTART_CYCLE_SETTLE_DEFAULT_MS (90s); the
	 * environment variable GAJAEWAY_RESTART_CYCLE_SETTLE_MS overrides it
	 * (0..300000). Expiry with blocked gates fails the receipt; gates are never hidden.
	 */
	readonly cycleSettleMs?: number;
	/** Poll interval (ms) for the post-restart cycle gate check; defaults to 1000ms. */
	readonly cyclePollMs?: number;
	/** Test seam for the post-restart ops.cycle gate probe. */
	readonly cycleProbe?: CycleGateProbe;
}

const RECEIPT_FILE = "restart-stack.json";

type RestartEnvironmentSelector = "GAJAEWAY_BIN_DIR" | "GAJAEWAY_LAUNCH_AGENTS_DIR" | "GAJAEWAY_GJC_VERSION_TO_PIN";

/** Reject a project-dotenv restart selector unless the caller supplied it explicitly. */
function assertTrustedRestartEnvironment(
	key: RestartEnvironmentSelector,
	env: NodeJS.ProcessEnv,
	explicitValue: string | undefined,
): void {
	if (explicitValue !== undefined) return;
	if (env[key] === undefined) return;
	assertTrustedProjectEnvironment([key], env);
}

function restartRetryInstruction(trigger: RestartTrigger): string {
	return trigger === "update"
		? "run 'gajaeway update --force' from a clean service directory to retry"
		: "run 'gajaeway ops restart-stack' from a clean service directory to retry";
}

/**
 * A worker rejected its launch selectors before starting the restart transition.
 * Preserve an observable terminal receipt instead of leaving it queued forever
 * (which also blocks services repair and cannot be cleared by --recover).
 */
async function failRejectedQueuedReceipt(options: {
	readonly home: string;
	readonly id: string;
	readonly trigger?: RestartTrigger;
	readonly now: () => number;
	readonly error: unknown;
}): Promise<Error> {
	const message = options.error instanceof Error ? options.error.message : String(options.error);
	let retry = restartRetryInstruction(options.trigger ?? "manual");
	let lease: Lease | undefined;
	try {
		const pending = await readRestartReceipt(options.home);
		if (pending?.id === options.id && pending.state === "queued") {
			retry = restartRetryInstruction(pending.trigger);
			try {
				lease = await acquireLease(options.home, "update");
			} catch (leaseError) {
				console.error(
					`failed to acquire update lease while rejecting restart receipt id=${options.id}: ${
						leaseError instanceof Error ? leaseError.message : String(leaseError)
					}`,
				);
			}
			const queued = await readRestartReceipt(options.home);
			if (queued?.id === options.id && queued.state === "queued") {
				queued.state = "failed";
				queued.finishedAt = new Date(options.now()).toISOString();
				queued.detail = `restart worker rejected launch selectors: ${message}; ${retry}`;
				for (const step of queued.steps) step.result = "skipped";
				await writeReceipt(options.home, queued);
			}
		}
	} catch (reconcileError) {
		console.error(
			`failed to reconcile rejected queued restart receipt id=${options.id}: ${
				reconcileError instanceof Error ? reconcileError.message : String(reconcileError)
			}`,
		);
	} finally {
		try {
			await lease?.release();
		} catch (releaseError) {
			console.error(
				`failed to release update lease after rejecting restart receipt id=${options.id}: ${
					releaseError instanceof Error ? releaseError.message : String(releaseError)
				}`,
			);
		}
	}
	return new Error(`restart-stack ${options.id} rejected launch selectors: ${message}; ${retry}`, {
		cause: options.error,
	});
}
const VERIFY_TIMEOUT_MS = 90_000;
/**
 * Bounded post-restart ops.cycle gate settle window. The supervisor polls the
 * gateway projection after the stack verifies and still fails when gates
 * remain blocked at expiry, naming each gate with its observed age.
 */
export const RESTART_CYCLE_SETTLE_DEFAULT_MS = 90_000;
export const RESTART_CYCLE_SETTLE_MAX_MS = 300_000;
export const RESTART_CYCLE_SETTLE_ENV = "GAJAEWAY_RESTART_CYCLE_SETTLE_MS";
export const RESTART_CYCLE_POLL_DEFAULT_MS = 1_000;
const POLL_MS = 1_000;
const RESTART_DRAIN_WAIT_MS = 120_000;
const RESTART_DRAIN_REQUEST_TIMEOUT_MS = RESTART_DRAIN_WAIT_MS + 15_000;
const SERVICE_COMMAND_TIMEOUT_MS = 180_000;
const SERVICE_COMMAND_KILL_GRACE_MS = 2_000;
const SYSTEMD_JOB_PROBE_TIMEOUT_MS = 5_000;
const SYSTEMD_JOB_SETTLE_TIMEOUT_MS = 60_000;
const SYSTEMD_JOB_POLL_MS = 250;

class RestartOperationIndeterminateError extends Error {
	constructor(message: string) {
		super(message);
		this.name = "RestartOperationIndeterminateError";
	}
}

class CommandTimedOutError extends Error {
	constructor(command: readonly string[]) {
		super(`command timed out: ${command.join(" ")}`);
		this.name = "CommandTimedOutError";
	}
}

class CommandUnsettledError extends Error {
	constructor(command: readonly string[]) {
		super(`command did not exit after SIGKILL: ${command.join(" ")}`);
		this.name = "CommandUnsettledError";
	}
}

class RestartDrainRejectedError extends Error {
	constructor(message: string) {
		super(message);
		this.name = "RestartDrainRejectedError";
	}
}

export function restartReceiptPath(home: string): string {
	return join(home, RECEIPT_FILE);
}

export async function readRestartReceipt(home: string): Promise<RestartReceipt | undefined> {
	let raw: string;
	try {
		raw = await readFile(restartReceiptPath(home), "utf8");
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
		throw error;
	}
	return JSON.parse(raw) as RestartReceipt;
}

function parseEnvCycleSettleMs(raw: string | undefined): number | undefined {
	if (raw === undefined) return undefined;
	const trimmed = raw.trim();
	if (!/^\d+$/.test(trimmed)) return undefined;
	const value = Number(trimmed);
	if (!Number.isSafeInteger(value)) return undefined;
	return Math.min(value, RESTART_CYCLE_SETTLE_MAX_MS);
}

function configuredCycleSettleMs(options: RunRestartOptions): number {
	if (options.cycleSettleMs !== undefined && Number.isFinite(options.cycleSettleMs))
		return Math.min(Math.max(0, Math.floor(options.cycleSettleMs)), RESTART_CYCLE_SETTLE_MAX_MS);
	const env = options.env ?? process.env;
	return parseEnvCycleSettleMs(env[RESTART_CYCLE_SETTLE_ENV]) ?? RESTART_CYCLE_SETTLE_DEFAULT_MS;
}

function configuredCyclePollMs(options: RunRestartOptions): number {
	const raw = options.cyclePollMs;
	if (raw === undefined || !Number.isFinite(raw)) return RESTART_CYCLE_POLL_DEFAULT_MS;
	return Math.max(1, Math.floor(raw));
}

async function defaultCycleGateProbe(socketPath: string): Promise<CycleGateSnapshot> {
	const client = await GajaewayClient.connectSocket(socketPath, {
		clientName: "gajaeway-restart-healthcheck",
		negotiationTimeoutMs: 5_000,
		requestTimeoutMs: 5_000,
	});
	try {
		// Explicit parameters keep the probe a paged snapshot instead of a
		// parameterless legacy request that fails above the default session page.
		return await client.opsCycle({});
	} finally {
		await client.close();
	}
}

function blockedGateReports(
	snapshot: CycleGateSnapshot,
	nowMs: number,
	firstSeen: Map<string, string>,
): RestartBlockedGate[] {
	const observations = new Map<string, CycleGateObservation>();
	for (const observation of snapshot.gateObservations ?? []) observations.set(observation.gate, observation);
	return snapshot.gates.map((gate) => {
		const observation = observations.get(gate);
		if (observation !== undefined) {
			return {
				gate,
				observedSince: observation.observedSince,
				elapsedMs: Math.max(0, Math.round(observation.sampledAgeMs)),
				basis: "sampled",
			};
		}
		let observedSince = firstSeen.get(gate);
		if (observedSince === undefined) {
			observedSince = snapshot.generatedAt ?? new Date(nowMs).toISOString();
			firstSeen.set(gate, observedSince);
		}
		const sinceMs = Date.parse(observedSince);
		return {
			gate,
			observedSince,
			elapsedMs: Number.isFinite(sinceMs) ? Math.max(0, nowMs - sinceMs) : 0,
			basis: "first-seen-during-check",
		};
	});
}

/**
 * Polls ops.cycle gates for a bounded settle window. A blocked first read is
 * never reported healthy: it waits for gates to clear, then distinguishes a
 * delayed clear (`settled`) from a healthy first read, and otherwise fails
 * with each still-blocked gate's first-observed timestamp and elapsed age.
 */
export async function waitForCycleGates(options: WaitForCycleGatesOptions): Promise<RestartCycleVerification> {
	const now = options.now ?? Date.now;
	const monotonicNow = options.monotonicNow ?? (() => performance.now());
	const sleep = options.sleep ?? ((ms: number) => Bun.sleep(ms));
	const settleMs = Math.max(0, Math.floor(options.settleMs));
	const pollMs = Math.max(1, Math.floor(options.pollMs));
	const startedAt = monotonicNow();
	const deadline = startedAt + settleMs;
	const firstSeen = new Map<string, string>();
	let polls = 0;
	let initiallyBlocked: RestartBlockedGate[] = [];
	let lastBlocked: RestartBlockedGate[] = [];
	let sawBlocked = false;
	let lastError: string | undefined;
	for (;;) {
		polls++;
		try {
			const snapshot = await options.probe(options.socketPath);
			lastError = undefined;
			if (snapshot.gates.length === 0) {
				return {
					outcome: sawBlocked ? "settled" : "healthy",
					waitedMs: Math.max(0, monotonicNow() - startedAt),
					polls,
					initiallyBlocked,
					blocked: [],
				};
			}
			sawBlocked = true;
			const blocked = blockedGateReports(snapshot, now(), firstSeen);
			if (initiallyBlocked.length === 0) initiallyBlocked = blocked;
			lastBlocked = blocked;
		} catch (error) {
			lastError = error instanceof Error ? error.message : String(error);
		}
		const remaining = deadline - monotonicNow();
		if (remaining <= 0) break;
		await sleep(Math.min(pollMs, remaining));
	}
	return {
		outcome: "blocked",
		waitedMs: Math.max(0, monotonicNow() - startedAt),
		polls,
		initiallyBlocked,
		blocked: lastBlocked,
		...(lastError === undefined ? {} : { error: lastError }),
	};
}

function formatBlockedGateList(gates: readonly RestartBlockedGate[]): string {
	return gates
		.map((gate) => `${gate.gate} (observedSince=${gate.observedSince} elapsedMs=${gate.elapsedMs} basis=${gate.basis})`)
		.join("; ");
}

/** Failure detail naming each still-blocked gate with its observed age. */
export function describeBlockedRestartCycle(cycle: RestartCycleVerification): string {
	const suffix = cycle.error === undefined ? "" : `; last probe error: ${cycle.error}`;
	if (cycle.blocked.length > 0)
		return `ops cycle gates still blocked after ${cycle.waitedMs}ms: ${formatBlockedGateList(cycle.blocked)}${suffix}`;
	return `ops cycle health check failed after ${cycle.waitedMs}ms: ${cycle.error ?? "no cycle snapshot observed"}`;
}

async function writeReceipt(home: string, receipt: RestartReceipt): Promise<void> {
	await mkdir(home, { recursive: true });
	const path = restartReceiptPath(home);
	const temporary = `${path}.${process.pid}.tmp`;
	await writeFile(temporary, `${JSON.stringify(receipt, null, 2)}\n`, { mode: 0o600 });
	await rename(temporary, path);
}

function markDrainReleasePending(receipt: RestartReceipt, gatewayRestarted: boolean): void {
	if (gatewayRestarted && receipt.drainPrepared === true && (receipt.state === "failed" || receipt.state === "stale"))
		receipt.drainReleasePending = true;
}

interface TrustedRestartLaunchFields {
	readonly binDir?: string;
	readonly launchAgentsDir?: string;
	readonly gjcVersionToPinAfterBrokerRestart?: string;
}

function newReceipt(
	id: string,
	platform: ServicePlatform,
	uid: number | undefined,
	now: number,
	trigger: "update" | "manual",
	skipBrokerUnit = false,
	trusted: TrustedRestartLaunchFields = {},
): RestartReceipt {
	const commands = restartStackCommands(platform, uid, { skipBrokerUnit });
	return {
		id,
		trigger,
		state: "queued",
		drainPrepared: false,
		...(trusted.binDir === undefined ? {} : { binDir: trusted.binDir }),
		...(trusted.launchAgentsDir === undefined ? {} : { launchAgentsDir: trusted.launchAgentsDir }),
		...(trusted.gjcVersionToPinAfterBrokerRestart === undefined
			? {}
			: { gjcVersionToPinAfterBrokerRestart: trusted.gjcVersionToPinAfterBrokerRestart }),
		platform,
		requestedAt: new Date(now).toISOString(),
		steps: restartOrder(platform, { skipBrokerUnit }).map((spec, index) => ({
			label: spec.label,
			...(platform === "darwin"
				? { command: commands[index] }
				: spec.id === "broker"
					? { command: commands[0] }
					: spec.id === "gateway"
						? { command: commands[skipBrokerUnit ? 0 : 1] }
						: {}),
			result: "pending",
		})),
	};
}

async function waitForChildExit(
	child: Bun.Subprocess,
	command: readonly string[],
	signal?: AbortSignal,
): Promise<number> {
	if (signal === undefined) return await child.exited;
	let abortResolve!: () => void;
	const aborted = new Promise<void>((resolve) => (abortResolve = resolve));
	const onAbort = () => abortResolve();
	if (signal.aborted) onAbort();
	else signal.addEventListener("abort", onAbort, { once: true });
	try {
		const first = await Promise.race([
			child.exited.then((status) => ({ status })),
			aborted.then(() => ({ aborted: true as const })),
		]);
		if ("status" in first) return first.status;
		child.kill("SIGTERM");
		let status = await Promise.race([child.exited, Bun.sleep(SERVICE_COMMAND_KILL_GRACE_MS).then(() => undefined)]);
		if (status === undefined) {
			child.kill("SIGKILL");
			status = await Promise.race([child.exited, Bun.sleep(SERVICE_COMMAND_KILL_GRACE_MS).then(() => undefined)]);
		}
		if (status === undefined) throw new CommandUnsettledError(command);
		throw new CommandTimedOutError(command);
	} finally {
		signal.removeEventListener("abort", onAbort);
	}
}

async function defaultCommandRunner(command: readonly string[], options?: CommandRunnerOptions): Promise<number> {
	const child = Bun.spawn([...command], {
		stdin: "ignore",
		stdout: "ignore",
		stderr: "ignore",
		env: { ...process.env },
	});
	return await waitForChildExit(child, command, options?.signal);
}

async function capture(
	command: readonly string[],
	timeoutMs = SYSTEMD_JOB_PROBE_TIMEOUT_MS,
): Promise<string | undefined> {
	const child = Bun.spawn([...command], {
		stdin: "ignore",
		stdout: "pipe",
		stderr: "ignore",
		env: { ...process.env, LC_ALL: "C" },
	});
	const controller = new AbortController();
	const timeout = setTimeout(() => controller.abort(), timeoutMs);
	const output = new Response(child.stdout).text().catch(() => undefined);
	try {
		const status = await waitForChildExit(child, command, controller.signal);
		const text = await output;
		return status === 0 ? text : undefined;
	} catch {
		return undefined;
	} finally {
		clearTimeout(timeout);
	}
}

interface SystemdJob {
	readonly id: number;
	readonly unit: string;
}

export function parseSystemdJobs(output: string): SystemdJob[] {
	const jobs: SystemdJob[] = [];
	for (const line of output.split(/\r?\n/)) {
		const match = line.match(/^\s*(\d+)\s+(\S+)(?:\s+\S+\s+\S+)?\s*$/);
		if (!match) continue;
		const id = Number(match[1]);
		if (Number.isSafeInteger(id)) jobs.push({ id, unit: match[2] as string });
	}
	return jobs;
}

function isSystemdServiceOperation(command: readonly string[]): boolean {
	if (command[0] !== "systemctl" || !command.includes("--user")) return false;
	const verb = command.find((part) => ["start", "stop", "restart", "try-restart", "reload", "disable"].includes(part));
	if (verb === undefined) return false;
	return command.some((part) => part.endsWith(".service")) && (verb !== "disable" || command.includes("--now"));
}

async function timedSystemdCommand(command: readonly string[], timeoutMs: number): Promise<number | undefined> {
	const controller = new AbortController();
	const timeout = setTimeout(() => controller.abort(), timeoutMs);
	try {
		return await defaultCommandRunner(command, { signal: controller.signal });
	} catch {
		return undefined;
	} finally {
		clearTimeout(timeout);
	}
}

async function systemdJobs(): Promise<SystemdJob[] | undefined> {
	const output = await capture(["systemctl", "--user", "list-jobs", "--no-legend", "--no-pager"]);
	return output === undefined ? undefined : parseSystemdJobs(output);
}

async function waitForSystemdServiceJobs(command: readonly string[]): Promise<boolean> {
	const targets = new Set(command.filter((part) => part.endsWith(".service")));
	const relevant = (job: SystemdJob) => targets.has(job.unit) || job.unit.startsWith("gajaeway-");
	const deadline = Date.now() + SYSTEMD_JOB_SETTLE_TIMEOUT_MS;
	let cancelRequested = false;
	for (;;) {
		const jobs = await systemdJobs();
		if (jobs === undefined) return false;
		const pending = jobs.filter(relevant);
		if (pending.length === 0) return true;
		if (!cancelRequested) {
			cancelRequested = true;
			await timedSystemdCommand(
				["systemctl", "--user", "cancel", ...pending.map((job) => String(job.id))],
				SYSTEMD_JOB_PROBE_TIMEOUT_MS,
			);
		}
		if (Date.now() >= deadline) return false;
		await Bun.sleep(SYSTEMD_JOB_POLL_MS);
	}
}

/** Reads the current main PID directly from launchd or systemd. */
export function defaultServiceProbe(platform: ServicePlatform, uid = process.getuid?.() ?? 0): ServiceProbe {
	return async (label) => {
		const spec = serviceSpecs().find((candidate) => candidate.label === label);
		if (spec === undefined) throw new Error(`unknown service label: ${label}`);
		const shown =
			platform === "darwin"
				? await capture(["launchctl", "print", `gui/${uid}/${label}`])
				: await capture(["systemctl", "--user", "show", "-p", "MainPID", "--value", systemdUnitName(spec)]);
		const rawPid = platform === "darwin" ? shown?.match(/^\s*pid = (\d+);?\s*$/m)?.[1] : shown?.trim();
		const pid = rawPid === undefined ? undefined : Number(rawPid);
		if (pid === undefined || !Number.isSafeInteger(pid) || pid <= 0) return undefined;
		return { pid };
	};
}

async function defaultBinaryModifiedAt(path: string): Promise<number> {
	return (await stat(path)).mtimeMs;
}

async function prepareGatewayRestartDrain(
	socketPath: string,
	restartId: string,
	_trigger: RestartTrigger,
	options?: RestartDrainOptions,
): Promise<RestartDrainLease | undefined> {
	let client: GajaewayClient;
	try {
		client = await GajaewayClient.connectSocket(socketPath, {
			clientName: "gajaeway-restart-stack",
			requestTimeoutMs: RESTART_DRAIN_REQUEST_TIMEOUT_MS,
		});
	} catch (error) {
		const code = error instanceof Error ? (error as NodeJS.ErrnoException).code : undefined;
		if (code === "ENOENT" || code === "ECONNREFUSED" || code === "ENOTSOCK") {
			options?.onSocketUnavailable?.(code);
			return undefined;
		}
		throw new Error(
			`gateway restart drain connection failed: ${error instanceof Error ? error.message : String(error)}`,
		);
	}
	const superseded = new AbortController();
	const offSuperseded = client.on("gateway.restart.superseded", (payload) => {
		const event = payload as { restartId?: unknown } | undefined;
		if (event?.restartId === restartId)
			superseded.abort(new Error("gateway restart drain was superseded by an owner restart"));
	});
	try {
		const result = await client.request<{ ready?: unknown; drained?: unknown }>("gateway.restart.prepare", {
			restartId,
			waitMs: RESTART_DRAIN_WAIT_MS,
		});
		if (result.ready !== true || result.drained !== true)
			throw new Error("gateway did not confirm restart-drain delivery readiness");
	} catch (error) {
		if (options?.mode === "reattach") {
			try {
				await options.onIndeterminate?.();
			} catch (persistError) {
				console.error(`restart drain indeterminate receipt failed id=${restartId} detail=${String(persistError)}`);
			}
		} else {
			try {
				await client.request("gateway.restart.cancel", { restartId });
			} catch {
				// The gateway may have stopped or failed after it accepted the drain;
				// closing the socket also releases an uncommitted hold.
			}
		}
		offSuperseded();
		await client.close();
		if (error instanceof ProtocolError && error.code === "unknown_verb") throw error;
		throw new Error(`gateway restart drain failed: ${error instanceof Error ? error.message : String(error)}`);
	}
	let usePrepareForTerminalDeliveries = false;
	return {
		superseded: superseded.signal,
		assertActive: async () => {
			if (superseded.signal.aborted)
				throw superseded.signal.reason instanceof Error
					? superseded.signal.reason
					: new Error("gateway restart drain was superseded");
			const result = await client.request<{ ready?: unknown; drained?: unknown }>("gateway.restart.prepare", {
				restartId,
				waitMs: RESTART_DRAIN_WAIT_MS,
			});
			if (superseded.signal.aborted)
				throw superseded.signal.reason instanceof Error
					? superseded.signal.reason
					: new Error("gateway restart drain was superseded");
			if (result.ready !== true || result.drained !== true) throw new Error("gateway restart drain ownership was lost");
		},
		assertTerminalDeliveries: async () => {
			const assertNotSuperseded = (): void => {
				if (superseded.signal.aborted)
					throw superseded.signal.reason instanceof Error
						? superseded.signal.reason
						: new Error("gateway restart drain was superseded");
			};
			assertNotSuperseded();
			if (!usePrepareForTerminalDeliveries) {
				let dedicated: { ready?: unknown } | undefined;
				try {
					dedicated = await client.request<{ ready?: unknown }>("gateway.restart.terminalDeliveries", {
						restartId,
						waitMs: RESTART_DRAIN_WAIT_MS,
					});
				} catch (error) {
					if (!(error instanceof ProtocolError && error.code === "unknown_verb")) throw error;
					// Gateways predating the dedicated RPC still enforce the same
					// terminal-delivery ACK barrier inside restart prepare once the
					// broker is restored. Re-check there instead of skipping it.
					usePrepareForTerminalDeliveries = true;
				}
				if (dedicated !== undefined) {
					assertNotSuperseded();
					if (dedicated.ready !== true) throw new Error("gateway did not confirm terminal delivery acknowledgements");
					return;
				}
			}
			assertNotSuperseded();
			const result = await client.request<{ ready?: unknown; drained?: unknown }>("gateway.restart.prepare", {
				restartId,
				waitMs: RESTART_DRAIN_WAIT_MS,
			});
			assertNotSuperseded();
			if (result.ready !== true || result.drained !== true)
				throw new Error("gateway did not confirm terminal delivery acknowledgements");
		},
		cancel: async () => {
			const result = await client.request<{ cancelled?: unknown; transferred?: unknown }>("gateway.restart.cancel", {
				restartId,
			});
			if (result.cancelled !== true)
				throw new Error(
					result.transferred === true
						? "gateway transferred the restart drain to an owner restart"
						: "gateway did not confirm restart-drain cancellation",
				);
		},
		close: async () => {
			offSuperseded();
			await client.close();
		},
	};
}

/** Checks if a service is installed by verifying the service manager's definition file exists. */
function defaultIsServiceInstalled(options: {
	readonly platform: ServicePlatform;
	readonly env: NodeJS.ProcessEnv;
	readonly launchAgentsDir?: string;
	readonly unitDir?: string;
}): IsServiceInstalled {
	return async (label: string) => {
		const spec = serviceSpecs().find((s) => s.label === label);
		if (spec === undefined) return false;

		if (options.platform === "darwin") {
			const userHome = options.env.HOME || homedir();
			const agentsDir = options.launchAgentsDir || join(userHome, "Library", "LaunchAgents");
			const plistPath = launchAgentPlistPath(spec, agentsDir);
			try {
				await access(plistPath);
				return true;
			} catch {
				return false;
			}
		}

		// linux
		const userHome = options.env.HOME || homedir();
		const unitDirPath = options.unitDir || systemdUnitDir(options.env, userHome);
		const unitPath = systemdUnitPath(spec, unitDirPath);
		try {
			await access(unitPath);
			return true;
		} catch {
			return false;
		}
	};
}

const SERVICE_LEASES: Partial<Record<string, LeaseName>> = {
	broker: "broker",
	gateway: "gateway",
	"adapter-discord": "adapter-discord",
	"adapter-slack": "adapter-slack",
	"adapter-telegram": "adapter-telegram",
};

function serviceStopCommand(platform: ServicePlatform, uid: number | undefined): readonly string[] {
	if (platform === "linux") return ["systemctl", "--user", "stop", BROKER_UNIT];
	const target = uid ?? process.getuid?.() ?? 0;
	return ["launchctl", "bootout", `gui/${target}/dev.gajaeway.broker`];
}

function serviceBootstrapCommand(
	options: RunRestartOptions,
	platform: ServicePlatform,
	label: string,
): readonly string[] {
	if (platform === "linux") return ["systemctl", "--user", "start", BROKER_UNIT];
	return launchAgentBootstrapCommand({
		label,
		...(options.uid === undefined ? {} : { uid: options.uid }),
		...(options.env === undefined ? {} : { env: options.env }),
		...(options.launchAgentsDir === undefined ? {} : { launchAgentsDir: options.launchAgentsDir }),
	});
}

interface BrokerProvisionManifestState {
	readonly exists: boolean;
	readonly version?: number;
	readonly genId?: string;
	readonly agentDir?: string;
	readonly source?: string;
	readonly dataSource?: string;
	readonly filteredProviders?: readonly string[];
	readonly filteredProvidersNotified?: boolean;
}

async function readBrokerProvisionManifestState(path: string): Promise<BrokerProvisionManifestState> {
	let raw: string;
	try {
		raw = await readFile(path, "utf8");
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ENOENT") return { exists: false };
		return { exists: true };
	}
	try {
		const parsed: unknown = JSON.parse(raw);
		if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
			const record = parsed as {
				version?: unknown;
				genId?: unknown;
				agentDir?: unknown;
				source?: unknown;
				dataSource?: unknown;
				filteredProviders?: unknown;
				filteredProvidersNotified?: unknown;
			};
			const filteredProviders = Array.isArray(record.filteredProviders)
				? record.filteredProviders.filter(
						(provider): provider is string => typeof provider === "string" && provider.length > 0,
					)
				: undefined;
			return {
				exists: true,
				...(typeof record.version === "number" ? { version: record.version } : {}),
				...(typeof record.genId === "string" && record.genId.length > 0 ? { genId: record.genId } : {}),
				...(typeof record.agentDir === "string" && record.agentDir.length > 0 ? { agentDir: record.agentDir } : {}),
				...(typeof record.source === "string" && record.source.length > 0 ? { source: record.source } : {}),
				...(typeof record.dataSource === "string" && record.dataSource.length > 0
					? { dataSource: record.dataSource }
					: {}),
				...(filteredProviders !== undefined && filteredProviders.length > 0 ? { filteredProviders } : {}),
				...(typeof record.filteredProvidersNotified === "boolean"
					? { filteredProvidersNotified: record.filteredProvidersNotified }
					: {}),
			};
		}
	} catch {
		// An unreadable manifest cannot prove a filtered version 3 database exists.
	}
	return { exists: true };
}

async function validateBrokerProvisionPaths(
	state: BrokerProvisionManifestState | undefined,
): Promise<{ readonly source: string; readonly dataSource: string } | undefined> {
	const source = state?.source;
	const dataSource = state?.dataSource;
	if (source === undefined || dataSource === undefined) return undefined;
	if (!isAbsolute(source) || !isAbsolute(dataSource)) return undefined;
	try {
		const [sourceInfo, dataSourceInfo] = await Promise.all([stat(source), stat(dataSource)]);
		if (!sourceInfo.isDirectory() || !dataSourceInfo.isDirectory()) return undefined;
	} catch {
		return undefined;
	}
	return { source, dataSource };
}
/**
 * Runs the ordered restart, verifying each service before the next command,
 * and persists the receipt after every transition. The first service that is
 * stale or missing aborts the remainder.
 */
export async function runRestartStack(options: RunRestartOptions): Promise<RestartReceipt> {
	const queuedReceipt = await readRestartReceipt(options.home);
	const matchingQueuedReceipt =
		queuedReceipt?.id === options.id && queuedReceipt.state === "queued" ? queuedReceipt : undefined;
	const env = options.env ?? process.env;
	let trustedBinDir = options.binDir ?? matchingQueuedReceipt?.binDir;
	const trustedLaunchAgentsDir = options.launchAgentsDir ?? matchingQueuedReceipt?.launchAgentsDir;
	let trustedGjcVersion =
		options.gjcVersionToPinAfterBrokerRestart ?? matchingQueuedReceipt?.gjcVersionToPinAfterBrokerRestart;
	let trusted: TrustedRestartLaunchFields;
	try {
		// Receipts written before launch selectors were persisted have no binDir. The
		// base updater always forwarded its resolved binDir (and, for gjc engines, the
		// trusted release pin) through the worker environment, overriding any project
		// dotenv value; it never forwarded a launchAgentsDir selector. Accept those
		// values only when they provably differ from every project dotenv declaration.
		const legacyUpdateReceipt =
			matchingQueuedReceipt?.trigger === "update" && matchingQueuedReceipt.binDir === undefined;
		if (
			legacyUpdateReceipt &&
			trustedBinDir === undefined &&
			env.GAJAEWAY_BIN_DIR !== undefined &&
			!projectDotenvSuppliesEnvironmentValue("GAJAEWAY_BIN_DIR", env)
		)
			trustedBinDir = env.GAJAEWAY_BIN_DIR;
		if (
			legacyUpdateReceipt &&
			trustedGjcVersion === undefined &&
			env.GAJAEWAY_GJC_VERSION_TO_PIN !== undefined &&
			!projectDotenvSuppliesEnvironmentValue("GAJAEWAY_GJC_VERSION_TO_PIN", env)
		)
			trustedGjcVersion = env.GAJAEWAY_GJC_VERSION_TO_PIN;
		trusted = {
			...(trustedBinDir === undefined ? {} : { binDir: trustedBinDir }),
			...(trustedLaunchAgentsDir === undefined ? {} : { launchAgentsDir: trustedLaunchAgentsDir }),
			...(trustedGjcVersion === undefined ? {} : { gjcVersionToPinAfterBrokerRestart: trustedGjcVersion }),
		};
		assertTrustedRestartEnvironment("GAJAEWAY_BIN_DIR", env, trustedBinDir);
		assertTrustedRestartEnvironment("GAJAEWAY_LAUNCH_AGENTS_DIR", env, trustedLaunchAgentsDir);
		assertTrustedRestartEnvironment("GAJAEWAY_GJC_VERSION_TO_PIN", env, trustedGjcVersion);
	} catch (error) {
		const rejection = await failRejectedQueuedReceipt({
			home: options.home,
			id: options.id,
			trigger: options.trigger,
			now: options.now ?? Date.now,
			error,
		});
		throw rejection;
	}
	const effectiveBinDir = trustedBinDir ?? env.GAJAEWAY_BIN_DIR;
	const effectiveLaunchAgentsDir = trustedLaunchAgentsDir ?? env.GAJAEWAY_LAUNCH_AGENTS_DIR;
	const effectiveGjcVersion = trustedGjcVersion ?? env.GAJAEWAY_GJC_VERSION_TO_PIN;
	const effectiveOptions: RunRestartOptions = {
		...options,
		...(effectiveBinDir === undefined ? {} : { binDir: effectiveBinDir }),
		...(effectiveLaunchAgentsDir === undefined ? {} : { launchAgentsDir: effectiveLaunchAgentsDir }),
		...(effectiveGjcVersion === undefined ? {} : { gjcVersionToPinAfterBrokerRestart: effectiveGjcVersion }),
	};
	let lease: Lease;
	try {
		lease = await acquireLease(options.home, "update");
		console.info(`lease_acquired name=update pid=${process.pid}`);
	} catch (error) {
		if (error instanceof LeaseHeldError) {
			console.error(error.message);
			try {
				const queued = await readRestartReceipt(options.home);
				if (queued?.id === options.id && queued.state === "queued") {
					queued.state = "failed";
					queued.finishedAt = new Date((options.now ?? Date.now)()).toISOString();
					queued.detail = `update lease held before restart worker could start: ${error.message}`;
					for (const step of queued.steps) step.result = "skipped";
					await writeReceipt(options.home, queued);
				}
			} catch (reconcileError) {
				console.error(
					`failed to reconcile queued restart receipt id=${options.id}: ${reconcileError instanceof Error ? reconcileError.message : String(reconcileError)}`,
				);
			}
		} else console.error(`lease_failed name=update detail=${error instanceof Error ? error.message : String(error)}`);
		throw error;
	}
	let preparedDrain: { readonly lease: RestartDrainLease; readonly receipt: RestartReceipt } | undefined;
	let receipt: RestartReceipt | undefined;
	const runContext: { cycleEligible: boolean } = { cycleEligible: false };
	try {
		receipt = await runRestartStackWithLease(
			effectiveOptions,
			(drain, preparedReceipt) => {
				preparedDrain = { lease: drain, receipt: preparedReceipt };
			},
			runContext,
			trusted,
		);
		return receipt;
	} finally {
		try {
			const completedReceipt = receipt ?? preparedDrain?.receipt;
			if (completedReceipt !== undefined) {
				await releaseRestartDrain(preparedDrain?.lease, completedReceipt, options.id, options);
				if (
					runContext.cycleEligible &&
					completedReceipt.cycle === undefined &&
					completedReceipt.state !== "indeterminate"
				) {
					// Probe only after the inherited restart drain is released so an
					// inbound row held by the fence is admitted before gate settlement.
					const cycle = await waitForCycleGates({
						probe: options.cycleProbe ?? defaultCycleGateProbe,
						socketPath:
							options.gatewaySocketPath ?? options.env?.GAJAEWAY_SOCKET_PATH ?? join(options.home, "gateway.sock"),
						settleMs: configuredCycleSettleMs(options),
						pollMs: configuredCyclePollMs(options),
						now: options.now ?? Date.now,
						monotonicNow: options.monotonicNow ?? (() => performance.now()),
						sleep: options.sleep ?? ((ms: number) => Bun.sleep(ms)),
					});
					completedReceipt.cycle = cycle;
					if (cycle.outcome === "blocked") {
						const diagnostic = describeBlockedRestartCycle(cycle);
						completedReceipt.detail =
							completedReceipt.detail === undefined ? diagnostic : `${completedReceipt.detail}; ${diagnostic}`;
						completedReceipt.state = "failed";
						completedReceipt.finishedAt = new Date((options.now ?? Date.now)()).toISOString();
					}
					await writeReceipt(options.home, completedReceipt);
				}
				if (receipt !== undefined && completedReceipt.state === "running") {
					completedReceipt.state = "ok";
					completedReceipt.finishedAt = new Date((options.now ?? Date.now)()).toISOString();
					await writeReceipt(options.home, completedReceipt);
				}
			}
		} finally {
			await lease.release();
		}
	}
}

export interface RecoverRestartStackOptions {
	readonly home: string;
	readonly gatewaySocketPath?: string;
	readonly confirmServiceManagerSettled: boolean;
}

/** Clears a persisted restart fence only after an operator confirms the manager has no work in flight. */
export async function recoverRestartStack(options: RecoverRestartStackOptions): Promise<RestartReceipt> {
	if (!options.confirmServiceManagerSettled)
		throw new Error("restart-stack recovery requires --confirm-service-manager-settled");
	const lease = await acquireLease(options.home, "update");
	try {
		const receipt = await readRestartReceipt(options.home);
		if (
			receipt === undefined ||
			(receipt.state !== "running" && receipt.state !== "indeterminate" && receipt.drainReleasePending !== true)
		)
			throw new Error("restart-stack has no interrupted, indeterminate, or pending-release drain to recover");
		if (receipt.platform === "linux") {
			const jobs = await systemdJobs();
			if (jobs === undefined) throw new Error("could not verify systemd jobs; restart drain remains held");
			const active = jobs.filter(
				(job) => job.unit.startsWith("gajaeway-") || receipt.steps.some((step) => step.command?.includes(job.unit)),
			);
			if (active.length > 0)
				throw new Error(
					`systemd still has restart-stack jobs: ${active.map((job) => `${job.id}:${job.unit}`).join(", ")}`,
				);
		}

		const socketPath = options.gatewaySocketPath ?? join(options.home, "gateway.sock");
		let client: GajaewayClient | undefined;
		try {
			client = await GajaewayClient.connectSocket(socketPath, { clientName: "gajaeway-restart-recovery" });
		} catch (error) {
			const code = error instanceof Error ? (error as NodeJS.ErrnoException).code : undefined;
			if (code !== "ENOENT" && code !== "ECONNREFUSED" && code !== "ENOTSOCK") throw error;
		}
		if (client !== undefined) {
			try {
				const result = await client.request<{ cancelled: boolean; transferred?: boolean }>("gateway.restart.cancel", {
					restartId: receipt.id,
				});
				if (!result.cancelled && !(receipt.drainReleased === true && result.transferred !== true))
					throw new Error("gateway did not confirm restart-drain cancellation");
			} finally {
				await client.close();
			}
		} else if (await leaseHeld(options.home, "gateway")) {
			throw new Error(
				"gateway lease is still held but its socket is unavailable; retry recovery when the gateway is ready or stopped",
			);
		}
		receipt.state = "failed";
		delete receipt.drainReleasePending;
		receipt.finishedAt = new Date().toISOString();
		receipt.detail = "operator recovered after confirming the service manager has no operation in flight";
		for (const step of receipt.steps)
			if (step.result === "pending") {
				step.result = "skipped";
				step.detail = "not run; restart sequence was recovered by the operator";
			}
		await writeReceipt(options.home, receipt);
		return receipt;
	} finally {
		await lease.release();
	}
}

async function runRestartStackWithLease(
	options: RunRestartOptions,
	onDrainPrepared: (drain: RestartDrainLease, receipt: RestartReceipt) => void,
	runContext: { cycleEligible: boolean },
	trusted: TrustedRestartLaunchFields,
): Promise<RestartReceipt> {
	const platform = options.platform ?? currentPlatform();
	const runner = options.runner ?? defaultCommandRunner;
	const probe = options.probe ?? defaultServiceProbe(platform, options.uid);
	const modifiedAt = options.binaryModifiedAt ?? defaultBinaryModifiedAt;
	const isInstalled =
		options.isServiceInstalled ??
		defaultIsServiceInstalled({
			platform,
			env: options.env ?? process.env,
			launchAgentsDir: options.launchAgentsDir,
			unitDir: options.unitDir,
		});
	const now = options.now ?? Date.now;
	const sleep = options.sleep ?? ((ms: number) => Bun.sleep(ms));
	const timeoutMs = options.verifyTimeoutMs ?? VERIFY_TIMEOUT_MS;
	const pollMs = options.pollMs ?? POLL_MS;
	const commandTimeoutMs = options.commandTimeoutMs ?? SERVICE_COMMAND_TIMEOUT_MS;
	const env = options.env ?? process.env;
	const engineConfig = await readServiceEngineConfig(options.home);
	const skipBrokerUnit = engineConfig.skipBrokerUnit;

	const originalPids = new Map<string, number | undefined>();
	for (const spec of restartOrder(platform, { skipBrokerUnit })) {
		if (SERVICE_LEASES[spec.id] === undefined && (await isInstalled(spec.label)))
			originalPids.set(spec.label, (await probe(spec.label))?.pid);
	}

	const existing = await readRestartReceipt(options.home);
	if (existing?.id === options.id && existing.state !== "queued")
		throw new Error(`restart-stack ${options.id}: receipt is ${existing.state}; refusing to start worker`);
	const receipt =
		existing?.id === options.id
			? existing
			: newReceipt(options.id, platform, options.uid, now(), options.trigger ?? "manual", skipBrokerUnit, trusted);
	if (existing?.id === options.id) {
		if (receipt.binDir === undefined && trusted.binDir !== undefined) receipt.binDir = trusted.binDir;
		if (receipt.launchAgentsDir === undefined && trusted.launchAgentsDir !== undefined)
			receipt.launchAgentsDir = trusted.launchAgentsDir;
		if (
			receipt.gjcVersionToPinAfterBrokerRestart === undefined &&
			trusted.gjcVersionToPinAfterBrokerRestart !== undefined
		)
			receipt.gjcVersionToPinAfterBrokerRestart = trusted.gjcVersionToPinAfterBrokerRestart;
	}
	const deployedExecutable = await realpath(process.execPath).catch(() => undefined);
	const installedBinDir =
		options.binDir ??
		env.GAJAEWAY_BIN_DIR ??
		(deployedExecutable !== undefined && basename(deployedExecutable).startsWith("gajaeway")
			? dirname(deployedExecutable)
			: undefined);
	const binDir = installedBinDir ?? dirname(process.execPath);
	receipt.state = "running";
	receipt.supervisorPid = process.pid;
	await writeReceipt(options.home, receipt);

	let restartDrain: RestartDrainLease | undefined;
	try {
		restartDrain = await (options.prepareRestartDrain ?? prepareGatewayRestartDrain)(
			options.gatewaySocketPath ?? env.GAJAEWAY_SOCKET_PATH ?? join(options.home, "gateway.sock"),
			options.id,
			receipt.trigger,
		);
	} catch (error) {
		if (receipt.trigger === "update" && error instanceof ProtocolError && error.code === "unknown_verb") {
			receipt.warning = "running gateway lacks restart draining; this update relies on durable turn recovery";
			await writeReceipt(options.home, receipt);
		} else {
			receipt.state = "failed";
			receipt.finishedAt = new Date(now()).toISOString();
			receipt.detail = `persona turn drain failed: ${error instanceof Error ? error.message : String(error)}`;
			for (const step of receipt.steps) step.result = "skipped";
			await writeReceipt(options.home, receipt);
			return receipt;
		}
	}
	if (restartDrain !== undefined) {
		receipt.drainPrepared = true;
		onDrainPrepared(restartDrain, receipt);
		await writeReceipt(options.home, receipt);
	}
	let gatewayRestarted = false;
	let skipDrainRpcAssert = false;
	const assertRestartDrain = async (): Promise<void> => {
		if (restartDrain?.superseded.aborted)
			throw restartDrain.superseded.reason instanceof Error
				? restartDrain.superseded.reason
				: new Error("gateway restart drain was superseded");
		try {
			if (restartDrain !== undefined && !gatewayRestarted && !skipDrainRpcAssert) await restartDrain.assertActive();
		} catch (error) {
			// Prepare rejects as soon as an owner is pending, before the gateway
			// sends its superseded event. Yield via cancel() without starting recovery.
			if (
				error instanceof ProtocolError &&
				error.code === "verb_failed" &&
				error.message === "restart drain is being superseded by an owner restart"
			)
				throw error;
			throw new RestartDrainRejectedError(error instanceof Error ? error.message : String(error));
		}
		if (restartDrain?.superseded.aborted)
			throw restartDrain.superseded.reason instanceof Error
				? restartDrain.superseded.reason
				: new Error("gateway restart drain was superseded");
	};
	const assertRestartTerminalDeliveries = async (): Promise<void> => {
		if (restartDrain?.superseded.aborted)
			throw restartDrain.superseded.reason instanceof Error
				? restartDrain.superseded.reason
				: new Error("gateway restart drain was superseded");
		try {
			if (restartDrain !== undefined) {
				const check = restartDrain.assertTerminalDeliveries;
				if (check === undefined)
					throw new Error("gateway restart drain does not support terminal delivery acknowledgement checks");
				await check.call(restartDrain);
			}
		} catch (error) {
			if (
				error instanceof ProtocolError &&
				error.code === "verb_failed" &&
				error.message === "restart drain is being superseded by an owner restart"
			)
				throw error;
			throw new RestartDrainRejectedError(error instanceof Error ? error.message : String(error));
		}
		if (restartDrain?.superseded.aborted)
			throw restartDrain.superseded.reason instanceof Error
				? restartDrain.superseded.reason
				: new Error("gateway restart drain was superseded");
	};
	const runSettledCommand = async (command: readonly string[]): Promise<number> => {
		const controller = new AbortController();
		let timedOut = false;
		const timeout = setTimeout(() => {
			timedOut = true;
			controller.abort();
		}, commandTimeoutMs);
		let status: number;
		try {
			status = await runner(command, { signal: controller.signal });
		} catch (error) {
			if (!timedOut) throw error;
			if (platform === "linux" && isSystemdServiceOperation(command)) {
				if (!(await waitForSystemdServiceJobs(command)))
					throw new RestartOperationIndeterminateError(
						`systemd operation did not settle after command timeout: ${command.join(" ")}`,
					);
				status = 0;
			} else if (platform === "darwin" && command[0] === "launchctl") {
				throw new RestartOperationIndeterminateError(
					`launchd operation could not be confirmed after command timeout: ${command.join(" ")}`,
				);
			} else if (error instanceof CommandUnsettledError) {
				throw new RestartOperationIndeterminateError(error.message);
			} else throw new Error(`command timed out after ${commandTimeoutMs}ms: ${command.join(" ")}`);
		} finally {
			clearTimeout(timeout);
		}
		return status;
	};
	const runServiceCommand = async (
		command: readonly string[],
		_runOptions?: { readonly allowFailure?: boolean },
	): Promise<number> => {
		await assertRestartDrain();
		const status = await runSettledCommand(command);
		// Keep the lease until the manager command settles; a pending owner restart
		// can then take over without racing the operation already in flight.
		if (restartDrain?.superseded.aborted)
			throw restartDrain.superseded.reason instanceof Error
				? restartDrain.superseded.reason
				: new Error("gateway restart drain was superseded");
		return status;
	};
	if (installedBinDir !== undefined) {
		try {
			await removeStaleServices({
				binDir: installedBinDir,
				platform,
				uid: options.uid,
				env,
				...(options.launchAgentsDir === undefined ? {} : { launchAgentsDir: options.launchAgentsDir }),
				...(options.unitDir === undefined ? {} : { unitDir: options.unitDir }),
				run: runServiceCommand,
			});
		} catch (error) {
			receipt.state = error instanceof RestartOperationIndeterminateError ? "indeterminate" : "failed";
			receipt.finishedAt = new Date(now()).toISOString();
			receipt.detail = `stale service cleanup failed: ${error instanceof Error ? error.message : String(error)}`;
			for (const step of receipt.steps) step.result = "skipped";
			await writeReceipt(options.home, receipt);
			return receipt;
		}
	}
	if (skipBrokerUnit) {
		try {
			await retireBrokerService({
				platform,
				...(options.launchAgentsDir === undefined ? {} : { launchAgentsDir: options.launchAgentsDir }),
				...(options.unitDir === undefined ? {} : { unitDir: options.unitDir }),
				...(options.uid === undefined ? {} : { uid: options.uid }),
				env,
				run: runServiceCommand,
			});
		} catch (error) {
			receipt.state = error instanceof RestartOperationIndeterminateError ? "indeterminate" : "failed";
			receipt.finishedAt = new Date(now()).toISOString();
			receipt.detail = `broker service retirement failed: ${error instanceof Error ? error.message : String(error)}`;
			for (const step of receipt.steps) step.result = "skipped";
			await writeReceipt(options.home, receipt);
			return receipt;
		}
	}
	let issuedAt = now();
	let gatewayRestartAttempted = false;
	let pinFlippedVersion: string | undefined;
	let previousPinVersion: string | undefined;
	/** True once the broker step's start command for the new broker has succeeded. */
	let brokerStepStartedNewBroker = false;
	/** True once the broker stop command for an update has succeeded. */
	let brokerStopSucceeded = false;
	/** Drain error that occurred after broker stop (used to decide on recovery). */
	let drainRejectionError: RestartDrainRejectedError | undefined;
	/** Only a recovered broker failure keeps the remaining stack steps runnable. */
	let skipRemainingSteps = false;
	/** A recovered broker step still leaves the restart receipt failed at the end. */
	let brokerRecoveredContinuation = false;

	// Flip the gjc pin before broker restart if deferred (issue #876).
	// After an update whose drain failed, binaries and release manifest are new but gjc/current is old.
	// Any later restart-stack, including manual, must apply the pending pin if it differs from current.
	// This must happen before broker-host verification so it accepts the new version.
	// CLI engines do not install or launch gjc, so there is no pin to validate or flip.
	const requiresGjcBrokerProvisioning = engineConfig.engine === "gjc";
	let pinnedGjcVersion = engineConfig.engine !== "gjc" ? undefined : options.gjcVersionToPinAfterBrokerRestart;
	if (requiresGjcBrokerProvisioning && pinnedGjcVersion === undefined && binDir !== undefined) {
		try {
			pinnedGjcVersion = await readPinnedGjcVersion(join(binDir, "package.json"));
		} catch {
			// Without a readable release manifest, restart without a pin flip.
		}
	}

	if (pinnedGjcVersion !== undefined) {
		const layout = homeLayout(options.home);
		let currentVersion: string | undefined;
		try {
			const currentLink = await readlink(layout.gjcCurrent);
			if (typeof currentLink === "string" && currentLink.includes("/") === false) {
				currentVersion = currentLink;
				previousPinVersion = currentLink;
			}
		} catch {
			// If we can't read the current link, we can't restore it
		}

		// Only flip if the pinned version differs from current
		if (pinnedGjcVersion !== currentVersion) {
			const versionDir = join(layout.gjcPrefix, pinnedGjcVersion);
			let versionExists = false;
			try {
				await access(versionDir, constants.F_OK);
				versionExists = true;
			} catch {
				// Version not installed
			}

			if (!versionExists) {
				receipt.state = "failed";
				receipt.finishedAt = new Date(now()).toISOString();
				receipt.detail = `pinned gjc version ${pinnedGjcVersion} is not installed (current: ${currentVersion ?? "unknown"})`;
				for (const step of receipt.steps) step.result = "skipped";
				await writeReceipt(options.home, receipt);
				return receipt;
			}

			try {
				await flipGjcPin({ home: options.home, version: pinnedGjcVersion });
				pinFlippedVersion = pinnedGjcVersion;
			} catch (error) {
				receipt.state = "failed";
				receipt.finishedAt = new Date(now()).toISOString();
				receipt.detail = `gjc pin flip failed before broker restart: ${error instanceof Error ? error.message : String(error)}`;
				for (const step of receipt.steps) step.result = "skipped";
				await writeReceipt(options.home, receipt);
				return receipt;
			}
		}
	}

	for (const step of receipt.steps) {
		if (skipRemainingSteps) {
			step.result = "skipped";
			continue;
		}
		try {
			if (step.label === "dev.gajaeway.broker" && skipBrokerUnit) {
				step.result = "skipped";
				step.detail =
					engineConfig.engine === "agy"
						? "broker service is not used with the embedded or external agy server"
						: `broker service is not used with the ${engineConfig.engine} engine`;
				delete step.command;
				await writeReceipt(options.home, receipt);
				continue;
			}
			const brokerManifestPath = homeLayout(options.home).brokerProvisionManifest;
			const brokerManifest =
				step.label === "dev.gajaeway.broker" && requiresGjcBrokerProvisioning
					? await readBrokerProvisionManifestState(brokerManifestPath)
					: undefined;
			if (step.label === "dev.gajaeway.broker" && requiresGjcBrokerProvisioning && brokerManifest?.exists === false) {
				step.result = "skipped";
				step.detail = "broker agent is not provisioned";
				await writeReceipt(options.home, receipt);
				continue;
			}
			const installed = await isInstalled(step.label);
			if (!installed) {
				step.result = "skipped";
				step.detail = "service is not installed";
				await writeReceipt(options.home, receipt);
				continue;
			}
			// An installed unit can still be unable to start: an adapter whose
			// `adapter-<platform>.json` is absent exits on the credential read, and
			// launchd KeepAlive turns that into a crash loop. Skip it the same way an
			// uninstalled service is skipped — the rule `gajaeway update` already
			// applies when it renders adapter units — so one unconfigured adapter
			// cannot abort the rest of the sequence.
			const adapterSpec = serviceSpecs().find((candidate) => candidate.label === step.label);
			const adapterConfig = adapterSpec === undefined ? undefined : adapterConfigPath(options.home, adapterSpec.id);
			if (adapterConfig !== undefined && !(await Bun.file(adapterConfig).exists())) {
				step.result = "skipped";
				step.detail = "adapter is not configured";
				await writeReceipt(options.home, receipt);
				continue;
			}

			const legacyBrokerMigration = requiresGjcBrokerProvisioning && brokerManifest?.version === 2;
			if (
				step.label === "dev.gajaeway.broker" &&
				requiresGjcBrokerProvisioning &&
				(receipt.trigger === "update" || legacyBrokerMigration)
			) {
				const provisionPaths = await validateBrokerProvisionPaths(brokerManifest);
				if ((brokerManifest?.version === 2 || brokerManifest?.version === 3) && provisionPaths === undefined) {
					throw new Error(
						`broker manifest version ${brokerManifest.version} is missing a valid source and dataSource; restore the manifest or run \`gajaeway setup --broker-agent --from <dir>\` before provisioning`,
					);
				}
				const stopCommand = serviceStopCommand(platform, options.uid);
				const stopStatus = await runServiceCommand(stopCommand);
				if (stopStatus !== 0 && !(platform === "darwin" && (await probe(step.label)) === undefined))
					throw new Error(`${stopCommand.join(" ")} exited with status ${stopStatus}`);
				// An absent launchd job permits normal provisioning, but a failed
				// bootout is not evidence that this update stopped the broker.
				brokerStopSucceeded = stopStatus === 0;

				const provisionCommand = [
					join(binDir, "gajaeway-gateway"),
					"broker-agent",
					"provision",
					"--mode",
					"update",
					...(provisionPaths === undefined
						? []
						: ["--from", provisionPaths.source, "--data-source", provisionPaths.dataSource]),
					"--lease-wait-ms",
					"35000",
				];
				const provisionStatus = await runServiceCommand(provisionCommand);
				step.agentSync = {
					command: provisionCommand,
					exitStatus: provisionStatus,
					...(provisionStatus === 1 || provisionStatus === 3
						? { error: `broker-agent provision exited with status ${provisionStatus}` }
						: provisionStatus === 4
							? { error: "broker_agent_unrecoverable" }
							: {}),
				};
				const currentManifest = await readBrokerProvisionManifestState(brokerManifestPath);
				const provisionedProviders = currentManifest.filteredProviders;
				const previouslyPending =
					brokerManifest?.filteredProviders !== undefined && brokerManifest.filteredProvidersNotified !== true;
				if (
					(provisionStatus === 0 || provisionStatus === 1 || provisionStatus === 3) &&
					provisionedProviders !== undefined &&
					provisionedProviders.length > 0 &&
					(currentManifest.genId !== brokerManifest?.genId ||
						currentManifest.filteredProvidersNotified !== true ||
						previouslyPending)
				) {
					const notice = formatBrokerCredentialWarning(
						provisionedProviders,
						currentManifest.agentDir ?? homeLayout(options.home).brokerAgentDir,
					);
					if (notice !== undefined) {
						step.agentSync = { ...step.agentSync, credentialNotice: notice };
						console.warn(notice);
					}
				}
				const startBroker = async (): Promise<void> => {
					const startCommand = serviceBootstrapCommand(options, platform, step.label);
					step.command = startCommand;
					issuedAt = now();
					const startStatus = await runServiceCommand(startCommand);
					step.exitStatus = startStatus;
					if (startStatus !== 0) {
						step.result = "failed";
						step.detail = `${startCommand.join(" ")} exited with status ${startStatus}`;
					} else {
						// The new broker start command succeeded; every later step runs on
						// the flipped pin, so the pin must not roll back (#876).
						brokerStepStartedNewBroker = true;
						await verifyStep(step, issuedAt);
					}
				};
				if (provisionStatus === 4) {
					delete step.command;
					step.exitStatus = 4;
					step.result = "failed";
					step.detail = "broker left stopped: broker_agent_unrecoverable; run gajaeway setup --broker-agent";
				} else if (provisionStatus === 0) {
					await startBroker();
				} else if (provisionStatus === 1 || provisionStatus === 3) {
					// A preflight rejection or a successful rollback leaves an intact v3
					// generation. Start it and let the broker host validate v3 and its
					// database. Legacy v2 must stay stopped until it is migrated.
					if (currentManifest.version === 3) {
						await startBroker();
					} else {
						delete step.command;
						step.exitStatus = provisionStatus;
						step.result = "failed";
						step.detail = `broker left stopped: broker-agent provision exited with status ${provisionStatus}; ${
							currentManifest.version === 2
								? "legacy v2 broker database was not migrated"
								: "previous generation is not a validated v3 broker"
						}`;
					}
				} else {
					delete step.command;
					step.exitStatus = provisionStatus;
					step.result = "failed";
					step.detail = `broker-agent provision exited with unexpected status ${provisionStatus}`;
				}
			} else {
				if (step.command !== undefined) {
					if (skipDrainRpcAssert && step.label === "dev.gajaeway.gateway" && !gatewayRestarted)
						await assertRestartTerminalDeliveries();
					if (step.label === "dev.gajaeway.gateway") gatewayRestartAttempted = true;
					issuedAt = now();
					let command = step.command;
					let status = await runServiceCommand(command);
					if (status !== 0 && platform === "darwin" && (await probe(step.label)) === undefined) {
						command = serviceBootstrapCommand(options, platform, step.label);
						step.command = command;
						issuedAt = now();
						status = await runServiceCommand(command);
					}
					step.exitStatus = status;
					if (status !== 0) {
						step.result = "failed";
						step.detail = `${command.join(" ")} exited with status ${status}`;
					} else if (step.label === "dev.gajaeway.broker") {
						// The broker start command succeeded; every later step runs on
						// the flipped pin, so the pin must not roll back (#876, #883).
						brokerStepStartedNewBroker = true;
					}
				}
				if (step.result === "pending") await verifyStep(step, issuedAt);
			}
		} catch (error) {
			step.result = "failed";
			step.detail = error instanceof Error ? error.message : String(error);
			if (error instanceof RestartOperationIndeterminateError) {
				receipt.state = "indeterminate";
				receipt.detail = step.detail;
			}
			// Track if this was a drain-rejection error (after broker stop, not supersession)
			if (
				step.label === "dev.gajaeway.broker" &&
				receipt.trigger === "update" &&
				brokerStopSucceeded &&
				error instanceof RestartDrainRejectedError
			) {
				if (!restartDrain?.superseded.aborted) {
					drainRejectionError = error;
				}
			}
		}
		if (step.label === "dev.gajaeway.gateway" && step.result === "ok") gatewayRestarted = true;
		if (
			gatewayRestartAttempted &&
			step.label === "dev.gajaeway.gateway" &&
			step.result !== "ok" &&
			receipt.state !== "indeterminate"
		) {
			receipt.state = "indeterminate";
			receipt.detail = `gateway restart did not verify; operator recovery is required: ${step.detail ?? "unknown outcome"}`;
		}
		if (receipt.state !== "indeterminate" && step.result !== "ok" && step.result !== "skipped") {
			receipt.state = step.result === "stale" ? "stale" : "failed";
			const legacyBrokerAfterFailure =
				step.label === "dev.gajaeway.broker" &&
				requiresGjcBrokerProvisioning &&
				(await readBrokerProvisionManifestState(homeLayout(options.home).brokerProvisionManifest)).version === 2;

			// Restore the broker if it was successfully stopped but a drain-rejection occurred
			// (from assertActive, not from superseded). Only restore if the new broker
			// hasn't been started yet (#929). Only attempt recovery for drain-rejection errors,
			// not for other command failures or superseded drains (#929).
			if (
				step.label === "dev.gajaeway.broker" &&
				brokerStopSucceeded &&
				!brokerStepStartedNewBroker &&
				receipt.trigger === "update" &&
				drainRejectionError &&
				!legacyBrokerAfterFailure
			) {
				const originalFailure = step.detail;
				step.brokerRecoveryState = "recovery_required";
				step.brokerRecoveryReason = originalFailure;
				try {
					// Recovery launches the installed update's broker host, which checks
					// gjc/current against its new release manifest, not the old pin.
					// Skip the rejected drain assertion, but still wait for manager settlement.
					const restoreCommand = serviceBootstrapCommand(options, platform, step.label);
					const restoreIssuedAt = now();
					const restoreStatus = await runSettledCommand(restoreCommand);
					if (restoreStatus !== 0) {
						step.detail = `${originalFailure}; broker restore failed: ${restoreCommand.join(" ")} exited with status ${restoreStatus}`;
						step.brokerRecoveryState = "recovery_required";
						step.brokerRecoveryReason = step.detail;
					} else {
						// A verification failure does not mean the new process stopped.
						brokerStepStartedNewBroker = true;
						let verifyError: string | undefined;
						let restored: RestartStepResult | undefined;
						try {
							await verifyStep(step, restoreIssuedAt);
							restored = step.result;
						} catch (error) {
							// Capture the thrown verify error (P3)
							verifyError = error instanceof Error ? error.message : String(error);
						}
						// After verifyStep, step.result could be any RestartStepResult; check if restoration succeeded
						if (restored === "ok") {
							// Broker successfully restored and verified; mark it as recovered
							step.result = "failed"; // Keep result as failed since the step failed initially
							step.detail = `${originalFailure}; broker recovered and verified`;
							step.brokerRecoveryState = "recovered";
							delete step.brokerRecoveryReason;
						} else {
							// Restore succeeded but verification failed
							step.result = "failed";
							const verifyMsg = verifyError ?? step.detail ?? "unknown reason";
							step.detail = `${originalFailure}; broker restore verification failed: ${verifyMsg}`;
							step.brokerRecoveryState = "recovery_required";
							step.brokerRecoveryReason = step.detail;
						}
					}
				} catch (restoreError) {
					step.result = "failed";
					step.detail = `${originalFailure}; broker restore error: ${restoreError instanceof Error ? restoreError.message : String(restoreError)}`;
					step.brokerRecoveryState = "recovery_required";
					step.brokerRecoveryReason = step.detail;
					if (restoreError instanceof RestartOperationIndeterminateError) {
						receipt.state = "indeterminate";
						receipt.detail = step.detail;
					}
				}
			} else if (
				step.label === "dev.gajaeway.broker" &&
				receipt.trigger === "update" &&
				requiresGjcBrokerProvisioning
			) {
				// Broker step failed but conditions weren't met for recovery attempt
				if (!brokerStopSucceeded) {
					step.brokerRecoveryState = "not_attempted";
					step.brokerRecoveryReason = "broker was not successfully stopped";
				} else if (brokerStepStartedNewBroker) {
					step.brokerRecoveryState = "not_attempted";
					step.brokerRecoveryReason = "new broker was already started";
				} else if (legacyBrokerAfterFailure) {
					step.brokerRecoveryState = "recovery_required";
					step.brokerRecoveryReason = "legacy v2 broker database was not migrated; broker left stopped";
				} else if (!drainRejectionError) {
					step.brokerRecoveryState = "not_attempted";
					step.brokerRecoveryReason = "failure was not a drain-rejection error";
				}
			}

			if (step.label === "dev.gajaeway.broker" && step.brokerRecoveryState === "recovered") {
				// The new broker runs on the flipped pin. Leaving the old gateway
				// beside it makes the stack unusable, so finish the remaining
				// restarts without relying on the replaced gateway's drain RPC.
				// Keep the receipt running until the gateway restarts so the new
				// process inherits the durable drain fence at boot.
				skipDrainRpcAssert = true;
				brokerRecoveredContinuation = true;
				receipt.state = "running";
			} else {
				skipRemainingSteps = true;
			}

			// Restore the pin only when the broker step failed before it started the
			// new broker (stop, provision, or start command failure); once the
			// start command succeeded the new broker runs on the flipped pin, so a
			// later failure must not roll the pin back (#876).
			if (
				pinFlippedVersion !== undefined &&
				previousPinVersion !== undefined &&
				receipt.state === "failed" &&
				step.label === "dev.gajaeway.broker" &&
				!brokerStepStartedNewBroker
			) {
				try {
					await flipGjcPin({ home: options.home, version: previousPinVersion });
					if (step.detail !== undefined) {
						step.detail = `${step.detail}; gjc pin restored to ${previousPinVersion}`;
					}
					pinFlippedVersion = undefined;
				} catch (restoreError) {
					if (step.detail !== undefined) {
						step.detail = `${step.detail}; gjc pin restoration failed: ${restoreError instanceof Error ? restoreError.message : String(restoreError)}`;
					}
				}
			}
		}
		if (receipt.state === "indeterminate") skipRemainingSteps = true;
		markDrainReleasePending(receipt, gatewayRestarted);
		await writeReceipt(options.home, receipt);
	}
	if (gatewayRestarted && receipt.state !== "indeterminate") {
		const remainingStepsVerified = receipt.steps.every(
			(step) => step.label === "dev.gajaeway.broker" || step.result === "ok" || step.result === "skipped",
		);
		if (receipt.state === "running" || (brokerRecoveredContinuation && remainingStepsVerified))
			runContext.cycleEligible = true;
	}
	if (brokerRecoveredContinuation && receipt.state === "running") receipt.state = "failed";
	if (receipt.state !== "running") receipt.finishedAt = new Date(now()).toISOString();
	markDrainReleasePending(receipt, gatewayRestarted);
	await writeReceipt(options.home, receipt);
	return receipt;

	async function verifyStep(step: RestartStep, since: number): Promise<void> {
		const spec = serviceSpecs().find((candidate) => candidate.label === step.label);
		if (spec === undefined) throw new Error(`unknown service label: ${step.label}`);
		const leaseName = SERVICE_LEASES[spec.id];
		const binary = join(binDir, spec.binary);
		const binaryModifiedAt = leaseName === undefined ? undefined : await modifiedAt(binary);
		const deadline = now() + timeoutMs;
		for (;;) {
			const running = await probe(step.label);
			const owner = leaseName === undefined ? undefined : await readLeaseOwner(options.home, leaseName);
			if (running !== undefined) step.pid = running.pid;

			if (leaseName !== undefined) {
				step.binary = binary;
				step.binaryModifiedAt = new Date(binaryModifiedAt as number).toISOString();
				if (owner !== undefined) step.processStartedAt = owner.startedAt;
				const startedAt = owner === undefined ? Number.NaN : Date.parse(owner.startedAt);
				if (
					running !== undefined &&
					owner !== undefined &&
					running.pid === owner.pid &&
					Number.isFinite(startedAt) &&
					startedAt >= Math.max(since, binaryModifiedAt as number)
				) {
					step.result = "ok";
					delete step.detail;
					return;
				}
			} else if (running !== undefined && running.pid !== originalPids.get(step.label)) {
				step.result = "ok";
				delete step.detail;
				return;
			}

			if (now() >= deadline) {
				if (running === undefined) {
					step.result = "failed";
					step.detail = "no running process after restart";
				} else if (leaseName === undefined) {
					step.result = "stale";
					step.detail = "MainPID did not change after restart";
				} else if (owner === undefined) {
					step.result = "stale";
					step.detail = "no lease owner after restart";
				} else if (running.pid !== owner.pid) {
					step.result = "stale";
					step.detail = "lease owner PID does not match service MainPID";
				} else if (Date.parse(owner.startedAt) < (binaryModifiedAt as number)) {
					step.result = "stale";
					step.detail = "process started before the deployed binary was modified";
				} else {
					step.result = "stale";
					step.detail = "lease owner predates this restart sequence";
				}
				return;
			}
			await sleep(pollMs);
		}
	}
}

async function releaseRestartDrain(
	restartDrain: RestartDrainLease | undefined,
	receipt: RestartReceipt,
	restartId: string,
	options: RunRestartOptions,
): Promise<void> {
	if (receipt.state === "indeterminate") {
		await closeRestartDrain(restartDrain, restartId);
		return;
	}
	const gatewayRestarted = receipt.steps.some((step) => step.label === "dev.gajaeway.gateway" && step.result === "ok");
	if (gatewayRestarted && receipt.drainPrepared) {
		const socketPath =
			options.gatewaySocketPath ?? options.env?.GAJAEWAY_SOCKET_PATH ?? join(options.home, "gateway.sock");
		const prepare = options.prepareRestartDrain ?? prepareGatewayRestartDrain;
		const now = options.now ?? Date.now;
		const sleep = options.sleep ?? ((ms: number) => Bun.sleep(ms));
		const retryDelayMs = Math.max(1, Math.floor(options.pollMs ?? POLL_MS));
		const startedAt = now();
		const reattachDeadline = startedAt + Math.max(0, options.verifyTimeoutMs ?? VERIFY_TIMEOUT_MS);
		let attempts = 0;
		let lastSocketError = "unknown";
		let reattached: RestartDrainLease | undefined;
		let drainCancelled = false;
		try {
			for (;;) {
				attempts++;
				reattached = await prepare(socketPath, restartId, receipt.trigger, {
					mode: "reattach",
					onSocketUnavailable: (code) => {
						lastSocketError = code;
					},
					onIndeterminate: async () => {
						receipt.state = "indeterminate";
						receipt.finishedAt = new Date().toISOString();
						receipt.detail = "new gateway did not confirm the restart drain after service restart";
						await writeReceipt(options.home, receipt);
					},
				});
				if (reattached !== undefined) break;
				const checkedAt = now();
				const remainingMs = reattachDeadline - checkedAt;
				if (remainingMs <= 0)
					throw new Error(
						`replacement gateway socket did not become ready before the reattach deadline: elapsedMs=${checkedAt - startedAt} attempts=${attempts} lastSocketError=${lastSocketError}`,
					);
				await sleep(Math.min(retryDelayMs, remainingMs));
			}
			await reattached.cancel();
			drainCancelled = true;
		} catch (error) {
			receipt.state = "indeterminate";
			receipt.finishedAt = new Date().toISOString();
			receipt.detail = `restart drain reattachment failed: ${error instanceof Error ? error.message : String(error)}`;
			await writeReceipt(options.home, receipt);
			console.error(`restart drain reattachment failed id=${restartId} detail=${receipt.detail}`);
		} finally {
			await closeRestartDrain(reattached, restartId);
			await closeRestartDrain(restartDrain, restartId);
		}
		if (drainCancelled) {
			receipt.drainReleased = true;
			delete receipt.drainReleasePending;
			await writeReceipt(options.home, receipt);
		}
		return;
	}
	let drainCancelled = false;
	if (restartDrain !== undefined) {
		try {
			await restartDrain.cancel();
			drainCancelled = true;
		} catch (error) {
			receipt.state = "indeterminate";
			receipt.finishedAt = new Date((options.now ?? Date.now)()).toISOString();
			receipt.detail = `restart drain cancellation failed: ${error instanceof Error ? error.message : String(error)}`;
			await writeReceipt(options.home, receipt);
			console.error(`restart drain cancellation failed id=${restartId} detail=${String(error)}`);
		}
	}
	await closeRestartDrain(restartDrain, restartId);
	if (drainCancelled) {
		receipt.drainReleased = true;
		delete receipt.drainReleasePending;
		await writeReceipt(options.home, receipt);
	}
}

async function closeRestartDrain(restartDrain: RestartDrainLease | undefined, restartId: string): Promise<void> {
	if (restartDrain === undefined) return;
	try {
		await restartDrain.close();
	} catch (error) {
		console.error(`restart drain socket close failed id=${restartId} detail=${String(error)}`);
	}
}

export interface LaunchRestartOptions {
	readonly home: string;
	readonly gatewaySocketPath?: string;
	readonly trigger?: "update" | "manual";
	readonly platform?: ServicePlatform;
	readonly uid?: number;
	/** Installed service binary directory used for lease verification. */
	readonly binDir?: string;
	/** LaunchAgents directory on darwin. */
	readonly launchAgentsDir?: string;
	/** For update trigger, the new gjc version to pin after broker restart succeeds. */
	readonly gjcVersionToPinAfterBrokerRestart?: string;
	/** Argv that re-enters the CLI; `--run <id>` is appended. */
	readonly worker?: readonly string[];
	readonly env?: NodeJS.ProcessEnv;
	/** Starts systemd-run; injectable for launcher-result handling. */
	readonly systemdRun?: (command: readonly string[]) => Bun.Subprocess;
	/** Maximum time to wait for systemd-run to acknowledge the worker exec. */
	readonly systemdRunTimeoutMs?: number;
	/** Caller already holds the services handoff lease for this launch (update path). */
	readonly servicesLeaseHeld?: boolean;
}

const SYSTEMD_RUN_TIMEOUT_MS = 30_000;

/** The argv that runs this CLI again, whether compiled or run from source. */
export function cliCommand(): string[] {
	return Bun.main.startsWith("/$bunfs/") ? [process.execPath] : [process.execPath, Bun.main];
}

/**
 * Queues a restart and hands it to a detached supervisor, returning once the
 * platform launcher acknowledges it so the caller may be killed by the restart.
 */
export async function launchRestartStack(
	options: LaunchRestartOptions,
): Promise<{ readonly receipt: RestartReceipt; readonly supervisorPid: number }> {
	const platform = options.platform ?? currentPlatform();
	const workerEnv = options.env ?? process.env;
	assertTrustedRestartEnvironment("GAJAEWAY_BIN_DIR", workerEnv, options.binDir);
	assertTrustedRestartEnvironment("GAJAEWAY_LAUNCH_AGENTS_DIR", workerEnv, options.launchAgentsDir);
	assertTrustedRestartEnvironment("GAJAEWAY_GJC_VERSION_TO_PIN", workerEnv, options.gjcVersionToPinAfterBrokerRestart);
	let servicesLease: Lease | undefined;
	try {
		if (!options.servicesLeaseHeld) servicesLease = await acquireLease(options.home, "services");
		if (await leaseHeld(options.home, "update"))
			throw new LeaseHeldError("update", await readLeaseOwner(options.home, "update"));
		const engineConfig = await readServiceEngineConfig(options.home);
		const receipt = newReceipt(
			randomUUID(),
			platform,
			options.uid,
			Date.now(),
			options.trigger ?? "manual",
			engineConfig.skipBrokerUnit,
			{
				...(options.binDir === undefined ? {} : { binDir: options.binDir }),
				...(options.launchAgentsDir === undefined ? {} : { launchAgentsDir: options.launchAgentsDir }),
				...(options.gjcVersionToPinAfterBrokerRestart === undefined
					? {}
					: { gjcVersionToPinAfterBrokerRestart: options.gjcVersionToPinAfterBrokerRestart }),
			},
		);
		await writeReceipt(options.home, receipt);
		const worker = [...(options.worker ?? [...cliCommand(), "ops", "restart-stack"]), "--run", receipt.id];
		const gatewaySocketPath = options.gatewaySocketPath ?? workerEnv.GAJAEWAY_SOCKET_PATH;
		const argv = supervisorArgv(
			platform,
			worker,
			options.home,
			receipt.id,
			options.binDir,
			gatewaySocketPath,
			options.gjcVersionToPinAfterBrokerRestart,
			workerEnv[RESTART_CYCLE_SETTLE_ENV],
		);
		const spawnOptions = {
			detached: true,
			stdin: "ignore" as const,
			stdout: "ignore" as const,
			stderr: "ignore" as const,
			env: {
				...workerEnv,
				GAJAEWAY_HOME: options.home,
				...(options.gatewaySocketPath === undefined ? {} : { GAJAEWAY_SOCKET_PATH: options.gatewaySocketPath }),
				...(options.binDir === undefined ? {} : { GAJAEWAY_BIN_DIR: options.binDir }),
				...(options.launchAgentsDir === undefined ? {} : { GAJAEWAY_LAUNCH_AGENTS_DIR: options.launchAgentsDir }),
				...(options.gjcVersionToPinAfterBrokerRestart === undefined
					? {}
					: { GAJAEWAY_GJC_VERSION_TO_PIN: options.gjcVersionToPinAfterBrokerRestart }),
			},
		};
		let child: Bun.Subprocess;
		try {
			child =
				platform === "linux"
					? (options.systemdRun ?? ((command) => Bun.spawn([...command], spawnOptions)))(argv)
					: Bun.spawn(argv, spawnOptions);
		} catch (error) {
			const detail =
				platform === "linux"
					? `supervisor systemd-run could not be started (${error instanceof Error ? error.message : String(error)}); without a service manager here, restart through the host's own supervisor`
					: `supervisor ${argv[0]} could not be started (${error instanceof Error ? error.message : String(error)})`;
			await failLaunch(options.home, receipt, detail);
			throw new Error(`restart-stack ${receipt.id}: failed: ${detail}`);
		}
		if (platform === "linux") {
			const outcome = await waitForLauncher(child, options.systemdRunTimeoutMs ?? SYSTEMD_RUN_TIMEOUT_MS);
			if (outcome.kind === "timed_out") {
				const detail = `supervisor systemd-run timed out after ${options.systemdRunTimeoutMs ?? SYSTEMD_RUN_TIMEOUT_MS}ms; handoff outcome is indeterminate`;
				await failLaunch(options.home, receipt, detail);
				throw new Error(`restart-stack ${receipt.id}: failed: ${detail}`);
			}
			if (outcome.exitStatus !== 0) {
				const detail = `supervisor systemd-run exited with status ${outcome.exitStatus}`;
				await failLaunch(options.home, receipt, detail);
				throw new Error(`restart-stack ${receipt.id}: failed: ${detail}`);
			}
		}
		child.unref();
		return { receipt, supervisorPid: child.pid };
	} finally {
		await servicesLease?.release();
	}
}

async function failLaunch(home: string, receipt: RestartReceipt, detail: string): Promise<void> {
	receipt.state = "failed";
	receipt.finishedAt = new Date().toISOString();
	receipt.detail = detail;
	for (const step of receipt.steps) step.result = "skipped";
	await writeReceipt(home, receipt);
}

async function waitForLauncher(
	child: Bun.Subprocess,
	timeoutMs: number,
): Promise<{ readonly kind: "exited"; readonly exitStatus: number } | { readonly kind: "timed_out" }> {
	let timer: ReturnType<typeof setTimeout> | undefined;
	const outcome = await Promise.race([
		child.exited.then((exitStatus) => ({ kind: "exited" as const, exitStatus })),
		new Promise<{ readonly kind: "timed_out" }>((resolve) => {
			timer = setTimeout(() => resolve({ kind: "timed_out" }), timeoutMs);
		}),
	]);
	if (timer !== undefined) clearTimeout(timer);
	if (outcome.kind === "timed_out") {
		child.kill("SIGKILL");
		void child.exited.catch(() => undefined);
	}
	return outcome;
}

/**
 * A new session escapes the caller's process group, which is enough under
 * launchd. Under systemd the caller usually lives in a service cgroup that the
 * restart it requests may stop, so the supervisor is started as its own
 * transient user unit instead.
 */
export function supervisorArgv(
	platform: ServicePlatform,
	worker: readonly string[],
	home: string,
	id: string,
	binDir?: string,
	gatewaySocketPath?: string,
	gjcVersionToPinAfterBrokerRestart?: string,
	cycleSettleMsEnv?: string,
): string[] {
	if (platform === "darwin") return [...worker];
	return [
		"systemd-run",
		"--user",
		"--collect",
		"--quiet",
		"--service-type=exec",
		`--unit=gajaeway-restart-stack-${id}`,
		`--setenv=GAJAEWAY_HOME=${home}`,
		...(binDir === undefined ? [] : [`--setenv=GAJAEWAY_BIN_DIR=${binDir}`]),
		...(gatewaySocketPath === undefined ? [] : [`--setenv=GAJAEWAY_SOCKET_PATH=${gatewaySocketPath}`]),
		...(gjcVersionToPinAfterBrokerRestart === undefined
			? []
			: [`--setenv=GAJAEWAY_GJC_VERSION_TO_PIN=${gjcVersionToPinAfterBrokerRestart}`]),
		...(cycleSettleMsEnv === undefined ? [] : [`--setenv=${RESTART_CYCLE_SETTLE_ENV}=${cycleSettleMsEnv}`]),
		"--",
		...worker,
	];
}

/**
 * The receipt's state, except that an unfinished sequence whose supervisor is
 * gone is reported as interrupted rather than left looking in progress.
 */
export async function effectiveRestartState(
	receipt: RestartReceipt,
	home: string,
): Promise<RestartState | "interrupted"> {
	if (receipt.state === "running" && !(await leaseHeld(home, "update"))) return "interrupted";
	return receipt.state;
}

export function renderRestartReceipt(
	receipt: RestartReceipt,
	state: RestartState | "interrupted" = receipt.state,
): string[] {
	const lines = [
		`restart-stack ${receipt.id}: ${state}`,
		`requestedAt: ${receipt.requestedAt}`,
		`finishedAt: ${receipt.finishedAt ?? "-"}`,
		...(receipt.detail === undefined ? [] : [`detail: ${receipt.detail}`]),
		...(receipt.warning === undefined ? [] : [`warning: ${receipt.warning}`]),
		...(receipt.cycle === undefined
			? []
			: [
					`cycle: ${receipt.cycle.outcome} waitedMs=${receipt.cycle.waitedMs} polls=${receipt.cycle.polls}`,
					...(receipt.cycle.initiallyBlocked.length === 0
						? []
						: [`cycle initially blocked: ${formatBlockedGateList(receipt.cycle.initiallyBlocked)}`]),
					...(receipt.cycle.blocked.length === 0
						? []
						: [`cycle still blocked: ${formatBlockedGateList(receipt.cycle.blocked)}`]),
					...(receipt.cycle.error === undefined ? [] : [`cycle error: ${receipt.cycle.error}`]),
				]),
	];
	for (const step of receipt.steps) {
		const facts = [
			step.pid === undefined ? undefined : `pid=${step.pid}`,
			step.processStartedAt === undefined ? undefined : `started=${step.processStartedAt}`,
			step.binaryModifiedAt === undefined ? undefined : `binary=${step.binaryModifiedAt}`,
			step.agentSync?.error === undefined ? undefined : `agentSync.error=${step.agentSync.error}`,
			step.agentSync?.credentialNotice === undefined
				? undefined
				: `agentSync.credentialNotice: ${step.agentSync.credentialNotice}`,
			step.brokerRecoveryState === undefined ? undefined : `recovery=${step.brokerRecoveryState}`,
			step.brokerRecoveryReason === undefined ? undefined : `recoveryReason: ${step.brokerRecoveryReason}`,
			step.detail,
		].filter((fact) => fact !== undefined);
		lines.push(`${step.label}: ${step.result}${facts.length > 0 ? ` ${facts.join(" ")}` : ""}`);
	}
	return lines;
}
