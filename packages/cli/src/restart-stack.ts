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
	/** Injected test seams may return void; real gateway leases resolve cancelled or transferred. */
	cancel(options?: { readonly transferOnly?: boolean }): Promise<"cancelled" | "transferred"> | Promise<void>;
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
	/** Broker outage required full-stack operator recovery while the restart drain remained fenced. */
	brokerRecoveryState?: "recovery_required" | "not_attempted" | "recovered";
	/** Reason the broker stopped outage needs operator recovery. */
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
	/** The gateway acknowledged that this restart drain was handed off to a pending owner restart. */
	drainTransferred?: boolean;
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
	/** Operator confirmed the service manager settled and explicitly cleared a restart fence. */
	operatorRecoveredAt?: string;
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
export interface ServiceProbeStopped {
	readonly status: "stopped";
}
export interface ServiceProbeUnknown {
	readonly status: "unknown";
	readonly reason: string;
}
export type ServiceProbeResult = ServiceProcess | ServiceProbeStopped | ServiceProbeUnknown;
/** Returning `undefined` means probe evidence is unknown, never a confirmed stop. */
export type ServiceProbe = (label: string) => Promise<ServiceProbeResult | undefined>;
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

type CaptureResult =
	| { readonly kind: "ok"; readonly stdout: string; readonly stderr: string }
	| {
			readonly kind: "exit";
			readonly exitStatus: number;
			readonly stdout: string;
			readonly stderr: string;
	  }
	| { readonly kind: "timed_out"; readonly reason: string }
	| { readonly kind: "failed"; readonly reason: string };

async function capture(command: readonly string[], timeoutMs = SYSTEMD_JOB_PROBE_TIMEOUT_MS): Promise<CaptureResult> {
	const controller = new AbortController();
	const timeout = setTimeout(() => controller.abort(), timeoutMs);
	try {
		const child = Bun.spawn([...command], {
			stdin: "ignore",
			stdout: "pipe",
			stderr: "pipe",
			env: { ...process.env, LC_ALL: "C" },
		});
		const output = Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text()]).catch(
			() => undefined,
		);
		try {
			const status = await waitForChildExit(child, command, controller.signal);
			const captured = await output;
			if (captured === undefined) return { kind: "failed", reason: "could not read service manager output" };
			const [out, err] = captured;
			return status === 0
				? { kind: "ok", stdout: out, stderr: err }
				: { kind: "exit", exitStatus: status, stdout: out, stderr: err };
		} catch (error) {
			const reason = error instanceof Error ? error.message : String(error);
			return error instanceof CommandTimedOutError ? { kind: "timed_out", reason } : { kind: "failed", reason };
		}
	} catch (error) {
		return { kind: "failed", reason: error instanceof Error ? error.message : String(error) };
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
	return output.kind === "ok" ? parseSystemdJobs(output.stdout) : undefined;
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

function unknownProbe(reason: string): ServiceProbeUnknown {
	return { status: "unknown", reason };
}

function classifyDarwinProbe(captured: CaptureResult): ServiceProbeResult {
	if (captured.kind === "timed_out") return unknownProbe(`launchctl probe timed out: ${captured.reason}`);
	if (captured.kind === "failed") return unknownProbe(`launchctl probe failed: ${captured.reason}`);
	const output = `${captured.stdout}\n${captured.stderr}`;
	if (captured.kind === "exit") {
		if (/could not find service|service not found|no such process/i.test(output)) return { status: "stopped" };
		return unknownProbe(`launchctl probe exited with status ${captured.exitStatus}: ${output.trim() || "no output"}`);
	}
	const pidLines = captured.stdout.split(/\r?\n/).filter((line) => /^\s*pid\s*=/.test(line));
	if (pidLines.length > 0) {
		if (pidLines.length !== 1) return unknownProbe("launchctl probe returned multiple pid entries");
		const match = pidLines[0]?.match(/^\s*pid\s*=\s*(\d+);?\s*$/);
		if (match === null || match === undefined) return unknownProbe("launchctl probe returned a malformed pid entry");
		const pid = Number(match[1]);
		if (!Number.isSafeInteger(pid) || pid < 0) return unknownProbe("launchctl probe returned an invalid pid");
		return pid === 0 ? { status: "stopped" } : { pid };
	}
	if (/^\s*state\s*=\s*(?:not running|waiting|stopped)\s*$/m.test(captured.stdout)) return { status: "stopped" };
	return unknownProbe(
		`launchctl probe returned no running pid or explicit stopped state: ${captured.stdout.trim() || "empty output"}`,
	);
}

function classifyLinuxProbe(captured: CaptureResult): ServiceProbeResult {
	if (captured.kind === "timed_out") return unknownProbe(`systemctl probe timed out: ${captured.reason}`);
	if (captured.kind === "failed") return unknownProbe(`systemctl probe failed: ${captured.reason}`);
	if (captured.kind === "exit")
		return unknownProbe(
			`systemctl probe exited with status ${captured.exitStatus}: ${(captured.stderr || captured.stdout).trim() || "no output"}`,
		);
	const raw = captured.stdout.trim();
	if (!/^\d+$/.test(raw)) return unknownProbe(`systemctl probe returned invalid MainPID: ${raw || "empty output"}`);
	const pid = Number(raw);
	if (!Number.isSafeInteger(pid)) return unknownProbe(`systemctl probe returned invalid MainPID: ${raw}`);
	return pid === 0 ? { status: "stopped" } : { pid };
}

type NormalizedServiceProbe =
	| { readonly kind: "running"; readonly pid: number }
	| { readonly kind: "stopped" }
	| { readonly kind: "unknown"; readonly reason: string };

function serviceProbePid(result: ServiceProbeResult | undefined): number | undefined {
	if (result === undefined || !("pid" in result)) return undefined;
	return Number.isSafeInteger(result.pid) && result.pid > 0 ? result.pid : undefined;
}

function isServicePositivelyStopped(result: ServiceProbeResult | undefined): boolean {
	return result !== undefined && "status" in result && result.status === "stopped";
}

function normalizeServiceProbe(result: ServiceProbeResult | undefined): NormalizedServiceProbe {
	if (result === undefined) return { kind: "unknown", reason: "service manager probe returned no result" };
	if ("pid" in result) {
		const pid = serviceProbePid(result);
		return pid === undefined
			? { kind: "unknown", reason: `service manager returned invalid pid: ${String(result.pid)}` }
			: { kind: "running", pid };
	}
	if (result.status === "stopped") return { kind: "stopped" };
	return { kind: "unknown", reason: result.reason || "service manager probe was unavailable" };
}

/** Reads the current main PID directly from launchd or systemd, distinguishing a confirmed stop from unavailable evidence. */
export function defaultServiceProbe(platform: ServicePlatform, uid = process.getuid?.() ?? 0): ServiceProbe {
	return async (label) => {
		const spec = serviceSpecs().find((candidate) => candidate.label === label);
		if (spec === undefined) throw new Error(`unknown service label: ${label}`);
		const captured =
			platform === "darwin"
				? await capture(["launchctl", "print", `gui/${uid}/${label}`])
				: await capture(["systemctl", "--user", "show", "-p", "MainPID", "--value", systemdUnitName(spec)]);
		return platform === "darwin" ? classifyDarwinProbe(captured) : classifyLinuxProbe(captured);
	};
}

async function defaultBinaryModifiedAt(path: string): Promise<number> {
	return (await stat(path)).mtimeMs;
}

function isPendingOwnerRestartRejection(error: unknown): error is ProtocolError {
	return (
		error instanceof ProtocolError &&
		error.code === "verb_failed" &&
		error.message === "restart drain is being superseded by an owner restart"
	);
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
		if (options?.mode === "reattach" && isPendingOwnerRestartRejection(error)) {
			try {
				const transfer = await client.request<{ transferred?: unknown }>("gateway.restart.transfer", {
					restartId,
				});
				if (transfer.transferred === true) {
					// The pending owner now holds the inherited drain. Hand the
					// acknowledged transfer back to the release path like a reattached
					// lease so it persists drainTransferred without pending release.
					return {
						superseded: superseded.signal,
						assertActive: async () => {
							throw new Error("gateway restart drain was transferred to an owner restart");
						},
						assertTerminalDeliveries: async () => {
							throw new Error("gateway restart drain was transferred to an owner restart");
						},
						cancel: async () => "transferred",
						close: async () => {
							offSuperseded();
							await client.close();
						},
					};
				}
			} catch {
				// Preserve the pending-owner ProtocolError below so release recognizes
				// the rejected reattach instead of treating it as a generic failure.
			}
		}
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
		if (error instanceof ProtocolError && (error.code === "unknown_verb" || isPendingOwnerRestartRejection(error)))
			throw error;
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
		cancel: async (cancelOptions) => {
			const result = await client.request<{ cancelled?: unknown; transferred?: unknown }>(
				cancelOptions?.transferOnly ? "gateway.restart.transfer" : "gateway.restart.cancel",
				{ restartId },
			);
			if (cancelOptions?.transferOnly) {
				if (result.transferred !== true) throw new Error("gateway did not confirm restart-drain ownership transfer");
				return "transferred";
			}
			if (result.cancelled === true) return "cancelled";
			if (result.transferred === true) return "transferred";
			throw new Error("gateway did not confirm restart-drain cancellation");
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

function serviceStopCommand(
	platform: ServicePlatform,
	uid: number | undefined,
	label = "dev.gajaeway.broker",
): readonly string[] {
	const spec = serviceSpecs().find((candidate) => candidate.label === label);
	if (spec === undefined) throw new Error(`unknown service label: ${label}`);
	if (platform === "linux") return ["systemctl", "--user", "stop", systemdUnitName(spec)];
	const target = uid ?? process.getuid?.() ?? 0;
	return ["launchctl", "bootout", `gui/${target}/${label}`];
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
 * and persists the receipt after every transition. Once an update stops the
 * broker, replace the whole stack or stop the unverified gateway; never resume
 * an old gateway against a partially replaced broker.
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
		if (env.GAJAEWAY_HOME !== undefined) assertTrustedProjectEnvironment(["GAJAEWAY_HOME"], env);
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
	const mutation = { brokerMutated: false, gatewayVerified: false, managerUnsettled: false, superseded: false };
	const runContext: { cycleEligible: boolean; brokerReplacementIntentPersisted: boolean } = {
		cycleEligible: false,
		brokerReplacementIntentPersisted: false,
	};
	try {
		receipt = await runRestartStackWithLease(
			effectiveOptions,
			(drain, preparedReceipt) => {
				preparedDrain = { lease: drain, receipt: preparedReceipt };
			},
			mutation,
			runContext,
			trusted,
		);
		return receipt;
	} catch (error) {
		const completedReceipt = receipt ?? preparedDrain?.receipt;
		if (completedReceipt !== undefined && mutation.brokerMutated && !mutation.gatewayVerified) {
			markBrokerRecoveryRequired(
				completedReceipt,
				error instanceof Error ? error.message : String(error),
				options.now ?? Date.now,
			);
			try {
				await writeReceipt(options.home, completedReceipt);
			} catch (persistError) {
				console.error(
					`restart-stack indeterminate receipt persistence failed id=${options.id} detail=${persistError instanceof Error ? persistError.message : String(persistError)}`,
				);
			}
		}
		throw error;
	} finally {
		try {
			const completedReceipt = receipt ?? preparedDrain?.receipt;
			if (completedReceipt !== undefined) {
				const drainSuperseded = preparedDrain?.lease?.superseded.aborted === true || mutation.superseded;
				await releaseRestartDrain(
					preparedDrain?.lease,
					completedReceipt,
					options.id,
					options,
					mutation.managerUnsettled,
					drainSuperseded,
					runContext.brokerReplacementIntentPersisted,
				);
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

function legacyStoppedBrokerFailure(receipt: RestartReceipt, brokerStep: RestartStep | undefined): boolean {
	if (brokerStep === undefined) return false;
	if (receipt.state !== "failed" && receipt.state !== "stale") return false;
	if (brokerStep.result !== "failed" && brokerStep.result !== "stale") return false;
	if (brokerStep.brokerRecoveryState !== "not_attempted") return false;
	// Base producers recorded a successful broker stop followed by a failed start
	// (or another non-drain-rejection failure) under this reason; the broker is
	// still stopped and must be recovered before dispatch resumes.
	if (
		receipt.state === "failed" &&
		brokerStep.result === "failed" &&
		brokerStep.brokerRecoveryReason === "failure was not a drain-rejection error"
	)
		return true;
	// Base producers also recorded an unproven Darwin bootout under not_attempted
	// after successful provisioning or an attempted start/verification; retain the
	// fence only when persisted evidence shows that replacement work began.
	if (brokerStep.brokerRecoveryReason === "broker was not successfully stopped") {
		if (brokerStep.result === "stale") return true;
		if (brokerStep.agentSync?.exitStatus === 0) return true;
		if (
			brokerStep.command !== undefined &&
			(brokerStep.agentSync !== undefined || typeof brokerStep.exitStatus === "number")
		)
			return true;
	}
	const detail = `${brokerStep.detail ?? ""}\n${receipt.detail ?? ""}`;
	return detail.includes("broker left stopped") || brokerStep.agentSync?.error === "broker_agent_unrecoverable";
}

function legacyStartedUnverifiedBrokerFailure(receipt: RestartReceipt, brokerStep: RestartStep | undefined): boolean {
	if (receipt.state !== "failed" && receipt.state !== "stale") return false;
	if (brokerStep === undefined) return false;
	if (brokerStep.result !== "failed" && brokerStep.result !== "stale") return false;
	return (
		brokerStep.brokerRecoveryState === "not_attempted" &&
		brokerStep.brokerRecoveryReason === "new broker was already started"
	);
}

function brokerRecoveryMarker(receipt: RestartReceipt): boolean {
	const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
	return (
		brokerStep?.brokerRecoveryState === "recovery_required" ||
		brokerStep?.brokerRecoveryState === "recovered" ||
		legacyStoppedBrokerFailure(receipt, brokerStep) ||
		legacyStartedUnverifiedBrokerFailure(receipt, brokerStep)
	);
}

function gatewayVerified(receipt: RestartReceipt): boolean {
	return receipt.steps.some((step) => step.label === "dev.gajaeway.gateway" && step.result === "ok");
}

function verifiedBrokerSyncWarning(receipt: RestartReceipt): boolean {
	const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
	return brokerStep?.result === "ok" && brokerStep.agentSync?.error !== undefined && gatewayVerified(receipt);
}

function finalizeVerifiedBrokerSyncWarning(
	receipt: RestartReceipt,
	now: () => number,
	drainOutcome: "cancelled" | "transferred",
): void {
	const outstanding = receipt.steps.filter((step) => step.result !== "ok" && step.result !== "skipped");
	const hasFailure = outstanding.some((step) => step.result !== "stale");
	receipt.state = !hasFailure && outstanding.some((step) => step.result === "stale") ? "stale" : "failed";
	receipt.finishedAt = new Date(now()).toISOString();
	const diagnostics = outstanding
		.map((step) => `${step.label} ${step.result}${step.detail === undefined ? "" : `: ${step.detail}`}`)
		.join("; ");
	const drainRelease =
		drainOutcome === "transferred"
			? "restart drain ownership transfer acknowledged"
			: "restart drain cancellation confirmed";
	receipt.detail = `${receipt.detail ?? "broker agent synchronization failed"}${diagnostics.length > 0 ? `; ${diagnostics}` : ""}; ${outstanding.length === 0 ? "full stack verified" : "replacement gateway verified"} and ${drainRelease}`;
	for (const step of receipt.steps) {
		if (step.label !== "dev.gajaeway.broker") continue;
		delete step.brokerRecoveryState;
		delete step.brokerRecoveryReason;
	}
}

function legacyUndrainedUpdateBrokerStop(receipt: RestartReceipt, brokerStep: RestartStep | undefined): boolean {
	// Base producers warned an update after the gateway rejected the drain RPC
	// and then restarted the broker without a prepared drain. Finalized failed
	// or stale receipts can skip the gateway after broker success, and a Darwin
	// broker-stop timeout leaves an indeterminate receipt; all retain the
	// unverified broker obligation.
	if (receipt.drainPrepared === true) return false;
	if (receipt.trigger !== "update") return false;
	if (typeof receipt.warning !== "string" || !receipt.warning.startsWith("running gateway lacks restart draining"))
		return false;
	if (
		receipt.state !== "running" &&
		receipt.state !== "indeterminate" &&
		receipt.state !== "failed" &&
		receipt.state !== "stale"
	)
		return false;
	return brokerStep !== undefined && brokerStep.result !== "skipped";
}

function brokerRecoveryRequired(receipt: RestartReceipt): boolean {
	if (receipt.operatorRecoveredAt !== undefined) return false;
	const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
	const explicitRecovery = brokerRecoveryMarker(receipt);
	const legacyUndrainedStop = legacyUndrainedUpdateBrokerStop(receipt, brokerStep);
	const preparedBroker = receipt.drainPrepared === true && brokerStep !== undefined && brokerStep.result !== "skipped";
	// Match the gateway classifier: only a finalized failed/stale receipt with a
	// terminal failed/stale broker step and no explicit marker is uncommitted.
	const finalizedUncommittedFailure =
		(receipt.state === "failed" || receipt.state === "stale") &&
		(brokerStep?.result === "failed" || brokerStep?.result === "stale") &&
		!explicitRecovery;
	return (
		(explicitRecovery || legacyUndrainedStop || (preparedBroker && !finalizedUncommittedFailure)) &&
		!gatewayVerified(receipt)
	);
}

function assertBrokerRecoveryNotPending(receipt: RestartReceipt | undefined): void {
	if (receipt === undefined) return;
	// A finalized base receipt can commit the broker before the gateway step ran
	// and carry no explicit marker; the prepared-broker classification preserves
	// that obligation on every admission path.
	if (
		(receipt.state === "running" ||
			receipt.state === "indeterminate" ||
			receipt.state === "failed" ||
			receipt.state === "stale") &&
		brokerRecoveryRequired(receipt)
	)
		throw new Error(`restart-stack ${receipt.id}: full-stack broker recovery is required before another restart`);
	if (receipt.drainReleasePending === true)
		throw new Error(`restart-stack ${receipt.id}: restart drain remains held; recover it before another restart`);
}

/** Clears a persisted restart fence only after an operator confirms the manager has no work in flight. */
export async function recoverRestartStack(options: RecoverRestartStackOptions): Promise<RestartReceipt> {
	if (!options.confirmServiceManagerSettled)
		throw new Error("restart-stack recovery requires --confirm-service-manager-settled");
	const lease = await acquireLease(options.home, "update");
	try {
		const receipt = await readRestartReceipt(options.home);
		const finalizedRecovery =
			receipt !== undefined &&
			(receipt.state === "failed" || receipt.state === "stale") &&
			brokerRecoveryRequired(receipt);
		const pendingRelease = receipt?.drainReleasePending === true;
		if (
			receipt === undefined ||
			(receipt.state !== "running" && receipt.state !== "indeterminate" && !finalizedRecovery && !pendingRelease)
		)
			throw new Error("restart-stack has no interrupted, indeterminate, or pending-release drain to recover");
		// The last receipt write can predate a successful broker stop/start. An
		// interrupted prepared broker step cannot prove the old gateway is safe.
		const recoveryRequired = brokerRecoveryRequired(receipt);
		const recoveryError =
			"full-stack broker recovery requires stopping the unverified gateway before releasing its drain";
		if (recoveryRequired && (await leaseHeld(options.home, "gateway"))) throw new Error(recoveryError);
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
				if (recoveryRequired) throw new Error(recoveryError);
				const result = await client.request<{ cancelled: boolean; transferred?: boolean }>("gateway.restart.cancel", {
					restartId: receipt.id,
				});
				const absenceOfDrainConfirmed =
					(receipt.drainReleased === true || receipt.drainTransferred === true) && result.transferred !== true;
				if (!result.cancelled && !absenceOfDrainConfirmed)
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
		receipt.drainPrepared = false;
		receipt.operatorRecoveredAt = new Date().toISOString();
		receipt.finishedAt = new Date().toISOString();
		receipt.detail = "operator recovered after confirming the service manager has no operation in flight";
		for (const step of receipt.steps) {
			if (step.label === "dev.gajaeway.broker" && step.brokerRecoveryState !== undefined) {
				delete step.brokerRecoveryState;
				delete step.brokerRecoveryReason;
			}
			if (step.result === "pending") {
				step.result = "skipped";
				step.detail = "not run; restart sequence was recovered by the operator";
			}
		}
		await writeReceipt(options.home, receipt);
		return receipt;
	} finally {
		await lease.release();
	}
}

function markBrokerReplacementCommitment(receipt: RestartReceipt): void {
	const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
	if (brokerStep !== undefined) brokerStep.brokerRecoveryState = "recovery_required";
}

function clearBrokerReplacementCommitment(receipt: RestartReceipt): void {
	const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
	if (brokerStep?.brokerRecoveryState !== "recovery_required") return;
	delete brokerStep.brokerRecoveryState;
	delete brokerStep.brokerRecoveryReason;
}

function markBrokerRecoveryRequired(receipt: RestartReceipt, reason: string, now: () => number): void {
	const context = receipt.detail ?? reason;
	receipt.state = "indeterminate";
	receipt.finishedAt = new Date(now()).toISOString();
	receipt.detail = context.includes("full-stack operator recovery")
		? context
		: `${context}; old gateway drain retained; full-stack operator recovery is required because the broker may have stopped before the replacement gateway verified`;
	const brokerStep = receipt.steps.find((step) => step.label === "dev.gajaeway.broker");
	if (brokerStep !== undefined) {
		brokerStep.brokerRecoveryState = "recovery_required";
		brokerStep.brokerRecoveryReason ??= reason;
	}
}

async function runRestartStackWithLease(
	options: RunRestartOptions,
	onDrainPrepared: (drain: RestartDrainLease, receipt: RestartReceipt) => void,
	mutation: { brokerMutated: boolean; gatewayVerified: boolean; managerUnsettled: boolean; superseded: boolean },
	runContext: { cycleEligible: boolean; brokerReplacementIntentPersisted: boolean },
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
			originalPids.set(spec.label, serviceProbePid(await probe(spec.label)));
	}

	const existing = await readRestartReceipt(options.home);
	assertBrokerRecoveryNotPending(existing);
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
	let ownerSuperseded = false;
	const isSuperseded = (): boolean => restartDrain?.superseded.aborted === true || ownerSuperseded;
	const supersededError = (): Error => {
		if (restartDrain?.superseded.aborted)
			return restartDrain.superseded.reason instanceof Error
				? restartDrain.superseded.reason
				: new Error("gateway restart drain was superseded");
		return new Error("gateway restart drain was superseded by an owner restart");
	};
	const markOwnerSuperseded = (): Error => {
		ownerSuperseded = true;
		mutation.superseded = true;
		return supersededError();
	};
	const assertNotSuperseded = (): void => {
		if (isSuperseded()) throw supersededError();
	};
	/** A successful update stop commits us to replacement, not another broker-dependent drain RPC. */
	let brokerStopSucceeded = false;
	/** Positive broker stop evidence, including a failed Darwin bootout with a stopped probe. */
	let brokerStopObserved = false;
	/** A timeout can mutate the broker without providing accepted stop evidence. */
	let brokerStopMayHaveMutated = false;
	/** The update or legacy-migration path selected the commit-on-replacement broker sequence. */
	let brokerReplacementSelected = false;
	/** Accepted or timed-out broker starts may commit replacement before verification. */
	let brokerReplacementMayHaveStarted = false;
	/** Positive stop evidence plus completed provisioning commits replacement before start. */
	let brokerReplacementProceeded = false;
	let replacementHalted = false;
	const brokerReplacementCommitted = (): boolean =>
		brokerStopMayHaveMutated ||
		(brokerReplacementSelected && (mutation.brokerMutated || brokerReplacementMayHaveStarted)) ||
		(brokerStopObserved && brokerReplacementProceeded);
	const brokerStepVerified = (): boolean =>
		receipt.steps.some((step) => step.label === "dev.gajaeway.broker" && step.result === "ok");
	const assertRestartDrain = async (): Promise<void> => {
		assertNotSuperseded();
		try {
			if (restartDrain !== undefined && !brokerStopMayHaveMutated && !mutation.gatewayVerified)
				await restartDrain.assertActive();
		} catch (error) {
			if (isPendingOwnerRestartRejection(error) && (brokerReplacementCommitted() || brokerStepVerified()))
				throw markOwnerSuperseded();
			assertNotSuperseded();
			throw error instanceof Error ? error : new Error(String(error));
		}
		assertNotSuperseded();
	};
	const assertRestartTerminalDeliveries = async (): Promise<void> => {
		assertNotSuperseded();
		try {
			if (restartDrain !== undefined) {
				const check = restartDrain.assertTerminalDeliveries;
				if (check === undefined) return;
				await check.call(restartDrain);
			}
		} catch (error) {
			if (isPendingOwnerRestartRejection(error)) throw markOwnerSuperseded();
			assertNotSuperseded();
			throw error instanceof Error ? error : new Error(String(error));
		}
		assertNotSuperseded();
	};
	type ServiceCommandOutcome =
		| { readonly kind: "exited"; readonly status: number }
		| {
				readonly kind: "timed_out";
				readonly settledByJobs: boolean;
				readonly status?: number;
				readonly reason: string;
		  };
	const acceptedExit = (outcome: ServiceCommandOutcome): outcome is { readonly kind: "exited"; readonly status: 0 } =>
		outcome.kind === "exited" && outcome.status === 0;
	const describeCommandFailure = (command: readonly string[], outcome: ServiceCommandOutcome): string =>
		outcome.kind === "exited"
			? `${command.join(" ")} exited with status ${outcome.status}`
			: `${command.join(" ")} timed out${outcome.settledByJobs ? " after systemd jobs settled" : ""} without an accepted exit: ${outcome.reason}`;
	const runSettledCommand = async (
		command: readonly string[],
		onTimedOut?: () => Promise<void>,
		indeterminateOnTimeout = false,
	): Promise<ServiceCommandOutcome> => {
		const controller = new AbortController();
		let timedOut = false;
		const timeout = setTimeout(() => {
			timedOut = true;
			controller.abort();
		}, commandTimeoutMs);
		let status: number | undefined;
		let failure: unknown;
		try {
			status = await runner(command, { signal: controller.signal });
		} catch (error) {
			failure = error;
		} finally {
			clearTimeout(timeout);
		}
		if (!timedOut) {
			if (failure !== undefined) throw failure;
			return { kind: "exited", status: status as number };
		}
		// Persist possible mutation before manager settlement or supersession can
		// interrupt processing. Empty/cancelled jobs cannot prove no stop occurred.
		await onTimedOut?.();
		const reason =
			failure instanceof Error
				? failure.message
				: `command timed out after ${commandTimeoutMs}ms: ${command.join(" ")}`;
		if (platform === "linux" && isSystemdServiceOperation(command)) {
			if (failure !== undefined) {
				if (!(await waitForSystemdServiceJobs(command)))
					throw new RestartOperationIndeterminateError(
						`systemd operation did not settle after command timeout: ${command.join(" ")}`,
					);
				return { kind: "timed_out", settledByJobs: true, reason };
			}
			return { kind: "timed_out", settledByJobs: false, status, reason };
		}
		if (platform === "darwin" && command[0] === "launchctl") {
			throw new RestartOperationIndeterminateError(
				`launchd operation could not be confirmed after command timeout: ${command.join(" ")}`,
			);
		}
		if (failure instanceof CommandUnsettledError) throw new RestartOperationIndeterminateError(failure.message);
		if (indeterminateOnTimeout)
			throw new RestartOperationIndeterminateError(
				`command timed out after ${commandTimeoutMs}ms: ${command.join(" ")}`,
			);
		throw new Error(`command timed out after ${commandTimeoutMs}ms: ${command.join(" ")}`);
	};
	const runServiceCommand = async (
		command: readonly string[],
		runOptions?: {
			readonly allowFailure?: boolean;
			readonly afterSettled?: (outcome: ServiceCommandOutcome) => void | Promise<void>;
			readonly onStart?: () => void;
			readonly onTimedOut?: () => Promise<void>;
			readonly indeterminateOnTimeout?: boolean;
		},
	): Promise<ServiceCommandOutcome> => {
		await assertRestartDrain();
		runOptions?.onStart?.();
		let outcome: ServiceCommandOutcome;
		try {
			outcome = await runSettledCommand(command, runOptions?.onTimedOut, runOptions?.indeterminateOnTimeout);
		} catch (error) {
			if (error instanceof RestartOperationIndeterminateError) mutation.managerUnsettled = true;
			throw error;
		}
		await runOptions?.afterSettled?.(outcome);
		// Keep the lease until the manager command settles; a pending owner restart
		// can then take over without racing the operation already in flight.
		assertNotSuperseded();
		return outcome;
	};
	if (installedBinDir !== undefined) {
		try {
			await removeStaleServices({
				binDir: installedBinDir,
				home: options.home,
				platform,
				uid: options.uid,
				env,
				...(options.launchAgentsDir === undefined ? {} : { launchAgentsDir: options.launchAgentsDir }),
				...(options.unitDir === undefined ? {} : { unitDir: options.unitDir }),
				run: async (command) => {
					const outcome = await runServiceCommand(command);
					if (outcome.kind !== "exited")
						throw new RestartOperationIndeterminateError(
							`stale service command timed out without an accepted exit: ${command.join(" ")}: ${outcome.reason}`,
						);
					return outcome.status;
				},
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
				run: async (command, runOptions) => {
					const outcome = await runServiceCommand(command, runOptions);
					if (outcome.kind !== "exited")
						throw new RestartOperationIndeterminateError(
							`broker retirement command timed out without an accepted exit: ${command.join(" ")}: ${outcome.reason}`,
						);
					return outcome.status;
				},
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

	try {
		for (const step of receipt.steps) {
			if (isSuperseded()) {
				if (receipt.state !== "failed" && receipt.state !== "stale") receipt.state = "indeterminate";
				receipt.detail ??= "gateway restart drain was superseded by an owner restart";
				if (brokerReplacementCommitted() && !mutation.gatewayVerified)
					markBrokerRecoveryRequired(receipt, receipt.detail, now);
			}
			// A failed dependent must not strand the old gateway after a committed
			// broker replacement. Preserve the failure while finishing the stack.
			if (isSuperseded() || replacementHalted || (receipt.state !== "running" && !brokerReplacementCommitted())) {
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
					brokerReplacementSelected = true;
					const provisionPaths = await validateBrokerProvisionPaths(brokerManifest);
					if ((brokerManifest?.version === 2 || brokerManifest?.version === 3) && provisionPaths === undefined) {
						throw new Error(
							`broker manifest version ${brokerManifest.version} is missing a valid source and dataSource; restore the manifest or run \`gajaeway setup --broker-agent --from <dir>\` before provisioning`,
						);
					}
					// A legacy undrained update has no drainPrepared fence, so persist a
					// conservative replacement obligation before the stop can mutate the broker.
					if (receipt.drainPrepared !== true && receipt.warning !== undefined) {
						markBrokerReplacementCommitment(receipt);
						try {
							await writeReceipt(options.home, receipt);
							runContext.brokerReplacementIntentPersisted = true;
						} catch (error) {
							clearBrokerReplacementCommitment(receipt);
							throw error;
						}
					}
					const stopCommand = serviceStopCommand(platform, options.uid);
					const stopOutcome = await runServiceCommand(stopCommand, {
						afterSettled: (outcome) => {
							mutation.managerUnsettled = false;
							brokerStopSucceeded = acceptedExit(outcome);
							if (brokerStopSucceeded) {
								brokerStopObserved = true;
								brokerStopMayHaveMutated = true;
								mutation.brokerMutated = true;
							}
						},
						onTimedOut: async () => {
							brokerStopMayHaveMutated = true;
							mutation.brokerMutated = true;
							// A persistence failure must not enable handoff before job settlement.
							mutation.managerUnsettled = true;
							markBrokerRecoveryRequired(receipt, "initial broker stop timed out without accepted stop evidence", now);
							await writeReceipt(options.home, receipt);
						},
					});
					const stopAccepted = acceptedExit(stopOutcome);
					brokerStopObserved =
						stopAccepted || (platform === "darwin" && isServicePositivelyStopped(await probe(step.label)));
					if (!brokerStopObserved) {
						// An exited stop without positive stop evidence proves no broker mutation.
						if (stopOutcome.kind === "exited") clearBrokerReplacementCommitment(receipt);
						throw new Error(
							stopOutcome.kind === "exited"
								? `${stopCommand.join(" ")} exited with status ${stopOutcome.status}`
								: `${stopCommand.join(" ")} timed out${stopOutcome.settledByJobs ? " after systemd jobs settled" : ""} without an accepted stop: ${stopOutcome.reason}`,
						);
					}
					// Positive stop evidence commits broker replacement before the
					// provisioning command's drain assertion. An accepted stop is already
					// mutation evidence; a Darwin failed bootout confirmed only by the probe
					// still needs a persisted recovery marker through that interval.
					brokerReplacementProceeded = true;
					if (!stopAccepted) {
						markBrokerReplacementCommitment(receipt);
						await writeReceipt(options.home, receipt);
					}
					// An absent launchd job permits normal provisioning, but a failed
					// bootout is not evidence that this update stopped the broker.
					if (!stopAccepted) brokerStopSucceeded = false;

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
					const provisionOutcome = await runServiceCommand(provisionCommand, {
						// Provisioning after positive stop evidence is a committed broker
						// replacement as soon as the command is issued, so a timeout or owner
						// supersession cannot misclassify it as an uncommitted failure.
						onStart: () => {
							if (brokerStopObserved) brokerReplacementProceeded = true;
						},
						indeterminateOnTimeout: true,
						afterSettled: async (outcome) => {
							if (outcome.kind !== "exited") return;
							const status = outcome.status;
							if (status === 4) brokerReplacementProceeded = false;
							step.agentSync = {
								command: provisionCommand,
								exitStatus: status,
								...(status === 1 || status === 3
									? { error: `broker-agent provision exited with status ${status}` }
									: status === 4
										? { error: "broker_agent_unrecoverable" }
										: {}),
							};
							if (status === 4) {
								delete step.command;
								step.exitStatus = 4;
								step.result = "failed";
								step.detail = "broker left stopped: broker_agent_unrecoverable; run gajaeway setup --broker-agent";
								// Provisioning can leave the broker stopped even after a rejected
								// bootout. Persist that independent obligation before supersession
								// can throw, without treating the stop as accepted mutation evidence.
								markBrokerRecoveryRequired(receipt, step.detail, now);
								await writeReceipt(options.home, receipt);
							}
						},
					});
					if (provisionOutcome.kind !== "exited") {
						if (brokerStopObserved) brokerReplacementProceeded = true;
						throw new RestartOperationIndeterminateError(describeCommandFailure(provisionCommand, provisionOutcome));
					}
					const provisionStatus = provisionOutcome.status;
					// Provisioning after positive stop evidence is a committed broker
					// replacement even when the subsequent bootstrap/start is rejected.
					if (brokerStopObserved && provisionStatus !== 4) brokerReplacementProceeded = true;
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
							const agentSync = step.agentSync ?? { command: provisionCommand, exitStatus: provisionStatus };
							step.agentSync = { ...agentSync, credentialNotice: notice };
							console.warn(notice);
						}
					}
					const startBroker = async (): Promise<void> => {
						const startCommand = serviceBootstrapCommand(options, platform, step.label);
						step.command = startCommand;
						issuedAt = now();
						const startOutcome = await runServiceCommand(startCommand, {
							afterSettled: (outcome) => {
								// A timeout cannot prove that the broker was not replaced. Commit
								// rollback/fencing protection before supersession can interrupt us.
								if (acceptedExit(outcome) || outcome.kind === "timed_out") {
									brokerReplacementMayHaveStarted = true;
									mutation.brokerMutated = true;
								}
							},
						});
						step.exitStatus = startOutcome.status;
						const startRejected =
							startOutcome.kind === "exited"
								? startOutcome.status !== 0
								: startOutcome.status !== undefined && startOutcome.status !== 0;
						if (startRejected) {
							step.result = "failed";
							step.detail = describeCommandFailure(startCommand, startOutcome);
						} else {
							// A settled restart still needs positive process verification before
							// it can claim the replacement broker started.
							await verifyStep(step, issuedAt);
							if (startOutcome.kind === "timed_out" && step.result !== "ok") {
								step.detail = `${step.detail ?? "broker start verification failed"}; ${describeCommandFailure(startCommand, startOutcome)}`;
							}
						}
					};
					if (provisionStatus === 4) {
						// Provisioning already marked the broker step failed with the
						// unrecoverable status; do not attempt to start it.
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
					let startTimeoutDetail: string | undefined;
					if (step.command !== undefined) {
						if (brokerStopMayHaveMutated && step.label === "dev.gajaeway.gateway" && !mutation.gatewayVerified)
							await assertRestartTerminalDeliveries();
						if (step.label === "dev.gajaeway.gateway") gatewayRestartAttempted = true;
						const markBrokerStart = (outcome: ServiceCommandOutcome): void => {
							if (step.label === "dev.gajaeway.broker" && (acceptedExit(outcome) || outcome.kind === "timed_out")) {
								brokerReplacementMayHaveStarted = true;
								mutation.brokerMutated = true;
							}
						};
						issuedAt = now();
						let command = step.command;
						let outcome = await runServiceCommand(command, { afterSettled: markBrokerStart });
						if (
							outcome.kind === "exited" &&
							outcome.status !== 0 &&
							platform === "darwin" &&
							isServicePositivelyStopped(await probe(step.label))
						) {
							command = serviceBootstrapCommand(options, platform, step.label);
							step.command = command;
							issuedAt = now();
							outcome = await runServiceCommand(command, { afterSettled: markBrokerStart });
						}
						step.exitStatus = outcome.status;
						const rejected =
							outcome.kind === "exited" ? outcome.status !== 0 : outcome.status !== undefined && outcome.status !== 0;
						if (rejected) {
							step.result = "failed";
							step.detail = describeCommandFailure(command, outcome);
						} else {
							if (outcome.kind === "timed_out") startTimeoutDetail = describeCommandFailure(command, outcome);
						}
					}
					if (step.result === "pending") await verifyStep(step, issuedAt);
					if (startTimeoutDetail !== undefined && step.result !== "ok") {
						step.detail = `${step.detail ?? "service start verification failed"}; ${startTimeoutDetail}`;
					}
				}
			} catch (error) {
				step.result = "failed";
				step.detail = error instanceof Error ? error.message : String(error);
				if (error instanceof RestartOperationIndeterminateError) {
					receipt.state = "indeterminate";
					receipt.detail ??= step.detail;
					replacementHalted = true;
				}
			}
			if (step.label === "dev.gajaeway.gateway" && step.result === "ok") mutation.gatewayVerified = true;
			if (brokerReplacementCommitted() && step.agentSync?.error !== undefined && step.result === "ok") {
				// Recoverable provisioning failures permit a coherent restart, but
				// successful process verification must not erase the failed agent sync.
				markBrokerRecoveryRequired(receipt, step.agentSync.error, now);
			}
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
				if (brokerReplacementCommitted())
					receipt.detail ??= `${step.detail ?? "service replacement failed"}; full-stack operator recovery is required`;

				// Restore the pin only before replacement could have started and when
				// the initial stop is not indeterminate. A rejected start after an
				// accepted stop can roll back; timeouts cannot establish that safety (#876).
				if (
					pinFlippedVersion !== undefined &&
					previousPinVersion !== undefined &&
					receipt.state === "failed" &&
					step.label === "dev.gajaeway.broker" &&
					(!brokerStopMayHaveMutated || brokerStopSucceeded) &&
					!brokerReplacementMayHaveStarted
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
			if (
				step.result !== "ok" &&
				step.result !== "skipped" &&
				!mutation.gatewayVerified &&
				(brokerReplacementCommitted() ||
					(receipt.drainPrepared === true && brokerReplacementMayHaveStarted) ||
					step.agentSync?.error === "broker_agent_unrecoverable")
			) {
				markBrokerRecoveryRequired(receipt, step.detail ?? receipt.detail ?? "unknown outcome", now);
			}
			if (
				brokerReplacementCommitted() &&
				step.result !== "ok" &&
				(step.label === "dev.gajaeway.broker" || step.label === "dev.gajaeway.gateway")
			)
				replacementHalted = true;
			if (
				step.label === "dev.gajaeway.gateway" &&
				step.result === "ok" &&
				receipt.state === "running" &&
				!receipt.steps.some(
					(candidate) =>
						candidate.label === "dev.gajaeway.broker" &&
						(candidate.result !== "ok" || candidate.agentSync?.error !== undefined),
				)
			)
				clearBrokerReplacementCommitment(receipt);
			markDrainReleasePending(receipt, mutation.gatewayVerified);
			await writeReceipt(options.home, receipt);
		}
		if (
			receipt.state === "running" &&
			(receipt.drainPrepared === true || brokerReplacementCommitted()) &&
			mutation.brokerMutated &&
			!mutation.gatewayVerified
		) {
			markBrokerRecoveryRequired(receipt, "broker step completed without a verified replacement gateway", now);
		}
		if (mutation.gatewayVerified && receipt.state !== "indeterminate") {
			const remainingStepsVerified = receipt.steps.every(
				(step) => step.label === "dev.gajaeway.broker" || step.result === "ok" || step.result === "skipped",
			);
			if (receipt.state === "running" || (brokerReplacementCommitted() && remainingStepsVerified))
				runContext.cycleEligible = true;
		}
		if (receipt.state !== "running") receipt.finishedAt = new Date(now()).toISOString();
		markDrainReleasePending(receipt, mutation.gatewayVerified);
		await writeReceipt(options.home, receipt);
		return receipt;
	} catch (error) {
		if (brokerReplacementCommitted() && !mutation.gatewayVerified)
			markBrokerRecoveryRequired(receipt, error instanceof Error ? error.message : String(error), now);
		throw error;
	} finally {
		if (brokerReplacementCommitted() && !mutation.gatewayVerified && !isSuperseded()) {
			// This also covers persistence/probe errors outside a service command.
			// Recovery markers alone do not make an old gateway safe to serve.
			markBrokerRecoveryRequired(receipt, receipt.detail ?? "replacement gateway did not verify", now);
			try {
				await stopAndVerify("dev.gajaeway.gateway");
				receipt.detail = `${receipt.detail}; unverified gateway stopped`;
			} catch (error) {
				receipt.detail = `${receipt.detail}; fail-closed gateway stop did not verify: ${error instanceof Error ? error.message : String(error)}`;
				if (!isSuperseded()) {
					// If the manager cannot stop the old gateway, remove the other
					// half of the unsafe pair rather than leave the new broker serving it.
					try {
						await stopAndVerify("dev.gajaeway.broker");
						receipt.detail = `${receipt.detail}; replacement broker stopped`;
					} catch (stopError) {
						receipt.detail = `${receipt.detail}; fail-closed broker stop did not verify: ${stopError instanceof Error ? stopError.message : String(stopError)}`;
					}
				}
			}
			try {
				await writeReceipt(options.home, receipt);
			} catch (error) {
				console.error(`restart-stack fail-closed receipt persistence failed id=${options.id} detail=${String(error)}`);
			}
		}
	}

	async function stopAndVerify(label: string): Promise<void> {
		const command = serviceStopCommand(platform, options.uid, label);
		const outcome = await runServiceCommand(command);
		const acceptedStopExit = acceptedExit(outcome);
		const stopSummary =
			outcome.kind === "exited"
				? `stop command exited with status ${outcome.status}`
				: `stop command timed out${outcome.settledByJobs ? " after systemd jobs settled" : ""} without an accepted exit`;
		const spec = serviceSpecs().find((candidate) => candidate.label === label);
		const leaseName = spec === undefined ? undefined : SERVICE_LEASES[spec.id];
		const deadline = now() + timeoutMs;
		let reason = "shutdown was not confirmed";
		for (;;) {
			assertNotSuperseded();
			let evidence: NormalizedServiceProbe;
			try {
				evidence = normalizeServiceProbe(await probe(label));
			} catch (error) {
				evidence = {
					kind: "unknown",
					reason: `service manager probe failed: ${error instanceof Error ? error.message : String(error)}`,
				};
			}
			let leaseLive = false;
			let leaseFailure: string | undefined;
			try {
				leaseLive = leaseName !== undefined && (await leaseHeld(options.home, leaseName));
			} catch (error) {
				leaseFailure = error instanceof Error ? error.message : String(error);
			}
			if (leaseFailure !== undefined) {
				reason = `service lease evidence unavailable: ${leaseFailure}`;
			} else if (leaseLive) {
				reason = `${label} lease is still held`;
				if (evidence.kind === "running") reason += `; service manager still reports pid ${evidence.pid}`;
				else if (evidence.kind === "unknown") reason += `; no positive shutdown evidence: ${evidence.reason}`;
			} else if (evidence.kind === "stopped") {
				// PID zero / launchd waiting may be an automatic-restart delay. Only
				// an accepted stop suppresses Restart=always / KeepAlive reliably.
				if (acceptedStopExit) return;
				reason =
					outcome.kind === "exited"
						? "manager stop was not accepted; no proof that an automatic restart is suppressed"
						: "manager stop timed out without accepted stop evidence; no proof that an automatic restart is suppressed";
			} else if (evidence.kind === "running") {
				reason = `${label} still active (pid ${evidence.pid})`;
			} else {
				reason = `no positive shutdown evidence: ${evidence.reason}`;
			}
			if (now() >= deadline)
				throw new Error(`${label} shutdown not confirmed after ${command.join(" ")} (${stopSummary}): ${reason}`);
			await sleep(pollMs);
		}
	}

	async function verifyStep(step: RestartStep, since: number): Promise<void> {
		const spec = serviceSpecs().find((candidate) => candidate.label === step.label);
		if (spec === undefined) throw new Error(`unknown service label: ${step.label}`);
		const leaseName = SERVICE_LEASES[spec.id];
		const binary = join(binDir, spec.binary);
		const binaryModifiedAt = leaseName === undefined ? undefined : await modifiedAt(binary);
		const deadline = now() + timeoutMs;
		for (;;) {
			assertNotSuperseded();
			const running = normalizeServiceProbe(await probe(step.label));
			const owner = leaseName === undefined ? undefined : await readLeaseOwner(options.home, leaseName);
			assertNotSuperseded();
			if (running.kind === "running") step.pid = running.pid;

			if (leaseName !== undefined) {
				step.binary = binary;
				step.binaryModifiedAt = new Date(binaryModifiedAt as number).toISOString();
				if (owner !== undefined) step.processStartedAt = owner.startedAt;
				const startedAt = owner === undefined ? Number.NaN : Date.parse(owner.startedAt);
				if (
					running.kind === "running" &&
					owner !== undefined &&
					running.pid === owner.pid &&
					Number.isFinite(startedAt) &&
					startedAt >= Math.max(since, binaryModifiedAt as number)
				) {
					step.result = "ok";
					delete step.detail;
					return;
				}
			} else if (running.kind === "running" && running.pid !== originalPids.get(step.label)) {
				step.result = "ok";
				delete step.detail;
				return;
			}

			if (now() >= deadline) {
				if (running.kind !== "running") {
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
	managerUnsettled: boolean,
	superseded: boolean,
	legacyInheritedDrain: boolean,
): Promise<void> {
	if (superseded && !managerUnsettled) {
		try {
			if (restartDrain === undefined) throw new Error("restart drain is unavailable for superseded handoff");
			const recoveryRequired = brokerRecoveryRequired(receipt);
			if (recoveryRequired) {
				markBrokerRecoveryRequired(
					receipt,
					receipt.detail ?? "broker replacement handed off before replacement gateway verification",
					options.now ?? Date.now,
				);
				await writeReceipt(options.home, receipt);
			}
			// Do not cancel admission if the owner already abandoned its takeover.
			// The gateway atomically transfers the existing fence or leaves it held.
			let handoff: "transferred" | "cancelled" | "unsupported-committed" = "transferred";
			try {
				const outcome = await restartDrain.cancel({ transferOnly: true });
				if (outcome === "cancelled") handoff = "cancelled";
			} catch (error) {
				if (!(error instanceof ProtocolError && error.code === "unknown_verb")) throw error;
				if (recoveryRequired) {
					// A legacy gateway cannot enforce transfer-only semantics. Never fall
					// back to its cancel verb here: that could release a committed fence.
					handoff = "unsupported-committed";
				} else {
					// Uncommitted legacy handoff: the old cancel verb transfers when an
					// owner takeover is pending and otherwise cancels an uncommitted drain.
					const legacyOutcome = await restartDrain.cancel();
					handoff = legacyOutcome === "cancelled" ? "cancelled" : "transferred";
				}
			}
			receipt.state = recoveryRequired || handoff === "unsupported-committed" ? "indeterminate" : "failed";
			receipt.finishedAt = new Date((options.now ?? Date.now)()).toISOString();
			receipt.detail =
				handoff === "unsupported-committed"
					? "gateway restart drain was superseded; running gateway does not support transfer-only restart-drain handoff; committed broker replacement remains fenced; full-stack operator recovery is required until the replacement gateway is verified"
					: handoff === "cancelled"
						? "gateway restart drain was superseded; legacy gateway cancelled the uncommitted drain"
						: "gateway restart drain was superseded; settled service operations handed off to an owner restart" +
							(recoveryRequired
								? "; committed broker replacement remains fenced; full-stack operator recovery is required until the replacement gateway is verified"
								: "");
			// Acknowledging ownership does not verify the replacement gateway. Keep
			// the original id and durable obligation usable by startup and --recover.
			if (handoff === "transferred") {
				receipt.drainTransferred = true;
				delete receipt.drainReleasePending;
			} else if (handoff === "cancelled") {
				receipt.drainReleased = true;
				delete receipt.drainReleasePending;
			}
			await writeReceipt(options.home, receipt);
		} catch (error) {
			receipt.state = "indeterminate";
			receipt.finishedAt = new Date((options.now ?? Date.now)()).toISOString();
			receipt.detail = `restart drain ownership transfer failed: ${error instanceof Error ? error.message : String(error)}`;
			await writeReceipt(options.home, receipt);
		} finally {
			await closeRestartDrain(restartDrain, restartId);
		}
		return;
	}
	const gatewayRestarted = receipt.steps.some((step) => step.label === "dev.gajaeway.gateway" && step.result === "ok");
	// A verified replacement gateway supersedes a broker-sync warning that made the
	// receipt indeterminate; it must still reattach and release its inherited drain,
	// even when a later step failed after gateway verification.
	const verifiedWarning = verifiedBrokerSyncWarning(receipt);
	// Legacy gateways without drain RPCs still create an inheritable receipt when a
	// provisioning warning marks it indeterminate before the replacement gateway boots.
	const shouldReattachDrain =
		gatewayRestarted &&
		(receipt.drainPrepared === true || (verifiedWarning && receipt.warning !== undefined) || legacyInheritedDrain);
	if (receipt.state === "indeterminate" && !verifiedWarning) {
		await closeRestartDrain(restartDrain, restartId);
		return;
	}
	if (shouldReattachDrain) {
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
		let drainOutcome: "cancelled" | "transferred" | "acknowledged" | undefined;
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
			const outcome = await reattached.cancel();
			drainOutcome = outcome === "transferred" ? "transferred" : outcome === "cancelled" ? "cancelled" : "acknowledged";
			if (
				(drainOutcome === "cancelled" || drainOutcome === "transferred") &&
				receipt.state === "indeterminate" &&
				verifiedBrokerSyncWarning(receipt) &&
				!managerUnsettled
			) {
				// Preserve the provisioning warning and any later step diagnostics
				// without leaving an inheritable drain after confirmed cancellation
				// or acknowledged ownership transfer.
				finalizeVerifiedBrokerSyncWarning(receipt, now, drainOutcome);
				await writeReceipt(options.home, receipt);
			}
		} catch (error) {
			receipt.state = "indeterminate";
			receipt.finishedAt = new Date().toISOString();
			receipt.detail = `restart drain reattachment failed: ${error instanceof Error ? error.message : String(error)}`;
			receipt.drainReleasePending = true;
			await writeReceipt(options.home, receipt);
			console.error(`restart drain reattachment failed id=${restartId} detail=${receipt.detail}`);
		} finally {
			await closeRestartDrain(reattached, restartId);
			await closeRestartDrain(restartDrain, restartId);
		}
		if (drainOutcome === "transferred") {
			// The owner restart owns the drain now. Clear the supervisor's
			// pending-release obligation and record the acknowledged handoff so
			// recovery can distinguish it from an unconfirmed cancellation.
			receipt.drainTransferred = true;
			delete receipt.drainReleasePending;
			await writeReceipt(options.home, receipt);
		} else if (drainOutcome === "cancelled" || drainOutcome === "acknowledged") {
			receipt.drainReleased = true;
			delete receipt.drainReleasePending;
			await writeReceipt(options.home, receipt);
		}
		return;
	}
	let drainCancelled = false;
	if (restartDrain !== undefined) {
		try {
			const outcome = await restartDrain.cancel();
			drainCancelled = outcome !== "transferred";
			if (outcome === "transferred") {
				const recoveryRequired = brokerRecoveryRequired(receipt);
				if (recoveryRequired) {
					markBrokerRecoveryRequired(
						receipt,
						receipt.detail ?? "broker replacement handed off before replacement gateway verification",
						options.now ?? Date.now,
					);
				}
				receipt.state = recoveryRequired ? "indeterminate" : "failed";
				receipt.finishedAt = new Date((options.now ?? Date.now)()).toISOString();
				receipt.detail =
					"gateway restart drain was handed off to an owner restart" +
					(recoveryRequired
						? "; committed broker replacement remains fenced; full-stack operator recovery is required until the replacement gateway is verified"
						: "");
				receipt.drainTransferred = true;
				delete receipt.drainReleasePending;
				await writeReceipt(options.home, receipt);
			}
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
	if (workerEnv.GAJAEWAY_HOME !== undefined) assertTrustedProjectEnvironment(["GAJAEWAY_HOME"], workerEnv);
	let servicesLease: Lease | undefined;
	try {
		if (!options.servicesLeaseHeld) servicesLease = await acquireLease(options.home, "services");
		// Fence the recovery check and publication against workers, but release before spawning one.
		const lease = await acquireLease(options.home, "update");
		let receipt: RestartReceipt;
		try {
			assertBrokerRecoveryNotPending(await readRestartReceipt(options.home));
			const engineConfig = await readServiceEngineConfig(options.home);
			receipt = newReceipt(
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
		} finally {
			await lease.release();
		}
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
	let lease: Lease;
	try {
		lease = await acquireLease(home, "update");
	} catch {
		// Another launcher or worker owns the update lease; never overwrite its receipt.
		return;
	}
	try {
		let current: RestartReceipt | undefined;
		try {
			current = await readRestartReceipt(home);
		} catch {
			// Unreadable evidence may belong to a committed recovery; leave it untouched.
			return;
		}
		if (current === undefined || current.id !== receipt.id || current.state !== "queued") return;
		receipt.state = "failed";
		receipt.finishedAt = new Date().toISOString();
		receipt.detail = detail;
		for (const step of receipt.steps) step.result = "skipped";
		await writeReceipt(home, receipt);
	} finally {
		await lease.release();
	}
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
