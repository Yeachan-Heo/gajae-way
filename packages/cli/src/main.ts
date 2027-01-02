#!/usr/bin/env bun

import { isAbsolute, join, resolve } from "node:path";

import { acquireLease, LeaseHeldError } from "@gajae-gateway/home";
import type {
	MonitorEventOperatorResult,
	MonitorEventRecord,
	MonitorInvalidRecord,
	MonitorRecord,
	MonitorScheduleProjection,
	MonitorUpdateParams,
	OpsCancelInboundParams,
	OpsCycleParams,
	OpsCycleResult,
	OpsDeliveriesParams,
	OpsDeliveriesResult,
	OpsHoldsResult,
	OpsSloParams,
	OpsSloResult,
	SessionListParams,
	SessionListResult,
	WorkAnswersResult,
	WorkDirectiveResult,
	WorkJobsParams,
	WorkJobsResult,
	WorkProgressParams,
	WorkProgressResult,
	WorkQueueAddParams,
	WorkQueueAddResult,
	WorkQueueLimitResult,
	WorkQueueListResult,
	WorkQueueRemoveResult,
	WorkRetireResult,
	WorkRunResult,
	WorkStartParams,
	WorkStartResult,
	WorkStatusResult,
	WorkSteerResult,
} from "@gajae-gateway/protocol";
import {
	isWorkRefusalCause,
	LOOPBACK_ORIGIN,
	OPS_CYCLE_MAX_LIMIT,
	OPS_HOLDS_MAX_LIMIT,
	originKey,
	ProtocolError,
	parseOpsCancelInboundParams,
	SESSION_LIST_MAX_LIMIT,
	WORK_JOBS_MAX_LIMIT,
	WORK_PROGRESS_MAX_LIMIT,
} from "@gajae-gateway/protocol";
import { GajaewayClient } from "@gajae-gateway/sdk";
import pkg from "../package.json";
import { type RunConnectOptions, runConnect } from "./connect";
import { effectiveGatewaySocketPath, probeGatewayStatus, readGatewayStatus } from "./gateway-status";
import type { GjcInstallRunner } from "./gjc-install";
import { defaultHealthcheckStatePath, HEALTHCHECK_PROBE_TIMEOUT_MS, runHealthcheck } from "./healthcheck";
import {
	columnNames,
	type ListOptions,
	MONITOR_COLUMNS,
	type MonitorListRow,
	parseListOptions,
	renderList,
	renderTable,
	SESSION_COLUMNS,
	type SessionListRow,
} from "./list";
import { migrate, parseMigrateArgs } from "./migrate";
import { assertTrustedProjectEnvironment } from "./project-dotenv";
import {
	effectiveRestartState,
	type LaunchRestartOptions,
	launchRestartStack,
	type RunRestartOptions,
	readRestartReceipt,
	recoverRestartStack,
	renderRestartReceipt,
	runRestartStack,
} from "./restart-stack";
import {
	homeForEnvironment,
	type InstallServicesOptions,
	installPinnedGjcForServices,
	installServices,
	launchAgentBootstrapCommand,
	readServiceEngineConfig,
	type ServicePlatform,
	servicePinManifest,
	serviceUsage,
} from "./services";
import { type RunSetupOptions, runSetup } from "./setup";
import { type RunSpawnOptions, runSpawn } from "./spawn";
import { type DownOptions, runDown, runUp, type UpOptions } from "./up";
import { parseUpdateArgs, renderUpdate, runUpdate, type UpdateDeps } from "./update";
import { parseWorkAnswersArgs } from "./work-answers";

/**
 * Replaces C0 control characters (0x00–0x1f) and DEL (0x7f) with a space.
 * Use this to sanitize untrusted error messages before logging to prevent control-character smuggling.
 */
/** Replaces control characters so untrusted text prints without driving the terminal. */
function escapeControlCharacters(value: string): string {
	return value.replace(/[\p{Cc}\p{Cf}\p{Zl}\p{Zp}]/gu, (character) => {
		const code = character.codePointAt(0) ?? 0;
		return code <= 0xffff ? `\\u${code.toString(16).padStart(4, "0")}` : `\\u{${code.toString(16)}}`;
	});
}

function stripControlCharacters(value: string): string {
	let stripped = "";
	for (const character of value) {
		const code = character.codePointAt(0) ?? 0;
		if ((code >= 0 && code <= 0x1f) || code === 0x7f) {
			stripped += " ";
		} else {
			stripped += character;
		}
	}
	return stripped;
}

async function connectGatewaySocket(
	path: string,
	options: {
		readonly requestTimeoutMs?: number;
		readonly negotiationTimeoutMs?: number;
		readonly requiredCapabilities?: readonly string[];
	} = {},
): Promise<GajaewayClient> {
	const sessionToken = process.env.GAJAEWAY_SESSION_TOKEN?.trim();
	const operatorToken = process.env.GAJAEWAY_PROGRESS_TOKEN?.trim();
	return GajaewayClient.connectSocketWithBackoff(path, {
		...options,
		...(sessionToken ? { sessionToken } : {}),
		...(operatorToken ? { operatorToken } : {}),
		deadlineMs: 30_000,
	});
}

function successorRefusalMessage(error: unknown): string | undefined {
	if (!(error instanceof ProtocolError) || error.code !== "invalid_params") return undefined;
	const detail = error.detail;
	if (typeof detail !== "object" || detail === null || Array.isArray(detail) || !("reasonCode" in detail))
		return undefined;
	const reason = detail.reasonCode;
	if (error.message === "isolated successor refused") {
		switch (reason) {
			case "successor_name_already_bound":
			case "successor_source_changed":
			case "successor_already_authorized":
			case "successor_repository_mismatch":
			case "successor_request_mismatch":
			case "successor_report_owner_mismatch":
			case "successor_requires_missing_execution_end":
				return `${error.message}: ${reason}`;
		}
	}
	if (
		error.message === "successor already designated; inspect the original linked lane" &&
		reason === "successor_already_authorized"
	)
		return `${error.message}: successor_already_authorized`;
	if (error.message === "successor checkout does not match the reviewed commit" && reason === "successor_base_mismatch")
		return `${error.message}: successor_base_mismatch`;
	return undefined;
}

export function socketPath(home = homeForEnvironment(process.env)): string {
	return join(home, "gateway.sock");
}

/**
 * Every dispatchable top-level subcommand. An empty argv used to fall through
 * the switch into the shared catch, which only *sets* an exit code — a probe
 * with no arguments has to terminate before `main` opens a gateway socket,
 * never after, so the list is checked up front.
 */
export const COMMANDS = [
	"status",
	"healthcheck",
	"shutdown",
	"chat",
	"daemon",
	"sessions",
	"ops",
	"memory",
	"monitors",
	"work",
	"services",
	"migrate",
	"update",
	"setup",
	"connect",
	"spawn",
	"up",
	"down",
] as const;

export const CLI_USAGE =
	"usage: gajaeway [--version] [--socket PATH] status [--ready]|healthcheck [--dry-run] [--json] [--timeout-ms N]|shutdown|chat|daemon run|sessions list [--json] [--fields a,b,c] [--limit N] [--offset N]|sessions inspect <originKey-or-index>|memory audit|memory search <query>|monitors ... (settle <eventId>|retry <eventId>|test <id> [--type T] [--payload J] [--wait[=SECONDS]])|work run|start <name> [--cwd DIR] [--repo PATH|URL [--base REF]] [--resume] [--model ID|--preset NAME] [--notify originKey (start only)] [--successor-of NAME --source-op REF --source-session ID --acknowledge-unresolved (start only; requires --repo and --base FULL_SHA; no --cwd/--resume)] <text>|work status <name> [--github-auth | --progress [--limit N] [--json]]|work steer <name> <text>|work retire [--force] <name>|work retire --all-dead|work jobs [--limit N] [--offset N]|ops backup <path>|ops deliveries [--since ISO] [--state S] [--limit N] [--json]|ops redeliver <deliveryId>|ops redeliver --since <iso>|ops cycle [--limit N] [--offset N] [--wait SECONDS] [--json]|ops integrity|ops restart-stack [--status|--recover --confirm-service-manager-settled]|services install|repair --bin-dir DIR [--launch-agents-dir DIR] [--unit-dir DIR] [--platform darwin|linux]|migrate [--source PATH] [--target PATH] [--dry-run]|update [--check] [--force] [--bin-dir DIR] [--no-restart]|setup [--from-env] [--engine gjc|agy] [--adapters discord,slack,telegram] [--owner ID] [--discord-app-id ID] [--open]|setup --slack-manifest [--name NAME] [--relay-url URL] [--json] [--open]|setup --status|setup --broker-agent [--from DIR]|connect slack [--relay-url URL] [--engine gjc|agy] [--owner ID] [--no-browser]|spawn [--scan-dir DIR]... [--name NAME] [--lang en|ko] [--dry-run] [--force] [--json]|up [--engine gjc|agy] [--adapters slack,discord,telegram] [--owner ID[,ID...]] [--discord-app-id ID] [--from-env] [--open] [--skip-setup] [--skip-spawn] [--name NAME] [--lang en|ko] [--bin-dir DIR] [--home DIR] [--timeout-ms N]|down (work run waits for a response; caller timeout does not end the attempt); cron timezone is an IANA zone and defaults to the gateway host's local timezone";

/** Usage errors exit 2, as `gajaeway-gateway` does; 1 stays a runtime failure. */
export const USAGE_EXIT_CODE = 2;

/** The usage text when `command` cannot be dispatched, undefined when it can. */
export function usageFor(command: string | undefined): string | undefined {
	return command !== undefined && (COMMANDS as readonly string[]).includes(command) ? undefined : CLI_USAGE;
}

export function parseArgs(args: string[]): { command?: string; rest: string[]; socket: string } {
	let socket = process.env.GAJAEWAY_SOCKET_PATH ?? socketPath();
	const rest: string[] = [];
	for (let i = 0; i < args.length; i++) {
		if (args[i] === "--socket") socket = args[++i] ?? socket;
		else rest.push(args[i]);
	}
	return { command: rest[0], rest: rest.slice(1), socket };
}

const STATUS_USAGE = "usage: gajaeway status [--ready]";

function parseStatusArgs(args: readonly string[]): { readonly requireReady: boolean } {
	let requireReady = false;
	for (const arg of args) {
		if (arg === "--ready") {
			if (requireReady) throw new Error(STATUS_USAGE);
			requireReady = true;
		} else throw new Error(STATUS_USAGE);
	}
	return { requireReady };
}

const HEALTHCHECK_USAGE = "usage: gajaeway healthcheck [--dry-run] [--json] [--timeout-ms N]";

interface ParsedHealthcheckArgs {
	readonly dryRun: boolean;
	readonly json: boolean;
	readonly timeoutMs: number;
}

function parseHealthcheckArgs(args: readonly string[]): ParsedHealthcheckArgs {
	let dryRun = false;
	let json = false;
	let timeoutMs = HEALTHCHECK_PROBE_TIMEOUT_MS;
	for (let index = 0; index < args.length; index++) {
		const flag = args[index];
		if (flag === "--dry-run") {
			if (dryRun) throw new Error(HEALTHCHECK_USAGE);
			dryRun = true;
		} else if (flag === "--json") {
			if (json) throw new Error(HEALTHCHECK_USAGE);
			json = true;
		} else if (flag === "--timeout-ms") {
			const value = args[++index];
			if (!value || !/^\d+$/.test(value)) throw new Error(HEALTHCHECK_USAGE);
			const parsed = Number(value);
			if (!Number.isSafeInteger(parsed) || parsed < 1 || parsed > 300_000) throw new Error(HEALTHCHECK_USAGE);
			timeoutMs = parsed;
		} else throw new Error(HEALTHCHECK_USAGE);
	}
	return { dryRun, json, timeoutMs };
}

const GATEWAY_SERVICE_LABEL = "dev.gajaeway.gateway";

export type GatewayServiceCommandRunner = (
	command: readonly string[],
	options?: { readonly silent?: boolean },
) => Promise<number> | number;

export interface RestartGatewayServiceOptions {
	readonly platform?: NodeJS.Platform;
	readonly uid?: number;
	readonly env?: NodeJS.ProcessEnv;
	readonly launchAgentsDir?: string;
	readonly runner?: GatewayServiceCommandRunner;
}

async function runServiceCommand(
	command: readonly string[],
	options: { readonly silent?: boolean } = {},
): Promise<number> {
	const child = Bun.spawn([...command], {
		stdout: options.silent ? "ignore" : "inherit",
		stderr: options.silent ? "ignore" : "inherit",
	});
	return child.exited;
}

export async function restartGatewayService(options: RestartGatewayServiceOptions = {}): Promise<void> {
	const platform = options.platform ?? process.platform;
	const runner = options.runner ?? runServiceCommand;
	if (platform !== "darwin") {
		const command = ["systemctl", "--user", "restart", "gajaeway-gateway.service"];
		const code = await runner(command);
		if (code !== 0) throw new Error(`${command.join(" ")} exited with status ${code}`);
		return;
	}
	const uid = options.uid ?? process.getuid?.() ?? 0;
	const target = `gui/${uid}`;
	const kickstart = ["launchctl", "kickstart", "-k", `${target}/${GATEWAY_SERVICE_LABEL}`];
	const kickstartCode = await runner(kickstart);
	if (kickstartCode === 0) return;
	// launchctl kickstart only works for a loaded job. An installed but unloaded
	// LaunchAgent is bootstrapped from its matching plist, matching restart-stack.
	const probeCode = await runner(["launchctl", "print", `${target}/${GATEWAY_SERVICE_LABEL}`], { silent: true });
	if (probeCode !== 0) {
		const bootstrap = launchAgentBootstrapCommand({
			label: GATEWAY_SERVICE_LABEL,
			uid,
			env: options.env ?? process.env,
			...(options.launchAgentsDir === undefined ? {} : { launchAgentsDir: options.launchAgentsDir }),
		});
		const bootstrapCode = await runner(bootstrap);
		if (bootstrapCode === 0) return;
		throw new Error(`${bootstrap.join(" ")} exited with status ${bootstrapCode}`);
	}
	throw new Error(`${kickstart.join(" ")} exited with status ${kickstartCode}`);
}

export interface MainOptions {
	readonly services?: Pick<
		InstallServicesOptions,
		"loginPathRunner" | "writeFile" | "run" | "uid" | "reloadSystemd"
	> & {
		gjcInstallRunner?: GjcInstallRunner;
	};
	/** Test seams for `setup`: the platform fetch and the prompter. */
	readonly setup?: Pick<RunSetupOptions, "fetch" | "prompter" | "env" | "binDir" | "runBrokerAgent" | "openUrl">;
	/** Test seams for `connect`: the relay fetch, browser opener, and poll timing. */
	readonly connect?: Pick<RunConnectOptions, "fetch" | "env" | "openUrl" | "sleep" | "pollIntervalMs" | "log">;
	/** Test seams for `spawn`: workspace scanner command runner and logger. */
	readonly spawn?: Omit<RunSpawnOptions, "home">;
	/** Test seams for `up`: setup/spawn runners, probe, and detached process launcher. */
	readonly up?: Omit<UpOptions, "home" | "socket">;
	/** Test seams for `down`: gateway shutdown and PID signaler. */
	readonly down?: Omit<DownOptions, "home" | "socket">;
	/** Test seams for `ops restart-stack`; the real path spawns the service manager. */
	readonly restartStack?: {
		readonly launch?: Omit<LaunchRestartOptions, "home">;
		readonly run?: Omit<RunRestartOptions, "home" | "id">;
	};
	/** Test seams for `update`; the real path hits GitHub and the service manager. */
	readonly update?: UpdateDeps;
}

export type ServicesAction = "install" | "repair";

export interface ParsedServicesArgs {
	readonly action: ServicesAction;
	readonly binDir: string;
	readonly launchAgentsDir?: string;
	readonly unitDir?: string;
	readonly platform?: ServicePlatform;
}

export function parseServicesArgs(args: readonly string[]): ParsedServicesArgs {
	const action = args[0];
	if (action !== "install" && action !== "repair") throw new Error(serviceUsage());
	let binDir: string | undefined;
	let launchAgentsDir: string | undefined;
	let unitDir: string | undefined;
	let platform: ServicePlatform | undefined;
	for (let i = 1; i < args.length; i++) {
		const flag = args[i];
		if (flag === "--bin-dir" || flag === "--launch-agents-dir" || flag === "--unit-dir") {
			const value = args[++i];
			if (value === undefined || value.length === 0 || value.startsWith("--"))
				throw new Error(`${flag} expects a non-empty DIR`);
			if (flag === "--bin-dir") binDir = value;
			else if (flag === "--unit-dir") unitDir = value;
			else launchAgentsDir = value;
		} else if (flag === "--platform") {
			const value = args[++i];
			if (value !== "darwin" && value !== "linux") throw new Error("--platform expects darwin or linux");
			platform = value;
		} else throw new Error(`unknown option: ${flag}`);
	}
	if (binDir === undefined) throw new Error("services requires --bin-dir DIR");
	return {
		action,
		binDir,
		...(launchAgentsDir === undefined ? {} : { launchAgentsDir }),
		...(unitDir === undefined ? {} : { unitDir }),
		...(platform === undefined ? {} : { platform }),
	};
}

interface ParsedMonitorUpdateArgs {
	readonly monitorId: string;
	readonly params: Record<string, unknown>;
}

const MONITOR_UPDATE_USAGE =
	"usage: gajaeway monitors update <id> (--json '<partial MonitorSpec JSON>'|--schedule '<cron>' [--enabled true|false]|--enabled true|false [--schedule '<cron>'])";

function hasTriggerPreAuthorCheck(spec: unknown): boolean {
	if (spec === null || typeof spec !== "object" || Array.isArray(spec)) return false;
	const trigger = (spec as { trigger?: unknown }).trigger;
	if (trigger === null || typeof trigger !== "object" || Array.isArray(trigger)) return false;
	return (
		Object.hasOwn(trigger, "preAuthorCheck") && (trigger as { preAuthorCheck?: unknown }).preAuthorCheck !== undefined
	);
}

function parseMonitorUpdateArgs(args: readonly string[]): ParsedMonitorUpdateArgs {
	const [monitorId, ...options] = args;
	if (!monitorId || monitorId.startsWith("--") || options.length === 0) throw new Error(MONITOR_UPDATE_USAGE);

	let jsonPatch: Omit<MonitorUpdateParams, "monitorId"> | undefined;
	let schedule: string | undefined;
	let enabled: boolean | undefined;
	for (let i = 0; i < options.length; i++) {
		const option = options[i];
		if (option === "--json") {
			const value = options[++i];
			if (jsonPatch !== undefined || value === undefined || value.startsWith("--"))
				throw new Error(MONITOR_UPDATE_USAGE);
			let parsed: unknown;
			try {
				parsed = JSON.parse(value);
			} catch {
				throw new Error(MONITOR_UPDATE_USAGE);
			}
			if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) throw new Error(MONITOR_UPDATE_USAGE);
			if (Object.hasOwn(parsed, "canonicalRepository"))
				throw new Error(
					"monitor canonicalRepository is immutable for an existing monitor; create a new monitor ID to bind or change repository scope",
				);
			jsonPatch = parsed as Omit<MonitorUpdateParams, "monitorId">;
		} else if (option === "--schedule") {
			const value = options[++i];
			if (schedule !== undefined || !value || value.startsWith("--")) throw new Error(MONITOR_UPDATE_USAGE);
			schedule = value;
		} else if (option === "--enabled") {
			const value = options[++i];
			if (enabled !== undefined || (value !== "true" && value !== "false")) throw new Error(MONITOR_UPDATE_USAGE);
			enabled = value === "true";
		} else throw new Error(MONITOR_UPDATE_USAGE);
	}

	if (jsonPatch !== undefined && (schedule !== undefined || enabled !== undefined))
		throw new Error(MONITOR_UPDATE_USAGE);
	if (jsonPatch !== undefined) return { monitorId, params: { ...jsonPatch, monitorId } };
	return {
		monitorId,
		params: {
			monitorId,
			...(schedule === undefined ? {} : { schedule }),
			...(enabled === undefined ? {} : { enabled }),
		},
	};
}

interface ParsedMonitorTestArgs {
	readonly monitorId: string;
	readonly eventType?: string;
	readonly payload: unknown;
	readonly waitSeconds?: number;
}

const MONITOR_TEST_USAGE = "usage: gajaeway monitors test <id> [--type T] [--payload J] [--wait[=SECONDS]]";
const MONITOR_WAIT_ERROR = `${MONITOR_TEST_USAGE}\n--wait expects a finite non-negative integer up to 86400`;
const MONITOR_OPERATOR_USAGE = "usage: gajaeway monitors settle <eventId>|retry <eventId>";
const MONITOR_RESOLVE_USAGE = "usage: gajaeway monitors resolve <eventId> --evidence <text>";

function parseMonitorEventOperatorArgs(args: readonly string[]): string {
	const eventId = args[0];
	if (args.length !== 1 || !eventId?.trim() || eventId.startsWith("--")) throw new Error(MONITOR_OPERATOR_USAGE);
	return eventId;
}

function parseMonitorResolveArgs(args: readonly string[]): { eventId: string; evidence: string } {
	const eventId = args[0];
	if (!eventId?.trim() || eventId.startsWith("--")) throw new Error(MONITOR_RESOLVE_USAGE);
	let evidence: string | undefined;
	for (let i = 1; i < args.length; i++) {
		const flag = args[i];
		if (flag !== "--evidence" || evidence !== undefined) throw new Error(MONITOR_RESOLVE_USAGE);
		const value = args[++i];
		if (value === undefined || !value.trim() || value.startsWith("--"))
			throw new Error(`${MONITOR_RESOLVE_USAGE}\n--evidence requires the operator's verification text`);
		evidence = value;
	}
	if (evidence === undefined) throw new Error(MONITOR_RESOLVE_USAGE);
	return { eventId, evidence };
}

function parseMonitorTestArgs(args: readonly string[]): ParsedMonitorTestArgs {
	const [monitorId, ...flags] = args;
	if (!monitorId || monitorId.startsWith("--")) throw new Error(MONITOR_TEST_USAGE);
	let eventType: string | undefined;
	let payload: unknown = {};
	let waitSeconds: number | undefined;
	const seen = new Set<string>();
	for (let i = 0; i < flags.length; i++) {
		const flag = flags[i];
		if (flag === "--type" || flag === "--payload") {
			if (seen.has(flag)) throw new Error(`${MONITOR_TEST_USAGE}\nduplicate ${flag}`);
			seen.add(flag);
			const value = flags[++i];
			if (value === undefined || value.length === 0 || value.startsWith("--"))
				throw new Error(`${MONITOR_TEST_USAGE}\n${flag} requires a value`);
			if (flag === "--type") eventType = value;
			else payload = JSON.parse(value);
		} else if (flag === "--wait" || flag.startsWith("--wait=")) {
			if (seen.has("--wait")) throw new Error(`${MONITOR_TEST_USAGE}\nduplicate --wait`);
			seen.add("--wait");
			const value = flag === "--wait" ? undefined : flag.slice("--wait=".length);
			if (value === undefined) waitSeconds = 30;
			else {
				if (!/^\d+$/.test(value)) throw new Error(MONITOR_WAIT_ERROR);
				const seconds = Number(value);
				if (!Number.isFinite(seconds) || !Number.isInteger(seconds) || seconds > 86_400)
					throw new Error(MONITOR_WAIT_ERROR);
				waitSeconds = seconds;
			}
		} else throw new Error(`${MONITOR_TEST_USAGE}\nunknown argument: ${flag}`);
	}
	return {
		monitorId,
		...(eventType === undefined ? {} : { eventType }),
		payload,
		...(waitSeconds === undefined ? {} : { waitSeconds }),
	};
}

const TERMINAL_MONITOR_STAGES = new Set(["delivered", "authored_no_delivery", "failed", "failed_no_retry", "skipped"]);

function waitForMonitorStage(client: GajaewayClient, eventId: string, timeoutSeconds: number): Promise<string> {
	return new Promise((resolve) => {
		let stage = "admitted";
		let settled = false;
		let timer: ReturnType<typeof setTimeout> | undefined;
		let unsubscribe: (() => void) | undefined;
		const finish = (): void => {
			if (settled) return;
			settled = true;
			if (timer !== undefined) clearTimeout(timer);
			unsubscribe?.();
			resolve(stage);
		};
		unsubscribe = client.on("monitor.event", (payload) => {
			if (typeof payload !== "object" || payload === null) return;
			const event = payload as Partial<MonitorEventRecord>;
			if (event.eventId !== eventId || typeof event.stage !== "string") return;
			stage = event.stage;
			if (TERMINAL_MONITOR_STAGES.has(stage)) finish();
		});
		// GajaewayClient.on may synchronously replay an event held before the
		// monitor.test response; if that event was terminal, clean up the now
		// installed listener rather than starting the timeout.
		if (settled) unsubscribe();
		else timer = setTimeout(finish, timeoutSeconds * 1000);
	});
}
/**
 * Operator runtime-cycle view (`gajaeway ops cycle`).
 *
 * Rendering contract:
 * - The aggregate phase line always prints.
 * - Any gate prints under `gates:` and forces exit code 1 — a gated cycle is
 *   never reported as healthy, so scripting cannot mistake it for idle.
 * - Session details are paged; gates and census totals cover the full home.
 * - `--json` emits the typed OpsCycleResult verbatim; the exit-code contract
 *   is identical.
 */
const OPS_CYCLE_PAGING_UNSUPPORTED =
	"ops.cycle paging is unsupported by the running gateway; restart the gateway after updating it";
const OPS_CYCLE_MONITOR_FAILURES_UNSUPPORTED =
	"ops.cycle monitor failure diagnostics are unsupported by the running gateway; restart the gateway after updating it";
const OPS_CYCLE_INBOX_RECONCILIATIONS_UNSUPPORTED =
	"ops.cycle inbox reconciliation diagnostics are unsupported by the running gateway; restart the gateway after updating it";

function hasCyclePagingMetadata(cycle: OpsCycleResult): boolean {
	return (
		Number.isSafeInteger(cycle.sessionsTotal) &&
		cycle.sessionsTotal >= 0 &&
		Number.isSafeInteger(cycle.sessionsOffset) &&
		cycle.sessionsOffset >= 0
	);
}

function requireCycleMonitorFailureDiagnostics(cycle: OpsCycleResult): void {
	if (!Array.isArray(cycle.monitorFailures)) throw new Error(OPS_CYCLE_MONITOR_FAILURES_UNSUPPORTED);
}

function requireCycleInboxReconciliationDiagnostics(cycle: OpsCycleResult): void {
	if (!Array.isArray(cycle.inboxReconciliations)) throw new Error(OPS_CYCLE_INBOX_RECONCILIATIONS_UNSUPPORTED);
}

export function renderCycle(cycle: OpsCycleResult): string[] {
	if (!hasCyclePagingMetadata(cycle)) throw new Error(OPS_CYCLE_PAGING_UNSUPPORTED);
	requireCycleMonitorFailureDiagnostics(cycle);
	requireCycleInboxReconciliationDiagnostics(cycle);
	const lines: string[] = [];
	lines.push(`phase: ${cycle.phase}`);
	if (cycle.gates.length > 0) lines.push(`gates: ${cycle.gates.join(", ")}`);
	else lines.push("gates: none");
	const gateObservations = cycle.gateObservations;
	if (cycle.gates.length > 0 && Array.isArray(gateObservations)) {
		const byGate = new Map(gateObservations.map((entry) => [entry.gate, entry]));
		for (const gate of cycle.gates) {
			const observation = byGate.get(gate);
			if (observation)
				lines.push(
					`gate ${gate}: observedSince ${observation.observedSince} sampledAgeMs=${observation.sampledAgeMs} (sampled age, not continuous degraded duration)`,
				);
		}
	}
	if (cycle.gateObservationPersistenceError)
		lines.push(`gate observation persistence error: ${cycle.gateObservationPersistenceError}`);
	lines.push(`generatedAt: ${cycle.generatedAt}`);
	lines.push(`instance: ${cycle.instanceId}`);
	lines.push(`inbound: pending=${cycle.pendingInbound} inflight=${cycle.inFlightInbound}`);
	lines.push(
		`context: unread=${cycle.contextDiff.unread} expired=${cycle.contextDiff.expired} truncated=${cycle.contextDiff.truncated} omitted_oldest=${cycle.contextDiff.omittedOldestAt ?? "-"} omitted_newest=${cycle.contextDiff.omittedNewestAt ?? "-"}`,
	);
	lines.push(
		`deliveries: pending=${cycle.deliveries.pending} inflight=${cycle.deliveries.inflight} confirmed=${cycle.deliveries.confirmed} failed_ambiguous=${cycle.deliveries.failedAmbiguous} expired=${cycle.deliveries.expired}`,
	);
	lines.push(
		`memory: queued=${cycle.memoryIntents.queued} written=${cycle.memoryIntents.written} committed=${cycle.memoryIntents.committed} receipted=${cycle.memoryIntents.receipted} quarantined=${cycle.memoryIntents.quarantined}${cycle.memoryClosing ? " (closing)" : ""}`,
	);
	if (cycle.memoryGitIndexLock) {
		const { path, ageMs } = cycle.memoryGitIndexLock;
		lines.push(`memory_git_index_lock: ${path} age=${Math.round(ageMs)}ms`);
	}
	if (cycle.agentDisk) {
		const { path, freeBytes, totalBytes } = cycle.agentDisk;
		const gib = (bytes: number) => (bytes / 1024 ** 3).toFixed(1);
		lines.push(
			freeBytes === null || totalBytes === null
				? `agent_disk: ${path} unobservable`
				: `agent_disk: ${path} free=${gib(freeBytes)}GiB total=${gib(totalBytes)}GiB`,
		);
	}
	if (cycle.laneDisk === null) lines.push("lane_disk: not observed");
	else if (cycle.laneDisk === undefined) {
		// Gateway omits laneDisk during staged update with --no-restart; older gateway
		// version does not yet support work-lane reclaim reporting. Restart to upgrade.
		lines.push("lane_disk: unsupported (restart gateway to upgrade)");
	} else {
		const disk = cycle.laneDisk;
		lines.push(
			`lane_disk: path=${disk.path} used_bytes=${disk.totalBytes ?? "unknown"} reclaimable_bytes=${disk.reclaimableBytes ?? "unknown"} free_bytes=${disk.filesystemFreeBytes ?? "unknown"} filesystem_bytes=${disk.filesystemTotalBytes ?? "unknown"} dirty_attempt_ended=${disk.dirtyAttemptEnded} unproven_landing_attempt_ended=${disk.unprovenLandingAttemptEnded} low_free=${disk.lowFreeDisk}`,
		);
	}
	if (cycle.brokerAgent !== null) {
		lines.push(`broker_agent: ${cycle.brokerAgent.status}`);
		for (const entry of cycle.brokerAgent.entries)
			if (entry.state !== "in_sync") lines.push(`broker_agent ${entry.name}: kind=${entry.kind} state=${entry.state}`);
	}
	const sloState = cycle.slo.ok
		? "ok"
		: cycle.slo.days.some((day) => day.status === "failed")
			? "failed"
			: cycle.slo.days.some((day) => day.status === "insufficient")
				? "insufficient"
				: "pending";
	lines.push(`slo: seven-day=${sloState}`);
	// Always rendered: an empty subsystem must be distinguishable from an absent one.
	lines.push(
		`monitors: ${cycle.monitorEvents.length ? cycle.monitorEvents.map((m) => `${m.stage}=${m.count}`).join(" ") : "none"}`,
	);
	if (cycle.monitorFailures.length === 0) lines.push("monitor failures: none");
	else {
		lines.push(`monitor failures (newest ${cycle.monitorFailures.length}):`);
		for (const failure of cycle.monitorFailures)
			lines.push(
				`  ${failure.failedAt} ${failure.code} event=${failure.eventId} monitor=${failure.monitorId} type=${failure.eventType} stage=${failure.stage} detail=${failure.detail}`,
			);
	}
	// A gateway that predates #688 omits the field; say so instead of implying no silence.
	if ((cycle as Partial<OpsCycleResult>).silentOrigins === undefined)
		lines.push("origin silence: not reported by the running gateway");
	else if (cycle.silentOrigins.length === 0) lines.push("origin silence: none");
	for (const silent of cycle.silentOrigins ?? []) {
		let silentLine = `origin silent: ${silent.originKey} unanswered=${silent.unanswered} oldest=${Math.floor(silent.oldestPendingAgeMs / 60_000)}m reason=${silent.holdReason}${silent.blockingOpRef ? ` op=${silent.blockingOpRef}` : ""}`;
		if (silent.pendingLaneReports && silent.pendingLaneReports > 0 && silent.oldestLaneReportAgeMs !== undefined) {
			silentLine += ` laneReports=${silent.pendingLaneReports} oldestLaneReport=${Math.floor(silent.oldestLaneReportAgeMs / 60_000)}m`;
		}
		lines.push(silentLine);
	}
	for (const item of cycle.inboxReconciliations)
		lines.push(
			`inbox reconciliation: ${item.originKey} message=${item.messageId} epoch=${item.sourceEpoch} op=${item.opRef} outcome=${item.outcome} reason=${item.reason} checked=${item.checkedAt} owner=${item.owner ?? "unconfigured"} semanticCompletion=${item.semanticCompletion}${item.intervention ? ` next=${item.intervention}` : ""}`,
		);
	if (cycle.monitorAuthoringLost.length > 0)
		lines.push(
			`monitor authoring lost: ${cycle.monitorAuthoringLost.map((m) => `${m.eventType}=${m.consecutive} (last ${m.lastFiredAt})`).join(" ")}`,
		);
	if (cycle.sessionsTotal > 0 && cycle.sessions.length === 0) {
		lines.push(`sessions: none at offset ${cycle.sessionsOffset} of ${cycle.sessionsTotal}`);
	} else if (cycle.sessions.length > 0) {
		const shownEnd = cycle.sessionsOffset + cycle.sessions.length;
		lines.push(
			`sessions: ${cycle.sessionsOffset + 1}-${shownEnd} of ${cycle.sessionsTotal}${shownEnd < cycle.sessionsTotal ? ` (next: --offset ${shownEnd})` : ""}`,
		);
		lines.push("INDEX  ORIGIN                                      EPOCH  SESSION      PENDING  UNSETTLED  OLDEST");
		for (const [index, session] of cycle.sessions.entries()) {
			const sessionId = session.sessionId === "" ? "(rebinding)" : session.sessionId.slice(0, 11);
			const oldest =
				session.oldestUnsettledAgeMs === null ? "-" : `${Math.round(session.oldestUnsettledAgeMs / 1000)}s`;
			lines.push(
				`${String(cycle.sessionsOffset + index).padEnd(6)} ${session.originKey.padEnd(43)} ${String(session.epoch).padEnd(6)} ${sessionId.padEnd(12)} ${String(session.pendingInbound).padEnd(8)} ${String(session.unsettledDeliveries).padEnd(10)} ${oldest}`,
			);
		}
	}
	return lines;
}

/**
 * Exit-code contract for `gajaeway ops cycle`: 0 only when the projection is
 * healthy. Extracted so the automation-facing contract is pinned by tests.
 */
export function cycleExitCode(cycle: OpsCycleResult): number {
	// A current gateway emits null until its first lane-disk observation; an
	// older gateway omits the field (undefined) and is not judged on it.
	return cycle.gates.length > 0 || cycle.laneDisk === null ? 1 : 0;
}

export function renderSlo(result: OpsSloResult): string[] {
	const message = result.ok
		? `SLO ok: ${result.days.length} consecutive UTC days`
		: result.days.some((day) => day.status === "failed")
			? "SLO failed: counted failure events or journal overflow"
			: result.days.some((day) => day.status === "insufficient")
				? "SLO insufficient: coverage or durable evidence is incomplete"
				: "SLO pending: an update window is still running; rerun later";
	const lines = [message];
	for (const day of result.days)
		lines.push(
			`${day.date} status=${day.status} coverage=${day.complete ? "complete" : "incomplete"} alive_ms=${day.aliveMs} max_gap_ms=${day.maxUncoveredGapMs} broker_unavailable=${day.broker_unavailable} persona_bind_failed=${day.persona_bind_failed} excluded=${day.excluded}`,
		);
	for (const window of result.windows)
		lines.push(
			`window id=${window.id} trigger=${window.trigger} state=${window.state} requested=${window.requestedAt} finished=${window.finishedAt ?? "-"} verified=${window.verified} eligible=${window.eligibleStart ?? "-"}..${window.eligibleEnd ?? "-"} over_cap_ms=${window.overCapMs}`,
		);
	return lines;
}

export function sloExitCode(result: OpsSloResult): number {
	return result.ok ? 0 : 1;
}

const OPS_USAGE =
	"usage: gajaeway ops backup <path>|deliveries [--since ISO] [--state S] [--limit N] [--json]|holds [--offset N] [--limit N] [--json]|redeliver <deliveryId>|redeliver --since <iso>|slo [--days N] [--json]|cycle [--limit N] [--offset N] [--wait SECONDS] [--json]|integrity|cancel-inbound --restart-id ID --message-id ID [--message-id ID ...]|restart-stack [--status|--recover --confirm-service-manager-settled]";

function parseOpsCancelInboundArgs(args: readonly string[]): OpsCancelInboundParams {
	let restartId: string | undefined;
	const messageIds: string[] = [];
	for (let index = 0; index < args.length; index++) {
		const flag = args[index];
		const value = args[++index];
		if (!value || value.startsWith("--")) throw new Error(OPS_USAGE);
		if (flag === "--restart-id" && restartId === undefined) restartId = value;
		else if (flag === "--message-id") messageIds.push(value);
		else throw new Error(OPS_USAGE);
	}
	return parseOpsCancelInboundParams({ restartId, messageIds });
}

const OPS_CYCLE_USAGE = "usage: gajaeway ops cycle [--limit N] [--offset N] [--wait SECONDS] [--json] (1-300 seconds)";

function parseOpsCycleArgs(args: readonly string[]): { params: OpsCycleParams; json: boolean; waitMs: number } {
	const params: { limit?: number; offset?: number } = {};
	let waitMs = 0;
	const seen = new Set<string>();
	let json = false;
	for (let index = 0; index < args.length; index++) {
		const flag = args[index];
		if (flag === "--json") {
			if (json) throw new Error(OPS_CYCLE_USAGE);
			json = true;
			continue;
		}
		if (flag !== "--limit" && flag !== "--offset" && flag !== "--wait") throw new Error(OPS_CYCLE_USAGE);
		if (seen.has(flag)) throw new Error(OPS_CYCLE_USAGE);
		seen.add(flag);
		const value = args[++index];
		if (!value || value.startsWith("--") || !/^\d+$/.test(value)) throw new Error(OPS_CYCLE_USAGE);
		const number = Number(value);
		if (!Number.isSafeInteger(number)) throw new Error(OPS_CYCLE_USAGE);
		if (flag === "--limit") {
			if (number < 1 || number > OPS_CYCLE_MAX_LIMIT) throw new Error(OPS_CYCLE_USAGE);
			params.limit = number;
		} else if (flag === "--wait") {
			if (number < 1 || number > 300) throw new Error(OPS_CYCLE_USAGE);
			waitMs = number * 1000;
		} else params.offset = number;
	}
	return { params, json, waitMs };
}

async function readCycle(client: GajaewayClient, params: OpsCycleParams, waitMs: number): Promise<OpsCycleResult> {
	async function snapshot() {
		const result = await client.opsCycle(params);
		if (!hasCyclePagingMetadata(result)) throw new Error(OPS_CYCLE_PAGING_UNSUPPORTED);
		requireCycleMonitorFailureDiagnostics(result);
		requireCycleInboxReconciliationDiagnostics(result);
		return result;
	}
	let result = await snapshot();
	if (!waitMs || !cycleExitCode(result)) return result;

	// Boot reconciliation runs asynchronously. Bound even a stalled follow-up
	// request; on expiry report the last gated snapshot, never a synthetic pass.
	const deadline = performance.now() + waitMs;
	let timer: ReturnType<typeof setTimeout> | undefined;
	const expired = new Promise<undefined>((resolve) => {
		timer = setTimeout(() => resolve(undefined), waitMs);
	});
	try {
		while (cycleExitCode(result)) {
			// A fractional final sleep can round down and spin requests until expiry.
			if (deadline - performance.now() <= 500) {
				await expired;
				break;
			}
			await Bun.sleep(500);
			if (performance.now() >= deadline) break;
			const next = await Promise.race([snapshot(), expired]);
			if (!next || performance.now() >= deadline) break;
			result = next;
		}
		return result;
	} finally {
		clearTimeout(timer);
	}
}

function parseOpsSloArgs(args: readonly string[]): { params: OpsSloParams; json: boolean } {
	let days = 7;
	let json = false;
	const seen = new Set<string>();
	for (let index = 0; index < args.length; index++) {
		const flag = args[index];
		if (flag === "--json") {
			if (json) throw new Error(OPS_USAGE);
			json = true;
			continue;
		}
		if (flag !== "--days" || seen.has(flag)) throw new Error(OPS_USAGE);
		seen.add(flag);
		const value = args[++index];
		if (!value || !/^\d+$/.test(value)) throw new Error(OPS_USAGE);
		days = Number(value);
		if (!Number.isSafeInteger(days) || days < 1 || days > 3_650) throw new Error(OPS_USAGE);
	}
	return { params: { days }, json };
}

function parseOpsDeliveriesArgs(args: readonly string[]): { params: OpsDeliveriesParams; json: boolean } {
	const params: { since?: string; state?: string; limit?: number } = {};
	const seen = new Set<string>();
	let json = false;
	for (let index = 0; index < args.length; index++) {
		const flag = args[index];
		if (flag === "--json") {
			if (json) throw new Error(OPS_USAGE);
			json = true;
			continue;
		}
		if (flag !== "--since" && flag !== "--state" && flag !== "--limit") throw new Error(OPS_USAGE);
		if (seen.has(flag)) throw new Error(OPS_USAGE);
		seen.add(flag);
		const value = args[++index];
		if (!value || value.startsWith("--")) throw new Error(OPS_USAGE);
		if (flag === "--since") {
			if (!Number.isFinite(Date.parse(value))) throw new Error(OPS_USAGE);
			params.since = value;
		} else if (flag === "--state") params.state = value;
		else {
			if (!/^\d+$/.test(value)) throw new Error(OPS_USAGE);
			const limit = Number(value);
			if (!Number.isSafeInteger(limit) || limit < 1 || limit > 500) throw new Error(OPS_USAGE);
			params.limit = limit;
		}
	}
	return { params, json };
}

/** `work jobs [--limit N] [--offset N]`, bounded like the gateway so a bad value is a usage error. */
function parseWorkJobsArgs(args: readonly string[], usage: string): WorkJobsParams {
	const params: { limit?: number; offset?: number } = {};
	for (let index = 0; index < args.length; index++) {
		const flag = args[index];
		const value = args[++index];
		if ((flag !== "--limit" && flag !== "--offset") || value === undefined || !/^\d+$/.test(value))
			throw new Error(usage);
		const key = flag === "--limit" ? "limit" : "offset";
		if (params[key] !== undefined) throw new Error(usage);
		const number = Number(value);
		if (!Number.isSafeInteger(number) || (key === "limit" && (number < 1 || number > WORK_JOBS_MAX_LIMIT)))
			throw new Error(usage);
		params[key] = number;
	}
	return params;
}

/**
 * `work status <name> [--github-auth | --progress [--limit N] [--json]]`. Undefined for the
 * plain durable status; anything else after the name is a usage error.
 */
function parseWorkProgressArgs(args: readonly string[], usage: string): { limit?: number; json: boolean } | undefined {
	if (args.length === 0) return undefined;
	let progress = false;
	let json = false;
	let limit: number | undefined;
	for (let index = 0; index < args.length; index++) {
		const flag = args[index];
		if (flag === "--progress" && !progress) progress = true;
		else if (flag === "--json" && !json) json = true;
		else if (flag === "--limit" && limit === undefined) {
			const value = args[++index];
			if (value === undefined || !/^\d+$/.test(value)) throw new Error(usage);
			limit = Number(value);
			if (!Number.isSafeInteger(limit) || limit < 1 || limit > WORK_PROGRESS_MAX_LIMIT) throw new Error(usage);
		} else throw new Error(usage);
	}
	if (!progress) throw new Error(usage);
	return { ...(limit === undefined ? {} : { limit }), json };
}

/** One line per item; the current state comes last so a tail-truncated shell still shows it. */
export function renderWorkProgress(result: WorkProgressResult): string[] {
	const oneLine = (text: string) =>
		text
			.replace(/\s+/g, " ")
			.replace(/[\p{Cc}\p{Cf}]/gu, (char) => `\\u{${(char.codePointAt(0) ?? char.charCodeAt(0)).toString(16)}}`)
			.trim();
	const call = (tool: WorkProgressResult["toolCalls"][number]) =>
		`${oneLine(tool.name)}${tool.intent ? ` ${JSON.stringify(oneLine(tool.intent))}` : ""}`;
	const attempt = result.attempt
		? ` attempt=${result.attempt.opRef} started=${result.attempt.startedAt}${result.attempt.endedAt ? ` ended=${result.attempt.endedAt} end=${result.attempt.endState ?? "-"}` : ""}`
		: "";
	const lines = [`lane ${result.name}: ${result.state} session=${result.sessionId || "-"}${attempt}`];
	const transcript = result.transcript;
	if (transcript.status === "unavailable") lines.push(`transcript: unavailable (${transcript.reason})`);
	else
		lines.push(
			`transcript: ${transcript.bytes}B, read last ${transcript.scannedBytes}B${transcript.complete ? "" : " (scan limit reached)"}${transcript.skippedRows > 0 ? `, ${transcript.skippedRows} rows skipped` : ""}`,
		);
	if (result.toolCalls.length > 0) {
		lines.push("tool calls (oldest first):");
		for (const tool of result.toolCalls) lines.push(`  ${tool.at ?? "-"} ${tool.status} ${call(tool)}`);
	}
	if (result.assistantTexts.length > 0) {
		lines.push("assistant (oldest first):");
		for (const text of result.assistantTexts) lines.push(`  ${text.at ?? "-"} ${oneLine(text.text)}`);
	}
	lines.push(`turn started: ${result.turnStartedAt ?? "-"}`);
	lines.push(
		result.toolInFlight
			? result.toolInFlight.status === "unknown"
				? `now running: unknown (unproven) ${call(result.toolInFlight)} since ${result.toolInFlight.at ?? "-"}`
				: `now running: ${call(result.toolInFlight)} since ${result.toolInFlight.at ?? "-"}`
			: transcript.status !== "ok"
				? "now running: unknown (transcript unavailable)"
				: !transcript.complete
					? "now running: unknown (transcript scan incomplete)"
					: transcript.skippedRows > 0 || result.toolCalls.some((tool) => tool.status === "unknown")
						? "now running: unknown (skipped transcript rows)"
						: "now running: no tool call",
	);
	return lines;
}

export function renderDeliveries(result: OpsDeliveriesResult): string[] {
	if (result.rows.length === 0) return ["deliveries: none"];
	return [
		`deliveries: ${result.rows.length}`,
		...result.rows.map(
			(row) =>
				`${row.createdAt} ${row.state} delivery=${row.deliveryId} turn=${row.turnId} origin=${row.originKey} conversation=${row.conversationId} lastError=${row.lastError ?? "-"} text=${JSON.stringify(row.textPrefix)}`,
		),
	];
}

const CHAT_TURN_TIMEOUT_MS = 30 * 60_000;

async function chat(socket: string): Promise<void> {
	let client: GajaewayClient;
	try {
		client = await connectGatewaySocket(socket);
	} catch {
		console.error(`Unable to connect to gateway socket ${socket}. Start the daemon out-of-band first.`);
		process.exitCode = 1;
		return;
	}
	const turnWaiters = new Map<string, () => void>();
	client.onChatMessage((message) => {
		console.log(message.text);
		if (message.final) turnWaiters.get(message.turnId)?.();
	});
	const sendAndWait = async (text: string): Promise<void> => {
		const { turnId } = await client.chatSend(LOOPBACK_ORIGIN, text);
		if (turnId === null) {
			console.error("(message was not engaged)");
			return;
		}
		// The gateway's own request wait is 30 minutes; a max-effort reasoning
		// turn routinely runs past two. Match the server so the REPL does not
		// abandon a turn the gateway is still delivering.
		await new Promise<void>((resolve) => {
			const timer = setTimeout(() => {
				turnWaiters.delete(turnId);
				console.error(`(turn timed out after ${CHAT_TURN_TIMEOUT_MS / 60_000}m)`);
				resolve();
			}, CHAT_TURN_TIMEOUT_MS);
			turnWaiters.set(turnId, () => {
				clearTimeout(timer);
				turnWaiters.delete(turnId);
				resolve();
			});
		});
	};
	const reader = Bun.stdin.stream().getReader();
	const decoder = new TextDecoder();
	let buffer = "";
	process.stdout.write("> ");
	try {
		while (true) {
			const { value, done } = await reader.read();
			if (done) break;
			buffer += decoder.decode(value, { stream: true });
			const lines = buffer.split(/\r?\n/);
			buffer = lines.pop() ?? "";
			for (const line of lines) {
				if (line === "/quit") return;
				if (line.trim()) await sendAndWait(line);
				process.stdout.write("> ");
			}
		}
	} finally {
		await client.close();
	}
}

export interface PollMemoryOpClock {
	/** Epoch ms used for the CLI wait deadline. Defaults to Date.now. */
	readonly now?: () => number;
	/** Wait between status polls. Defaults to setTimeout. */
	readonly sleep?: (ms: number) => Promise<void>;
}

/**
 * Poll for memory operation completion. Memory operations (audit, autolink) are
 * long-running and return an opRef immediately; this function polls for the result.
 * If the CLI wait expires before completion, report 'still running' instead of failure.
 */
export async function pollMemoryOp(
	client: Pick<GajaewayClient, "request">,
	opRef: string,
	maxWaitMs = 300_000, // 5 min default CLI timeout
	pollIntervalMs = 1_000,
	clock: PollMemoryOpClock = {},
): Promise<{ status: "completed" | "failed" | "still_running"; elapsedMs: number; result?: unknown; error?: string }> {
	const now = clock.now ?? Date.now;
	const sleep = clock.sleep ?? ((ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms)));
	const startTime = now();
	let operationElapsedMs = 0;

	while (now() - startTime < maxWaitMs) {
		const status = await client.request<{
			status: "pending" | "completed" | "failed";
			elapsedMs: number;
			result?: unknown;
			error?: string;
		}>("memory.status", { opRef });
		operationElapsedMs = status.elapsedMs;

		if (status.status === "completed") {
			return { status: "completed", elapsedMs: status.elapsedMs, result: status.result };
		}

		if (status.status === "failed") {
			return { status: "failed", elapsedMs: status.elapsedMs, error: status.error };
		}

		// Wait before polling again
		await sleep(pollIntervalMs);
	}

	// CLI wait expired, but operation may still be running on the server
	const waitedMs = now() - startTime;
	console.error(
		`memory operation still running (${Math.round(operationElapsedMs / 1000)}s operation elapsed; CLI wait ended after ${Math.round(waitedMs / 1000)}s).\nCheck status: gajaeway memory status ${opRef}`,
	);
	return { status: "still_running", elapsedMs: operationElapsedMs };
}

export async function main(args = process.argv.slice(2), options: MainOptions = {}): Promise<void> {
	const parsed = parseArgs(args);
	if (parsed.command === "--version" && parsed.rest.length === 0) {
		console.log(pkg.version);
		return;
	}
	const usage = usageFor(parsed.command);
	if (usage !== undefined) {
		console.error(usage);
		process.exit(USAGE_EXIT_CODE);
	}
	try {
		switch (parsed.command) {
			case "status": {
				const statusArgs = parseStatusArgs(parsed.rest);
				// A live gateway lease without a listening socket is booting/stopping, not wedged.
				// The fallback returns a degraded `starting` status with exit 0 instead of
				// hanging until an external liveness timeout restarts the gateway (#998).
				const status = await readGatewayStatus(parsed.socket, homeForEnvironment(process.env));
				console.log(JSON.stringify(status));
				// `--ready` is the readiness gate for service managers/Compose: the
				// starting/stopping fallback stays available to status callers, but only a
				// running gateway reporting readiness.ready=true is healthy.
				if (statusArgs.requireReady && (status.lifecycle !== undefined || status.readiness?.ready !== true))
					process.exitCode = 1;
				break;
			}
			case "healthcheck": {
				const healthcheck = parseHealthcheckArgs(parsed.rest);
				// Linux healthchecks restart through systemd and never consume the launchd directory.
				const launchAgentsDir = process.platform === "darwin" ? process.env.GAJAEWAY_LAUNCH_AGENTS_DIR : undefined;
				if (launchAgentsDir !== undefined) assertTrustedProjectEnvironment(["GAJAEWAY_LAUNCH_AGENTS_DIR"], process.env);
				const home = homeForEnvironment(process.env);
				const managedSocket = await effectiveGatewaySocketPath(home);
				const explicitSocketOverride = process.env.GAJAEWAY_SOCKET_PATH !== undefined || args.includes("--socket");
				let targetSocket: string;
				if (healthcheck.dryRun) {
					targetSocket = explicitSocketOverride ? parsed.socket : (managedSocket ?? parsed.socket);
				} else {
					if (managedSocket === undefined)
						throw new Error(
							`healthcheck cannot verify the managed gateway socket from ${join(home, "config.json")}; refusing automatic restart`,
						);
					if (explicitSocketOverride && resolve(parsed.socket) !== managedSocket)
						throw new Error(
							`healthcheck socket override ${parsed.socket} does not match managed gateway socket ${managedSocket}; refusing automatic restart`,
						);
					targetSocket = managedSocket;
				}
				const statePath = process.env.GAJAEWAY_HEALTHCHECK_STATE || defaultHealthcheckStatePath(process.env);
				const result = await runHealthcheck({
					statePath,
					timeoutMs: healthcheck.timeoutMs,
					dryRun: healthcheck.dryRun,
					probe: async () => {
						const probe = await probeGatewayStatus(targetSocket, home, healthcheck.timeoutMs, {
							observeServing: !healthcheck.dryRun,
						});
						if (probe.outcome === "healthy") return { outcome: "healthy" };
						if (probe.outcome === "inconclusive")
							return {
								outcome: "inconclusive",
								reason: probe.error ?? "gateway socket connect permission denied",
							};
						return { outcome: "failed" };
					},
					restart: () =>
						restartGatewayService({
							env: process.env,
							...(launchAgentsDir === undefined ? {} : { launchAgentsDir }),
						}),
					...(healthcheck.json ? { log: () => {} } : {}),
				});
				if (healthcheck.json) console.log(JSON.stringify(result));
				// Inconclusive probes (for example a sandbox permission denial) are neither
				// healthy nor a gateway failure; exit 75 (EX_TEMPFAIL) like other CLI
				// commands that report a distinct non-failure incomplete result.
				if (result.decision.action === "inconclusive") process.exitCode = 75;
				break;
			}
			case "shutdown": {
				const client = await connectGatewaySocket(parsed.socket);
				try {
					await client.shutdown();
				} finally {
					await client.close();
				}
				break;
			}
			case "chat":
				await chat(parsed.socket);
				break;
			case "daemon":
				if (parsed.rest[0] === "run")
					console.log("Launch the gateway out-of-band with: bun packages/gateway/src/main.ts daemon");
				else throw new Error("usage: gajaeway daemon run");
				break;
			// Flag validation happens before the socket connect so a bad
			// `--fields`/`--limit` fails fast without a running gateway.
			case "sessions": {
				const [command, selector] = parsed.rest;
				const sessionsUsage = `usage: gajaeway sessions list [--json] [--fields ${columnNames(SESSION_COLUMNS).join(",")}] [--limit N] [--offset N]|inspect <originKey-or-index>`;
				// The gateway pages and filters (#814): the unpaged list outgrew the
				// 1 MiB frame, so a client-side --limit could never make it fit.
				let listOptions: ListOptions | undefined;
				let params: SessionListParams;
				if (command === "list") {
					listOptions = parseListOptions(parsed.rest.slice(1), SESSION_COLUMNS);
					if (listOptions.limit !== undefined && (listOptions.limit < 1 || listOptions.limit > SESSION_LIST_MAX_LIMIT))
						throw new Error(`--limit expects 1..${SESSION_LIST_MAX_LIMIT}\n${sessionsUsage}`);
					// Explicit offset zero opts into paging even for a bare `sessions list`.
					params = {
						...(listOptions.limit === undefined ? {} : { limit: listOptions.limit }),
						...(listOptions.limit !== undefined && listOptions.offset === 0 ? {} : { offset: listOptions.offset }),
					};
				} else if (command === "inspect" && selector && parsed.rest.length === 2) {
					const index = Number(selector);
					if (Number.isInteger(index) && index < 0) throw new Error(`Unknown session: ${selector}`);
					params = Number.isInteger(index) ? { limit: 1, offset: index } : { limit: 1, originKey: selector };
				} else throw new Error(sessionsUsage);
				const client = await connectGatewaySocket(parsed.socket);
				try {
					const result = await client.request<SessionListResult>("session.list", params);
					if (
						!Number.isSafeInteger(result.total) ||
						!Number.isSafeInteger(result.offset) ||
						result.offset !== (params.offset ?? 0) ||
						!Array.isArray(result.sessions)
					)
						throw new Error(
							"Gateway does not support session paging; restart the gateway before listing or inspecting sessions",
						);
					if (command === "list") {
						for (const line of renderList(
							SESSION_COLUMNS,
							result.sessions satisfies readonly SessionListRow[],
							listOptions as ListOptions,
							{ key: "sessions", result, serverPageOffset: result.offset },
						))
							console.log(line);
						const shownEnd = result.offset + result.sessions.length;
						if (result.sessions.length === 0 && result.total > 0)
							console.error(`sessions: none at offset ${result.offset} of ${result.total}`);
						else if (result.offset > 0 || shownEnd < result.total)
							console.error(
								`sessions ${result.offset + 1}-${shownEnd} of ${result.total}${shownEnd < result.total ? ` (next: --offset ${shownEnd})` : ""}`,
							);
					} else {
						const session = result.sessions[0];
						if (
							result.sessions.length > 1 ||
							(params.originKey && session && originKey(session.origin) !== params.originKey)
						)
							throw new Error("Gateway did not honor the session inspection filter; restart the gateway");
						if (!session) throw new Error(`Unknown session: ${selector}`);
						console.log(`origin: ${originKey(session.origin)}`);
						console.log(`epoch: ${session.epoch}`);
						console.log(`createdAt: ${session.createdAt}`);
						console.log(`lastActivityAt: ${session.lastActivityAt ?? "-"}`);
						console.log(`bootstrapEpoch: ${session.bootstrap.epoch}`);
						console.log(`bootstrapPending: ${session.bootstrap.pending}`);
						console.log(`bootstrapAppliedAt: ${session.bootstrap.appliedAt ?? "-"}`);
						console.log(`bootstrapSections: ${session.bootstrap.includedSections.join(", ") || "-"}`);
						console.log(`bootstrapBytes: ${session.bootstrap.byteCount}`);
						console.log(`bootstrapTruncated: ${session.bootstrap.truncated}`);
						console.log(`bootstrapDiagnostics: ${session.bootstrap.diagnostics.join(", ") || "-"}`);
					}
				} finally {
					await client.close();
				}
				break;
			}
			case "ops": {
				const [command, path] = parsed.rest;
				if (
					command === undefined ||
					![
						"backup",
						"deliveries",
						"holds",
						"redeliver",
						"integrity",
						"slo",
						"cycle",
						"cancel-inbound",
						"restart-stack",
					].includes(command)
				)
					throw new Error(`unknown ops command: ${command ?? "(missing)"}\n${OPS_USAGE}`);
				const deliveries = command === "deliveries" ? parseOpsDeliveriesArgs(parsed.rest.slice(1)) : undefined;
				const slo = command === "slo" ? parseOpsSloArgs(parsed.rest.slice(1)) : undefined;
				const cycle = command === "cycle" ? parseOpsCycleArgs(parsed.rest.slice(1)) : undefined;
				const cancelInbound =
					command === "cancel-inbound" ? parseOpsCancelInboundArgs(parsed.rest.slice(1)) : undefined;
				if (command === "restart-stack") {
					// Deliberately socket-free: the reason to run this is a gateway that
					// has to come back, so it must not need the gateway to answer first.
					// It also runs detached: restarting the gateway kills a persona turn that
					// invoked it, which must not end the sequence half-applied (issue #54).
					const usage = "usage: gajaeway ops restart-stack [--status]|--recover --confirm-service-manager-settled";
					const flag = parsed.rest[1];
					const isWorkerLaunch = flag === "--run" && parsed.rest.length === 3 && parsed.rest[2] !== undefined;
					// The detached worker re-checks home provenance while it can still settle
					// a rejected queued receipt; direct launches reject project-dotenv homes.
					if (!isWorkerLaunch) assertTrustedProjectEnvironment(["GAJAEWAY_HOME"], process.env);
					const home = homeForEnvironment(process.env);
					if (flag === "--run" && parsed.rest.length === 3 && parsed.rest[2]) {
						const receipt = await runRestartStack({
							...options.restartStack?.run,
							home,
							id: parsed.rest[2],
							gatewaySocketPath: parsed.socket,
						});
						for (const line of renderRestartReceipt(receipt)) console.log(line);
						if (receipt.state !== "ok") process.exitCode = 1;
					} else if (flag === "--status" && parsed.rest.length === 2) {
						const receipt = await readRestartReceipt(home);
						if (receipt === undefined) throw new Error("no restart-stack receipt");
						const state = await effectiveRestartState(receipt, home);
						for (const line of renderRestartReceipt(receipt, state)) console.log(line);
						// Only a completed, verified sequence exits 0; queued or running is not yet success.
						if (state !== "ok") process.exitCode = 1;
					} else if (
						flag === "--recover" &&
						parsed.rest.length === 3 &&
						parsed.rest[2] === "--confirm-service-manager-settled"
					) {
						const receipt = await recoverRestartStack({
							home,
							gatewaySocketPath: parsed.socket,
							confirmServiceManagerSettled: true,
						});
						for (const line of renderRestartReceipt(receipt)) console.log(line);
						process.exitCode = 1;
					} else if (parsed.rest.length === 1) {
						const { receipt, supervisorPid } = await launchRestartStack({
							...options.restartStack?.launch,
							home,
							gatewaySocketPath: parsed.socket,
						});
						console.log(`restart-stack ${receipt.id}: queued (supervisor pid ${supervisorPid})`);
						console.log("read the outcome with: gajaeway ops restart-stack --status");
					} else throw new Error(usage);
					break;
				}
				if (command === "holds") {
					const rest = parsed.rest.slice(1);
					const params: { offset?: number; limit?: number } = {};
					const seen = new Set<string>();
					let valid = true;
					for (let index = 0; index < rest.length; index++) {
						const flag = rest[index]!;
						if (seen.has(flag)) {
							valid = false;
							break;
						}
						seen.add(flag);
						if (flag === "--json") continue;
						if (flag !== "--offset" && flag !== "--limit") {
							valid = false;
							break;
						}
						const value = rest[++index];
						const number = Number(value);
						if (
							!value ||
							!/^\d+$/.test(value) ||
							!Number.isSafeInteger(number) ||
							(flag === "--limit" && (number < 1 || number > OPS_HOLDS_MAX_LIMIT))
						) {
							valid = false;
							break;
						}
						if (flag === "--offset") params.offset = number;
						else params.limit = number;
					}
					const json = seen.has("--json");
					if (!valid) {
						console.error("usage: gajaeway ops holds [--offset N] [--limit N] [--json] (limit 1-20)");
						process.exitCode = USAGE_EXIT_CODE;
						break;
					}
					const client = await connectGatewaySocket(parsed.socket);
					try {
						const result = await client.request<OpsHoldsResult>("ops.holds", params);
						if (json) {
							console.log(JSON.stringify(result));
							break;
						}
						const holds = result.holds;
						if (holds.length === 0) {
							console.log(result.nextOffset === undefined ? "holds: none" : "holds: none in this page");
						}
						if (holds.length > 0)
							console.log("ORIGIN                                      OPREF  STATE     HELD      DRAIN");
						for (const hold of holds) {
							const held = hold.heldForMs === undefined ? "-" : `${Math.round(hold.heldForMs / 60_000)}m`;
							const drain = hold.wouldBlockDrain ? "blocks-drain" : "exempt";
							console.log(
								`${hold.originKey.padEnd(43)} ${hold.opRef.padEnd(30)} ${String(hold.turnState ?? "-").padEnd(9)} ${held.padEnd(9)} ${drain}${hold.parked ? " parked" : ""}`,
							);
						}
						if (result.nextOffset !== undefined)
							console.log(
								`continue: gajaeway ops holds --offset ${result.nextOffset}${params.limit === undefined ? "" : ` --limit ${params.limit}`}`,
							);
					} finally {
						await client.close();
					}
					break;
				}
				let redeliverParams: { deliveryId: string } | { since: string } | undefined;
				if (command === "redeliver") {
					if (parsed.rest.length === 2 && path && path !== "--since") redeliverParams = { deliveryId: path };
					else if (
						parsed.rest.length === 3 &&
						path === "--since" &&
						parsed.rest[2] &&
						Number.isFinite(Date.parse(parsed.rest[2]))
					)
						redeliverParams = { since: parsed.rest[2] };
					else throw new Error("usage: gajaeway ops redeliver <deliveryId>|--since <iso>");
				}
				const client = await connectGatewaySocket(parsed.socket);
				try {
					if (command === "backup" && path) console.log(JSON.stringify(await client.request("ops.backup", { path })));
					else if (deliveries) {
						const result = await client.opsDeliveries(deliveries.params);
						if (deliveries.json) console.log(JSON.stringify(result));
						else for (const line of renderDeliveries(result)) console.log(line);
					} else if (redeliverParams)
						console.log(JSON.stringify(await client.request("ops.redeliver", redeliverParams)));
					else if (cancelInbound) console.log(JSON.stringify(await client.opsCancelInbound(cancelInbound)));
					else if (command === "integrity") console.log(JSON.stringify(await client.request("ops.integrity")));
					else if (cycle) {
						const result = await readCycle(client, cycle.params, cycle.waitMs);
						if (cycle.json) console.log(JSON.stringify(result));
						else for (const line of renderCycle(result)) console.log(line);
						// Fail-closed: a gated/degraded cycle exits non-zero even though the
						// request itself succeeded, so scripts can never read it as healthy.
						process.exitCode = cycleExitCode(result);
					} else if (slo) {
						const result = await client.opsSlo(slo.params);
						if (slo.json) console.log(JSON.stringify(result));
						else for (const line of renderSlo(result)) console.log(line);
						process.exitCode = sloExitCode(result);
					} else throw new Error(OPS_USAGE);
				} finally {
					await client.close();
				}
				break;
			}
			case "memory": {
				const usage = "usage: gajaeway memory audit|autolink|search <query>|status <opRef>";
				// An unrecognised argument is refused before the socket is opened rather
				// than ignored: a run of `memory audit --fix` that silently degraded to a
				// plain audit would read as a repair attempt that reproduced the failure.
				if ((parsed.rest[0] === "audit" || parsed.rest[0] === "autolink") && parsed.rest.length > 1)
					throw new Error(`${usage} (unknown argument: ${parsed.rest[1]})`);
				if (parsed.rest[0] === "status" && parsed.rest.length < 2) throw new Error(`${usage} (status requires opRef)`);
				const client = await connectGatewaySocket(parsed.socket);
				try {
					if (parsed.rest[0] === "audit") {
						// Request audit operation; get opRef and poll for completion
						const initResp = await client.request<{ opRef: string }>("memory.audit");
						const poll = await pollMemoryOp(client, initResp.opRef);
						if (poll.status === "failed") {
							console.error(`audit failed after ${poll.elapsedMs}ms: ${poll.error}`);
							process.exitCode = 1;
						} else if (poll.status === "still_running") {
							// Operation is still running; exit with distinct code so it's not reported as failure
							process.exitCode = 75;
						} else {
							const auditResult = poll.result as { ok?: boolean; issues?: unknown[] };
							console.log(JSON.stringify(auditResult?.issues ?? []));
							console.error(`audit completed in ${poll.elapsedMs}ms`);
							if (!auditResult?.ok) process.exitCode = 1;
						}
					} else if (parsed.rest[0] === "autolink") {
						// Request autolink operation; get opRef and poll for completion
						const initResp = await client.request<{ opRef: string }>("memory.autolink");
						const poll = await pollMemoryOp(client, initResp.opRef);
						if (poll.status === "failed") {
							console.error(`autolink failed after ${poll.elapsedMs}ms: ${poll.error}`);
							process.exitCode = 1;
						} else if (poll.status === "still_running") {
							// Operation is still running; exit with distinct code so it's not reported as failure
							process.exitCode = 75;
						} else {
							console.log(JSON.stringify(poll.result));
						}
					} else if (parsed.rest[0] === "search" && parsed.rest.slice(1).join(" ")) {
						console.log(
							JSON.stringify(await client.request("memory.search", { query: parsed.rest.slice(1).join(" ") })),
						);
					} else if (parsed.rest[0] === "status" && parsed.rest[1]) {
						const opRef = parsed.rest[1];
						const result = await client.request<{
							status: "pending" | "completed" | "failed";
							elapsedMs: number;
							result?: unknown;
							error?: string;
						}>("memory.status", { opRef });
						if (result.status === "failed") {
							console.error(`operation ${opRef} failed after ${result.elapsedMs}ms: ${result.error}`);
							process.exitCode = 1;
						} else if (result.status === "completed") {
							console.log(JSON.stringify(result));
						} else {
							console.log(JSON.stringify({ status: result.status, elapsedMs: result.elapsedMs }));
						}
					} else throw new Error(usage);
				} finally {
					await client.close();
				}
				break;
			}
			case "monitors": {
				const [command, ...args] = parsed.rest;
				const listOptions = command === "list" ? parseListOptions(args, MONITOR_COLUMNS) : undefined;
				const update = command === "update" ? parseMonitorUpdateArgs(args) : undefined;
				const monitorTest = command === "test" ? parseMonitorTestArgs(args) : undefined;
				const operatorEventId =
					command === "settle" || command === "retry" ? parseMonitorEventOperatorArgs(args) : undefined;
				const resolution = command === "resolve" ? parseMonitorResolveArgs(args) : undefined;
				const client = await connectGatewaySocket(parsed.socket);
				try {
					if (command === "add" && args[0] === "--json" && args[1]) {
						const spec = JSON.parse(args[1]) as {
							continuousCoverage?: unknown;
							changeOnlyPolicy?: unknown;
							publication?: unknown;
							canonicalRepository?: unknown;
						};
						if (spec?.continuousCoverage === true && !client.negotiatedCapabilities.includes("monitor.coverage"))
							throw new Error(
								"gateway does not support continuousCoverage (missing capability monitor.coverage); restart it on a newer build first",
							);
						if (spec?.changeOnlyPolicy === true && !client.negotiatedCapabilities.includes("monitor.change-only"))
							throw new Error(
								"gateway does not support changeOnlyPolicy (missing capability monitor.change-only); restart it on a newer build first",
							);
						if (
							spec !== null &&
							typeof spec === "object" &&
							Object.hasOwn(spec, "publication") &&
							!client.negotiatedCapabilities.includes("monitor.publication")
						)
							throw new Error(
								"gateway does not support explicit monitor publication (missing capability monitor.publication); restart it on a newer build first",
							);
						if (
							spec !== null &&
							typeof spec === "object" &&
							Object.hasOwn(spec, "canonicalRepository") &&
							!client.negotiatedCapabilities.includes("monitor.canonical-repository")
						)
							throw new Error(
								"gateway does not support canonicalRepository (missing capability monitor.canonical-repository); restart it on a newer build first",
							);
						if (hasTriggerPreAuthorCheck(spec) && !client.negotiatedCapabilities.includes("monitor.pre-author-check"))
							throw new Error(
								"gateway does not support trigger.preAuthorCheck (missing capability monitor.pre-author-check); restart it on a newer build first",
							);
						console.log(JSON.stringify(await client.request("monitor.add", spec)));
					} else if (command === "update" && update) {
						const params = update.params as {
							changeOnlyPolicy?: unknown;
							publication?: unknown;
						};
						if (params.changeOnlyPolicy === true && !client.negotiatedCapabilities.includes("monitor.change-only"))
							throw new Error(
								"gateway does not support changeOnlyPolicy (missing capability monitor.change-only); restart it on a newer build first",
							);
						if (
							params !== null &&
							typeof params === "object" &&
							Object.hasOwn(params, "publication") &&
							!client.negotiatedCapabilities.includes("monitor.publication")
						)
							throw new Error(
								"gateway does not support explicit monitor publication (missing capability monitor.publication); restart it on a newer build first",
							);
						if (hasTriggerPreAuthorCheck(params) && !client.negotiatedCapabilities.includes("monitor.pre-author-check"))
							throw new Error(
								"gateway does not support trigger.preAuthorCheck (missing capability monitor.pre-author-check); restart it on a newer build first",
							);
						console.log(JSON.stringify(await client.request<{ monitorId: string }>("monitor.update", params)));
					} else if (command === "list") {
						const options = listOptions as ListOptions;
						const result = await client.request<{
							monitors: MonitorRecord[];
							schedules: Record<string, MonitorScheduleProjection>;
							invalid?: MonitorInvalidRecord[];
						}>("monitor.list");
						for (const bad of result.invalid ?? []) {
							const escapedId = stripControlCharacters(bad.monitorId);
							const escapedName = stripControlCharacters(bad.name);
							const escapedReason = stripControlCharacters(bad.reason);
							console.error(
								`invalid monitor ${escapedId} (${escapedName})${bad.loadable ? "" : " does not run"}: ${escapedReason}. ${
									bad.loadable
										? `Fix it with: gajaeway monitors update ${escapedId} --schedule "<five-field cron>"`
										: `Remove it with: gajaeway monitors remove ${escapedId}`
								}`,
							);
						}
						const rows: MonitorListRow[] = result.monitors.map((monitor) => ({
							monitor,
							schedule: result.schedules[monitor.monitorId] ?? null,
						}));
						for (const line of renderList(MONITOR_COLUMNS, rows, options, {
							key: "monitors",
							result,
							serializeRow: (row) => row.monitor,
						}))
							console.log(line);
					} else if (command === "inspect" && args[0])
						console.log(JSON.stringify(await client.request("monitor.inspect", { monitorId: args[0] })));
					else if (command === "remove" && args[0])
						console.log(JSON.stringify(await client.request("monitor.remove", { monitorId: args[0] })));
					else if (command === "test" && monitorTest) {
						const result = await client.request<{ eventId: string }>("monitor.test", {
							monitorId: monitorTest.monitorId,
							...(monitorTest.eventType === undefined ? {} : { eventType: monitorTest.eventType }),
							payload: monitorTest.payload,
						});
						if (monitorTest.waitSeconds === undefined) console.log(JSON.stringify(result));
						else {
							const stage = await waitForMonitorStage(client, result.eventId, monitorTest.waitSeconds);
							console.log(JSON.stringify({ eventId: result.eventId, stage }));
						}
					} else if ((command === "settle" || command === "retry") && operatorEventId !== undefined) {
						const result = await client.request<MonitorEventOperatorResult>(`monitor.${command}`, {
							eventId: operatorEventId,
						});
						console.log(JSON.stringify(result));
						if (!result.done) process.exitCode = 1;
					} else if (command === "resolve" && resolution !== undefined) {
						if (!client.negotiatedCapabilities.includes("monitor.settlement"))
							throw new Error(
								"gateway does not support monitor side-effect resolution (missing capability monitor.settlement); restart it on a newer build first",
							);
						const result = await client.request<MonitorEventOperatorResult>("monitor.resolve", {
							...resolution,
							operatorToken: process.env.GAJAEWAY_PROGRESS_TOKEN ?? "",
						});
						console.log(JSON.stringify(result));
						if (!result.done) process.exitCode = 1;
					} else
						throw new Error(
							`usage: gajaeway monitors add --json '<MonitorSpec json>'|update <id> (--json '<partial MonitorSpec JSON>'|--schedule '<cron>' [--enabled true|false]|--enabled true|false [--schedule '<cron>'])|list [--json] [--fields ${columnNames(MONITOR_COLUMNS).join(",")}] [--limit N] [--offset N]|inspect <id>|remove <id>|settle <eventId>|retry <eventId>|resolve <eventId> --evidence <text>|test <id> [--type T] [--payload J] [--wait[=SECONDS]]`,
						);
				} finally {
					await client.close();
				}
				break;
			}
			case "work": {
				const [command, ...args] = parsed.rest;
				if (command === "queue") {
					const usage =
						"usage: gajaeway work queue add <name> [--cwd DIR | --repo PATH|URL [--base REF]] [--model ID|--preset NAME] [--notify originKey] <task text>|list [--json]|remove <name>|limit [N]";
					const [action, ...rest] = args;
					const callerSessionId = process.env.GJC_SESSION_ID?.trim();
					const context = callerSessionId ? { callerSessionId } : {};
					let addParams: WorkQueueAddParams | undefined;
					let limit: number | undefined;
					if (action === "add") {
						const name = rest[0];
						let cwd: string | undefined;
						let repo: string | undefined;
						let base: string | undefined;
						let model: WorkQueueAddParams["model"];
						let notifyOriginKey: string | undefined;
						const textParts: string[] = [];
						for (let i = 1; i < rest.length; i++) {
							const arg = rest[i] as string;
							if (["--cwd", "--repo", "--base", "--model", "--preset", "--notify"].includes(arg)) {
								const value = rest[++i];
								if (!value?.trim() || value.startsWith("--")) throw new Error(usage);
								if (arg === "--cwd") {
									if (cwd !== undefined || !isAbsolute(value)) throw new Error(usage);
									cwd = value;
								} else if (arg === "--repo") {
									if (repo !== undefined) throw new Error(usage);
									repo = value.includes("://") || /^[^/@\s]+@[^:/\s]+:/.test(value) ? value : resolve(value);
								} else if (arg === "--base") {
									if (base !== undefined) throw new Error(usage);
									base = value;
								} else if (arg === "--notify") {
									if (notifyOriginKey !== undefined) throw new Error(usage);
									notifyOriginKey = value;
								} else {
									if (model !== undefined) throw new Error(`${usage}\n--model and --preset are mutually exclusive`);
									model = arg === "--preset" ? { preset: value } : value;
								}
							} else if (arg.startsWith("--")) throw new Error(usage);
							else textParts.push(arg);
						}
						const text = textParts.join(" ").trim();
						if (
							!name ||
							!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(name) ||
							!text ||
							(base !== undefined && repo === undefined) ||
							(cwd !== undefined && repo !== undefined)
						)
							throw new Error(usage);
						addParams = {
							name,
							text,
							...context,
							...(cwd === undefined ? {} : { cwd }),
							...(repo === undefined ? {} : { repo }),
							...(base === undefined ? {} : { base }),
							...(model === undefined ? {} : { model }),
							...(notifyOriginKey === undefined ? {} : { notifyOriginKey }),
						};
					} else if (action === "list") {
						if (rest.length > 1 || (rest.length === 1 && rest[0] !== "--json")) throw new Error(usage);
					} else if (action === "remove") {
						if (rest.length !== 1 || !/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(rest[0] as string))
							throw new Error(usage);
					} else if (action === "limit") {
						if (rest.length > 1) throw new Error(usage);
						if (rest.length === 1) {
							limit = Number(rest[0]);
							if (!/^\d+$/.test(rest[0] as string) || !Number.isSafeInteger(limit) || limit < 1) throw new Error(usage);
						}
					} else throw new Error(usage);
					const client = await connectGatewaySocket(parsed.socket);
					try {
						if (action === "add") {
							const result = await client.request<WorkQueueAddResult>("work.queue.add", addParams);
							console.log(
								result.queued ? `queued: ${addParams?.name} id=${result.id}` : `not queued: ${result.reason}`,
							);
							if (!result.queued) process.exitCode = 1;
						} else if (action === "list") {
							const result = await client.request<WorkQueueListResult>("work.queue.list", context);
							if (rest[0] === "--json") console.log(JSON.stringify(result));
							else
								for (const line of renderTable<WorkQueueListResult["entries"][number]>(
									[
										{ name: "name", value: (entry) => entry.name },
										{ name: "state", value: (entry) => entry.state },
										{ name: "createdAt", value: (entry) => entry.createdAt },
										{ name: "laneAttemptName", value: (entry) => entry.laneAttemptName },
										{ name: "lastError", value: (entry) => entry.lastError },
									],
									result.entries.map((row, index) => ({ row, index })),
								))
									console.log(line);
						} else if (action === "remove") {
							const result = await client.request<WorkQueueRemoveResult>("work.queue.remove", {
								name: rest[0],
								...context,
							});
							console.log(result.removed ? `removed: ${rest[0]}` : `not removed: ${result.reason}`);
							if (!result.removed) process.exitCode = 1;
						} else {
							const result = await client.request<WorkQueueLimitResult>("work.queue.limit", {
								...context,
								...(limit === undefined ? {} : { limit }),
							});
							if ("current" in result) console.log(`limit: ${result.current}`);
							else {
								console.log(result.set ? `limit: ${result.limit}` : `limit not set: ${result.reason}`);
								if (!result.set) process.exitCode = 1;
							}
						}
					} finally {
						await client.close();
					}
					break;
				}
				const usage =
					'usage: gajaeway work run|start <name> [--request INBOUND_ID (start only)] [--cwd DIR] [--repo PATH|URL [--base REF]] [--resume] [--model ID|--preset NAME] [--successor-of NAME --source-op REF --source-session ID --acknowledge-unresolved (start only; requires --repo and --base FULL_SHA; no --cwd/--resume)] "<task text>"|status <name> [--github-auth | --progress [--limit N] [--json]]|steer <name> <text>|retire <name>|jobs|answers list [--json] [--offset N]|answers resolve (--delivery ID|--text ANSWER) REQUEST_ID... [--json]|directive add "<text>"|directive list|directive remove <id>|queue add|list|remove|limit|dispose <name> --op-ref REF --reason TEXT --evidence REF --key KEY [--dry-run]|quarantine lift <name> --reason TEXT --evidence REF --key KEY [--dry-run]';
				if (command === "answers") {
					const { params, json } = parseWorkAnswersArgs(args, process.env.GJC_SESSION_ID?.trim());
					const client = await connectGatewaySocket(parsed.socket);
					try {
						const result = await client.request<WorkAnswersResult>("work.answers", params);
						if (json) console.log(JSON.stringify(result));
						else
							for (const answer of result.answers)
								console.log(
									`${answer.requestId} ${answer.state} created=${answer.createdAt} progress=${answer.lastProgressAt} next=${answer.nextAction}@${answer.nextCheckAt} recovery=${answer.lastRecoveryAt ?? "-"} blocker=${answer.blocker ?? "-"} delivery=${answer.deliveryId ?? "-"} acknowledged=${answer.acknowledgedAt ?? "-"}`,
								);
					} finally {
						await client.close();
					}
					break;
				}
				if (command === "reports") {
					const [name, action = "list", id, key, reason, evidence] = args;
					if (
						!name ||
						!["list", "recover", "resolve"].includes(action) ||
						args.length > 6 ||
						(action === "list" ? args.length > 2 : !id) ||
						(action === "recover" && args.length !== 3) ||
						(action === "resolve" && (!key || !reason || !evidence))
					)
						throw new Error(
							'usage: gajaeway work reports <name> [list|recover <id>|resolve <id> <key> "<reason>" "<evidence>"]',
						);
					const client = await connectGatewaySocket(parsed.socket);
					try {
						const callerSessionId = process.env.GJC_SESSION_ID?.trim();
						const operatorToken = process.env.GAJAEWAY_PROGRESS_TOKEN?.trim();
						console.log(
							JSON.stringify(
								await client.request("work.reports", {
									name,
									action,
									...(id ? { id } : {}),
									...(key ? { key, reason, evidence } : {}),
									...(callerSessionId ? { callerSessionId } : {}),
									...(operatorToken ? { operatorToken } : {}),
								}),
							),
						);
					} finally {
						await client.close();
					}
					break;
				}
				if (command === "quarantine") {
					const [action, name, ...flags] = args;
					const quarantineUsage =
						"usage: gajaeway work quarantine lift <name> --reason TEXT --evidence REF --key KEY [--dry-run] [--accept-unproven-exit] (set GAJAEWAY_PROGRESS_TOKEN as the operator)";
					if (action !== "lift" || !name || name.startsWith("--") || !/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(name))
						throw new Error(quarantineUsage);
					const values: Record<string, string> = {};
					let dryRun = false;
					let acceptUnprovenExit = false;
					for (let i = 0; i < flags.length; i++) {
						const flag = flags[i];
						if (flag === "--dry-run" && !dryRun) {
							dryRun = true;
							continue;
						}
						if (flag === "--accept-unproven-exit" && !acceptUnprovenExit) {
							acceptUnprovenExit = true;
							continue;
						}
						const value = flags[i + 1];
						if (
							!flag ||
							!value ||
							!["--reason", "--evidence", "--key"].includes(flag) ||
							values[flag] !== undefined ||
							!value.trim() ||
							value.startsWith("--")
						)
							throw new Error(quarantineUsage);
						values[flag] = value;
						i++;
					}
					const reason = values["--reason"];
					const evidence = values["--evidence"];
					const key = values["--key"];
					if (!reason || !evidence || !key) throw new Error(quarantineUsage);
					const client = await connectGatewaySocket(parsed.socket);
					try {
						const result = await client.request("work.quarantine.lift", {
							name,
							reason,
							evidence,
							key,
							dryRun,
							...(acceptUnprovenExit ? { acceptUnprovenExit: true } : {}),
							operatorToken: process.env.GAJAEWAY_PROGRESS_TOKEN ?? "",
						});
						console.log(JSON.stringify(result, null, 2));
					} finally {
						await client.close();
					}
					break;
				}
				if (command === "dispose") {
					const [name, ...flags] = args;
					const values: Record<string, string> = {};
					let dryRun = false;
					const disposeUsage =
						"usage: gajaeway work dispose <name> --op-ref REF --reason TEXT --evidence REF --key KEY [--dry-run] [--accept-unproven-exit]";
					if (!name || name.startsWith("--")) throw new Error(disposeUsage);
					let acceptUnprovenExit = false;
					for (let i = 0; i < flags.length; i++) {
						const flag = flags[i];
						if (flag === "--dry-run" && !dryRun) {
							dryRun = true;
							continue;
						}
						if (flag === "--accept-unproven-exit" && !acceptUnprovenExit) {
							acceptUnprovenExit = true;
							continue;
						}
						const value = flags[i + 1];
						if (
							!flag ||
							!value ||
							!["--op-ref", "--reason", "--evidence", "--key"].includes(flag) ||
							values[flag] !== undefined ||
							!value.trim() ||
							value.startsWith("--")
						)
							throw new Error(disposeUsage);
						values[flag] = value;
						i++;
					}
					const opRef = values["--op-ref"],
						reason = values["--reason"],
						evidence = values["--evidence"],
						key = values["--key"];
					if (!opRef || !reason || !evidence || !key) throw new Error(disposeUsage);
					const client = await connectGatewaySocket(parsed.socket);
					try {
						const callerSessionId = process.env.GJC_SESSION_ID?.trim();
						const result = await client.request("work.dispose", {
							name,
							opRef,
							reason,
							evidence,
							key,
							dryRun,
							...(acceptUnprovenExit ? { acceptUnprovenExit: true } : {}),
							...(callerSessionId ? { callerSessionId } : {}),
						});
						console.log(JSON.stringify(result, null, 2));
					} finally {
						await client.close();
					}
					break;
				}
				if (command === "directive") {
					const [action, ...rest] = args;
					const text = rest.join(" ").trim();
					if (
						!(action === "add" && text && !rest.some((arg) => arg.startsWith("--"))) &&
						!(action === "list" && rest.length === 0) &&
						!(action === "remove" && rest.length === 1)
					)
						throw new Error(usage);
					const client = await connectGatewaySocket(parsed.socket);
					try {
						const callerSessionId = process.env.GJC_SESSION_ID?.trim();
						const result = await client.request<WorkDirectiveResult>("work.directive", {
							action,
							...(action === "add" ? { text } : {}),
							...(action === "remove" ? { id: rest[0] } : {}),
							...(callerSessionId ? { callerSessionId } : {}),
						});
						for (const lane of result.propagated ?? [])
							console.log(
								lane.steered ? `steered: ${lane.name}` : `not steered: ${lane.name} (${lane.reason ?? "unknown"})`,
							);
						for (const directive of result.directives)
							console.log(
								`${directive.id} scope=${directive.scope} at=${directive.createdAt} ${JSON.stringify(directive.text)}`,
							);
					} finally {
						await client.close();
					}
					break;
				}
				if (command === "status" || command === "steer") {
					const name = args[0];
					const text = args.slice(1).join(" ").trim();
					// `status --progress` is the read-only question path (work.progress);
					// `steer` is the only path that reaches the lane. They never share a verb.
					const githubAuth = command === "status" && args.length === 2 && args[1] === "--github-auth";
					const progress =
						command === "status" && !githubAuth ? parseWorkProgressArgs(args.slice(1), usage) : undefined;
					if (
						!name ||
						!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(name) ||
						(command === "steer" && (!text || args.slice(1).some((arg) => arg.startsWith("--"))))
					)
						throw new Error(usage);
					const client = await connectGatewaySocket(parsed.socket);
					try {
						if (progress) {
							const result = await client.request<WorkProgressResult>("work.progress", {
								name,
								operatorToken: process.env.GAJAEWAY_PROGRESS_TOKEN ?? "",
								...(progress.limit === undefined ? {} : { limit: progress.limit }),
							} satisfies WorkProgressParams);
							if (progress.json) {
								console.log(
									JSON.stringify(result).replace(/[\u0080-\u009f\p{Cf}]/gu, (character) =>
										character
											.split("")
											.map((unit) => `\\u${unit.charCodeAt(0).toString(16).padStart(4, "0")}`)
											.join(""),
									),
								);
							} else for (const line of renderWorkProgress(result)) console.log(line);
						} else if (command === "status") {
							try {
								const result = await client.request<WorkStatusResult>("work.status", {
									name,
									...(githubAuth ? { githubAuth: true, operatorToken: process.env.GAJAEWAY_PROGRESS_TOKEN ?? "" } : {}),
								});
								if (
									githubAuth &&
									result?.githubAuth !== "authenticated" &&
									result?.githubAuth !== "unauthenticated" &&
									result?.githubAuth !== "unavailable"
								)
									throw new Error("gateway did not return GitHub auth status; update and restart the gateway first");
								console.log(JSON.stringify(result));
							} catch (error) {
								if (
									error instanceof ProtocolError &&
									typeof error.detail === "object" &&
									error.detail !== null &&
									"reasonCode" in error.detail &&
									error.detail.reasonCode === "unknown_work_lane"
								) {
									throw new Error(
										"unknown work lane; a previous start or run may still be admitted after a timeout or disconnect. Do not blindly retry, even with the same name; continue observing and reconcile the original request.",
									);
								}
								throw error;
							}
						} else {
							const result = await client.request<WorkSteerResult>("work.steer", { name, text });
							console.log(result.steered ? `steered: ${result.clientRef}` : `not steered: ${result.reason}`);
							if (!result.steered) process.exitCode = 1;
						}
					} finally {
						await client.close();
					}
					break;
				}
				if (command === "retire" || command === "jobs") {
					let force = false;
					let allDead = false;
					let name: string | undefined;
					let jobsPage: WorkJobsParams | undefined;
					if (command === "retire") {
						for (let i = 0; i < args.length; i++) {
							const arg = args[i];
							if (arg === "--force") {
								if (force) throw new Error(usage);
								force = true;
							} else if (arg === "--all-dead") {
								if (allDead) throw new Error(usage);
								allDead = true;
							} else if (!arg.startsWith("--")) {
								if (name) throw new Error(usage); // Already have a name, reject duplicate
								name = arg;
							} else throw new Error(usage);
						}
						if (!allDead && !name) throw new Error(usage);
						if (allDead && name) throw new Error(usage);
					} else if (args.length !== 0) {
						jobsPage = parseWorkJobsArgs(args, usage);
					}
					const client = await connectGatewaySocket(
						parsed.socket,
						command === "retire" ? { requiredCapabilities: ["work.retire.preserve"] } : {},
					);
					try {
						if (command === "retire") {
							if (!client.negotiatedCapabilities.includes("work.retire.preserve"))
								throw new Error(
									"gateway does not support safe work retirement (missing capability work.retire.preserve); restart it on a newer build first",
								);
							const result = await client.request<WorkRetireResult>("work.retire", {
								...(name !== undefined ? { name } : {}),
								...(force ? { force } : {}),
								...(allDead ? { allDead } : {}),
							});
							if (allDead) {
								console.log(`Retired all dead lanes`);
							} else {
								const forced = result.retired && result.forced ? " (forced)" : "";
								console.log(
									result.retired
										? `retired: ${result.sessionKey} session=${result.sessionId} closed=${result.closed}${forced}${result.worktreeKept ? ` worktree_kept=${escapeControlCharacters(result.worktreeKept)}` : ""}`
										: `not retired: ${escapeControlCharacters(result.reason)}`,
								);
								if (!result.retired) process.exitCode = 1;
							}
						} else {
							const result = await client.request<WorkJobsResult>("work.jobs", jobsPage);
							for (const job of result.jobs) {
								if (job.disposition) console.log(`disposition: ${JSON.stringify(job.disposition)}`);
								// lane_key is the stored `work-<name>`; print the name work.retire accepts.
								const name = job.lane_key.startsWith("work-") ? job.lane_key.slice("work-".length) : job.lane_key;
								const state = job.quarantined
									? `HELD: quarantined reason=${job.reason} historical_state=${job.state}`
									: job.state;
								// HEAD is the progress signal that survives a dead op (issue #67).
								const head = job.last_commit
									? `${job.last_commit.sha.slice(0, 7)}@${job.last_commit.committed_at} ${JSON.stringify(job.last_commit.subject)}`
									: "-";
								console.log(
									`${name} ${state} session=${job.session_id || "-"} accepted=${job.accepted_at || "-"} op=${job.attempt?.op_ref || "-"} last=${job.last_activity_at || "-"} head=${head} ${job.worktree_path}${
										job.reports &&
										(
											job.reports.pending !== 0 ||
												job.reports.claimed !== 0 ||
												job.reports.held !== 0 ||
												job.reports.undeliverable !== 0
										)
											? ` reports=p:${job.reports.pending} c:${job.reports.claimed} h:${job.reports.held} u:${job.reports.undeliverable}`
											: ""
									}`,
								);
							}
							const shownEnd = result.offset + result.jobs.length;
							if (result.jobs.length === 0) console.error(`jobs: none at offset ${result.offset} of ${result.total}`);
							else if (result.offset > 0 || shownEnd < result.total)
								console.error(
									`jobs ${result.offset + 1}-${shownEnd} of ${result.total}${shownEnd < result.total ? ` (next: --offset ${shownEnd})` : ""}`,
								);
						}
					} finally {
						await client.close();
					}
					break;
				}
				if (command !== "run" && command !== "start") throw new Error(usage);
				const name = args[0];
				let cwd: string | undefined;
				let resume = false;
				let repo: string | undefined;
				let base: string | undefined;
				let model: string | { preset: string } | undefined;
				let sourceName: string | undefined;
				let requestId: string | undefined;
				let sourceOpRef: string | undefined;
				let sourceSessionId: string | undefined;
				let acknowledgeUnresolved = false;
				const textParts: string[] = [];
				for (let i = 1; i < args.length; i++) {
					const arg = args[i];
					if (arg === "--cwd" || arg === "--repo" || arg === "--base" || arg === "--model" || arg === "--preset") {
						const value = args[++i];
						if (!value?.trim() || value.startsWith("--")) throw new Error(usage);
						if (arg === "--cwd") {
							if (cwd !== undefined || !isAbsolute(value)) throw new Error(usage);
							cwd = value;
						} else if (arg === "--repo") {
							if (repo !== undefined) throw new Error(usage);
							repo = value.includes("://") || /^[^/@\s]+@[^:/\s]+:/.test(value) ? value : resolve(value);
						} else if (arg === "--base") {
							if (base !== undefined) throw new Error(usage);
							base = value;
						} else {
							if (model !== undefined) throw new Error(`${usage}\n--model and --preset are mutually exclusive`);
							model = arg === "--preset" ? { preset: value } : value;
						}
					} else if (arg === "--request") {
						const value = args[++i];
						if (command !== "start" || requestId !== undefined || !value?.trim() || value.startsWith("--"))
							throw new Error(usage);
						requestId = value;
					} else if (arg === "--successor-of" || arg === "--source-op" || arg === "--source-session") {
						const value = args[++i];
						if (!value?.trim() || value.startsWith("--")) throw new Error(usage);
						if (arg === "--successor-of") {
							if (sourceName !== undefined) throw new Error(usage);
							sourceName = value;
						} else if (arg === "--source-op") {
							if (sourceOpRef !== undefined) throw new Error(usage);
							sourceOpRef = value;
						} else {
							if (sourceSessionId !== undefined) throw new Error(usage);
							sourceSessionId = value;
						}
					} else if (arg === "--acknowledge-unresolved") {
						if (acknowledgeUnresolved) throw new Error(usage);
						acknowledgeUnresolved = true;
					} else if (arg === "--resume") resume = true;
					else if (arg?.startsWith("--")) throw new Error(usage);
					else textParts.push(arg as string);
				}
				const text = textParts.join(" ").trim();
				if (!name || !/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(name) || !text) throw new Error(usage);
				if (base !== undefined && repo === undefined) throw new Error(usage);
				let successorOf: WorkStartParams["successorOf"];
				if (
					sourceName !== undefined ||
					sourceOpRef !== undefined ||
					sourceSessionId !== undefined ||
					acknowledgeUnresolved
				) {
					if (
						command !== "start" ||
						!sourceName ||
						!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(sourceName) ||
						sourceName === name ||
						!sourceOpRef ||
						!sourceSessionId ||
						!acknowledgeUnresolved ||
						repo === undefined ||
						base === undefined ||
						!/^[a-f0-9]{40}$/.test(base) ||
						cwd !== undefined ||
						resume
					)
						throw new Error(usage);
					successorOf = {
						name: sourceName,
						opRef: sourceOpRef,
						sessionId: sourceSessionId,
						acknowledgeUnresolved: true,
					};
				}
				// This is a caller response-wait budget, never an attempt deadline.
				// Timeout/disconnect does not cancel admission or an accepted attempt.
				const client = await connectGatewaySocket(parsed.socket, {
					requestTimeoutMs: command === "run" ? 3_600_000 : 120_000,
				});
				try {
					const callerSessionId = process.env.GJC_SESSION_ID?.trim();
					const params: WorkStartParams = {
						name,
						text,
						...(cwd ? { cwd } : {}),
						...(repo ? { repo } : {}),
						...(base ? { base } : {}),
						...(resume ? { resume: true } : {}),
						...(successorOf === undefined ? {} : { successorOf }),
						...(requestId === undefined ? {} : { requestId }),
						...(model === undefined ? {} : { model }),
						...(callerSessionId ? { callerSessionId } : {}),
					};
					if (command === "start") {
						let result: WorkStartResult;
						try {
							result = await client.request<WorkStartResult>("work.start", params);
						} catch (error) {
							const message = successorOf === undefined ? undefined : successorRefusalMessage(error);
							if (message !== undefined) throw new Error(message);
							throw error;
						}
						if (result.started) {
							console.log(
								`${result.alreadyStarted ? "already started" : "started"}: ${result.sessionKey} session=${result.sessionId} job=${result.jobId} op=${result.opRef}`,
							);
						} else {
							console.log(`HELD: ${result.reason}\njob: ${result.jobId} state: ${result.state}`);
							process.exitCode = 1;
						}
					} else {
						const result = await client.request<WorkRunResult>("work.run", params);
						if (result.held) {
							console.log(`HELD: ${result.reason}\njob: ${result.jobId} state: ${result.state}`);
							process.exitCode = 1;
						} else console.log(result.text);
					}
				} finally {
					await client.close();
				}
				break;
			}
			case "services": {
				const service = parseServicesArgs(parsed.rest);
				assertTrustedProjectEnvironment(["GAJAEWAY_HOME"], process.env);
				const home = homeForEnvironment(process.env);
				await using _services = await acquireLease(home, "services");
				// Check before touching the worker's lease: even brief contention aborts it.
				const restart = await readRestartReceipt(home);
				if (restart?.state === "queued")
					throw new Error(`services ${service.action} refused while restart-stack ${restart.id} is queued`);
				const lease = await acquireLease(home, "update").catch((error: unknown) => {
					if (error instanceof LeaseHeldError)
						throw new Error(`services ${service.action} refused while the update lease is held: ${error.message}`, {
							cause: error,
						});
					throw error;
				});
				try {
					const engineConfig = await readServiceEngineConfig(home);
					if (engineConfig.engine !== "gjc") {
						console.log(`configured engine is ${engineConfig.engine}; skipping pinned gjc install`);
					} else {
						const gjcVersion = await installPinnedGjcForServices({
							home,
							manifestPath: servicePinManifest(service.binDir),
							...(options.services?.gjcInstallRunner === undefined
								? {}
								: { runner: options.services.gjcInstallRunner }),
						});
						console.log(`installed pinned gjc ${gjcVersion}`);
					}
					const written = await installServices({
						binDir: service.binDir,
						...(service.launchAgentsDir === undefined ? {} : { launchAgentsDir: service.launchAgentsDir }),
						...(service.unitDir === undefined ? {} : { unitDir: service.unitDir }),
						...(service.platform === undefined ? {} : { platform: service.platform }),
						env: process.env,
						...options.services,
					});
					console.log(`services ${service.action}: wrote ${written.length} service definitions`);
					for (const definition of written) console.log(definition);
				} finally {
					await lease.release();
				}
				break;
			}
			case "migrate":
				await migrate(parseMigrateArgs(parsed.rest));
				break;
			case "update": {
				const update = parseUpdateArgs(parsed.rest);
				assertTrustedProjectEnvironment(["GAJAEWAY_HOME"], process.env);
				const result = await runUpdate({
					args: update,
					home: homeForEnvironment(process.env),
					gatewaySocketPath: parsed.socket,
					...(options.update === undefined ? {} : { deps: options.update }),
				});
				for (const line of renderUpdate(result)) console.log(line);
				break;
			}
			case "setup": {
				// Socket-free: setup runs before any gateway exists.
				await runSetup(parsed.rest, { home: homeForEnvironment(process.env), ...options.setup });
				break;
			}
			case "connect": {
				// Socket-free: connects a chat platform via hosted OAuth relay before gateway startup.
				await runConnect(parsed.rest, { home: homeForEnvironment(process.env), ...options.connect });
				break;
			}
			case "spawn": {
				// Socket-free: scans the owner's local workspace and initializes employee files.
				await runSpawn(parsed.rest, { home: homeForEnvironment(process.env), ...options.spawn });
				break;
			}
			case "up": {
				// One-command setup, employee spawn, and detached broker/daemon/adapter launch.
				const explicitSocketOverride = process.env.GAJAEWAY_SOCKET_PATH !== undefined || args.includes("--socket");
				await runUp(parsed.rest, {
					home: homeForEnvironment(process.env),
					...(explicitSocketOverride ? { socket: parsed.socket } : {}),
					...options.up,
				});
				break;
			}
			case "down": {
				if (parsed.rest.length !== 0) throw new Error("usage: gajaeway down");
				const explicitSocketOverride = process.env.GAJAEWAY_SOCKET_PATH !== undefined || args.includes("--socket");
				await runDown({
					home: homeForEnvironment(process.env),
					...(explicitSocketOverride ? { socket: parsed.socket } : {}),
					...options.down,
				});
				break;
			}
			default:
				throw new Error(CLI_USAGE);
		}
	} catch (error) {
		// The SDK and CLI may load different physical copies of the protocol package.
		const protocolError =
			error instanceof Error && error.name === "ProtocolError" && "code" in error && error.code === "verb_failed";
		const detail = protocolError && "detail" in error ? error.detail : undefined;
		if (
			parsed.command === "work" &&
			(parsed.rest[0] === "run" || parsed.rest[0] === "start") &&
			protocolError &&
			typeof detail === "object" &&
			detail !== null &&
			!Array.isArray(detail) &&
			"reasonCode" in detail &&
			detail.reasonCode === "send_rejected"
		) {
			// Never print structured detail or a remote refusal message. Only these
			// exact diagnostic tokens are safe; none implies automatic replay.
			const cause = "cause" in detail ? detail.cause : undefined;
			const safeCause = isWorkRefusalCause(cause);
			console.error(`work send rejected${safeCause ? ` cause=${cause}` : ""}`);
		} else console.error(error instanceof Error ? error.message : String(error));
		process.exitCode = 1;
	}
}

if (import.meta.main) await main();
