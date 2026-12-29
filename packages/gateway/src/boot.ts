import { chmod, mkdir, realpath } from "node:fs/promises";
import { join } from "node:path";
import { acquireLease, clearGatewayStoppingMarker, homeLayout, type Lease, LeaseHeldError } from "@gajae-gateway/home";

import { type ConfigOverrides, DEFAULT_SESSIONS_MAX_LIVE_HOSTS, DEFAULT_WORK_MAX_LANES, loadConfig } from "./config";
import { DeliveryService } from "./delivery/delivery";
import { SecretGuard, secretSourcesFromEnv } from "./guard/secret-guard";
import { DEFAULT_MEMORY_MONITORS, seedMonitors, WORKDAY_MONITOR } from "./monitors/defaults";
import { MonitorRegistry, reconcileAgyMonitorOverrides } from "./monitors/registry";
import { assertNoRestoreJournal } from "./offline";
import { reapLeftoverWorkers } from "./ops/process-reaper";
import { SloRecorder } from "./ops/slo";
import { AgyClient, resolveAgyExecutable } from "./orchestrator/agy-client";
import { AgySessionPort, inspectAgyModelOverrides } from "./orchestrator/agy-session-port";
import {
	type BrokerWaitOptions,
	GlobalGjcClient,
	type GlobalGjcClientDependencies,
	readPinnedGjcVersion,
	waitForBroker,
} from "./orchestrator/broker";
import { gjcSupportsConditionalTerminalAbort } from "./orchestrator/gjc-contract";
import { linkOpenEscalatedHoldNotices } from "./orchestrator/persona-session";
import { sanitizeDiagnostic } from "./orchestrator/rebind";
import type { RuntimeBrokerClient } from "./orchestrator/runtime-client";
import { BrokerSessionPort, type SessionPort } from "./orchestrator/session-port";
import { verifySessionPrincipalToken } from "./orchestrator/session-principal";
import { TailRunner } from "./orchestrator/tail-runner";
import { PersonaLoader } from "./persona/persona";
import { recordGatewayStart, recordGatewayStop } from "./restart-history";
import { type GatewayServer, startStdioServer, startUnixServer } from "./server/server";
import { Store } from "./store";

export interface BootGatewayOptions {
	readonly stdio?: boolean;
	readonly overrides?: ConfigOverrides;
	/** Test/deployment seam for the shared user's SDK client. */
	readonly broker?: Partial<Omit<GlobalGjcClientDependencies, "agentDir">>;
	/** Explicit home is useful for isolated boot tests; normal startup uses GAJAEWAY_HOME. */
	readonly home?: string;

	/** How long boot waits for an unavailable shared broker before exiting; see {@link waitForBroker}. */
	readonly brokerWait?: BrokerWaitOptions;
}

/**
 * The persona workspace, created if missing and resolved through any symlink.
 *
 * The persona lives in its own dedicated directory, never in the gateway's
 * process cwd (which is typically the product source checkout): a session bound
 * to the app repo reports that repo's git state as its own. A deployment may
 * point that directory at another checkout through a symlink (live on
 * jip-gajae: `workspace -> ~/clawd`). gjc's `session.create` refuses the link
 * form and reports it as an unknown-outcome operation, which the gateway then
 * mistakes for a poisoned idempotency key and rotates the origin's epoch until
 * it caps — every persona turn in that chat fails. Resolving the link here
 * keeps the canonical directory in the cwd the broker client, the relays, and
 * every `session.create` use.
 */
export async function resolvePersonaWorkspace(home: string): Promise<string> {
	const workspaceDir = join(home, "workspace");
	await mkdir(workspaceDir, { recursive: true, mode: 0o700 });
	return await realpath(workspaceDir);
}

export interface BootedGateway extends GatewayServer {
	/** The shared-broker client, so the daemon can report its outage state. */
	readonly broker: RuntimeBrokerClient;
}

export async function bootGateway(options: BootGatewayOptions = {}): Promise<BootedGateway> {
	// In stdio mode, the structured logger already handles routing info and log messages to stderr.
	const config = await loadConfig({ home: options.home, overrides: options.overrides });
	await mkdir(config.home, { recursive: true, mode: 0o700 });
	await chmod(config.home, 0o700);
	// Acquire in a fixed order so gateway boot and offline memory administration
	// share the same gateway-then-memory ownership boundary.
	let gatewayLease: Lease;
	try {
		gatewayLease = await acquireLease(config.home, "gateway");
		console.info(`lease_acquired name=gateway pid=${process.pid}`);
	} catch (error) {
		logLeaseFailure("gateway", error);
		throw error;
	}
	let memoryLease: Lease;
	try {
		memoryLease = await acquireLease(config.home, "memory");
		console.info(`lease_acquired name=memory pid=${process.pid}`);
	} catch (error) {
		logLeaseFailure("memory", error);
		try {
			await gatewayLease.release();
		} catch (releaseError) {
			console.error(`gateway lease cleanup after memory lease failure failed: ${diagnostic(releaseError)}`);
		}
		throw error;
	}
	const releaseLeases = async () => {
		try {
			await memoryLease.release();
		} finally {
			await gatewayLease.release();
		}
	};
	try {
		// A previous process that died mid-stop may have left a stopping marker; this
		// boot owns the gateway lease now, so it must not be read as the new stop.
		await clearGatewayStoppingMarker(config.home);
	} catch (error) {
		console.warn(`gateway stopping marker cleanup failed: ${diagnostic(error)}`);
	}
	const processStartedAt = new Date(Date.now() - process.uptime() * 1000).toISOString();
	let restartRecorded = false;
	try {
		// Record the generation before fallible post-lease startup gates so an early
		// boot failure still appears in restart history as a closed boot_failure row.
		try {
			recordGatewayStart(config.home, { pid: process.pid, startedAt: processStartedAt });
			restartRecorded = true;
		} catch (error) {
			console.warn(`gateway restart history could not record start: ${diagnostic(error)}`);
		}
		await assertNoRestoreJournal(config.home);

		const layout = homeLayout(config.home);
		const personaWorkspace = await resolvePersonaWorkspace(config.home);
		let sloRecorder: SloRecorder | undefined;
		let broker: RuntimeBrokerClient;
		let gjcBroker: GlobalGjcClient | undefined;
		let agyClient: AgyClient | undefined;

		const engine = config.engine ?? "gjc";
		const agyConfig = config.agy ?? { stateDir: layout.agyStateDir };
		if (engine === "agy") {
			await mkdir(agyConfig.stateDir, { recursive: true, mode: 0o700 });
			const executable = options.broker?.executable ?? resolveAgyExecutable(agyConfig.executable);
			agyClient = new AgyClient({
				executable,
				stateDir: agyConfig.stateDir,
				gatewayHome: config.home,
				cwd: personaWorkspace,
				serverMode: agyConfig.serverMode,
				spawn: options.broker?.spawn,
				healthIntervalMs: options.broker?.healthIntervalMs,
				healthProbeTimeoutMs: options.broker?.healthProbeTimeoutMs,
				readinessAttempts: options.broker?.readinessAttempts,
				readinessDelayMs: options.broker?.readinessDelayMs,
				reconnectBackoff: options.broker?.reconnectBackoff,
				liveOutageLimitMs: options.broker?.liveOutageLimitMs,
				onLiveOutageExceeded: options.broker?.onLiveOutageExceeded,
				log: options.broker?.log,
				maxPoolSize: config.sessions?.maxLiveHosts ?? DEFAULT_SESSIONS_MAX_LIVE_HOSTS,
				onUnavailable: (at) => {
					sloRecorder?.note("broker_unavailable", at);
					options.broker?.onUnavailable?.(at);
				},
			});
			broker = agyClient;
		} else {
			let executable = options.broker?.executable;
			if (executable === undefined) {
				const path = layout.gjcExecutable();
				try {
					executable = await realpath(path);
				} catch (error) {
					throw new Error(`Pinned gjc executable cannot be resolved at ${path}: ${diagnostic(error)}`, {
						cause: error,
					});
				}
			}
			// Reap orphaned worker processes from previous boot epochs before accepting new work.
			// This prevents stale relay processes from accumulating and blocking resources.
			const reapResult = await reapLeftoverWorkers(config.home, {
				gjcExecutable: executable,
				gjcPrefix: options.broker?.executable === undefined ? layout.gjcPrefix : undefined,
				brokerAgentDir: config.gjc.agentDir,
			});
			if (reapResult.found > 0) {
				console.info(
					`process_reaper found=${reapResult.found} killed=${reapResult.killed} failed=${reapResult.failed}`,
				);
			}
			const pinnedVersion = readPinnedGjcVersion();
			gjcBroker = new GlobalGjcClient({
				...options.broker,
				executable,
				cwd: personaWorkspace,
				agentDir: config.gjc.agentDir,
				pinnedVersion,
				// The effective host cap (persona default when unset), so the CLI pool
				// is never smaller than the session hosts it serves.
				maxPoolSize: config.sessions?.maxLiveHosts ?? DEFAULT_SESSIONS_MAX_LIVE_HOSTS,
				onUnavailable: (at) => {
					sloRecorder?.note("broker_unavailable", at);
					options.broker?.onUnavailable?.(at);
				},
			});
			broker = gjcBroker;
		}

		const authority = { canonicalAgentDir: broker.agentDir, identity: `${engine}:${broker.agentDir}` };
		const database = await Store.open(config.dbPath, {
			canonicalAgentDir: broker.agentDir,
			authority,
			backupsDir: layout.backupsDir,
			journalMode: config.sqlite?.journalMode,
		});
		const slo = new SloRecorder(database.core, { home: config.home });
		sloRecorder = slo;
		try {
			database.replayJournal();
			// Authority already checked in Store.open(); this assertion confirms immutability.
			database.bindings.assertAuthority(authority);
			if (agyClient) {
				const inspected = await inspectAgyModelOverrides(database, config.gjc.agentDir, (line) => console.warn(line));
				if (inspected.incompatible > 0)
					console.info(
						`agy_model_overrides checked=${inspected.checked} incompatible=${inspected.incompatible} action=preserved`,
					);
				const reconciled = reconcileAgyMonitorOverrides(database, config.gjc.agentDir, (line) => console.warn(line));
				if (reconciled.clearedTiers > 0 || reconciled.clearedModels > 0)
					console.info(
						`agy_monitor_overrides checked=${reconciled.checked} clearedTiers=${reconciled.clearedTiers} clearedModels=${reconciled.clearedModels} action=cleared`,
					);
			}
			// F92-C-P1-005: the Stage 0 floor is a boot gate, never an offline config check.
			const client = broker;
			await waitForBroker("preflight", () => client.preflight(), options.brokerWait);
			const persona = new PersonaLoader(config.home);
			await persona.ensureWorkspace();
			// Opt-out skips seeding before the runtime starts, without consuming seed
			// flags or changing existing monitors. Unset preserves the seed-once default.
			seedMonitors(
				new MonitorRegistry(database, {
					engine: config.engine ?? "gjc",
					agentDir: config.gjc.agentDir,
				}),
				database,
				[
					...(config.memory?.seedDefaultMonitors === false
						? []
						: // A teammate does not DM its manager a housekeeping report four times a day.
							DEFAULT_MEMORY_MONITORS.map((spec) =>
								config.proactive ? { ...spec, publication: { kind: "none" as const } } : spec,
							)),
					...(config.proactive ? [WORKDAY_MONITOR] : []),
				],
			);
			const ledger = new DeliveryService(database);
			// Holds escalated by an older gateway have no retention link yet; link
			// them before the first prune, or a confirmed notice near the cutoff is
			// lost before persona recovery gets to it.
			linkOpenEscalatedHoldNotices(database);
			const pruned = ledger.prune(7 * 24 * 60 * 60 * 1000);
			const pending = ledger.listUndelivered(24 * 60 * 60 * 1000).length;
			// The process start, not this line: preflight and database open take
			// seconds, and an adapter the service manager started alongside this
			// gateway reports a start inside that window. Measured on jip-gajae
			// 2026-09-30: every restart-stack flagged the co-started Discord adapter
			// `staleGeneration` (adapter 10:44:15.235, boot line 10:44:15.918).
			const startedAt = processStartedAt;
			await waitForBroker("start", () => client.start(), options.brokerWait);
			const supervisor = broker;
			const maxLiveHosts = config.sessions?.maxLiveHosts ?? DEFAULT_SESSIONS_MAX_LIVE_HOSTS;
			const maxWorkLanes = config.work?.maxLanes ?? DEFAULT_WORK_MAX_LANES;
			const secretGuard = new SecretGuard({
				// SecretGuard's GJC database source stays tied to the configured GJC agent
				// directory independently of broker authority (an AGY broker's agentDir is
				// its stateDir, not the GJC agentDir holding credentials).
				...secretSourcesFromEnv(process.env, config.gjc.agentDir, config.home),
				sessionPrincipalVerifier: (candidate) => verifySessionPrincipalToken(database, candidate) !== undefined,
			});
			let sessionPort: SessionPort;
			if (agyClient) {
				sessionPort = new AgySessionPort({
					gatewayHome: config.home,
					workspace: personaWorkspace,
					database,
					client: agyClient,
					config: agyConfig,
					gjcAgentDir: config.gjc.agentDir,
					authority,
					stallTimeoutMs: config.stallTimeoutMs,
					onSessionPrincipalDelivered: () => secretGuard.refreshSecrets(),
				});
			} else if (gjcBroker) {
				const gjc = gjcBroker;
				const tailRunner = new TailRunner({
					// One resident `gjc sdk serve --stdio` relay per session: commands go
					// down it, the turn's own content comes back up it. No polling.
					stream: (sessionId) => gjc.openStream(sessionId),
					repo: personaWorkspace,
					maxTailProcesses: Math.max(64, maxLiveHosts + maxWorkLanes + 64),
					stallTimeoutMs: config.stallTimeoutMs,
				});
				sessionPort = new BrokerSessionPort({
					gatewayHome: config.home,
					database,
					cli: gjc.cli,
					tailRunner,
					authority,
					brokerGeneration: () => gjc.generation,
					gjcVersion: () => gjc.gjcVersion,
					conditionalAbortSupported: () => gjcSupportsConditionalTerminalAbort(gjc.gjcVersion),
					onSessionPrincipalDelivered: () => secretGuard.refreshSecrets(),
				});
			} else {
				throw new Error("gateway boot missing broker client");
			}
			const close = async (reason?: string) => {
				try {
					if (restartRecorded) {
						try {
							recordGatewayStop(config.home, {
								pid: process.pid,
								exitCause: exitCauseForStopReason(reason),
								stopReason: reason ?? "shutdown",
							});
						} catch (error) {
							console.warn(`gateway restart history could not record stop: ${diagnostic(error)}`);
						}
					}
					await slo.stop();
				} finally {
					try {
						database.close();
					} finally {
						try {
							await releaseLeases();
						} finally {
							try {
								await clearGatewayStoppingMarker(config.home);
							} catch (error) {
								console.warn(`gateway stopping marker cleanup failed: ${diagnostic(error)}`);
							}
						}
					}
				}
			};

			const server = options.stdio
				? startStdioServer({
						config,
						database,
						sessionPort,
						secretGuard,
						persona,
						broker,
						slo,
						startedAt,
						onStop: close,
						leaseToken: gatewayLease.token,
						overrides: options.overrides,
						workspace: personaWorkspace,
					})
				: await startUnixServer({
						config,
						database,
						sessionPort,
						secretGuard,
						persona,
						broker,
						slo,
						startedAt,
						onStop: close,
						leaseToken: gatewayLease.token,
						overrides: options.overrides,
						workspace: personaWorkspace,
					});
			if (!options.stdio) await slo.start();
			console.info(JSON.stringify({ recovery: { recovered: pending, pending, pruned } }));
			return { stop: (reason) => server.stop(reason), broker: supervisor };
		} catch (error) {
			try {
				await broker?.stop();
			} catch (stopError) {
				console.error(`broker cleanup after failed boot failed: ${diagnostic(stopError)}`);
			}
			database.close();
			throw error;
		}
	} catch (error) {
		if (restartRecorded) {
			try {
				recordGatewayStop(config.home, {
					pid: process.pid,
					exitCause: "boot_failure",
					stopReason: diagnostic(error),
				});
			} catch (historyError) {
				console.warn(`gateway restart history could not record boot failure: ${diagnostic(historyError)}`);
			}
		}
		await releaseLeases();
		throw error;
	}
}

function exitCauseForStopReason(reason: string | undefined) {
	if (reason === "broker unreachable") return "broker_unreachable" as const;
	if (reason === "signal received") return "signal" as const;
	if (reason?.startsWith("owner /restart")) return "owner_restart" as const;
	return "shutdown" as const;
}

function diagnostic(error: unknown): string {
	return sanitizeDiagnostic(error instanceof Error ? error.message : String(error)) || "unknown_error";
}
function logLeaseFailure(name: "gateway" | "memory", error: unknown): void {
	if (error instanceof LeaseHeldError) console.error(error.message);
	else console.error(`lease_failed name=${name} detail=${diagnostic(error)}`);
}
