import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { stripControlCharacters } from "@gajae-gateway/log";
import type { MonitorRecord } from "@gajae-gateway/protocol";
import type { GatewayConfig } from "../config";
import type { MonitorPropagator } from "./propagate";
import {
	canonicalWatcherCheckpointSource,
	type MonitorRegistry,
	normalizedWatcherCheckpointSource,
	watcherCheckpointIdentity,
} from "./registry";
import { type CronCatchUpPolicy, DEFAULT_CRON_CATCH_UP, startCron } from "./triggers/cron";
import { startScript } from "./triggers/script";
import type { WatcherCheckpointEligibility, WatcherFireResult } from "./triggers/watcher";
import * as watcherTrigger from "./triggers/watcher";
import * as watcherPath from "./triggers/watcher-path";
import { startWebhook, type WebhookMonitor } from "./triggers/webhook";

type Stop = () => void;
type WebhookTrigger = { kind: "webhook"; route: string; auth?: { kind: "hmac" | "bearer"; credentialFile: string } };

export class MonitorRuntimeError extends Error {
	readonly code = "monitor_runtime_invalid";
}

export interface CheckpointAdmission {
	readonly eventId: string;
	readonly checkpointSource: string;
}

function submitCheckpointAdmission(
	registry: MonitorRegistry,
	propagator: MonitorPropagator,
	snapshot: MonitorRecord,
	source: string,
	options: { caseInsensitiveOverride?: boolean } = {},
): CheckpointAdmission | null {
	const { monitorId } = snapshot;
	const current = registry.get(monitorId);
	const eventType = current?.eventTypes[0];
	// A poll can finish after a refresh, even after its command was replaced.
	if (
		!current?.enabled ||
		!current.continuousCoverage ||
		!eventType ||
		eventType !== snapshot.eventTypes[0] ||
		JSON.stringify(current.trigger) !== JSON.stringify(snapshot.trigger)
	)
		return null;
	const trigger = current.trigger;
	if (trigger.kind === "webhook") return null;
	const requestedIdentity = trigger.kind === "watcher" ? canonicalWatcherCheckpointSource(source) : source;
	const caseInsensitive =
		trigger.kind === "watcher"
			? (options.caseInsensitiveOverride ?? watcherPath.isCaseInsensitiveVolume(trigger.root))
			: false;
	const checkpoints = trigger.coverageCheckpoints ?? [];
	const checkpoint =
		checkpoints.find((entry) => entry.source === requestedIdentity) ??
		(trigger.kind === "watcher"
			? checkpoints.find((entry) => watcherPath.sameWatcherPath(entry.source, requestedIdentity, caseInsensitive))
			: undefined);
	if (!checkpoint) return null;
	const identity =
		trigger.kind === "watcher" ? watcherCheckpointIdentity(checkpoint.source, trigger.root) : requestedIdentity;
	const coverage = { from: checkpoint.from, to: checkpoint.to };
	if (trigger.kind === "cron") {
		const eventId = propagator.submitSlot(monitorId, eventType, { at: identity, coverage }, new Date(identity));
		return eventId === null ? null : { eventId, checkpointSource: checkpoint.source };
	}
	const payload =
		trigger.kind === "watcher"
			? { path: normalizedWatcherCheckpointSource(checkpoint.source, trigger.root), coverage }
			: { stdout: identity, coverage };
	// Receipt identity is the persistent source identity, not the current event type, so an
	// eventTypes update cannot re-admit a source that was already consumed.
	const key = createHash("sha256")
		.update(JSON.stringify([trigger.kind, identity]))
		.digest("hex");
	const eventId = propagator.submit(monitorId, eventType, payload, `native:${key}`, "native");
	return { eventId, checkpointSource: checkpoint.source };
}

/** A notification selects a persisted checkpoint; it never supplies its bounds. */
export function submitCheckpoint(
	registry: MonitorRegistry,
	propagator: MonitorPropagator,
	snapshot: MonitorRecord,
	source: string,
	options: { caseInsensitiveOverride?: boolean } = {},
): string | null {
	return submitCheckpointAdmission(registry, propagator, snapshot, source, options)?.eventId ?? null;
}

export class MonitorRuntime {
	readonly #config: GatewayConfig;
	readonly #registry: MonitorRegistry;
	readonly #propagator: MonitorPropagator;
	#stops: Stop[] = [];
	readonly #clock?: () => Date;
	readonly #catchUp?: CronCatchUpPolicy;
	readonly #scriptTimeoutMs?: number;
	#restartTail: Promise<void> = Promise.resolve();
	#queuedRestart: Promise<void> | null = null;
	#activeAbort: AbortController | null = null;
	#generation = 0;
	constructor(
		config: GatewayConfig,
		registry: MonitorRegistry,
		propagator: MonitorPropagator,
		options: { now?: () => Date; catchUp?: CronCatchUpPolicy; scriptTimeoutMs?: number } = {},
	) {
		this.#config = config;
		this.#registry = registry;
		this.#propagator = propagator;
		this.#clock = options.now;
		this.#catchUp = options.catchUp;
		this.#scriptTimeoutMs = options.scriptTimeoutMs;
	}
	/**
	 * Restart every enabled monitor from the current registry. Restarts run one at a time; a call made
	 * while one is in flight queues exactly one more restart, and calls made while that restart is still
	 * queued share it. The queued restart reads the registry when it begins, so it sees every mutation
	 * made before it starts.
	 * Resolves after initial cron catch-up admissions, not after host authoring. Startup recovery
	 * must wait for this boundary so newer slots can supersede stale unattempted slots first.
	 */
	start(): Promise<void> {
		if (this.#queuedRestart) return this.#queuedRestart;
		const generation = this.#generation;
		const restart = this.#restartTail.then(() => {
			this.#queuedRestart = null;
			if (this.#generation !== generation) return;
			return this.#restart();
		});
		this.#queuedRestart = restart;
		this.#restartTail = restart.catch(() => undefined);
		return restart;
	}
	refresh(): Promise<void> {
		return this.start();
	}
	async #restart(): Promise<void> {
		this.#stopHandles();
		this.#registry.reconcilePreAuthorStates();
		const controller = new AbortController();
		this.#activeAbort = controller;
		const { signal } = controller;
		try {
			const monitors = this.#registry.list().filter((monitor) => monitor.enabled);
			const notStartable = this.#registry.notStartable();
			const notStartableIds = new Set(notStartable.map((record) => record.monitorId));
			const webhooks = monitors.filter((monitor) => monitor.trigger.kind === "webhook");
			// Start webhook group, tracking per-monitor failures. A shared config or bind error
			// aborts all webhooks; per-monitor credential/preparation errors are isolated.
			const webhookFailures = new Map<string, string>();
			if (webhooks.length) {
				try {
					await this.#startWebhook(webhooks, webhookFailures, signal);
				} catch (error) {
					if (signal.aborted) return;
					// Global webhook config or listen failure: skip all webhooks.
					const reason = stripControlCharacters(
						(error instanceof Error ? error.message : String(error)).replace(/\s+/g, " ").slice(0, 300),
					);
					for (const webhook of webhooks) {
						webhookFailures.set(webhook.monitorId, reason);
					}
				}
			}
			if (signal.aborted) return;
			// Report invalid monitors that were loaded (e.g., cron schedules that fail validation)
			// and monitors that cannot be deserialized (loadable:false). The latter are skipped
			// and cannot be started, so log a warning at startup.
			for (const record of notStartable) {
				const reason = stripControlCharacters(record.reason);
				const kind = this.#registry.get(record.monitorId)?.trigger.kind ?? "unknown";
				console.error(`monitor_invalid id=${record.monitorId} kind=${kind} reason=${reason}`);
			}
			// One stored monitor that cannot start (a schedule saved before write validation, a trigger the
			// gateway config cannot serve) is skipped and logged; it never takes the gateway down with it.
			for (const monitor of monitors) {
				if (signal.aborted) return;
				try {
					// Skip monitors that genuinely cannot be started (cannot compile or never fire).
					if (notStartableIds.has(monitor.monitorId)) continue;
					// Skip webhook monitors (they're handled by #startWebhook, failures tracked above).
					if (monitor.trigger.kind === "webhook") {
						if (webhookFailures.has(monitor.monitorId)) {
							const reason = stripControlCharacters(webhookFailures.get(monitor.monitorId) ?? "unknown error");
							console.error(`monitor_invalid id=${monitor.monitorId} kind=webhook reason=${reason}`);
						}
						continue;
					}
					await this.#startOne(monitor, signal);
				} catch (error) {
					if (signal.aborted) return;
					const reason = stripControlCharacters(
						(error instanceof Error ? error.message : String(error)).replace(/\s+/g, " ").slice(0, 300),
					);
					console.error(`monitor_invalid id=${monitor.monitorId} kind=${monitor.trigger.kind} reason=${reason}`);
					if (monitor.trigger.kind === "script")
						this.#registry.update({ monitorId: monitor.monitorId, enabled: false });
				}
			}
		} finally {
			if (this.#activeAbort === controller) this.#activeAbort = null;
		}
	}
	#registerStop(stop: Stop, signal: AbortSignal): void {
		if (signal.aborted) stop();
		else this.#stops.push(stop);
	}
	#stopHandles(): void {
		for (const stop of this.#stops.splice(0)) stop();
	}
	async #startOne(monitor: ReturnType<MonitorRegistry["list"]>[number], signal: AbortSignal): Promise<void> {
		if (signal.aborted) return;
		const eventType = monitor.eventTypes[0];
		if (eventType === undefined) throw new MonitorRuntimeError("monitor must declare at least one event type");
		if (monitor.trigger.kind === "cron") {
			// Dedupe monitors inspect state rather than count ticks, so replaying every missed
			// slot after downtime repeats the same check. Coalesce catch-up to the newest slot
			// and account the rest through the normal monitor_slots_skipped summary/cursor path.
			const catchUpPolicy =
				monitor.burstPolicy === "dedupe" ? { ...(this.#catchUp ?? DEFAULT_CRON_CATCH_UP), maxSlots: 1 } : this.#catchUp;
			this.#registerStop(
				startCron(
					monitor.trigger.schedule,
					{
						// The cursor cannot precede monitor creation, even if skip state or
						// an old slot-ledger row somehow does.
						cursor: () => {
							const created = Date.parse(monitor.createdAt);
							const stored = this.#registry.cronCursor(monitor.monitorId);
							return new Date(stored === undefined ? created : Math.max(created, Date.parse(stored)));
						},
						// Synchronous admission only: never wait for host authoring here.
						// submitSlot returns an id for both admitted and overlap-skipped
						// outcomes; only an already-claimed slot returns null.
						fire: (slotAt) =>
							(monitor.continuousCoverage
								? submitCheckpoint(this.#registry, this.#propagator, monitor, slotAt.toISOString())
								: this.#propagator.submitSlot(monitor.monitorId, eventType, { at: slotAt.toISOString() }, slotAt)) !==
							null,
						skipped: (skip) => {
							const oldest = skip.oldest.toISOString();
							const newest = skip.newest.toISOString();
							const obligations =
								monitor.continuousCoverage && monitor.trigger.kind === "cron"
									? (monitor.trigger.coverageCheckpoints ?? [])
											.filter(({ source }) => {
												const at = Date.parse(source);
												return at >= skip.oldest.getTime() && at <= skip.newest.getTime();
											})
											.map(({ source, from, to }) => ({
												eventType,
												payload: { at: source, coverage: { from, to } },
												firedAt: source,
												code: "cron_catch_up_skipped",
												detail: `cron coverage checkpoint ${source} was skipped by catch-up policy; its interval remains unverified`,
											}))
									: [];
							this.#registry.recordCronSkip(
								monitor.monitorId,
								{ count: skip.count, oldest, newest },
								(this.#clock?.() ?? new Date()).toISOString(),
								obligations,
							);
							console.error(
								`monitor_slots_skipped monitor=${monitor.monitorId} count=${skip.count} oldest=${oldest} newest=${newest}`,
							);
						},
					},
					{ now: this.#clock, policy: catchUpPolicy, timezone: monitor.trigger.timezone },
				),
				signal,
			);
		}
		if (monitor.trigger.kind === "watcher") {
			if (!this.#config.watcherRoots?.length) throw new MonitorRuntimeError("watcherRoots must be configured");
			const watcherStates = monitor.continuousCoverage
				? { ...this.#registry.watcherCheckpointStates(monitor.monitorId) }
				: undefined;
			const watcherStateKey = (source: string) =>
				monitor.trigger.kind === "watcher" ? watcherCheckpointIdentity(source, monitor.trigger.root) : source;
			const stop = await watcherTrigger.startWatcher(
				monitor.trigger.root,
				this.#config.watcherRoots,
				(path): WatcherFireResult => {
					if (!monitor.continuousCoverage) return this.#propagator.submit(monitor.monitorId, eventType, { path });
					const admission = submitCheckpointAdmission(this.#registry, this.#propagator, monitor, path);
					return admission === null
						? null
						: { receipt: admission.eventId, checkpointSource: admission.checkpointSource };
				},
				monitor.trigger.debounceMs,
				monitor.continuousCoverage
					? new Set(monitor.trigger.coverageCheckpoints?.map(({ source }) => source))
					: undefined,
				watcherStates
					? {
							get: (source) => watcherStates[watcherStateKey(source)],
							set: (updates: Readonly<Record<string, WatcherCheckpointEligibility>>) => {
								const normalized: Record<string, WatcherCheckpointEligibility> = {};
								for (const [source, state] of Object.entries(updates)) normalized[watcherStateKey(source)] = state;
								Object.assign(watcherStates, normalized);
								this.#registry.setWatcherCheckpointStates(monitor.monitorId, normalized);
							},
						}
					: undefined,
				undefined,
				signal,
				(path) => {
					if (!monitor.continuousCoverage || monitor.trigger.kind !== "watcher") return;
					const checkpoint = monitor.trigger.coverageCheckpoints?.find(({ source }) => source === path);
					if (!checkpoint) return;
					this.#registry.refuseWatcherCheckpoint(monitor.monitorId, checkpoint.source, {
						eventType,
						payload: {
							path: checkpoint.source,
							coverage: { from: checkpoint.from, to: checkpoint.to },
						},
						firedAt: (this.#clock?.() ?? new Date()).toISOString(),
						code: "watcher_checkpoint_unverified",
						detail: `watcher coverage checkpoint ${checkpoint.source} was present at restart recovery without observed provenance; its interval remains unverified`,
					});
					console.error(`monitor_checkpoint_unverified monitor=${monitor.monitorId} source=${checkpoint.source}`);
				},
			);
			this.#registerStop(stop, signal);
		}
		if (monitor.trigger.kind === "script") {
			if (!this.#config.scriptRoot) throw new MonitorRuntimeError("scriptRoot must be configured");
			const scriptTrigger = monitor.trigger;
			const stop = await startScript(
				scriptTrigger.command,
				scriptTrigger.intervalMs,
				this.#config.scriptRoot,
				(stdout, complete, detail) => {
					if (monitor.continuousCoverage) {
						if (complete) submitCheckpoint(this.#registry, this.#propagator, monitor, stdout.trim());
						return;
					}
					if (scriptTrigger.preAuthorCheck === "json-v1") {
						const current = this.#registry.get(monitor.monitorId);
						if (
							!current?.enabled ||
							current.continuousCoverage ||
							current.eventTypes[0] !== eventType ||
							current.trigger.kind !== "script" ||
							JSON.stringify(current.trigger) !== JSON.stringify(scriptTrigger)
						)
							return;
						const nowIso = (this.#clock?.() ?? new Date()).toISOString();
						const evaluation = this.#registry.evaluateScriptPreAuthor(
							monitor.monitorId,
							stdout,
							complete,
							detail,
							nowIso,
							eventType,
						);
						if (evaluation.kind === "unchanged") return;
						this.#propagator.submitPreAuthor(
							monitor.monitorId,
							eventType,
							evaluation.payload,
							evaluation.outcome === "changed" ? evaluation.proof : undefined,
						);
						return;
					}
					this.#propagator.submit(monitor.monitorId, eventType, { stdout });
				},
				"skip",
				this.#scriptTimeoutMs,
			);
			this.#registerStop(stop, signal);
		}
	}
	/** Abort in-flight startup and cancel queued restarts without waiting for their teardown. */
	cancel(): void {
		this.#generation++;
		this.#activeAbort?.abort();
	}
	async stop(): Promise<void> {
		this.cancel();
		this.#stopHandles();
		await this.#restartTail;
		this.#stopHandles();
	}
	async #startWebhook(
		monitors: ReturnType<MonitorRegistry["list"]>,
		failures: Map<string, string>,
		signal: AbortSignal,
	): Promise<void> {
		if (signal.aborted) return;
		const config = this.#config.webhook;
		if (!config) throw new MonitorRuntimeError("webhook configuration is required");
		const bind = config.bind ?? "127.0.0.1";
		const nonLoopback = bind !== "127.0.0.1" && bind !== "::1";
		const records: WebhookMonitor[] = [];
		// Per-monitor preparation: credential files, event type validation.
		// Shared preparation (config/bind) above will throw if invalid, aborting all.
		for (const monitor of monitors) {
			if (signal.aborted) return;
			try {
				const trigger = monitor.trigger as WebhookTrigger;
				const eventType = monitor.eventTypes[0];
				if (eventType === undefined) throw new MonitorRuntimeError("monitor must declare at least one event type");
				if (nonLoopback && (!config.exposeNonLoopback || !trigger.auth))
					throw new MonitorRuntimeError(
						"non-loopback webhook binding requires exposeNonLoopback and auth on every webhook monitor",
					);
				const secret = trigger.auth ? (await readFile(trigger.auth.credentialFile, "utf8")).trim() : undefined;
				records.push({
					monitorId: monitor.monitorId,
					route: trigger.route,
					eventType,
					...(trigger.auth && secret ? { auth: { kind: trigger.auth.kind, secret } } : {}),
				});
			} catch (error) {
				const reason = stripControlCharacters(
					(error instanceof Error ? error.message : String(error)).replace(/\s+/g, " ").slice(0, 300),
				);
				failures.set(monitor.monitorId, reason);
			}
		}
		// Only start webhook server if there are valid records.
		if (records.length === 0 || signal.aborted) return;
		const server = startWebhook({
			bind,
			port: config.port,
			exposeNonLoopback: config.exposeNonLoopback,
			monitors: () => records,
			submit: (monitorId, eventType, payload, key) => this.#propagator.submit(monitorId, eventType, payload, key),
			lookup: (monitorId, key) => this.#propagator.webhookReceipt(monitorId, key),
		});
		this.#registerStop(() => server.stop(true), signal);
	}
}
