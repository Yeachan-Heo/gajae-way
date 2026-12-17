import { lstatSync, realpathSync } from "node:fs";
import { basename, dirname, join, resolve } from "node:path";
import {
	eventTypeOrigin,
	isChatPlatform,
	type MonitorChannelTarget,
	type MonitorInvalidRecord,
	type MonitorRecord,
	type MonitorSpec,
	type MonitorUpdateParams,
	OriginRefError,
	parseOriginKey,
	type TriggerSpec,
	validateOriginRef,
} from "@gajae-gateway/protocol";
import type { Store } from "../store";
import type { MonitorCronState } from "../store/groups/monitors";
import { coverageEnabledKey, coverageInterval } from "../store/monitor-coverage";
import { validateProcedureFiles } from "./procedure";
import { cronMatches, cronScheduleStartProblem, validateCronSchedule } from "./triggers/cron";

const monitorCronMetaKey = (monitorId: string) => `monitor_cron:${monitorId}`;
const monitorReportToMetaKey = (monitorId: string) => `monitor_report_to:${monitorId}`;
const monitorWatcherMetaKey = (monitorId: string) => `monitor_watcher_checkpoints:${monitorId}`;
const monitorCoverageSourcesMetaKey = (monitorId: string) => `monitor_coverage_sources:${monitorId}`;

export type WatcherCheckpointEligibility = "armed" | "settled";
type CoverageSourceInterval = { readonly from: string; readonly to: string };
type CoverageSourceIntervals = Map<string, CoverageSourceInterval>;

function coverageSourceIntervals(trigger: TriggerSpec): CoverageSourceIntervals {
	const intervals: CoverageSourceIntervals = new Map();
	if (trigger.kind === "webhook" || !trigger.coverageCheckpoints?.length) return intervals;
	for (const { source, from, to } of trigger.coverageCheckpoints) intervals.set(source, { from, to });
	return intervals;
}

function parseCoverageSourceIntervals(raw: string | undefined): CoverageSourceIntervals {
	const intervals: CoverageSourceIntervals = new Map();
	if (!raw) return intervals;
	try {
		const parsed: unknown = JSON.parse(raw);
		if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return intervals;
		for (const [source, value] of Object.entries(parsed as Record<string, unknown>)) {
			if (!value || typeof value !== "object") continue;
			const { from, to } = value as { from?: unknown; to?: unknown };
			if (typeof from === "string" && typeof to === "string") intervals.set(source, { from, to });
		}
		return intervals;
	} catch {
		return intervals;
	}
}

function serializeCoverageSourceIntervals(intervals: CoverageSourceIntervals): string {
	return JSON.stringify(Object.fromEntries(intervals));
}

function parseWatcherCheckpointStates(raw: string | undefined): Record<string, WatcherCheckpointEligibility> {
	if (!raw) return {};
	try {
		const parsed: unknown = JSON.parse(raw);
		if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return {};
		const states: Record<string, WatcherCheckpointEligibility> = {};
		for (const [source, value] of Object.entries(parsed as Record<string, unknown>)) {
			if (value === "armed" || value === "settled") states[source] = value;
		}
		return states;
	} catch {
		return {};
	}
}

/** Resolve symlinks in the longest existing prefix so missing paths still share one spelling. */
function canonicalPath(path: string): string {
	const resolved = resolve(path);
	const missing: string[] = [];
	let current = resolved;
	while (true) {
		try {
			const actual = realpathSync(current);
			return missing.length ? join(actual, ...missing.reverse()) : actual;
		} catch (error) {
			const code = (error as NodeJS.ErrnoException).code;
			if (code !== "ENOENT" && code !== "ENOTDIR") return resolved;
			const parent = dirname(current);
			if (parent === current) return resolved;
			missing.push(basename(current));
			current = parent;
		}
	}
}

/** Canonicalize only the checkpoint's parent so a symlinked checkpoint leaf stays a leaf identity. */
export function canonicalWatcherCheckpointSource(source: string): string {
	if (resolve(source) !== source) return source;
	const parent = dirname(source);
	const canonicalParent = canonicalPath(parent);
	return canonicalParent === parent ? source : join(canonicalParent, basename(source));
}

function normalizeWatcherTrigger(trigger: TriggerSpec): TriggerSpec {
	if (
		!trigger ||
		typeof trigger !== "object" ||
		trigger.kind !== "watcher" ||
		typeof trigger.root !== "string" ||
		!Array.isArray(trigger.coverageCheckpoints)
	)
		return trigger;
	const root = canonicalPath(trigger.root);
	let changed = root !== trigger.root;
	const coverageCheckpoints = trigger.coverageCheckpoints.map((checkpoint) => {
		if (!checkpoint || typeof checkpoint !== "object" || typeof checkpoint.source !== "string") return checkpoint;
		const source = canonicalWatcherCheckpointSource(checkpoint.source);
		if (source === checkpoint.source) return checkpoint;
		changed = true;
		return { ...checkpoint, source };
	});
	if (!changed) return trigger;
	return { ...trigger, root, coverageCheckpoints };
}

/** A pre-existing checkpoint path is stale; only paths absent at activation may be recovered later. */
function watcherCheckpointEligibility(source: string): WatcherCheckpointEligibility {
	try {
		lstatSync(source);
		return "settled";
	} catch {
		return "armed";
	}
}

const BURST_POLICIES = new Set(["coalesce", "dedupe", "serialize", "drop"]);
const OVERLAP_POLICIES = new Set(["queue", "skip"]);
const SERVICE_TIERS = new Set(["none", "auto", "default", "flex", "scale", "priority", "openai-only", "claude-only"]);
const MONITOR_UPDATE_FIELDS = new Set([
	"continuousCoverage",
	"name",
	"trigger",
	"eventTypes",
	"burstPolicy",
	"channelTarget",
	"instruction",
	"model",
	"serviceTier",
	"contextRollTokens",
	"reportTo",
	"enabled",
	"procedureFiles",
]);
/** Upper bound on a per-monitor authoring instruction, in characters. */
export const MONITOR_INSTRUCTION_MAX_LENGTH = 4000;

export class MonitorRegistry {
	readonly #database: Store;
	constructor(database: Store) {
		this.#database = database;
	}
	add(spec: MonitorSpec): MonitorRecord {
		const normalizedTrigger = normalizeWatcherTrigger(spec.trigger);
		validateSpec(normalizedTrigger === spec.trigger ? spec : { ...spec, trigger: normalizedTrigger });
		if (normalizedTrigger.kind === "cron") validateCronSchedule(normalizedTrigger.schedule, normalizedTrigger.timezone);
		const trigger: TriggerSpec =
			normalizedTrigger.kind === "webhook"
				? { ...normalizedTrigger, route: crypto.randomUUID() }
				: normalizedTrigger.kind === "cron"
					? { ...normalizedTrigger, timezone: normalizedTrigger.timezone ?? localTimezone() }
					: normalizedTrigger;
		const instruction = spec.instruction?.trim() || undefined;
		const procedureFiles = spec.procedureFiles?.length ? spec.procedureFiles.map((file) => file.trim()) : undefined;
		const record: MonitorRecord = {
			...spec,
			trigger,
			monitorId: crypto.randomUUID(),
			burstPolicy: spec.burstPolicy ?? "coalesce",
			overlap: spec.overlap ?? "queue",
			enabled: spec.enabled ?? true,
			instruction,
			procedureFiles,
			createdAt: new Date().toISOString(),
		};
		this.#database.transaction((tx) => {
			if (record.continuousCoverage) this.#database.core.metaSet(coverageEnabledKey(record.monitorId), "true");
			this.#database.monitors.create(tx, {
				id: record.monitorId,
				name: record.name,
				triggerJson: JSON.stringify(record.trigger),
				eventTypesJson: JSON.stringify(record.eventTypes),
				burstPolicy: record.burstPolicy,
				overlap: record.overlap,
				channelTargetJson: record.channelTarget ? JSON.stringify(record.channelTarget) : null,
				enabled: record.enabled,
				instruction: instruction ?? null,
				modelJson: record.model ? JSON.stringify(record.model) : null,
				serviceTier: record.serviceTier ?? null,
				contextRollTokens: record.contextRollTokens ?? null,
				procedureFilesJson: procedureFiles ? JSON.stringify(procedureFiles) : null,
			});
			if (record.reportTo)
				this.#database.core.metaSet(monitorReportToMetaKey(record.monitorId), JSON.stringify(record.reportTo));
			const coverageSources = coverageSourceIntervals(record.trigger);
			if (coverageSources.size)
				this.#database.core.metaSet(
					monitorCoverageSourcesMetaKey(record.monitorId),
					serializeCoverageSourceIntervals(coverageSources),
				);
			if (record.continuousCoverage && record.trigger.kind === "watcher") {
				const states = Object.fromEntries(
					(record.trigger.coverageCheckpoints ?? []).map(
						({ source }) => [source, watcherCheckpointEligibility(source)] as const,
					),
				);
				this.#database.core.metaSet(monitorWatcherMetaKey(record.monitorId), JSON.stringify(states));
			}
		});
		return record;
	}
	list(): MonitorRecord[] {
		return this.#scan().records;
	}
	/**
	 * Stored monitors that need repair: rows that no longer load (they are left out of `list()`,
	 * never run, and can only be removed) and loadable cron monitors whose schedule fails write-time
	 * validation (still in `list()`, repairable with `update --schedule`; they keep running unless
	 * `notStartable()` also reports them).
	 */
	invalid(): MonitorInvalidRecord[] {
		return this.#scan({ cron: "write" }).invalid;
	}
	/**
	 * Monitors that cannot be started: rows that no longer load and cron monitors whose
	 * schedule cannot be compiled or never fires (matcher cannot execute). Unlike invalid(),
	 * this excludes cron schedules that fail write-time policy but can still run
	 * (e.g., a monitor saved with '5/1' before strict validation was added).
	 * Used at runtime to distinguish genuinely not-startable from stricter-policy-rejected.
	 */
	notStartable(): MonitorInvalidRecord[] {
		return this.#scan({ cron: "start" }).invalid;
	}
	/** `cron` picks the check that reports cron rows: the write policy, or whether the stored schedule can run. */
	#scan(options: { cron?: "write" | "start" } = {}): {
		records: MonitorRecord[];
		invalid: MonitorInvalidRecord[];
	} {
		const records: MonitorRecord[] = [];
		const invalid: MonitorInvalidRecord[] = [];
		for (const row of this.#database.monitors.rows()) {
			let record: MonitorRecord;
			try {
				record = this.#record(row);
			} catch (error) {
				let loadable = false;
				try {
					this.#record(row, false);
					loadable = true;
				} catch {
					loadable = false;
				}
				invalid.push({ monitorId: row.monitor_id, name: row.name, reason: errorReason(error), loadable });
				continue;
			}
			records.push(record);
			if (options.cron && record.trigger.kind === "cron") {
				let reason: string | null = null;
				if (options.cron === "start") {
					reason = cronScheduleStartProblem(record.trigger.schedule, record.trigger.timezone);
				} else {
					try {
						validateCronSchedule(record.trigger.schedule, record.trigger.timezone);
					} catch (error) {
						reason = errorReason(error);
					}
				}
				if (reason !== null) {
					invalid.push({ monitorId: record.monitorId, name: record.name, reason, loadable: true });
				}
			}
		}
		return { records, invalid };
	}
	#record(row: ReturnType<Store["monitors"]["rows"]>[number], checkCoverageCheckpoints = true): MonitorRecord {
		return rowToRecord(
			row,
			this.#database.core.metaGet(monitorReportToMetaKey(row.monitor_id)),
			this.#database.core.metaGet(coverageEnabledKey(row.monitor_id)) === "true",
			checkCoverageCheckpoints,
		);
	}
	get(monitorId: string): MonitorRecord | undefined {
		const row = this.#database.monitors.row(monitorId);
		if (!row) return undefined;
		try {
			return this.#record(row);
		} catch {
			return undefined;
		}
	}
	update(params: MonitorUpdateParams): MonitorRecord | undefined {
		if (!params || typeof params !== "object" || typeof params.monitorId !== "string" || !params.monitorId)
			throw new Error("monitorId is required");
		const { monitorId, schedule, ...patch } = params;
		for (const field of Object.keys(patch))
			if (!MONITOR_UPDATE_FIELDS.has(field)) throw new Error(`unknown monitor update field: ${field}`);
		if (schedule !== undefined && typeof schedule !== "string") throw new Error("monitor schedule must be a string");
		if (schedule !== undefined && patch.trigger !== undefined)
			throw new Error("use either schedule or trigger when updating a monitor");
		if (schedule === undefined && Object.keys(patch).length === 0) throw new Error("monitor update requires a change");

		return this.#database.transaction((tx) => {
			const row = this.#database.monitors.row(monitorId);
			if (!row) return undefined;
			let current: MonitorRecord;
			try {
				// A checkpoint that no longer validates must not make the row unrepairable.
				current = this.#record(row, false);
			} catch {
				return undefined;
			}
			let trigger = current.trigger;
			if (patch.trigger !== undefined) {
				if (!patch.trigger || typeof patch.trigger !== "object") throw new Error("invalid monitor trigger");
				trigger =
					patch.trigger.kind === "webhook"
						? {
								...patch.trigger,
								route: current.trigger.kind === "webhook" ? current.trigger.route : crypto.randomUUID(),
							}
						: patch.trigger;
			}
			if (schedule !== undefined) {
				if (current.trigger.kind !== "cron") throw new Error("only cron monitors have a schedule");
				if (!schedule.trim()) throw new Error("monitor schedule is required");
				trigger = { ...current.trigger, schedule };
			}
			trigger = normalizeWatcherTrigger(trigger);
			// Capture the effective zone like add(), so persisted checkpoint slots keep matching
			// even if the gateway restarts in another local timezone or with a different TZ.
			if (trigger.kind === "cron" && trigger.timezone === undefined)
				trigger = { ...trigger, timezone: localTimezone() };
			const instruction = Object.hasOwn(patch, "instruction")
				? patch.instruction?.trim() || undefined
				: current.instruction;
			if (patch.procedureFiles !== undefined) validateProcedureFiles(patch.procedureFiles);
			const procedureFiles = Object.hasOwn(patch, "procedureFiles")
				? patch.procedureFiles?.length
					? patch.procedureFiles.map((file) => file.trim())
					: undefined
				: current.procedureFiles;
			const contextRollTokens = Object.hasOwn(patch, "contextRollTokens")
				? (patch.contextRollTokens ?? undefined)
				: current.contextRollTokens;
			const updated: MonitorRecord = { ...current, ...patch, trigger, instruction, procedureFiles, contextRollTokens };
			if (typeof updated.enabled !== "boolean") throw new Error("monitor enabled must be a boolean");
			validateSpec(updated);
			// A changed schedule is checked like a new one; an unchanged stored one is left as it is
			// (so an operator can still disable or rename a monitor saved before this check).
			if (updated.trigger.kind === "cron" && (schedule !== undefined || patch.trigger !== undefined))
				validateCronSchedule(updated.trigger.schedule, updated.trigger.timezone);
			const storedSources = parseCoverageSourceIntervals(
				this.#database.core.metaGet(monitorCoverageSourcesMetaKey(current.monitorId)),
			);
			const previousSources = storedSources.size ? storedSources : coverageSourceIntervals(current.trigger);
			const nextSources = coverageSourceIntervals(updated.trigger);
			const immutableSources = new Map(previousSources);
			for (const [source, interval] of nextSources) {
				const prior = previousSources.get(source);
				if (prior && (prior.from !== interval.from || prior.to !== interval.to))
					throw new Error(`monitor coverage checkpoint source ${JSON.stringify(source)} interval is immutable`);
				immutableSources.set(source, interval);
			}
			const previousWatcherStates = parseWatcherCheckpointStates(
				this.#database.core.metaGet(monitorWatcherMetaKey(current.monitorId)),
			);
			const nextWatcherStates = { ...previousWatcherStates };
			const currentWatcherSources =
				current.continuousCoverage && current.trigger.kind === "watcher"
					? (current.trigger.coverageCheckpoints ?? []).map(({ source }) => source)
					: [];
			const nextWatcherSources =
				updated.continuousCoverage && updated.trigger.kind === "watcher"
					? new Set((updated.trigger.coverageCheckpoints ?? []).map(({ source }) => source))
					: new Set<string>();
			let watcherStatesChanged = false;
			for (const source of currentWatcherSources) {
				if (!nextWatcherSources.has(source) && nextWatcherStates[source] === "armed") {
					nextWatcherStates[source] = "settled";
					watcherStatesChanged = true;
				}
			}
			for (const source of nextWatcherSources) {
				if (nextWatcherStates[source] === undefined) {
					nextWatcherStates[source] = watcherCheckpointEligibility(source);
					watcherStatesChanged = true;
				}
			}
			const persisted = this.#database.monitors.update(tx, {
				id: current.monitorId,
				name: updated.name,
				triggerJson: JSON.stringify(updated.trigger),
				eventTypesJson: JSON.stringify(updated.eventTypes),
				burstPolicy: updated.burstPolicy,
				channelTargetJson: updated.channelTarget ? JSON.stringify(updated.channelTarget) : null,
				enabled: updated.enabled,
				instruction: instruction ?? null,
				modelJson: updated.model ? JSON.stringify(updated.model) : null,
				serviceTier: updated.serviceTier ?? null,
				contextRollTokens: updated.contextRollTokens ?? null,
				procedureFilesJson: procedureFiles ? JSON.stringify(procedureFiles) : null,
			});
			if (!persisted) return undefined;
			const coverageKey = coverageEnabledKey(current.monitorId);
			if (updated.continuousCoverage) this.#database.core.metaSet(coverageKey, "true");
			else this.#database.core.metaDelete(coverageKey);
			const reportToKey = monitorReportToMetaKey(current.monitorId);
			if (updated.reportTo) this.#database.core.metaSet(reportToKey, JSON.stringify(updated.reportTo));
			else this.#database.core.metaDelete(reportToKey);
			if (immutableSources.size)
				this.#database.core.metaSet(
					monitorCoverageSourcesMetaKey(current.monitorId),
					serializeCoverageSourceIntervals(immutableSources),
				);
			if (watcherStatesChanged)
				this.#database.core.metaSet(monitorWatcherMetaKey(current.monitorId), JSON.stringify(nextWatcherStates));
			return updated;
		});
	}
	/**
	 * Removes the monitor together with everything that would otherwise keep
	 * firing in its name: the cron cursor, its claimed slots, and every event
	 * still waiting for a dispatcher. Left in place, each of those events was
	 * picked up later, found its monitor gone and ended as
	 * `monitor dispatch rejected missing or invalid monitor` at error level
	 * (2026-10-14: five such lines for one removed work-nudge monitor). An
	 * event whose turn is already in flight keeps its own terminal disposition.
	 */
	remove(monitorId: string): boolean {
		return this.#database.transaction((tx) => {
			const deleted = this.#database.monitors.delete(tx, monitorId);
			this.#database.core.metaDelete(monitorCronMetaKey(monitorId));
			this.#database.core.metaDelete(monitorReportToMetaKey(monitorId));
			this.#database.core.metaDelete(monitorWatcherMetaKey(monitorId));
			this.#database.core.metaDelete(monitorCoverageSourcesMetaKey(monitorId));
			// Roll intents expire with the monitor; retired hosts remain owned until safely closed.
			for (const prefix of ["monitor_context_budget_arm:", "monitor_roll_handoff:"]) {
				for (const key of this.#database.core.metaKeysInRange(prefix, `${prefix}\uffff`)) {
					try {
						const originKey = key.slice(prefix.length);
						const origin = parseOriginKey(originKey);
						if (origin.platform === "monitor" && origin.parentId === monitorId) this.#database.core.metaDelete(key);
					} catch {
						// Malformed keys cannot identify a monitor origin.
					}
				}
			}
			if (!deleted) return false;
			this.#database.core.metaDelete(coverageEnabledKey(monitorId));
			for (const event of this.#database.monitors.eventsAwaitingDispatch(monitorId)) {
				this.#database.monitors.eventTerminalFail(
					tx,
					event.event_id,
					"monitor_removed",
					"monitor removed before the event was dispatched",
				);
			}
			this.#database.monitors.slotsDelete(tx, monitorId);
			return true;
		});
	}

	watcherCheckpointStates(monitorId: string): Readonly<Record<string, WatcherCheckpointEligibility>> {
		return parseWatcherCheckpointStates(this.#database.core.metaGet(monitorWatcherMetaKey(monitorId)));
	}

	setWatcherCheckpointStates(monitorId: string, updates: Readonly<Record<string, WatcherCheckpointEligibility>>): void {
		if (!Object.keys(updates).length) return;
		this.#database.transaction(() => {
			const states = parseWatcherCheckpointStates(this.#database.core.metaGet(monitorWatcherMetaKey(monitorId)));
			Object.assign(states, updates);
			this.#database.core.metaSet(monitorWatcherMetaKey(monitorId), JSON.stringify(states));
		});
	}

	cronCursor(monitorId: string): string | undefined {
		const claimed = this.#database.monitors.slotCursor(monitorId);
		const skipped = this.cronState(monitorId)?.cursor;
		if (!claimed) return skipped;
		if (!skipped) return claimed;
		return Date.parse(skipped) > Date.parse(claimed) ? skipped : claimed;
	}

	cronState(monitorId: string): MonitorCronState | undefined {
		const raw = this.#database.core.metaGet(monitorCronMetaKey(monitorId));
		return raw === undefined ? undefined : (JSON.parse(raw) as MonitorCronState);
	}

	recordCronSkip(
		monitorId: string,
		skip: { count: number; oldest: string; newest: string },
		recordedAt: string,
	): MonitorCronState {
		return this.#database.transaction(() => {
			const previous = this.cronState(monitorId);
			const state: MonitorCronState = {
				cursor: skip.newest,
				skippedTotal: (previous?.skippedTotal ?? 0) + skip.count,
				lastSkip: { ...skip, recordedAt },
			};
			this.#database.core.metaSet(monitorCronMetaKey(monitorId), JSON.stringify(state));
			return state;
		});
	}
}

function rowToRecord(
	row: ReturnType<Store["monitors"]["rows"]>[number],
	reportToJson: string | undefined,
	continuousCoverage: boolean,
	checkCoverageCheckpoints = true,
): MonitorRecord {
	const trigger = JSON.parse(row.trigger_json) as TriggerSpec;
	const record: MonitorRecord = {
		continuousCoverage,
		monitorId: row.monitor_id,
		name: row.name,
		trigger:
			trigger.kind === "cron" && trigger.timezone === undefined ? { ...trigger, timezone: localTimezone() } : trigger,
		eventTypes: JSON.parse(row.event_types_json),
		burstPolicy: row.burst_policy as MonitorRecord["burstPolicy"],
		overlap: row.overlap as MonitorRecord["overlap"],
		channelTarget: row.channel_target_json ? JSON.parse(row.channel_target_json) : null,
		enabled: Boolean(row.enabled),
		instruction: row.instruction ?? undefined,
		model: row.model_json ? JSON.parse(row.model_json) : undefined,
		serviceTier: (row.service_tier as MonitorRecord["serviceTier"]) ?? undefined,
		contextRollTokens: row.context_roll_tokens ?? undefined,
		procedureFiles: row.procedure_files_json ? JSON.parse(row.procedure_files_json) : undefined,
		reportTo: reportToJson ? JSON.parse(reportToJson) : undefined,
		createdAt: row.created_at,
	};
	validateSpec(record, { checkCoverageCheckpoints });
	return record;
}

export function validateSpec(spec: MonitorSpec, options: { checkCoverageCheckpoints?: boolean } = {}): void {
	if (spec.continuousCoverage !== undefined && typeof spec.continuousCoverage !== "boolean")
		throw new Error("monitor continuousCoverage must be a boolean");
	if (!spec || typeof spec.name !== "string" || !spec.name.trim()) throw new Error("monitor name is required");
	if (
		!Array.isArray(spec.eventTypes) ||
		!spec.eventTypes.length ||
		spec.eventTypes.some((type) => typeof type !== "string" || !type)
	)
		throw new Error("monitor eventTypes must be a non-empty string list");
	// An event type becomes the conversationId of its executing session's origin.
	// Admit only what that origin can carry, or the monitor is registered but
	// every event dies at dispatch with OriginRefError (live: a 469-character
	// "event type" that was really the whole instruction, gaebal, 2026-09-05).
	for (const type of spec.eventTypes) {
		try {
			validateOriginRef(eventTypeOrigin(type));
		} catch (error) {
			if (error instanceof OriginRefError)
				throw new Error(
					`monitor eventType ${JSON.stringify(type.slice(0, 64))}${type.length > 64 ? "…" : ""} is not a valid origin segment (1-256 chars of A-Z a-z 0-9 _ . : @ + -); put instructions in "instruction", not the event type`,
				);
			throw error;
		}
	}
	if (spec.burstPolicy && !BURST_POLICIES.has(spec.burstPolicy)) throw new Error("invalid monitor burstPolicy");
	if (spec.overlap !== undefined && !OVERLAP_POLICIES.has(spec.overlap))
		throw new Error('monitor overlap must be "queue" or "skip"');
	validateTrigger(spec.trigger);
	if (options.checkCoverageCheckpoints !== false) validateCoverageCheckpoints(spec);
	if (spec.channelTarget) {
		validateOriginRef(spec.channelTarget.origin);
		validateMentionUserIds(spec.channelTarget);
	}
	if (spec.reportTo !== undefined && spec.reportTo !== null) {
		validateOriginRef(spec.reportTo);
		if (!isChatPlatform(spec.reportTo.platform) && spec.reportTo.platform !== "loopback")
			throw new Error("monitor reportTo must target a chat or loopback conversation origin");
	}
	if (spec.model !== undefined) {
		const valid =
			(typeof spec.model === "string" && spec.model.trim() !== "") ||
			(typeof spec.model === "object" &&
				spec.model !== null &&
				!Array.isArray(spec.model) &&
				Object.keys(spec.model).length === 1 &&
				typeof spec.model.preset === "string" &&
				spec.model.preset.trim() !== "");
		if (!valid) throw new Error("monitor model must be a non-empty selector or contain only preset");
	}
	if (spec.serviceTier !== undefined && !SERVICE_TIERS.has(spec.serviceTier))
		throw new Error("monitor serviceTier is invalid");
	if (
		spec.contextRollTokens !== undefined &&
		(!Number.isInteger(spec.contextRollTokens) || spec.contextRollTokens < 10_000 || spec.contextRollTokens > 2_000_000)
	)
		throw new Error("monitor contextRollTokens is invalid");
	if (spec.instruction !== undefined) {
		if (typeof spec.instruction !== "string") throw new Error("monitor instruction must be a string");
		if (spec.instruction.length > MONITOR_INSTRUCTION_MAX_LENGTH)
			throw new Error(`monitor instruction must be at most ${MONITOR_INSTRUCTION_MAX_LENGTH} characters`);
	}
	if (spec.procedureFiles !== undefined) validateProcedureFiles(spec.procedureFiles);
}
/** `<@id>` renders as a ping on Discord (numeric snowflake) and Slack (`U…`/`W…`). */
const MENTION_ID_BY_PLATFORM: Partial<Record<string, RegExp>> = {
	discord: /^\d{1,32}$/,
	slack: /^[UW][A-Z0-9]{1,31}$/,
};
function validateMentionUserIds(target: MonitorChannelTarget): void {
	const ids: unknown = target.mentionUserIds;
	if (ids === undefined) return;
	const pattern = MENTION_ID_BY_PLATFORM[target.origin.platform];
	if (!pattern) throw new Error(`monitor channelTarget.mentionUserIds is not supported for ${target.origin.platform}`);
	if (!Array.isArray(ids) || ids.some((id) => typeof id !== "string" || !pattern.test(id)))
		throw new Error(`monitor channelTarget.mentionUserIds must be a list of ${target.origin.platform} user ids`);
}
function validateCoverageCheckpoints(spec: MonitorSpec): void {
	const checkpoints: unknown = (spec.trigger as { coverageCheckpoints?: unknown }).coverageCheckpoints;
	if (!spec.continuousCoverage || spec.trigger.kind === "webhook") {
		if (checkpoints !== undefined)
			throw new Error("monitor trigger.coverageCheckpoints requires continuousCoverage on a native monitor");
		return;
	}
	if (!Array.isArray(checkpoints) || checkpoints.length < 1 || checkpoints.length > 256)
		throw new Error(
			"continuousCoverage requires a webhook monitor with explicit payload.coverage bounds or a native monitor with 1..256 trigger.coverageCheckpoints",
		);
	const sources = new Set<string>();
	for (const checkpoint of checkpoints) {
		if (
			!checkpoint ||
			typeof checkpoint !== "object" ||
			Array.isArray(checkpoint) ||
			typeof checkpoint.source !== "string" ||
			!checkpoint.source.trim() ||
			checkpoint.source.length > 512
		)
			throw new Error("monitor coverage checkpoint source must be a non-empty string of at most 512 characters");
		const source = checkpoint.source;
		if (spec.trigger.kind === "script" && source !== source.trim())
			throw new Error("monitor script coverage checkpoint source must be trimmed");
		const identity = spec.trigger.kind === "watcher" ? canonicalWatcherCheckpointSource(source) : source;
		if (spec.trigger.kind === "watcher") {
			const root = canonicalPath(spec.trigger.root);
			if (resolve(source) !== source || identity === root || dirname(identity) !== root)
				throw new Error("monitor watcher coverage checkpoint source must be a direct child of the watcher root");
		}
		if (sources.has(identity)) throw new Error("monitor coverage checkpoint source must be unique");
		sources.add(identity);
		if (
			spec.trigger.kind === "cron" &&
			(!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/.test(source) ||
				!Number.isFinite(Date.parse(source)) ||
				new Date(source).toISOString() !== source)
		)
			throw new Error("monitor cron coverage checkpoint source must be a canonical UTC slot");
		if (spec.trigger.kind === "cron") {
			const slot = new Date(source);
			if (slot.getUTCSeconds() !== 0 || slot.getUTCMilliseconds() !== 0)
				throw new Error("monitor cron coverage checkpoint source must be minute-aligned");
			if (!cronMatches(spec.trigger.schedule, slot, spec.trigger.timezone))
				throw new Error("monitor cron coverage checkpoint source must match a slot of the monitor schedule");
		}
		coverageInterval(checkpoint);
	}
}
function validateTrigger(trigger: TriggerSpec): void {
	if (!trigger || typeof trigger !== "object") throw new Error("monitor trigger is required");
	if (trigger.kind === "cron" && typeof trigger.schedule === "string") {
		if (trigger.timezone !== undefined) {
			if (typeof trigger.timezone !== "string" || !trigger.timezone.trim())
				throw new Error("monitor cron timezone must be a non-empty IANA timezone");
			try {
				new Intl.DateTimeFormat("en-US", { timeZone: trigger.timezone }).format();
			} catch {
				throw new Error(`monitor cron timezone ${JSON.stringify(trigger.timezone)} is not a valid IANA timezone`);
			}
		}
		return;
	}
	if (trigger.kind === "webhook" && typeof trigger.route === "string") return;
	if (trigger.kind === "watcher" && typeof trigger.root === "string") return;
	if (
		trigger.kind === "script" &&
		Array.isArray(trigger.command) &&
		trigger.command.length &&
		trigger.command.every((arg) => typeof arg === "string") &&
		Number.isFinite(trigger.intervalMs) &&
		trigger.intervalMs > 0
	)
		return;
	throw new Error("invalid monitor trigger");
}

function localTimezone(): string {
	const timezone = new Intl.DateTimeFormat().resolvedOptions().timeZone;
	if (!timezone) throw new Error("gateway local IANA timezone is unavailable");
	return timezone;
}

function errorReason(error: unknown): string {
	return (error instanceof Error ? error.message : String(error)).replace(/\s+/g, " ").slice(0, 300);
}
