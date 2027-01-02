import { lstatSync, realpathSync } from "node:fs";
import { basename, dirname, join, resolve } from "node:path";
import { isDeepStrictEqual } from "node:util";
import {
	type CliEngine,
	eventTypeOrigin,
	isChatPlatform,
	isCliEngine,
	type MonitorChannelTarget,
	type MonitorInvalidRecord,
	type MonitorPublication,
	type MonitorRecord,
	type MonitorSpec,
	type MonitorUpdateParams,
	type OriginRef,
	OriginRefError,
	parseOriginKey,
	type TriggerSpec,
	validateOriginRef,
} from "@gajae-gateway/protocol";
import {
	CLI_ENGINE_SERVICE_TIERS,
	type GatewayEngine,
	type GjcModelSelection,
	type GjcServiceTier,
	isServiceTierSupportedByEngine,
} from "../config";
import { validateCliModelSelectionSync } from "../orchestrator/cli-profiles";
import { sanitizeDiagnostic } from "../orchestrator/rebind";
import {
	monitorRepoFollowupTokens,
	normalizeRepositoryIdentity,
	repositoryTokenMatchesIdentity,
} from "../repository-identity";
import type { Store, WriteTx } from "../store";
import type { MonitorCronState } from "../store/groups/monitors";
import { coverageEnabledKey, coverageInterval } from "../store/monitor-coverage";
import {
	clearPreAuthorEventProofs,
	evaluateScriptPreAuthorCheck,
	invalidatePreAuthorState,
	PRE_AUTHOR_META_PREFIX,
	PRE_AUTHOR_PROOF_META_PREFIX,
	type PreAuthorEvaluation,
	preAuthorStateKey,
	readPreAuthorEventProof,
	readPreAuthorState,
	recordPreAuthorSettlement,
	savePreAuthorState,
} from "./pre-author-check";
import { validateProcedureFiles } from "./procedure";
import { cronMatches, cronScheduleStartProblem, validateCronSchedule } from "./triggers/cron";
import type { ScriptRunDetail } from "./triggers/script";
import * as watcherPath from "./triggers/watcher-path";

const monitorCronMetaKey = (monitorId: string) => `monitor_cron:${monitorId}`;
const monitorReportToMetaKey = (monitorId: string) => `monitor_report_to:${monitorId}`;
const monitorWatcherMetaKey = (monitorId: string) => `monitor_watcher_checkpoints:${monitorId}`;
const monitorCoverageSourcesMetaKey = (monitorId: string) => `monitor_coverage_sources:${monitorId}`;

export type WatcherCheckpointEligibility = "armed" | "settled" | "refused";
type CoverageSourceInterval = { readonly from: string; readonly to: string };
type CoverageSourceIntervals = Map<string, CoverageSourceInterval>;

function coverageSourceIntervals(trigger: TriggerSpec): CoverageSourceIntervals {
	const intervals: CoverageSourceIntervals = new Map();
	if (trigger.kind === "webhook" || !trigger.coverageCheckpoints?.length) return intervals;
	for (const { source, from, to } of trigger.coverageCheckpoints)
		intervals.set(coverageSourceIdentity(trigger, source), { from, to });
	return intervals;
}

function parseCoverageSourceIntervals(raw: string | undefined, trigger?: TriggerSpec): CoverageSourceIntervals {
	const intervals: CoverageSourceIntervals = new Map();
	if (!raw) return intervals;
	try {
		const parsed: unknown = JSON.parse(raw);
		if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return intervals;
		for (const [source, value] of Object.entries(parsed as Record<string, unknown>)) {
			if (!value || typeof value !== "object") continue;
			const { from, to } = value as { from?: unknown; to?: unknown };
			if (typeof from === "string" && typeof to === "string")
				intervals.set(trigger ? coverageSourceIdentity(trigger, source) : source, { from, to });
		}
		return intervals;
	} catch {
		return intervals;
	}
}

function serializeCoverageSourceIntervals(intervals: CoverageSourceIntervals): string {
	return JSON.stringify(Object.fromEntries(intervals));
}

function parseWatcherCheckpointStates(
	raw: string | undefined,
	trigger?: TriggerSpec,
): Record<string, WatcherCheckpointEligibility> {
	if (!raw) return {};
	try {
		const parsed: unknown = JSON.parse(raw);
		if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return {};
		const states: Record<string, WatcherCheckpointEligibility> = {};
		for (const [source, value] of Object.entries(parsed as Record<string, unknown>)) {
			if (value === "armed" || value === "settled" || value === "refused")
				states[trigger ? coverageSourceIdentity(trigger, source) : source] = value;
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

function watcherCaseInsensitive(root: string): boolean {
	return watcherPath.isCaseInsensitiveVolume(canonicalPath(root));
}

/** Normalize a watcher checkpoint source to one filesystem identity for history, state, and receipts. */
export function watcherCheckpointIdentity(
	source: string,
	root: string,
	caseInsensitive = watcherCaseInsensitive(root),
): string {
	return watcherPath.watcherPathKey(canonicalWatcherCheckpointSource(source), caseInsensitive);
}

/** Stable canonical watcher spelling for payloads so alias updates keep one receipt hash. */
export function normalizedWatcherCheckpointSource(
	source: string,
	root: string,
	caseInsensitive = watcherCaseInsensitive(root),
): string {
	const canonical = canonicalWatcherCheckpointSource(source);
	if (!caseInsensitive) return canonical;
	return join(dirname(canonical), watcherPath.watcherPathKey(basename(canonical), true));
}

function coverageSourceIdentity(trigger: TriggerSpec, source: string): string {
	if (trigger.kind !== "watcher") return source;
	return watcherCheckpointIdentity(source, trigger.root);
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

/** Cron slots at or before the effective cursor are never enumerated by the scheduler. */
function validateCronCheckpointReachability(
	trigger: TriggerSpec,
	cursor: string,
	exemptSources: ReadonlySet<string> = new Set(),
): void {
	if (trigger.kind !== "cron" || !trigger.coverageCheckpoints?.length) return;
	const cursorMs = Date.parse(cursor);
	if (!Number.isFinite(cursorMs)) return;
	for (const checkpoint of trigger.coverageCheckpoints) {
		if (exemptSources.has(checkpoint.source)) continue;
		if (Date.parse(checkpoint.source) <= cursorMs)
			throw new Error(
				"monitor cron coverage checkpoint source must be after the monitor creation time or durable cron cursor",
			);
	}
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
const monitorReportToProvenanceMetaKey = (monitorId: string) => `monitor_report_to_provenance:${monitorId}`;
const monitorCanonicalRepositoryProvenanceMetaKey = (monitorId: string) =>
	`monitor_canonical_repository_provenance:${monitorId}`;

type ReportToProvenance = "follow" | "null";

function defaultReportTo(target: MonitorSpec["channelTarget"]): OriginRef | undefined {
	const origin = target?.origin;
	return origin && (isChatPlatform(origin.platform) || origin.platform === "loopback") ? origin : undefined;
}

// Persist only base-gateway-readable JSON in monitor_report_to: an origin object, or null for an explicit opt-out.
// Unknown representations from pre-release drafts are ignored rather than making the monitor unloadable.
function parseReportToBinding(raw: string | undefined): OriginRef | null | undefined {
	if (raw === undefined) return undefined;
	const value: unknown = JSON.parse(raw);
	if (value === null || typeof value === "object") return value as OriginRef | null;
	return undefined;
}

function resolveReportToUpdate(
	currentReportTo: OriginRef | null | undefined,
	storedBinding: string | undefined,
	storedProvenance: ReportToProvenance | undefined,
	patch: {
		readonly reportTo?: OriginRef | null;
		readonly channelTarget?: MonitorChannelTarget | null;
		readonly publication?: MonitorPublication;
	},
): {
	readonly reportTo: OriginRef | null | undefined;
	readonly binding?: { readonly raw: string | null };
	readonly provenance?: ReportToProvenance | null;
} {
	if (patch.reportTo !== undefined) {
		const reportTo = patch.reportTo;
		return {
			reportTo,
			binding: { raw: JSON.stringify(reportTo) },
			provenance: reportTo === null ? "null" : null,
		};
	}
	if (!Object.hasOwn(patch, "channelTarget") && patch.publication === undefined) return { reportTo: currentReportTo };
	const followsChannel = storedProvenance === "follow" || (storedBinding === undefined && storedProvenance !== "null");
	if (!followsChannel) return { reportTo: currentReportTo };
	const reportToChannelTarget = patch.publication !== undefined ? (patch.channelTarget ?? null) : patch.channelTarget;
	const reportTo = defaultReportTo(reportToChannelTarget);
	return {
		reportTo,
		binding: { raw: reportTo === undefined ? null : JSON.stringify(reportTo) },
		provenance: "follow",
	};
}

function decodePersistedRouting(
	row: Pick<ReturnType<Store["monitors"]["rows"]>[number], "channel_target_json" | "publication_json">,
	reportToJson: string | undefined,
	reportToProvenance: ReportToProvenance | undefined,
): {
	readonly channelTarget: MonitorChannelTarget | null;
	readonly publication: MonitorPublication | undefined;
	readonly reportTo: OriginRef | null | undefined;
} {
	const channelTarget: MonitorChannelTarget | null = row.channel_target_json
		? JSON.parse(row.channel_target_json)
		: null;
	return {
		channelTarget,
		publication: row.publication_json === null ? legacyPublication(channelTarget) : JSON.parse(row.publication_json),
		reportTo:
			reportToProvenance === "null"
				? null
				: reportToProvenance === "follow"
					? defaultReportTo(channelTarget)
					: parseReportToBinding(reportToJson),
	};
}

function parseReportToProvenance(raw: string | undefined): ReportToProvenance | undefined {
	return raw === "follow" || raw === "null" ? raw : undefined;
}

/** Durable intent to rotate every bound session of a monitor before its next dispatch. */
export const MONITOR_PENDING_SESSION_RESET_PREFIX = "monitor_pending_session_reset:";
export function monitorPendingSessionResetKey(monitorId: string): string {
	return `${MONITOR_PENDING_SESSION_RESET_PREFIX}${monitorId}`;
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
	"publication",
	"changeOnlyPolicy",
]);
/** Durable unresolved interval recorded when a native checkpoint cannot be admitted as trusted evidence. */
export interface MonitorCoverageObligation {
	readonly eventType: string;
	readonly payload: unknown;
	readonly firedAt: string;
	readonly code: string;
	readonly detail: string;
}
/** Upper bound on a per-monitor authoring instruction, in characters. */
export const MONITOR_INSTRUCTION_MAX_LENGTH = 4000;

function legacyPublication(target: MonitorSpec["channelTarget"]): MonitorPublication {
	return target ? { kind: "target", target } : { kind: "owner" };
}

type MonitorRoutingPatch = {
	readonly reportTo?: OriginRef | null;
	readonly channelTarget?: MonitorChannelTarget | null;
	readonly publication?: MonitorPublication;
};

type MonitorRoutingState = {
	readonly channelTarget: MonitorChannelTarget | null;
	readonly publication: MonitorPublication | undefined;
	readonly reportTo: OriginRef | null | undefined;
	readonly storedBinding: string | undefined;
	readonly storedProvenance: ReportToProvenance | undefined;
};

function routingFieldsSpecified(patch: MonitorRoutingPatch): boolean {
	return patch.reportTo !== undefined || Object.hasOwn(patch, "channelTarget") || patch.publication !== undefined;
}

// New monitors start with owner publication, no channel target, and an unpinned
// reportTo that follows a null channel target — the state decodePersistedRouting
// yields for a freshly added monitor.
const DEFAULT_ADD_ROUTING: MonitorRoutingState = {
	channelTarget: null,
	publication: { kind: "owner" },
	reportTo: undefined,
	storedBinding: undefined,
	storedProvenance: "follow",
};

function routingPatchChanges(current: MonitorRoutingState, patch: MonitorRoutingPatch): boolean {
	const resolved = resolveReportToUpdate(current.reportTo, current.storedBinding, current.storedProvenance, patch);
	if (!isDeepStrictEqual(resolved.reportTo, current.reportTo)) return true;
	if (resolved.provenance !== undefined) {
		const nextStoredProvenance = resolved.provenance === null ? undefined : resolved.provenance;
		if (nextStoredProvenance !== current.storedProvenance) return true;
	}
	if (patch.publication !== undefined) {
		if (!isDeepStrictEqual(patch.channelTarget ?? null, current.channelTarget)) return true;
		if (!isDeepStrictEqual(patch.publication, current.publication)) return true;
	} else if (Object.hasOwn(patch, "channelTarget")) {
		if (patch.channelTarget === undefined) {
			if (current.channelTarget !== null) return true;
		} else {
			if (!isDeepStrictEqual(patch.channelTarget, current.channelTarget)) return true;
			if (!isDeepStrictEqual(legacyPublication(patch.channelTarget), current.publication)) return true;
		}
	}
	return false;
}

export class MonitorRegistry {
	readonly #database: Store;
	readonly #engine: GatewayEngine;
	readonly #agentDir: string | undefined;
	constructor(database: Store, options: { readonly engine?: GatewayEngine; readonly agentDir?: string } = {}) {
		this.#database = database;
		this.#engine = options.engine ?? "gjc";
		this.#agentDir = options.agentDir;
	}
	#validateEngineOverrides(spec: MonitorSpec): void {
		if (!isCliEngine(this.#engine)) return;
		if (!isServiceTierSupportedByEngine(this.#engine, spec.serviceTier))
			throw new Error(
				`monitor serviceTier "${spec.serviceTier}" is not supported by the ${this.#engine} engine; only ${CLI_ENGINE_SERVICE_TIERS.join(", ")} are accepted`,
			);
		if (spec.model !== undefined) {
			const validation = validateCliModelSelectionSync(this.#engine, spec.model as GjcModelSelection, this.#agentDir);
			if (!validation.ok)
				throw new Error(`monitor model is not supported by the ${this.#engine} engine: ${validation.error}`);
		}
	}
	add(
		spec: MonitorSpec,
		options: {
			/** Only an explicit server-derived operator authority grants canonical repository scope. */
			readonly canonicalRepositoryAuthority?: boolean;
		} = {},
	): MonitorRecord {
		if (options.canonicalRepositoryAuthority !== true && spec.canonicalRepository !== undefined)
			throw new Error("monitor canonicalRepository requires operator authority");
		const createdAt = new Date().toISOString();
		const normalizedTrigger = normalizeWatcherTrigger(spec.trigger);
		validateSpec(normalizedTrigger === spec.trigger ? spec : { ...spec, trigger: normalizedTrigger });
		this.#validateEngineOverrides(spec);
		if (normalizedTrigger.kind === "cron") {
			validateCronSchedule(normalizedTrigger.schedule, normalizedTrigger.timezone);
			validateCronCheckpointReachability(normalizedTrigger, createdAt);
		}
		const trigger: TriggerSpec =
			normalizedTrigger.kind === "webhook"
				? { ...normalizedTrigger, route: crypto.randomUUID() }
				: normalizedTrigger.kind === "cron"
					? { ...normalizedTrigger, timezone: normalizedTrigger.timezone ?? localTimezone() }
					: normalizedTrigger;
		const instruction = spec.instruction?.trim() || undefined;
		const canonicalRepository =
			spec.canonicalRepository === undefined ? undefined : normalizeRepositoryIdentity(spec.canonicalRepository);
		if (spec.canonicalRepository !== undefined && canonicalRepository === undefined)
			throw new Error("monitor canonicalRepository must identify a canonical repository identity");
		const procedureFiles = spec.procedureFiles?.length ? spec.procedureFiles.map((file) => file.trim()) : undefined;
		const reportTo = spec.reportTo !== undefined ? spec.reportTo : defaultReportTo(spec.channelTarget);
		const publication = spec.publication ?? legacyPublication(spec.channelTarget);
		const record: Omit<MonitorRecord, "createdAt"> = {
			...spec,
			trigger,
			monitorId: crypto.randomUUID(),
			burstPolicy: spec.burstPolicy ?? "coalesce",
			overlap: spec.overlap ?? "queue",
			enabled: spec.enabled ?? true,
			changeOnlyPolicy: spec.changeOnlyPolicy ?? false,
			instruction,
			canonicalRepository,
			procedureFiles,
			reportTo,
			publication,
		};
		const publicationJson = spec.publication ? JSON.stringify(spec.publication) : null;
		// Slot admission clamps to the persisted timestamp, including the first millisecond.
		const persistedCreatedAt = this.#database.transaction((tx) => {
			const reportToKey = monitorReportToMetaKey(record.monitorId);
			const provenanceKey = monitorReportToProvenanceMetaKey(record.monitorId);
			const canonicalProvenanceKey = monitorCanonicalRepositoryProvenanceMetaKey(record.monitorId);
			if (canonicalRepository !== undefined) this.#database.core.metaSet(canonicalProvenanceKey, "operator");
			if (record.continuousCoverage) this.#database.core.metaSet(coverageEnabledKey(record.monitorId), "true");
			const insertedAt = this.#database.monitors.create(tx, {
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
				publicationJson,
				changeOnlyPolicy: record.changeOnlyPolicy,
				canonicalRepository: canonicalRepository ?? null,
			});
			if (spec.reportTo !== undefined) {
				this.#database.core.metaSet(reportToKey, JSON.stringify(spec.reportTo));
				if (spec.reportTo === null) this.#database.core.metaSet(provenanceKey, "null");
				else this.#database.core.metaDelete(provenanceKey);
			} else {
				this.#database.core.metaSet(provenanceKey, "follow");
				if (reportTo !== undefined) this.#database.core.metaSet(reportToKey, JSON.stringify(reportTo));
				else this.#database.core.metaDelete(reportToKey);
			}
			const coverageSources = coverageSourceIntervals(record.trigger);
			if (coverageSources.size)
				this.#database.core.metaSet(
					monitorCoverageSourcesMetaKey(record.monitorId),
					serializeCoverageSourceIntervals(coverageSources),
				);
			if (record.continuousCoverage && record.trigger.kind === "watcher") {
				const states = Object.fromEntries(
					(record.trigger.coverageCheckpoints ?? []).map(
						({ source }) =>
							[coverageSourceIdentity(record.trigger, source), watcherCheckpointEligibility(source)] as const,
					),
				);
				this.#database.core.metaSet(monitorWatcherMetaKey(record.monitorId), JSON.stringify(states));
			}
			return insertedAt;
		});
		return { ...record, createdAt: persistedCreatedAt };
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
		const reportToKey = monitorReportToMetaKey(row.monitor_id);
		const provenance = parseReportToProvenance(
			this.#database.core.metaGet(monitorReportToProvenanceMetaKey(row.monitor_id)),
		);
		let reportToJson = this.#database.core.metaGet(reportToKey);
		// A base-gateway update deletes monitor_report_to when reportTo is null; restore it from the marker.
		if (provenance === "null" && reportToJson !== "null") {
			reportToJson = "null";
			this.#database.core.metaSet(reportToKey, reportToJson);
		}
		return rowToRecord(
			row,
			reportToJson,
			provenance,
			this.#database.core.metaGet(coverageEnabledKey(row.monitor_id)) === "true",
			checkCoverageCheckpoints,
		);
	}
	get(monitorId: string): MonitorRecord | undefined {
		return this.#read(monitorId)?.record;
	}
	/**
	 * Minimal persisted authority fields, read without full spec validation so a
	 * stored-but-unloadable row cannot bypass update authority checks while its
	 * owner repairs it in place.
	 */
	updateAuthority(monitorId: string):
		| {
				readonly name: string;
				readonly eventTypes: readonly string[];
				readonly canonicalRepository?: string;
				readonly continuousCoverage: boolean;
		  }
		| undefined {
		const row = this.#database.monitors.row(monitorId);
		if (!row) return undefined;
		let eventTypes: string[] = [];
		try {
			const parsed: unknown = JSON.parse(row.event_types_json);
			if (Array.isArray(parsed)) eventTypes = parsed.filter((item): item is string => typeof item === "string");
		} catch {
			/* Corrupt event types still fail closed for continuous/disposal gating below. */
		}
		return {
			name: typeof row.name === "string" ? row.name : "",
			eventTypes,
			...(row.canonical_repository === null || row.canonical_repository === undefined
				? {}
				: { canonicalRepository: row.canonical_repository }),
			continuousCoverage: this.#database.core.metaGet(coverageEnabledKey(monitorId)) === "true",
		};
	}
	/**
	 * Whether a new monitor spec supplies effective routing that differs from the
	 * default creation baseline (`channelTarget` null, `publication` owner, unpinned
	 * `reportTo`). Shares the update comparison so add and update enforce one
	 * owner/direct-operator routing boundary.
	 */
	addChangesRouting(spec: MonitorSpec): boolean {
		if (!spec || typeof spec !== "object" || !routingFieldsSpecified(spec)) return false;
		return routingPatchChanges(DEFAULT_ADD_ROUTING, spec);
	}
	/**
	 * Whether an update patch would change the monitor's output or report routing
	 * (`reportTo`, `channelTarget`, `publication`). Reads persisted routing state
	 * directly so a stored-but-unloadable row cannot bypass the routing authority gate.
	 */
	updateChangesRouting(monitorId: string, params: MonitorUpdateParams): boolean {
		const row = this.#database.monitors.row(monitorId);
		if (!row || !params || typeof params !== "object") return false;
		if (!routingFieldsSpecified(params)) return false;
		const reportToKey = monitorReportToMetaKey(monitorId);
		const provenanceKey = monitorReportToProvenanceMetaKey(monitorId);
		const storedBinding = this.#database.core.metaGet(reportToKey);
		const storedProvenance = parseReportToProvenance(this.#database.core.metaGet(provenanceKey));
		let decoded: ReturnType<typeof decodePersistedRouting>;
		try {
			decoded = decodePersistedRouting(row, storedBinding, storedProvenance);
		} catch {
			// An update cannot load this row either; leave validation to the update itself.
			return false;
		}
		return routingPatchChanges(
			{
				channelTarget: decoded.channelTarget,
				publication: decoded.publication,
				reportTo: decoded.reportTo,
				storedBinding,
				storedProvenance,
			},
			params,
		);
	}
	#read(monitorId: string, checkCoverageCheckpoints = true) {
		const row = this.#database.monitors.row(monitorId);
		if (!row) return undefined;
		try {
			const record = this.#record(row, checkCoverageCheckpoints);
			return { record, publicationJson: row.publication_json };
		} catch {
			return undefined;
		}
	}
	update(
		params: MonitorUpdateParams,
		options: {
			readonly pendingSessionReset?: boolean;
			/** Runs inside the update transaction, after all mutations and before commit. */
			readonly beforeCommit?: (updated: MonitorRecord) => void;
		} = {},
	): MonitorRecord | undefined {
		if (!params || typeof params !== "object" || typeof params.monitorId !== "string" || !params.monitorId)
			throw new Error("monitorId is required");
		const { monitorId, schedule, ...patch } = params;
		if (Object.hasOwn(patch, "canonicalRepository"))
			throw new Error(
				"monitor canonicalRepository is immutable for an existing monitor; create a new monitor ID to bind or change repository scope",
			);
		for (const field of Object.keys(patch))
			if (!MONITOR_UPDATE_FIELDS.has(field)) throw new Error(`unknown monitor update field: ${field}`);
		if (schedule !== undefined && typeof schedule !== "string") throw new Error("monitor schedule must be a string");
		if (schedule !== undefined && patch.trigger !== undefined)
			throw new Error("use either schedule or trigger when updating a monitor");
		if (schedule === undefined && Object.keys(patch).length === 0) throw new Error("monitor update requires a change");

		return this.#database.transaction((tx) => {
			const stored = this.#read(monitorId, false);
			if (!stored) return undefined;
			const current = stored.record;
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
			const canonicalRepository = current.canonicalRepository;
			if (patch.procedureFiles !== undefined) validateProcedureFiles(patch.procedureFiles);
			const procedureFiles = Object.hasOwn(patch, "procedureFiles")
				? patch.procedureFiles?.length
					? patch.procedureFiles.map((file) => file.trim())
					: undefined
				: current.procedureFiles;
			const contextRollTokens = Object.hasOwn(patch, "contextRollTokens")
				? (patch.contextRollTokens ?? undefined)
				: current.contextRollTokens;
			const reportToKey = monitorReportToMetaKey(current.monitorId);
			const provenanceKey = monitorReportToProvenanceMetaKey(current.monitorId);
			const storedBinding = this.#database.core.metaGet(reportToKey);
			const storedProvenance = parseReportToProvenance(this.#database.core.metaGet(provenanceKey));
			// A routing patch replaces the old choice. Validate both fields when supplied together.
			const routing =
				patch.publication !== undefined
					? { channelTarget: patch.channelTarget ?? null }
					: patch.channelTarget !== undefined
						? { publication: legacyPublication(patch.channelTarget) }
						: {};
			const resolvedReportTo = resolveReportToUpdate(current.reportTo, storedBinding, storedProvenance, patch);
			const reportTo = resolvedReportTo.reportTo;
			const binding = resolvedReportTo.binding;
			const provenance = resolvedReportTo.provenance;

			const updated: MonitorRecord = {
				...current,
				...patch,
				...routing,
				trigger,
				instruction,
				canonicalRepository,
				procedureFiles,
				contextRollTokens,
				reportTo,
			};
			if (typeof updated.enabled !== "boolean") throw new Error("monitor enabled must be a boolean");
			validateSpec(updated);
			this.#validateEngineOverrides(updated);
			// Never persist the inferred mode as an explicit publication on unrelated edits.
			const publicationJson =
				patch.publication !== undefined
					? JSON.stringify(patch.publication)
					: patch.channelTarget !== undefined
						? null
						: stored.publicationJson;
			// A changed schedule is checked like a new one; an unchanged stored one is left as it is
			// (so an operator can still disable or rename a monitor saved before this check).
			if (updated.trigger.kind === "cron" && (schedule !== undefined || patch.trigger !== undefined))
				validateCronSchedule(updated.trigger.schedule, updated.trigger.timezone);
			if (updated.trigger.kind === "cron" && updated.continuousCoverage) {
				const currentCronSources = new Set(
					(current.trigger.kind === "cron" ? current.trigger.coverageCheckpoints : undefined)?.map(
						({ source }) => source,
					) ?? [],
				);
				const created = Date.parse(current.createdAt);
				const durable = this.cronCursor(current.monitorId);
				const durableMs = durable === undefined ? created : Date.parse(durable);
				const effective = Number.isFinite(durableMs) ? Math.max(created, durableMs) : created;
				validateCronCheckpointReachability(
					updated.trigger,
					Number.isFinite(effective) ? new Date(effective).toISOString() : current.createdAt,
					currentCronSources,
				);
			}
			const storedSources = parseCoverageSourceIntervals(
				this.#database.core.metaGet(monitorCoverageSourcesMetaKey(current.monitorId)),
				current.trigger,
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
				current.trigger,
			);
			const nextWatcherStates = { ...previousWatcherStates };
			const currentWatcherSources =
				current.continuousCoverage && current.trigger.kind === "watcher"
					? (current.trigger.coverageCheckpoints ?? []).map(({ source }) =>
							coverageSourceIdentity(current.trigger, source),
						)
					: [];
			const nextWatcherSources =
				updated.continuousCoverage && updated.trigger.kind === "watcher"
					? new Map(
							(updated.trigger.coverageCheckpoints ?? []).map(
								({ source }) => [coverageSourceIdentity(updated.trigger, source), source] as const,
							),
						)
					: new Map<string, string>();
			let watcherStatesChanged = false;
			for (const source of currentWatcherSources) {
				if (!nextWatcherSources.has(source) && nextWatcherStates[source] === "armed") {
					nextWatcherStates[source] = "settled";
					watcherStatesChanged = true;
				}
			}
			for (const [source, path] of nextWatcherSources) {
				if (nextWatcherStates[source] === undefined) {
					nextWatcherStates[source] = watcherCheckpointEligibility(path);
					watcherStatesChanged = true;
				}
			}
			const beforeFingerprint = this.#database.monitors.preAuthorConfigFingerprint(current.monitorId);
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
				publicationJson,
				changeOnlyPolicy: updated.changeOnlyPolicy,
				canonicalRepository: canonicalRepository ?? null,
			});
			if (!persisted) return undefined;
			const coverageKey = coverageEnabledKey(current.monitorId);
			if (updated.continuousCoverage) this.#database.core.metaSet(coverageKey, "true");
			else this.#database.core.metaDelete(coverageKey);
			const canonicalProvenanceKey = monitorCanonicalRepositoryProvenanceMetaKey(current.monitorId);
			if (canonicalRepository === undefined) this.#database.core.metaDelete(canonicalProvenanceKey);
			if (binding !== undefined) {
				if (binding.raw === null) this.#database.core.metaDelete(reportToKey);
				else this.#database.core.metaSet(reportToKey, binding.raw);
			}
			if (provenance !== undefined) {
				if (provenance === null) this.#database.core.metaDelete(provenanceKey);
				else this.#database.core.metaSet(provenanceKey, provenance);
			}
			if (immutableSources.size)
				this.#database.core.metaSet(
					monitorCoverageSourcesMetaKey(current.monitorId),
					serializeCoverageSourceIntervals(immutableSources),
				);
			if (watcherStatesChanged)
				this.#database.core.metaSet(monitorWatcherMetaKey(current.monitorId), JSON.stringify(nextWatcherStates));
			const afterFingerprint = this.#database.monitors.preAuthorConfigFingerprint(current.monitorId);
			if (!afterFingerprint) {
				this.#database.core.metaDelete(preAuthorStateKey(current.monitorId));
				clearPreAuthorEventProofs(this.#database.core, current.monitorId);
			} else if (
				beforeFingerprint !== afterFingerprint &&
				this.#database.core.metaGet(preAuthorStateKey(current.monitorId)) !== undefined
			) {
				invalidatePreAuthorState(this.#database.core, current.monitorId, afterFingerprint);
			}
			if (options.pendingSessionReset)
				this.#database.core.metaSet(monitorPendingSessionResetKey(current.monitorId), "true");
			options.beforeCommit?.(updated);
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
			this.#database.outbox.forgetMonitorFacts(tx, monitorId);
			const deleted = this.#database.monitors.delete(tx, monitorId);
			this.#database.core.metaDelete(monitorCronMetaKey(monitorId));
			this.#database.core.metaDelete(monitorReportToMetaKey(monitorId));
			this.#database.core.metaDelete(monitorWatcherMetaKey(monitorId));
			this.#database.core.metaDelete(monitorCoverageSourcesMetaKey(monitorId));
			this.#database.core.metaDelete(monitorReportToProvenanceMetaKey(monitorId));
			this.#database.core.metaDelete(monitorCanonicalRepositoryProvenanceMetaKey(monitorId));
			this.#database.core.metaDelete(monitorPendingSessionResetKey(monitorId));
			this.#database.core.metaDelete(preAuthorStateKey(monitorId));
			clearPreAuthorEventProofs(this.#database.core, monitorId);
			// Roll intents expire with the monitor; retired hosts remain owned until safely closed.
			for (const prefix of ["monitor_context_budget_arm:", "monitor_roll_handoff:", "monitor_terminal_rebind_arm:"]) {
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
		const trigger = this.#monitorTrigger(monitorId);
		return parseWatcherCheckpointStates(this.#database.core.metaGet(monitorWatcherMetaKey(monitorId)), trigger);
	}

	#monitorTrigger(monitorId: string): TriggerSpec | undefined {
		const row = this.#database.monitors.row(monitorId);
		if (!row) return undefined;
		try {
			return JSON.parse(row.trigger_json) as TriggerSpec;
		} catch {
			return undefined;
		}
	}

	setWatcherCheckpointStates(monitorId: string, updates: Readonly<Record<string, WatcherCheckpointEligibility>>): void {
		if (!Object.keys(updates).length) return;
		this.#database.transaction(() => {
			const trigger = this.#monitorTrigger(monitorId);
			const states = parseWatcherCheckpointStates(
				this.#database.core.metaGet(monitorWatcherMetaKey(monitorId)),
				trigger,
			);
			for (const [source, state] of Object.entries(updates)) {
				states[trigger ? coverageSourceIdentity(trigger, source) : source] = state;
			}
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

	reconcilePreAuthorStates(): void {
		this.#database.transaction(() => {
			for (const key of this.#database.core.metaKeysInRange(
				PRE_AUTHOR_META_PREFIX,
				`${PRE_AUTHOR_META_PREFIX}\uffff`,
			)) {
				const monitorId = key.slice(PRE_AUTHOR_META_PREFIX.length);
				const binding = this.#database.monitors.preAuthorMonitorBinding(monitorId);
				if (!binding) {
					this.#database.core.metaDelete(key);
					clearPreAuthorEventProofs(this.#database.core, monitorId);
					continue;
				}
				const currentFingerprint = binding.configFingerprint;
				const state = readPreAuthorState(this.#database.core, monitorId);
				if (state.configFingerprint !== currentFingerprint) {
					if (
						state.processedRevision !== undefined ||
						state.lastAdmittedSequence > 0 ||
						state.configFingerprint !== undefined
					) {
						invalidatePreAuthorState(this.#database.core, monitorId, currentFingerprint);
					} else {
						savePreAuthorState(this.#database.core, monitorId, { ...state, configFingerprint: currentFingerprint });
					}
				}
			}
			const settledProofs: Array<{
				readonly monitorId: string;
				readonly eventId: string;
				readonly eventType: string;
				readonly currentEventType: string;
				readonly configFingerprint: string;
				readonly sequence: number;
				readonly settledAt: string;
			}> = [];
			const nowIso = new Date().toISOString();
			for (const key of this.#database.core.metaKeysInRange(
				PRE_AUTHOR_PROOF_META_PREFIX,
				`${PRE_AUTHOR_PROOF_META_PREFIX}\uffff`,
			)) {
				const rest = key.slice(PRE_AUTHOR_PROOF_META_PREFIX.length);
				const sep = rest.indexOf(":");
				if (sep <= 0) {
					this.#database.core.metaDelete(key);
					continue;
				}
				const monitorId = rest.slice(0, sep);
				const eventId = rest.slice(sep + 1);
				const binding = eventId ? this.#database.monitors.preAuthorMonitorBinding(monitorId) : undefined;
				if (!binding) {
					this.#database.core.metaDelete(key);
					continue;
				}
				const parsedProof = readPreAuthorEventProof(this.#database.core, monitorId, eventId);
				if (
					!parsedProof ||
					readPreAuthorState(this.#database.core, monitorId).epoch !== parsedProof.epoch ||
					parsedProof.eventType !== binding.eventType ||
					parsedProof.configFingerprint !== binding.configFingerprint
				) {
					this.#database.core.metaDelete(key);
					continue;
				}
				const event = this.#database.monitors.eventGet(eventId);
				if (!event || event.monitor_id !== monitorId || event.event_type !== binding.eventType) {
					this.#database.core.metaDelete(key);
					continue;
				}
				if (event.stage === "delivered" || event.stage === "authored_no_delivery") {
					settledProofs.push({
						monitorId,
						eventId,
						eventType: event.event_type,
						currentEventType: binding.eventType,
						configFingerprint: binding.configFingerprint,
						sequence: parsedProof.sequence,
						settledAt: event.updated_at || nowIso,
					});
					continue;
				}
				const isOpen =
					event.stage === "admitted" ||
					event.stage === "batched" ||
					event.stage === "dispatched" ||
					event.stage === "authored" ||
					event.stage === "failed";
				const provenanceInvalid =
					(parsedProof.dispatchedConfigFingerprint !== undefined &&
						parsedProof.dispatchedConfigFingerprint !== binding.configFingerprint) ||
					(parsedProof.authoredConfigFingerprint !== undefined &&
						parsedProof.authoredConfigFingerprint !== binding.configFingerprint) ||
					(event.stage === "dispatched" && parsedProof.dispatchedConfigFingerprint !== binding.configFingerprint) ||
					(event.stage === "authored" &&
						(parsedProof.dispatchedConfigFingerprint !== binding.configFingerprint ||
							parsedProof.authoredConfigFingerprint !== binding.configFingerprint));
				if (!isOpen || provenanceInvalid) {
					this.#database.core.metaDelete(key);
				}
			}
			settledProofs.sort((left, right) => left.sequence - right.sequence);
			for (const item of settledProofs) {
				recordPreAuthorSettlement(
					this.#database.core,
					item.monitorId,
					item.eventId,
					item.eventType,
					item.currentEventType,
					item.configFingerprint,
					item.settledAt,
					{ requireAuthoredProvenance: true },
				);
			}
		});
	}

	evaluateScriptPreAuthor(
		monitorId: string,
		stdout: string,
		complete: boolean,
		detail: ScriptRunDetail,
		nowIso: string,
		expectedEventType?: string,
	): PreAuthorEvaluation {
		return this.#database.transaction(() => {
			const binding = this.#database.monitors.preAuthorMonitorBinding(monitorId);
			if (!binding) throw new Error(`monitor ${monitorId} does not have preAuthorCheck json-v1 enabled`);
			if (expectedEventType !== undefined && binding.eventType !== expectedEventType)
				throw new Error(`stale pre-author eventType ${expectedEventType} for monitor ${monitorId}`);
			const prior = readPreAuthorState(this.#database.core, monitorId);
			const hasUnresolvedBacklog =
				this.#database.monitors.hasOpenEvents(monitorId) || this.#database.monitors.hasUnresolvedCoverageGap(monitorId);
			const evaluation = evaluateScriptPreAuthorCheck(
				monitorId,
				binding.eventType,
				binding.configFingerprint,
				stdout,
				complete,
				detail,
				prior,
				hasUnresolvedBacklog,
				nowIso,
			);
			if (evaluation.nextState.epoch !== prior.epoch) clearPreAuthorEventProofs(this.#database.core, monitorId);
			savePreAuthorState(this.#database.core, monitorId, evaluation.nextState);
			return evaluation;
		});
	}

	recordCoverageObligation(monitorId: string, obligation: MonitorCoverageObligation): string {
		return this.#database.transaction((tx) =>
			this.#database.monitors.recordCoverageObligation(tx, {
				monitorId,
				eventType: obligation.eventType,
				payloadJson: JSON.stringify(obligation.payload ?? null),
				firedAt: obligation.firedAt,
				code: obligation.code,
				detail: obligation.detail,
			}),
		);
	}

	/**
	 * Refuse an armed watcher checkpoint and record its unresolved obligation atomically.
	 * A crash between the two writes cannot leave an armed checkpoint with a duplicate obligation.
	 */
	refuseWatcherCheckpoint(
		monitorId: string,
		source: string,
		obligation: MonitorCoverageObligation,
	): string | undefined {
		return this.#database.transaction((tx) => {
			const trigger = this.#monitorTrigger(monitorId);
			const states = parseWatcherCheckpointStates(
				this.#database.core.metaGet(monitorWatcherMetaKey(monitorId)),
				trigger,
			);
			const key = trigger ? coverageSourceIdentity(trigger, source) : source;
			if (states[key] !== "armed") return undefined;
			const eventId = this.#database.monitors.recordCoverageObligation(tx, {
				monitorId,
				eventType: obligation.eventType,
				payloadJson: JSON.stringify(obligation.payload ?? null),
				firedAt: obligation.firedAt,
				code: obligation.code,
				detail: obligation.detail,
			});
			states[key] = "refused";
			this.#database.core.metaSet(monitorWatcherMetaKey(monitorId), JSON.stringify(states));
			return eventId;
		});
	}

	recordCronSkip(
		monitorId: string,
		skip: { count: number; oldest: string; newest: string },
		recordedAt: string,
		obligations: readonly MonitorCoverageObligation[] = [],
	): MonitorCronState {
		return this.#database.transaction((tx) =>
			this.recordCronSkipInTransaction(tx, monitorId, skip, recordedAt, obligations),
		);
	}

	recordCronSkipInTransaction(
		tx: WriteTx,
		monitorId: string,
		skip: { count: number; oldest: string; newest: string },
		recordedAt: string,
		obligations: readonly MonitorCoverageObligation[] = [],
	): MonitorCronState {
		const previous = this.cronState(monitorId);
		const state: MonitorCronState = {
			cursor: previous && Date.parse(previous.cursor) > Date.parse(skip.newest) ? previous.cursor : skip.newest,
			skippedTotal: (previous?.skippedTotal ?? 0) + skip.count,
			lastSkip: { ...skip, recordedAt },
		};
		for (const obligation of obligations) {
			this.#database.monitors.recordCoverageObligation(tx, {
				monitorId,
				eventType: obligation.eventType,
				payloadJson: JSON.stringify(obligation.payload ?? null),
				firedAt: obligation.firedAt,
				code: obligation.code,
				detail: obligation.detail,
			});
		}
		this.#database.core.metaSet(monitorCronMetaKey(monitorId), JSON.stringify(state));
		return state;
	}
}

/** Validates persisted monitor overrides for a CLI engine and clears ones the
 * active engine cannot serve. Monitor records, unlike conversation overrides,
 * are engine-local assignments; leaving an incompatible model or serviceTier in
 * place fails every dispatch before authoring starts. */
export function reconcileCliMonitorOverrides(
	engine: CliEngine,
	database: Store,
	agentDir: string | undefined,
	log?: (line: string) => void,
): { readonly checked: number; readonly clearedTiers: number; readonly clearedModels: number } {
	let checked = 0;
	let clearedTiers = 0;
	let clearedModels = 0;
	for (const row of database.monitors.rows()) {
		checked += 1;
		let nextServiceTier = row.service_tier;
		let nextModelJson = row.model_json;
		if (row.service_tier !== null && !isServiceTierSupportedByEngine(engine, row.service_tier as GjcServiceTier)) {
			nextServiceTier = null;
			clearedTiers += 1;
			log?.(
				`${engine}_monitor_override_cleared monitor=${row.monitor_id} field=serviceTier reason=${sanitizeDiagnostic(row.service_tier)}`,
			);
		}
		if (row.model_json !== null) {
			let selection: GjcModelSelection | undefined;
			try {
				const parsed: unknown = JSON.parse(row.model_json);
				if (typeof parsed === "string" && parsed.trim() !== "") selection = parsed;
				else if (
					parsed !== null &&
					typeof parsed === "object" &&
					!Array.isArray(parsed) &&
					Object.keys(parsed).length === 1 &&
					typeof (parsed as { preset?: unknown }).preset === "string" &&
					(parsed as { preset: string }).preset.trim() !== ""
				)
					selection = parsed as GjcModelSelection;
			} catch {
				selection = undefined;
			}
			const validation =
				selection === undefined
					? { ok: false as const, error: "monitor model is not a valid selection" }
					: validateCliModelSelectionSync(engine, selection, agentDir);
			if (!validation.ok) {
				nextModelJson = null;
				clearedModels += 1;
				log?.(
					`${engine}_monitor_override_cleared monitor=${row.monitor_id} field=model reason=${sanitizeDiagnostic(validation.error)}`,
				);
			}
		}
		if (nextServiceTier === row.service_tier && nextModelJson === row.model_json) continue;
		database.transaction((tx) => {
			database.monitors.update(tx, {
				id: row.monitor_id,
				name: row.name,
				triggerJson: row.trigger_json,
				eventTypesJson: row.event_types_json,
				burstPolicy: row.burst_policy,
				channelTargetJson: row.channel_target_json,
				enabled: row.enabled === 1,
				instruction: row.instruction,
				modelJson: nextModelJson,
				serviceTier: nextServiceTier,
				procedureFilesJson: row.procedure_files_json,
				contextRollTokens: row.context_roll_tokens,
				publicationJson: row.publication_json,
				changeOnlyPolicy: row.change_only_policy === 1,
				canonicalRepository: row.canonical_repository,
			});
		});
	}
	return { checked, clearedTiers, clearedModels };
}

function rowToRecord(
	row: ReturnType<Store["monitors"]["rows"]>[number],
	reportToJson?: string,
	reportToProvenance?: ReportToProvenance,
	continuousCoverage = false,
	checkCoverageCheckpoints = true,
): MonitorRecord {
	const trigger = JSON.parse(row.trigger_json) as TriggerSpec;
	const { channelTarget, publication, reportTo } = decodePersistedRouting(row, reportToJson, reportToProvenance);
	const record: MonitorRecord = {
		continuousCoverage,
		monitorId: row.monitor_id,
		name: row.name,
		trigger:
			trigger.kind === "cron" && trigger.timezone === undefined ? { ...trigger, timezone: localTimezone() } : trigger,
		eventTypes: JSON.parse(row.event_types_json),
		burstPolicy: row.burst_policy as MonitorRecord["burstPolicy"],
		overlap: row.overlap as MonitorRecord["overlap"],
		channelTarget,
		enabled: Boolean(row.enabled),
		instruction: row.instruction ?? undefined,
		model: row.model_json ? JSON.parse(row.model_json) : undefined,
		serviceTier: (row.service_tier as MonitorRecord["serviceTier"]) ?? undefined,
		contextRollTokens: row.context_roll_tokens ?? undefined,
		procedureFiles: row.procedure_files_json ? JSON.parse(row.procedure_files_json) : undefined,
		reportTo,
		publication,
		changeOnlyPolicy: Boolean(row.change_only_policy),
		canonicalRepository: row.canonical_repository ?? undefined,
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
	if (spec.continuousCoverage && spec.trigger.kind === "script" && spec.trigger.preAuthorCheck !== undefined)
		throw new Error("monitor trigger.preAuthorCheck cannot be combined with continuousCoverage");
	if (options.checkCoverageCheckpoints !== false) validateCoverageCheckpoints(spec);
	if (spec.channelTarget !== undefined && spec.channelTarget !== null) {
		validateOriginRef(spec.channelTarget.origin);
		validateMentionUserIds(spec.channelTarget);
		const { origin, callbackMessageId } = spec.channelTarget;
		if (
			callbackMessageId !== undefined &&
			(origin.platform !== "telegram" ||
				typeof callbackMessageId !== "string" ||
				!/^-?\d+:[1-9]\d*$/.test(callbackMessageId) ||
				callbackMessageId.split(":")[0] !== (origin.parentId ?? origin.conversationId))
		)
			throw new Error("callbackMessageId must be a Telegram chatId:messageId in the target chat");
	}
	if (spec.reportTo !== undefined && spec.reportTo !== null) {
		validateOriginRef(spec.reportTo);
		if (!isChatPlatform(spec.reportTo.platform) && spec.reportTo.platform !== "loopback")
			throw new Error("monitor reportTo must target a chat or loopback conversation origin");
	}
	if (spec.publication !== undefined) {
		if (!spec.publication || typeof spec.publication !== "object" || Array.isArray(spec.publication))
			throw new Error("monitor publication must be an object");
		// Reject ambiguous configs where both publication and channelTarget are specified and they conflict.
		// If only one is specified, that's fine (the other is derived/inferred).
		// If both are specified and consistent, that's also fine (both point to the same destination).
		if (spec.channelTarget !== undefined && spec.channelTarget !== null) {
			// Both are specified. Check if they're consistent.
			if (
				spec.publication.kind === "target" &&
				spec.publication.target &&
				!isDeepStrictEqual(spec.publication.target, spec.channelTarget)
			) {
				throw new Error("monitor publication.target and channelTarget must specify the same destination and audience");
			}
			if (spec.publication.kind === "none" || spec.publication.kind === "owner") {
				// publication is not a target, but channelTarget is specified
				throw new Error(
					`monitor publication kind '${spec.publication.kind}' conflicts with specified channelTarget; use publication and remove channelTarget`,
				);
			}
		}
		if (!spec.publication.kind) throw new Error("monitor publication must have a kind field");
		switch (spec.publication.kind) {
			case "none":
				// No additional validation needed; target must not be present
				if ((spec.publication as unknown as Record<string, unknown>).target !== undefined)
					throw new Error("monitor publication kind 'none' must not have a target field");
				break;
			case "owner":
				// No additional validation needed; target must not be present
				if ((spec.publication as unknown as Record<string, unknown>).target !== undefined)
					throw new Error("monitor publication kind 'owner' must not have a target field");
				break;
			case "target":
				if (!spec.publication.target) throw new Error("monitor publication kind 'target' requires a target field");
				validateOriginRef(spec.publication.target.origin);
				validateMentionUserIds(spec.publication.target);
				break;
			default:
				throw new Error(`monitor publication has unknown kind: ${(spec.publication as { kind?: unknown }).kind}`);
		}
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
	if (spec.changeOnlyPolicy !== undefined && typeof spec.changeOnlyPolicy !== "boolean")
		throw new Error("monitor changeOnlyPolicy must be a boolean");
	if (spec.canonicalRepository !== undefined) {
		if (typeof spec.canonicalRepository !== "string")
			throw new Error("monitor canonicalRepository must identify a canonical repository identity");
		const identity = normalizeRepositoryIdentity(spec.canonicalRepository);
		if (identity === undefined)
			throw new Error("monitor canonicalRepository must identify a canonical repository identity");
		const tokens = monitorRepoFollowupTokens(spec.name, Array.isArray(spec.eventTypes) ? spec.eventTypes : []);
		if (tokens.length === 0)
			throw new Error("monitor canonicalRepository requires a repo-followup monitor name or event type");
		if (!tokens.every((token) => repositoryTokenMatchesIdentity(token, identity)))
			throw new Error("monitor canonicalRepository must agree with every repo-followup token");
	}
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
	const watcherCaseInsensitive =
		spec.trigger.kind === "watcher" ? watcherPath.isCaseInsensitiveVolume(canonicalPath(spec.trigger.root)) : false;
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
		const uniquenessKey =
			spec.trigger.kind === "watcher" ? watcherPath.watcherPathKey(identity, watcherCaseInsensitive) : identity;
		if (sources.has(uniquenessKey)) throw new Error("monitor coverage checkpoint source must be unique");
		sources.add(uniquenessKey);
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
	if (trigger.kind !== "script" && (trigger as { preAuthorCheck?: unknown }).preAuthorCheck !== undefined)
		throw new Error("monitor trigger.preAuthorCheck is only supported on script triggers");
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
	) {
		if (trigger.preAuthorCheck !== undefined && trigger.preAuthorCheck !== "json-v1")
			throw new Error('monitor trigger.preAuthorCheck must be "json-v1"');
		return;
	}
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
