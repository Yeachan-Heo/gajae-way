import {
	eventTypeOrigin,
	isChatPlatform,
	type MonitorChannelTarget,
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
import { validateProcedureFiles } from "./procedure";

const monitorCronMetaKey = (monitorId: string) => `monitor_cron:${monitorId}`;
const monitorReportToMetaKey = (monitorId: string) => `monitor_report_to:${monitorId}`;

const BURST_POLICIES = new Set(["coalesce", "dedupe", "serialize", "drop"]);
const OVERLAP_POLICIES = new Set(["queue", "skip"]);
const SERVICE_TIERS = new Set(["none", "auto", "default", "flex", "scale", "priority", "openai-only", "claude-only"]);
const MONITOR_UPDATE_FIELDS = new Set([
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
]);
/** Upper bound on a per-monitor authoring instruction, in characters. */
export const MONITOR_INSTRUCTION_MAX_LENGTH = 4000;

export class MonitorRegistry {
	readonly #database: Store;
	constructor(database: Store) {
		this.#database = database;
	}
	add(spec: MonitorSpec): MonitorRecord {
		validateSpec(spec);
		const trigger: TriggerSpec =
			spec.trigger.kind === "webhook"
				? { ...spec.trigger, route: crypto.randomUUID() }
				: spec.trigger.kind === "cron"
					? { ...spec.trigger, timezone: spec.trigger.timezone ?? localTimezone() }
					: spec.trigger;
		const instruction = spec.instruction?.trim() || undefined;
		const procedureFiles = spec.procedureFiles?.length ? spec.procedureFiles.map((file) => file.trim()) : undefined;
		// Derive explicit publication for new monitors: explicit publication > inferred from channelTarget > default to owner.
		const publication: unknown =
			spec.publication ??
			(spec.channelTarget ? { kind: "target" as const, target: spec.channelTarget } : { kind: "owner" as const });
		const record: MonitorRecord = {
			...spec,
			trigger,
			monitorId: crypto.randomUUID(),
			burstPolicy: spec.burstPolicy ?? "coalesce",
			overlap: spec.overlap ?? "queue",
			enabled: spec.enabled ?? true,
			instruction,
			procedureFiles,
			publication: publication as MonitorRecord["publication"],
			createdAt: new Date().toISOString(),
		};
		const publicationJson = record.publication ? JSON.stringify(record.publication) : null;
		this.#database.transaction((tx) => {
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
				publicationJson,
			});
			if (record.reportTo)
				this.#database.core.metaSet(monitorReportToMetaKey(record.monitorId), JSON.stringify(record.reportTo));
		});
		return record;
	}
	list(): MonitorRecord[] {
		const records: MonitorRecord[] = [];
		for (const row of this.#database.monitors.rows()) {
			try {
				records.push(rowToRecord(row, this.#database.core.metaGet(monitorReportToMetaKey(row.monitor_id))));
			} catch {
				console.warn(`monitor registry ignored invalid persisted record: monitor ${row.monitor_id}`);
			}
		}
		return records;
	}
	get(monitorId: string): MonitorRecord | undefined {
		return this.list().find((monitor) => monitor.monitorId === monitorId);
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
			const current = this.get(monitorId);
			if (!current) return undefined;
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
			const publicationJson = updated.publication ? JSON.stringify(updated.publication) : null;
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
			});
			if (!persisted) return undefined;
			const reportToKey = monitorReportToMetaKey(current.monitorId);
			if (updated.reportTo) this.#database.core.metaSet(reportToKey, JSON.stringify(updated.reportTo));
			else this.#database.core.metaDelete(reportToKey);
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

function rowToRecord(row: ReturnType<Store["monitors"]["rows"]>[number], reportToJson?: string): MonitorRecord {
	const trigger = JSON.parse(row.trigger_json) as TriggerSpec;
	// Derive explicit publication: stored publication > inferred from channelTarget > default to owner
	const publication = row.publication_json
		? JSON.parse(row.publication_json)
		: row.channel_target_json
			? { kind: "target" as const, target: JSON.parse(row.channel_target_json) }
			: { kind: "owner" as const };
	const record: MonitorRecord = {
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
		publication: publication as unknown as MonitorRecord["publication"],
		createdAt: row.created_at,
	};
	validateSpec(record);
	return record;
}

export function validateSpec(spec: MonitorSpec): void {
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
	if (spec.channelTarget) {
		validateOriginRef(spec.channelTarget.origin);
		validateMentionUserIds(spec.channelTarget);
	}
	if (spec.reportTo !== undefined && spec.reportTo !== null) {
		validateOriginRef(spec.reportTo);
		if (!isChatPlatform(spec.reportTo.platform) && spec.reportTo.platform !== "loopback")
			throw new Error("monitor reportTo must target a chat or loopback conversation origin");
	}
	if (spec.publication !== undefined && spec.publication !== null) {
		// Reject ambiguous configs where both publication and channelTarget are specified and they conflict.
		// If only one is specified, that's fine (the other is derived/inferred).
		// If both are specified and consistent, that's also fine (both point to the same destination).
		if (spec.channelTarget !== undefined && spec.channelTarget !== null) {
			// Both are specified. Check if they're consistent.
			if (
				spec.publication.kind === "target" &&
				spec.publication.target &&
				JSON.stringify(spec.publication.target.origin) !== JSON.stringify(spec.channelTarget.origin)
			) {
				// publication targets a different origin than channelTarget
				throw new Error(
					"monitor publication.target and channelTarget must specify the same destination; use publication and remove channelTarget",
				);
			}
			if (spec.publication.kind === "none" || spec.publication.kind === "owner") {
				// publication is not a target, but channelTarget is specified
				throw new Error(
					`monitor publication kind '${spec.publication.kind}' conflicts with specified channelTarget; use publication and remove channelTarget`,
				);
			}
		}
		if (typeof spec.publication !== "object" || Array.isArray(spec.publication))
			throw new Error("monitor publication must be an object");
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
				if (spec.publication.target.mentionUserIds) validateMentionUserIds(spec.publication.target);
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
