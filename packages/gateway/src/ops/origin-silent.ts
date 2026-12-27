import { createHash } from "node:crypto";
import {
	type ChatMessagePayload,
	type EngagementContext,
	type OriginHoldReason,
	type OriginRef,
	originKey as originKeyOf,
	type SilentOriginView,
} from "@gajae-gateway/protocol";
import { buildDeliveryPayload } from "../delivery/delivery";
import { threadMuteKey } from "../engagement/policy";
import { completeInboundTurn, confirmedTerminalPlan, retryInboundTurn } from "../orchestrator/persona-session";
import { sanitizeDiagnostic } from "../orchestrator/rebind";
import type { Store } from "../store";
import {
	type InboundMessageRow,
	type InboxReconciliationReceipt,
	inboxReconciliationKey,
	inboxReconciliationNoticeId,
	terminalDeliveryIds,
} from "../store/groups/inbox";
import type { WriteTx } from "../store/tx";

/**
 * Origin liveness, not process liveness (#688). On 2026-10-26 two Discord
 * channels went 2+ hours without a reply while the healthcheck, readiness and
 * `gajaeway status` all stayed green: every check asked whether the gateway was
 * alive, none whether an origin was being answered. A user message older than
 * this, with nothing delivered on its origin since it arrived, is silence.
 */
export const ORIGIN_SILENT_MS = 15 * 60_000;

const INCIDENT_PREFIX = "origin_silent:";
/** Exclusive upper bound for meta keys starting with INCIDENT_PREFIX. */
const INCIDENT_PREFIX_END = "origin_silent;";
/** A malformed incident row is moved here as evidence instead of being read as a valid incident. */
const CORRUPT_INCIDENT_PREFIX = "origin_silent_corrupt:";

/** Read-only: origins whose user messages have gone unanswered past `thresholdMs`. */
export function findSilentOrigins(
	database: Store,
	nowMs: number,
	thresholdMs: number = ORIGIN_SILENT_MS,
): SilentOriginView[] {
	const cutoff = new Date(nowMs - thresholdMs).toISOString();
	const byOrigin = new Map<
		string,
		{
			oldestMessageId: string;
			oldestReceivedAt: string;
			unanswered: number;
			oldestLaneReportReceivedAt?: string;
			pendingLaneReports: number;
		}
	>();
	const muteCache = new Map<string, boolean>();
	for (const row of database.inbox.unansweredMessages(cutoff)) {
		if (inMutedThread(database, row, muteCache)) continue;
		const entry = byOrigin.get(row.origin_key);
		if (entry) entry.unanswered += 1;
		else
			byOrigin.set(row.origin_key, {
				oldestMessageId: row.message_id,
				oldestReceivedAt: row.received_at,
				unanswered: 1,
				pendingLaneReports: 0,
			});
	}
	// Lane reports stuck past the threshold also contribute to origin_silent (#766)
	// Track separately from user messages per P2-2 requirement
	for (const row of database.inbox.unansweredLaneReports(cutoff)) {
		const entry = byOrigin.get(row.origin_key);
		if (entry) {
			entry.pendingLaneReports += 1;
			// Update oldest lane report only if not already set or if this is older
			if (!entry.oldestLaneReportReceivedAt || row.received_at < entry.oldestLaneReportReceivedAt) {
				entry.oldestLaneReportReceivedAt = row.received_at;
			}
		} else {
			byOrigin.set(row.origin_key, {
				oldestMessageId: row.message_id,
				oldestReceivedAt: row.received_at,
				unanswered: 0,
				oldestLaneReportReceivedAt: row.received_at,
				pendingLaneReports: 1,
			});
		}
	}
	return [...byOrigin].map(([originKey, entry]) => {
		const block = blockingTurn(database, originKey);
		const baseResult = {
			originKey,
			oldestMessageId: entry.oldestMessageId,
			oldestPendingAgeMs: Math.max(0, nowMs - Date.parse(entry.oldestReceivedAt)),
			unanswered: entry.unanswered,
			blockingOpRef: block.opRef,
			holdReason: block.reason,
		};
		if (entry.pendingLaneReports > 0 && entry.oldestLaneReportReceivedAt) {
			return {
				...baseResult,
				pendingLaneReports: entry.pendingLaneReports,
				oldestLaneReportAgeMs: Math.max(0, nowMs - Date.parse(entry.oldestLaneReportReceivedAt)),
			};
		}
		return baseResult;
	});
}

/** The intake's own mute rule (#625): a `[SHUTUP]` thread never raises silence, including Slack replies kept on the channel session. */
function inMutedThread(
	database: Store,
	row: { readonly origin_key: string; readonly origin_ref_json: string; readonly engagement_json: string | null },
	cache?: Map<string, boolean>,
): boolean {
	let origin: OriginRef;
	let engagement: EngagementContext | undefined;
	try {
		origin = JSON.parse(row.origin_ref_json) as OriginRef;
		engagement = row.engagement_json === null ? undefined : (JSON.parse(row.engagement_json) as EngagementContext);
	} catch {
		// An unreadable row cannot prove it was muted; silence is reported rather than hidden.
		return false;
	}
	const key = threadMuteKey(origin, row.origin_key, engagement);
	if (key === undefined) return false;
	const cached = cache?.get(key);
	if (cached !== undefined) return cached;
	const muted = database.inbox.isThreadMuted(key);
	cache?.set(key, muted);
	return muted;
}

/** The nonterminal trigger owning the origin's current epoch, and why it is not moving. */
function blockingTurn(
	database: Store,
	originKey: string,
): { readonly opRef: string | null; readonly reason: OriginHoldReason } {
	const epoch = database.bindings.getSessionRecord(originKey)?.epoch;
	const turns = database.inbox.nonterminalTurns(originKey);
	// A retired-epoch hold no longer fences admission; only the current epoch's turn blocks.
	const turn = epoch === undefined ? turns.at(-1) : turns.find((candidate) => candidate.epoch === epoch);
	if (!turn) return { opRef: null, reason: "dispatch_pending" };
	if (turn.state === "accepted") return { opRef: turn.opRef, reason: "turn_running" };
	if (!database.inbox.sendAttempted(turn.opRef)) return { opRef: turn.opRef, reason: "send_not_attempted" };
	if (database.bindings.promptBusyRefused(turn.opRef)) return { opRef: turn.opRef, reason: "session_busy_wait" };
	return { opRef: turn.opRef, reason: "operation_state_unknown" };
}

interface Incident {
	readonly messageId: string;
	readonly alertedAt: string;
}

/** A deterministic summon mirror created while settling a legacy terminal plan. */
export interface LegacyTerminalMirrorDelivery {
	readonly payload: ChatMessagePayload;
	readonly memoryIntentId?: string;
}

export interface OriginSilentTransition {
	readonly kind: "silent" | "cleared";
	readonly originKey: string;
	/** Deterministic: one alert per origin per incident, one cleared notice per incident. */
	readonly deliveryId: string;
	/** The owner DM, already in the delivery ledger; undefined when no owner target is configured. */
	readonly payload: ChatMessagePayload | undefined;
}

/**
 * Owner alerting for `origin_silent`: one alert per origin per incident and one
 * cleared notice when the origin answers again. Each incident transition and
 * its owner DM commit in ONE transaction, so a crash can neither record an
 * incident whose alert was never queued nor drop an incident whose cleared
 * notice was never queued; deterministic delivery ids keep the ledger row
 * single across retries.
 */
export class OriginSilentAlerter {
	readonly #database: Store;
	readonly #owner: () => OriginRef | undefined;
	readonly #thresholdMs: number;
	readonly #log: (line: string) => void;
	readonly #ownsTurn?: (originKey: string, opRef: string) => boolean;
	readonly #ensureLegacyTerminalMirror?: (
		tx: WriteTx,
		row: InboundMessageRow,
	) => LegacyTerminalMirrorDelivery | undefined;

	constructor(
		database: Store,
		owner: () => OriginRef | undefined,
		options: {
			readonly thresholdMs?: number;
			readonly log?: (line: string) => void;
			readonly ownsTurn?: (originKey: string, opRef: string) => boolean;
			readonly ensureLegacyTerminalMirror?: (
				tx: WriteTx,
				row: InboundMessageRow,
			) => LegacyTerminalMirrorDelivery | undefined;
		} = {},
	) {
		this.#database = database;
		this.#owner = owner;
		this.#thresholdMs = options.thresholdMs ?? ORIGIN_SILENT_MS;
		this.#ownsTurn = options.ownsTurn;
		this.#log = options.log ?? ((line) => console.warn(line));
		this.#ensureLegacyTerminalMirror = options.ensureLegacyTerminalMirror;
	}

	/**
	 * Records incident transitions with their owner DMs and returns them for
	 * broadcast. Legacy terminal plans may also create their summon mirror in
	 * the same transaction; those deliveries reach `onCommitted` after commit.
	 */
	sweep(nowMs: number, onCommitted?: (delivery: LegacyTerminalMirrorDelivery) => void): OriginSilentTransition[] {
		const owner = this.#owner();
		const transitions: OriginSilentTransition[] = [];
		const committedDeliveries: LegacyTerminalMirrorDelivery[] = [];
		const database = this.#database;
		const ensureLegacyMirror = (tx: WriteTx, row: InboundMessageRow) => {
			const delivery = this.#ensureLegacyTerminalMirror?.(tx, row);
			if (delivery) committedDeliveries.push(delivery);
		};
		database.transaction((tx) => {
			const core = database.core;
			const queue = (kind: "silent" | "cleared", originKey: string, deliveryId: string, notice: string) => {
				const payload = owner ? buildDeliveryPayload(deliveryId, owner, notice, deliveryId) : undefined;
				if (payload && owner)
					database.outbox.create(tx, {
						deliveryId,
						turnId: deliveryId,
						originKey: originKeyOf(owner),
						payloadJson: JSON.stringify(payload),
					});
				transitions.push({ kind, originKey, deliveryId, payload });
			};
			const itemNotices = new Set<string>();
			// Rotate past even a full batch of deferred turns, including across restarts.
			const cursorKey = "inbox_reconciliation_cursor";
			const candidates = database.inbox.reconciliationCandidates(
				new Date(nowMs - this.#thresholdMs).toISOString(),
				core.metaGet(cursorKey) ?? "[]",
			);
			const last = candidates.at(-1);
			if (last) core.metaSet(cursorKey, JSON.stringify([last.received_at, last.message_id]));
			for (const row of candidates) {
				if (row.turn_epoch === null || row.turn_op_ref === null) continue;
				// The actor may be awaiting a control or terminal callback. Leave no
				// receipt: a later sweep must still be able to recover an abandoned turn.
				if (this.#ownsTurn?.(row.origin_key, row.turn_op_ref)) continue;
				const key = inboxReconciliationKey(row.message_id, row.turn_epoch);
				// The first receipt fences replay for the entire epoch, not settlement
				// of a later operation. Keep that evidence when recording later checks.
				const first = core.metaGet(key);
				const fenced = first !== undefined;
				const receiptKey = fenced ? inboxReconciliationKey(row.message_id, row.turn_epoch, row.turn_op_ref) : key;
				const ids = terminalDeliveryIds(row.terminal_delivery_id);
				if (fenced && (JSON.parse(first).opRef === row.turn_op_ref || core.metaGet(receiptKey) !== undefined)) {
					// A crash can leave a sealed plan pending. Completion updates the original
					// hold and cancels its notice; never replay or notify again on a recheck.
					if (confirmedTerminalPlan(database, row, ids)) {
						ensureLegacyMirror(tx, row);
						completeInboundTurn(database, tx, row.turn_op_ref);
					}
					continue;
				}
				const muted = inMutedThread(database, row);
				const binding = database.bindings.getSessionRecord(row.origin_key);
				const sendAttempted = database.inbox.sendAttempted(row.turn_op_ref);
				const promptJournalPresent = database.inbox.promptJournalPresent(row.turn_op_ref);
				const delivered = confirmedTerminalPlan(database, row, ids);
				const sameOwner = binding?.epoch === row.turn_epoch && binding?.sessionId === row.bound_session_id;
				let outcome: InboxReconciliationReceipt["outcome"] = "held";
				let reason = muted ? "thread_muted" : sameOwner ? "admission_unknown" : "ownership_changed";
				if (delivered) {
					ensureLegacyMirror(tx, row);
					completeInboundTurn(database, tx, row.turn_op_ref);
					outcome = "delivered";
					reason = "exact_terminal_deliveries_confirmed";
				} else if (
					!fenced &&
					sameOwner &&
					!muted &&
					row.turn_role === "trigger" &&
					row.turn_state === "bound" &&
					!sendAttempted &&
					!promptJournalPresent &&
					row.terminal_delivery_id === null &&
					core.metaGet(`persona-local-preflight-rejection:${row.turn_op_ref}`) === undefined
				) {
					retryInboundTurn(database, tx, row.turn_op_ref, { provenance: "other" });
					outcome = "requeued";
					reason = "send_not_attempted";
				}
				const intervention =
					outcome === "held"
						? "Inspect the original operation and terminal delivery evidence; do not replay without proven non-admission."
						: null;
				const receipt: InboxReconciliationReceipt = {
					messageId: row.message_id,
					originKey: row.origin_key,
					opRef: row.turn_op_ref,
					semanticCompletion: "unverified",
					sourceEpoch: row.turn_epoch,
					checkedAt: new Date(nowMs).toISOString(),
					outcome,
					reason,
					nextCheckAt: null,
					intervention,
					owner: owner ? originKeyOf(owner) : null,
					evidence: {
						sessionId: row.bound_session_id,
						turnState: row.turn_state,
						sendAttempted,
						promptJournalPresent,
						terminalDeliveryIds: ids,
					},
				};
				core.metaSet(receiptKey, JSON.stringify(receipt));
				if (outcome === "held" && !muted) {
					const block = blockingTurn(database, row.origin_key);
					queue(
						"silent",
						row.origin_key,
						inboxReconciliationNoticeId(row.message_id, row.turn_epoch),
						`[inbox unresolved] ${displayKey(row.origin_key)} message=${displayKey(row.message_id)} op=${displayKey(row.turn_op_ref)} epoch=${row.turn_epoch} checked=${receipt.checkedAt} outcome=${reason} reason=${block.reason}. ${intervention}`,
					);
					itemNotices.add(row.origin_key);
				}
			}
			const silent = findSilentOrigins(database, nowMs, this.#thresholdMs);
			const silentKeys = new Set(silent.map((origin) => origin.originKey));
			for (const origin of silent) {
				const key = `${INCIDENT_PREFIX}${origin.originKey}`;
				if (core.metaGet(key) !== undefined) continue;
				const incident: Incident = { messageId: origin.oldestMessageId, alertedAt: new Date(nowMs).toISOString() };
				core.metaSet(key, JSON.stringify(incident));
				if (itemNotices.has(origin.originKey)) continue;
				queue(
					"silent",
					origin.originKey,
					alertDeliveryId("silent", origin.originKey, incident.messageId),
					silentNotice(origin),
				);
			}
			for (const key of core.metaKeysInRange(INCIDENT_PREFIX, INCIDENT_PREFIX_END)) {
				const originKey = key.slice(INCIDENT_PREFIX.length);
				if (silentKeys.has(originKey)) continue;
				const raw = core.metaGet(key) ?? "";
				const incident = parseIncident(raw);
				core.metaDelete(key);
				if (!incident) {
					// Never read a malformed row as a valid incident: keep it as evidence,
					// and still tell the owner the origin answers again.
					core.metaSet(`${CORRUPT_INCIDENT_PREFIX}${originKey}`, raw);
					this.#log(`origin_silent_incident_corrupt origin=${originKey} raw=${sanitizeDiagnostic(raw).slice(0, 160)}`);
				}
				queue(
					"cleared",
					originKey,
					alertDeliveryId("cleared", originKey, incident?.messageId ?? `corrupt:${raw}`),
					`[origin silent cleared] ${displayKey(originKey)} 응답이 다시 나가고 있습니다.`,
				);
			}
		});
		for (const delivery of committedDeliveries) onCommitted?.(delivery);
		return transitions;
	}
}

function silentNotice(origin: SilentOriginView): string {
	const op = origin.blockingOpRef ? ` op=${origin.blockingOpRef}` : "";
	// Render user messages when present
	if (origin.unanswered > 0) {
		const minutes = Math.floor(origin.oldestPendingAgeMs / 60_000);
		return `[origin silent] ${displayKey(origin.originKey)} 사용자 메시지 ${origin.unanswered}건이 ${minutes}분째 응답이 없습니다. reason=${origin.holdReason}${op}. 확인: gajaeway ops cycle`;
	}
	// Render lane report backlog when user messages are not present
	if (origin.pendingLaneReports && origin.pendingLaneReports > 0 && origin.oldestLaneReportAgeMs !== undefined) {
		const minutes = Math.floor(origin.oldestLaneReportAgeMs / 60_000);
		return `[origin silent] ${displayKey(origin.originKey)} 내부 lane report ${origin.pendingLaneReports}건이 ${minutes}분째 응답이 없습니다. reason=${origin.holdReason}${op}. 확인: gajaeway ops cycle`;
	}
	// Fallback: should not happen, but be explicit
	return `[origin silent] ${displayKey(origin.originKey)} no pending messages. reason=${origin.holdReason}${op}`;
}

function displayKey(originKey: string): string {
	return sanitizeDiagnostic(originKey).slice(0, 160);
}

function parseIncident(raw: string): Incident | undefined {
	let parsed: unknown;
	try {
		parsed = JSON.parse(raw);
	} catch {
		return undefined;
	}
	if (typeof parsed !== "object" || parsed === null) return undefined;
	const { messageId, alertedAt } = parsed as Partial<Incident>;
	return typeof messageId === "string" && typeof alertedAt === "string" ? { messageId, alertedAt } : undefined;
}

function alertDeliveryId(kind: "silent" | "cleared", originKey: string, messageId: string): string {
	return `gw-s-${createHash("sha256").update(`${kind}|${originKey}|${messageId}`).digest("hex").slice(0, 32)}`;
}
