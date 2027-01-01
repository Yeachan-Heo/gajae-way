import type { DeliveryErrorCode } from "@gajae-gateway/protocol";
import { POST_DELIVERY_ID_PREFIXES } from "../../delivery/delivery";
import { deterministicTerminalDeliveryId, isTurnFailureNotice } from "../../delivery-identity";
import type { GroupDb, StoreCore } from "../core";
import type { WriteTx } from "../tx";
import {
	JOURNAL_PROJECTIONS,
	JournalGroup,
	type JournalRows,
	staleJournalKeys,
	type WorkJournalEventType,
} from "./journal";

/**
 * A delivery that is not the escalation notice of a still-open hold. The persona
 * layer links such a notice with an `escalation-notice-delivery:<deliveryId>`
 * meta key and deletes it when the hold completes; until then the confirmed row
 * is the proof that the user was told, so retention keeps it. Only a confirmed
 * row is proof: an expired linked notice is swept like any other, so that it
 * becomes missing and recovery can reissue it once.
 */
const UNLINKED_ESCALATION_NOTICE =
	"NOT EXISTS (SELECT 1 FROM meta m WHERE m.key = 'escalation-notice-delivery:' || deliveries.delivery_id)";
const FAILURE_NOTICE_DELIVERY_PREFIX = "failure-notice-delivery:";
const FAILURE_NOTICE_DELIVERY_MARKER = `EXISTS (SELECT 1 FROM meta m WHERE m.key = '${FAILURE_NOTICE_DELIVERY_PREFIX}' || deliveries.delivery_id)`;
const LEGACY_MODEL_REFUSAL_DELIVERY_ID = /^gw-m-[0-9a-f]{32}$/;
const LEGACY_TERMINAL_DELIVERY_ID = /^gw-t-[0-9a-f]{32}$/;

/** Meta link marking one delivery row as a failure notice for coalescing. */
export function failureNoticeDeliveryKey(deliveryId: string): string {
	return `${FAILURE_NOTICE_DELIVERY_PREFIX}${deliveryId}`;
}
const POST_PROJECTION_PRESERVED_PREFIX = "post-projection-preserved:";

function postProjectionPreservedKey(deliveryId: string): string {
	return `${POST_PROJECTION_PRESERVED_PREFIX}${deliveryId}`;
}
const UNLINKED_REQUESTER_ANSWER =
	"NOT EXISTS (SELECT 1 FROM requester_answers a WHERE a.delivery_id = deliveries.delivery_id AND a.state = 'open')";
const LINKED_REQUESTER_ANSWER =
	"EXISTS (SELECT 1 FROM requester_answers a WHERE a.delivery_id = deliveries.delivery_id AND a.state = 'open')";
/** An unattempted requester answer handed to an adapter but never acknowledged cannot be replayed safely; expire it.
 * markInflight refreshes updated_at, so the ACK window starts at the adapter handoff, not at enqueue. */
const UNATTEMPTED_LINKED_REQUESTER_ANSWER_INFLIGHT = `state = 'inflight' AND attempts = 0 AND ${LINKED_REQUESTER_ANSWER}`;

/** Keep terminal claim evidence until the trigger and its late-text watch are finished.
 * The uncorrelated set avoids scanning all trigger claims for each delivery.
 */
const UNLINKED_ACTIVE_TERMINAL_CLAIM = `delivery_id NOT IN (
		SELECT terminal.value FROM inbound_messages i
		JOIN json_each(CASE WHEN json_valid(i.terminal_delivery_id) THEN i.terminal_delivery_id END) terminal
		WHERE i.turn_role = 'trigger' AND i.turn_state IN ('bound', 'accepted') AND terminal.key <> 'none' AND terminal.type = 'text'
		UNION
		SELECT terminal.value FROM meta m
		JOIN inbound_messages i ON i.turn_role = 'trigger' AND i.turn_op_ref = substr(m.key, instr(m.key, '#') + 1) AND i.origin_key = substr(m.key, 20, instr(m.key, '#') - 20)
		JOIN json_each(CASE WHEN json_valid(i.terminal_delivery_id) THEN i.terminal_delivery_id END) terminal
		WHERE m.key >= 'terminal-text-late:' AND m.key < 'terminal-text-late;' AND terminal.key <> 'none' AND terminal.type = 'text'
	)`;

export type DeliveryState = "pending" | "inflight" | "confirmed" | "failed_ambiguous" | "expired";
export type LedgerOutcome = "unknown" | "transitioned" | "already_terminal";
const MAX_DEFINITIVE_FAILURES = 5;
const RETRY_BACKOFF_BASE_MS = 2_000;
const RETRY_BACKOFF_CAP_MS = 5 * 60_000;
export const ACK_TIMEOUT_MS = 60 * 1_000;

const DELIVERY_ERROR_PATTERNS: readonly (readonly [DeliveryErrorCode, RegExp])[] = [
	["rate_limited", /rate.?limit|\b429\b|too many requests/i],
	["timeout", /time.?out|deadline/i],
	["network", /network|socket|econn|enotfound|eai_again|hang up|fetch failed|connection/i],
	["not_found", /unknown (message|channel|guild|user)|not.?found|\b404\b/i],
	["forbidden", /forbidden|missing (access|permissions)|not.?allowed|disabled|blocked|cannot|\b403\b/i],
	["invalid_request", /invalid|bad request|malformed|\b400\b/i],
];

export function classifyDeliveryError(reason: string | undefined): DeliveryErrorCode {
	if (reason) for (const [code, pattern] of DELIVERY_ERROR_PATTERNS) if (pattern.test(reason)) return code;
	return "other";
}

export interface DeliveryDbRow {
	readonly delivery_id: string;
	readonly turn_id: string;
	readonly origin_key: string;
	readonly payload_json: string;
	readonly coordinator_origin_key: string | null;
	readonly state: string;
	readonly attempts: number;
	readonly handed_off: number;
	readonly created_at: string;
	readonly updated_at: string;
	readonly last_error: string | null;
}

export interface DeliveryRow {
	readonly deliveryId: string;
	readonly turnId: string;
	readonly originKey: string;
	readonly payloadJson: string;
	readonly state: DeliveryState;
	readonly attempts: number;
	readonly createdAt: string;
	readonly updatedAt: string;
	readonly lastError: DeliveryErrorCode | null;
	readonly nextRetryAt: string | null;
}

export interface ExpiredDeliveryRow {
	readonly deliveryId: string;
	readonly originKey: string;
	readonly attempts: number;
	readonly expiredAt: string;
	/** Last state change before this expiry; an operator requeue counts as activity. */
	readonly lastActivityAt?: string;
	readonly lastError: DeliveryErrorCode | null;
	readonly ackTimeout?: boolean;
}

export interface UnsettledDeliveryRow {
	readonly deliveryId: string;
	readonly originKey: string;
	readonly state: Exclude<DeliveryState, "confirmed" | "expired">;
	readonly attempts: number;
	readonly lastError: DeliveryErrorCode | null;
	readonly nextRetryAt: string | null;
	readonly createdAt: string;
}

const DELIVERY_COLUMNS =
	"delivery_id, turn_id, origin_key, payload_json, coordinator_origin_key, state, attempts, handed_off, created_at, updated_at, last_error";

/** Persistence and retry policy for the durable delivery outbox. */
export class OutboxGroup {
	readonly #db: GroupDb;
	readonly #core: StoreCore;
	readonly #journal: JournalGroup;

	constructor(
		core: StoreCore,
		private readonly onConfirmed?: (tx: WriteTx, id: string) => void,
	) {
		this.#db = core.groupDb("outbox");
		this.#core = core;
		this.#journal = new JournalGroup(core);
	}

	/** Cross-owner cascades are forbidden. Remove both sets in the monitor deletion transaction. */
	forgetMonitorFacts(tx: WriteTx, monitorId: string): void {
		this.#db.prepare("DELETE FROM monitor_fact_reservations WHERE monitor_id = ?").run(tx, monitorId);
		this.#db.prepare("DELETE FROM monitor_delivery_facts WHERE monitor_id = ?").run(tx, monitorId);
		this.#db.prepare("DELETE FROM monitor_delivered_facts WHERE monitor_id = ?").run(tx, monitorId);
	}

	/** Reserve before composing the message. The deferred FK requires enqueue in this transaction. */
	reserveMonitorFact(
		tx: WriteTx,
		deliveryId: string,
		monitorId: string,
		originKey: string,
		factKey: string,
		revision: string,
	): boolean {
		const reserved =
			this.#db
				.prepare(
					`INSERT INTO monitor_fact_reservations (monitor_id, origin_key, fact_key, revision, delivery_id)
					 SELECT ?, ?, ?, ?, ? WHERE NOT EXISTS (
					     SELECT 1 FROM monitor_delivered_facts WHERE monitor_id = ? AND origin_key = ? AND fact_key = ? AND revision = ?
					 ) ON CONFLICT(monitor_id, origin_key, fact_key, revision) DO NOTHING`,
				)
				.run(tx, monitorId, originKey, factKey, revision, deliveryId, monitorId, originKey, factKey, revision)
				.changes === 1;
		if (!reserved) return false;
		this.#db
			.prepare(
				`INSERT INTO monitor_delivery_facts (delivery_id, monitor_id, origin_key, fact_key, revision, admission)
				 SELECT delivery_id, monitor_id, origin_key, fact_key, revision, admission FROM monitor_fact_reservations
				 WHERE monitor_id = ? AND origin_key = ? AND fact_key = ? AND revision = ? AND delivery_id = ?
				 ON CONFLICT(delivery_id, monitor_id, origin_key, fact_key, revision) DO NOTHING`,
			)
			.run(tx, monitorId, originKey, factKey, revision, deliveryId);
		return true;
	}

	/** Strict deduplicating enqueue used by composites: a reused id must name the same obligation. */
	enqueue(
		tx: WriteTx,
		row: {
			readonly deliveryId: string;
			readonly turnId: string;
			readonly originKey: string;
			readonly payloadJson: string;
			readonly coordinatorOriginKey?: string;
		},
		now = Date.now(),
	): boolean {
		const existing = this.#db
			.prepare("SELECT turn_id, origin_key, payload_json, coordinator_origin_key FROM deliveries WHERE delivery_id = ?")
			.get(row.deliveryId) as {
			turn_id: string;
			origin_key: string;
			payload_json: string;
			coordinator_origin_key: string | null;
		} | null;
		if (existing) {
			if (
				existing.turn_id !== row.turnId ||
				existing.origin_key !== row.originKey ||
				existing.coordinator_origin_key !== (row.coordinatorOriginKey ?? null) ||
				existing.payload_json !== row.payloadJson
			)
				throw new Error("delivery id conflicts with a different obligation");
			return false;
		}
		const at = new Date(now).toISOString();
		this.#db
			.prepare(
				"INSERT INTO deliveries (delivery_id, turn_id, origin_key, payload_json, coordinator_origin_key, state, attempts, created_at, updated_at) VALUES (?, ?, ?, ?, ?, 'pending', 0, ?, ?)",
			)
			.run(tx, row.deliveryId, row.turnId, row.originKey, row.payloadJson, row.coordinatorOriginKey ?? null, at, at);
		this.#journal.record(tx, "delivery", row.deliveryId, "delivery_queued");
		return true;
	}

	/** Ordinary delivery creation is idempotent; a duplicate id is left unchanged. */
	create(
		tx: WriteTx,
		row: {
			readonly deliveryId: string;
			readonly turnId: string;
			readonly originKey: string;
			readonly payloadJson: string;
			readonly coordinatorOriginKey?: string;
		},
		now = Date.now(),
	): boolean {
		const at = new Date(now).toISOString();
		const created =
			this.#db
				.prepare(
					"INSERT OR IGNORE INTO deliveries (delivery_id, turn_id, origin_key, payload_json, coordinator_origin_key, state, attempts, created_at, updated_at) VALUES (?, ?, ?, ?, ?, 'pending', 0, ?, ?)",
				)
				.run(tx, row.deliveryId, row.turnId, row.originKey, row.payloadJson, row.coordinatorOriginKey ?? null, at, at)
				.changes === 1;
		if (created) this.#journal.record(tx, "delivery", row.deliveryId, "delivery_queued");
		return created;
	}

	markInflight(tx: WriteTx, deliveryId: string): void {
		const row = this.get(deliveryId);
		if (!row || row.state === "confirmed" || row.state === "expired") return;
		this.#update(tx, deliveryId, "delivery_inflight", "inflight", row.attempts, undefined, true);
	}

	/** Cancel a queued notice whose obligation has resolved; never rewrite a posted or in-flight delivery. */
	expirePending(tx: WriteTx, deliveryId: string): void {
		if (this.get(deliveryId)?.state !== "pending") return;
		this.#update(tx, deliveryId, "delivery_expired", "expired");
		this.#releaseFacts(tx, deliveryId);
	}

	/** Terminal states are monotonic: late duplicate confirms/fails cannot rewrite them. */
	confirm(tx: WriteTx, deliveryId: string): LedgerOutcome {
		const row = this.get(deliveryId);
		if (!row) return "unknown";
		if (row.state === "confirmed" || row.state === "expired") return "already_terminal";
		this.#update(tx, deliveryId, "delivery_confirmed", "confirmed");
		// Use admission order, not ACK order: a late confirm must not undo a newer revision.
		const recorded = this.#db
			.prepare(
				`INSERT INTO monitor_delivered_facts (monitor_id, origin_key, fact_key, revision, admission)
				 SELECT monitor_id, origin_key, fact_key, revision, admission FROM monitor_delivery_facts
				 WHERE delivery_id = ?
				 ON CONFLICT(monitor_id, origin_key, fact_key) DO UPDATE
				 SET revision = excluded.revision, admission = excluded.admission
				 WHERE excluded.admission > monitor_delivered_facts.admission`,
			)
			.run(tx, deliveryId);
		if (recorded.changes > 0) {
			// Bound confirmed history per monitor. Pending obligations never count toward eviction.
			const monitors = this.#db
				.prepare("SELECT DISTINCT monitor_id FROM monitor_delivery_facts WHERE delivery_id = ?")
				.all(deliveryId) as Array<{ monitor_id: string }>;
			for (const { monitor_id } of monitors) {
				this.#db
					.prepare(
						`DELETE FROM monitor_delivered_facts WHERE rowid IN (
							SELECT rowid FROM monitor_delivered_facts WHERE monitor_id = ?
							ORDER BY admission DESC LIMIT -1 OFFSET 4096
						)`,
					)
					.run(tx, monitor_id);
			}
		}
		this.#releaseFacts(tx, deliveryId);
		this.onConfirmed?.(tx, deliveryId);
		return "transitioned";
	}

	/** Stop retries without claiming the adapter did (or did not) post the original payload. */
	expireSuperseded(tx: WriteTx, deliveryId: string): LedgerOutcome {
		const row = this.get(deliveryId);
		if (!row) return "unknown";
		if (row.state === "confirmed" || row.state === "expired") return "already_terminal";
		this.#update(tx, deliveryId, "delivery_expired", "expired");
		return "transitioned";
	}

	/** True when durable state records that this delivery crossed an adapter handoff. */
	handedOff(deliveryId: string): boolean {
		const row = this.#db.prepare("SELECT handed_off FROM deliveries WHERE delivery_id = ?").get(deliveryId) as {
			handed_off: number;
		} | null;
		return row?.handed_off === 1;
	}

	/** True only when durable state proves no adapter could have received this delivery. */
	neverHandedOff(deliveryId: string): boolean {
		const row = this.#db
			.prepare("SELECT state, attempts, handed_off FROM deliveries WHERE delivery_id = ?")
			.get(deliveryId) as { state: string; attempts: number; handed_off: number } | null;
		return row !== null && row.state !== "confirmed" && row.attempts === 0 && row.handed_off === 0;
	}

	/**
	 * Terminally suppress a persisted row whose text is silent under the current
	 * policy, without claiming an adapter posted it. Legacy rows accepted before a
	 * classifier change must never replay or retry forever.
	 */
	suppressSilent(tx: WriteTx, deliveryId: string): LedgerOutcome {
		const row = this.get(deliveryId);
		if (!row) return "unknown";
		if (row.state === "confirmed" || row.state === "expired") return "already_terminal";
		this.#update(tx, deliveryId, "delivery_expired", "expired");
		this.#releaseFacts(tx, deliveryId);
		return "transitioned";
	}

	/** Persist a legacy payload rewrite (for example silent-part removal) before replay. */
	updateRevalidatedPayload(tx: WriteTx, deliveryId: string, payloadJson: string): boolean {
		const changed =
			this.#db
				.prepare(
					"UPDATE deliveries SET payload_json = ? WHERE delivery_id = ? AND state IN ('pending','inflight','failed_ambiguous')",
				)
				.run(tx, payloadJson, deliveryId).changes === 1;
		// Keep the journal snapshot column-compatible with the projection so replay
		// does not revert the revalidated payload.
		if (changed) this.#journal.record(tx, "delivery", deliveryId, "delivery_requeued");
		return changed;
	}

	/**
	 * Durable provenance for a handed-off cross-post whose payload was revalidated
	 * while its original context and capture projections were deliberately kept.
	 * Startup projection repair must not erase that uncertain delivery record.
	 */
	markPostProjectionPreserved(deliveryId: string): void {
		this.#core.metaSet(postProjectionPreservedKey(deliveryId), "1");
	}

	postProjectionPreserved(deliveryId: string): boolean {
		return this.#core.metaGet(postProjectionPreservedKey(deliveryId)) !== undefined;
	}

	#releaseFacts(tx: WriteTx, deliveryId: string): void {
		this.#db.prepare("DELETE FROM monitor_fact_reservations WHERE delivery_id = ?").run(tx, deliveryId);
	}

	fail(tx: WriteTx, deliveryId: string, ambiguous = false, reason?: string): LedgerOutcome {
		const row = this.get(deliveryId);
		if (!row) return "unknown";
		if (row.state === "confirmed" || row.state === "expired") return "already_terminal";
		const attempts = row.attempts + 1;
		const state: DeliveryState = ambiguous
			? "failed_ambiguous"
			: attempts >= MAX_DEFINITIVE_FAILURES
				? "expired"
				: "pending";
		this.#update(tx, deliveryId, "delivery_failed", state, attempts, classifyDeliveryError(reason));
		if (state === "expired") this.#releaseFacts(tx, deliveryId);
		return "transitioned";
	}

	list(filters: { readonly since?: string; readonly state?: string; readonly limit?: number } = {}): DeliveryRow[] {
		const limit = filters.limit ?? 50;
		if (!Number.isSafeInteger(limit) || limit < 1 || limit > 500)
			throw new RangeError("delivery list limit must be between 1 and 500");
		const clauses: string[] = [];
		const params: (string | number)[] = [];
		if (filters.since !== undefined) {
			clauses.push("created_at >= ?");
			params.push(filters.since);
		}
		if (filters.state !== undefined) {
			clauses.push("state = ?");
			params.push(filters.state);
		}
		params.push(limit);
		const where = clauses.length > 0 ? ` WHERE ${clauses.join(" AND ")}` : "";
		const rows = this.#db
			.prepare(`SELECT ${DELIVERY_COLUMNS} FROM deliveries${where} ORDER BY created_at DESC, delivery_id DESC LIMIT ?`)
			.all(...params) as DeliveryDbRow[];
		return rows.map((row) => this.#toRow(row));
	}

	/** Texts of confirmed, posted, non-reaction deliveries for one origin since `since`. */
	confirmedTextsSince(originKey: string, since: string): string[] {
		const rows = this.#db
			.prepare(
				"SELECT payload_json FROM deliveries WHERE origin_key = ? AND state = 'confirmed' AND json_extract(payload_json, '$.reaction') IS NULL AND created_at >= ?",
			)
			.all(originKey, since) as Array<{ payload_json: string }>;
		return rows
			.map((row) => (JSON.parse(row.payload_json) as { text?: unknown }).text)
			.filter((text): text is string => typeof text === "string" && text.length > 0);
	}

	isRequesterAnswer(deliveryId: string): boolean {
		return !!this.#db.prepare("SELECT 1 FROM requester_answers WHERE delivery_id = ? LIMIT 1").get(deliveryId);
	}

	/**
	 * True when this exact notice is still unsettled for `originKey`, or is its
	 * latest delivery and was confirmed since `sinceIso`. Repeated identical
	 * failures during one outage coalesce into that row instead of queueing a burst.
	 * Rows created by the current failure path carry the marker; base-version
	 * failure notices are recognized from durable failure provenance so an upgrade
	 * does not lose its coalescing window. An ordinary reply that quotes a notice
	 * verbatim is never treated as one. An expired notice never reached the
	 * conversation, so it hides nothing.
	 */
	hasRecentIdenticalNotice(originKey: string, text: string, sinceIso: string): boolean {
		const rows = this.#db
			.prepare(
				`SELECT delivery_id FROM deliveries
				 WHERE origin_key = ?
				   AND json_extract(payload_json, '$.text') = ?
				   AND (${FAILURE_NOTICE_DELIVERY_MARKER}
				        OR deliveries.delivery_id GLOB 'gw-t-*'
				        OR deliveries.delivery_id GLOB 'gw-m-*')
				   AND (state IN ('pending','inflight','failed_ambiguous')
				        OR (state = 'confirmed' AND rowid = (SELECT MAX(rowid) FROM deliveries WHERE origin_key = ?) AND updated_at >= ?))`,
			)
			.all(originKey, text, originKey, sinceIso) as Array<{ delivery_id: string }>;
		return rows.some((row) => this.#isFailureNoticeRow(row.delivery_id, originKey, text));
	}

	/** Fresh unsettled rows, with the retry backoff and adapter-ack timeout applied. */
	listUndelivered(freshnessMs: number, now = Date.now(), ignoreBackoff = false): DeliveryRow[] {
		const rows = this.#db
			.prepare(
				`SELECT ${DELIVERY_COLUMNS} FROM deliveries
				 WHERE state IN ('pending','inflight','failed_ambiguous')
				   AND (state = 'pending' OR NOT EXISTS (SELECT 1 FROM requester_answers a WHERE a.delivery_id = deliveries.delivery_id))
				 ORDER BY created_at`,
			)
			.all() as DeliveryDbRow[];
		return rows
			.map((row) => this.#toRow(row))
			.filter(
				(row) =>
					now - Date.parse(row.createdAt) <= freshnessMs &&
					(ignoreBackoff || row.attempts === 0 || now - Date.parse(row.updatedAt) >= retryBackoffMs(row.attempts)) &&
					(row.state !== "inflight" || ignoreBackoff || now - Date.parse(row.updatedAt) >= ACK_TIMEOUT_MS),
			);
	}

	/** Rows the expiry path may terminally expire, including ACK-timeout linked requester answers. */
	listExpiringStale(freshnessMs: number, now = Date.now()): DeliveryRow[] {
		const before = new Date(now - freshnessMs).toISOString();
		const ackBefore = new Date(now - ACK_TIMEOUT_MS).toISOString();
		const stale = `state IN ('pending', 'inflight', 'failed_ambiguous') AND ((created_at < ? AND (state = 'pending' OR ${UNLINKED_REQUESTER_ANSWER})) OR (${UNATTEMPTED_LINKED_REQUESTER_ANSWER_INFLIGHT} AND updated_at < ?))`;
		const rows = this.#db
			.prepare(`SELECT ${DELIVERY_COLUMNS} FROM deliveries WHERE ${stale} ORDER BY created_at`)
			.all(before, ackBefore) as DeliveryDbRow[];
		return rows.map((row) => this.#toRow(row));
	}

	expireStale(tx: WriteTx, freshnessMs: number, now = Date.now()): ExpiredDeliveryRow[] {
		const before = new Date(now - freshnessMs).toISOString();
		// A handoff starts the ACK window; a base-persisted row dispatched after upgrade must get the
		// full window from markInflight even when its created_at is already older than it.
		const ackBefore = new Date(now - ACK_TIMEOUT_MS).toISOString();
		const expiredAt = new Date(now).toISOString();
		const stale = `state IN ('pending', 'inflight', 'failed_ambiguous') AND ((created_at < ? AND (state = 'pending' OR ${UNLINKED_REQUESTER_ANSWER})) OR (${UNATTEMPTED_LINKED_REQUESTER_ANSWER_INFLIGHT} AND updated_at < ?))`;
		const rows = this.#db
			.prepare(
				`SELECT delivery_id, origin_key, attempts, last_error, updated_at,
					(${UNATTEMPTED_LINKED_REQUESTER_ANSWER_INFLIGHT}) AS ack_timeout
				 FROM deliveries WHERE ${stale}`,
			)
			.all(before, ackBefore) as Array<{
			delivery_id: string;
			origin_key: string;
			attempts: number;
			last_error: string | null;
			updated_at: string;
			ack_timeout: number;
		}>;
		if (rows.length === 0) return [];
		this.#db
			.prepare(
				"UPDATE deliveries SET state = 'expired', updated_at = ? WHERE delivery_id IN (SELECT value FROM json_each(?))",
			)
			.run(tx, expiredAt, JSON.stringify(rows.map((row) => row.delivery_id)));
		for (const row of rows) {
			this.#releaseFacts(tx, row.delivery_id);
			this.#journal.record(tx, "delivery", row.delivery_id, "delivery_expired");
		}
		return rows.map((row) => ({
			deliveryId: row.delivery_id,
			originKey: row.origin_key,
			attempts: row.attempts,
			expiredAt,
			lastActivityAt: row.updated_at,
			lastError: row.last_error as DeliveryErrorCode | null,
			ackTimeout: row.ack_timeout === 1,
		}));
	}

	requeue(tx: WriteTx, deliveryId: string): string[] {
		const changed = this.#db
			.prepare(
				"UPDATE deliveries SET state = 'pending', attempts = 0, updated_at = ? WHERE delivery_id = ? AND state IN ('expired', 'failed_ambiguous', 'pending')",
			)
			.run(tx, new Date().toISOString(), deliveryId).changes;
		if (changed !== 1) return [];
		this.#restoreFactReservations(tx, deliveryId);
		this.#journal.record(tx, "delivery", deliveryId, "delivery_requeued");
		return [deliveryId];
	}

	requeueSince(tx: WriteTx, since: string): string[] {
		const rows = this.#db
			.prepare(
				"SELECT delivery_id FROM deliveries WHERE state IN ('expired', 'failed_ambiguous', 'pending') AND updated_at >= ? ORDER BY updated_at, delivery_id",
			)
			.all(since) as Array<{ delivery_id: string }>;
		if (rows.length === 0) return [];
		this.#db
			.prepare(
				"UPDATE deliveries SET state = 'pending', attempts = 0, updated_at = ? WHERE state IN ('expired', 'failed_ambiguous', 'pending') AND updated_at >= ?",
			)
			.run(tx, new Date().toISOString(), since);
		for (const row of rows) {
			this.#restoreFactReservations(tx, row.delivery_id);
			this.#journal.record(tx, "delivery", row.delivery_id, "delivery_requeued");
		}
		return rows.map((row) => row.delivery_id);
	}

	/** Re-activate active reservations for a requeued delivery; association keeps its original admission. */
	#restoreFactReservations(tx: WriteTx, deliveryId: string): void {
		this.#db
			.prepare(
				`INSERT INTO monitor_fact_reservations (monitor_id, origin_key, fact_key, revision, delivery_id)
				 SELECT f.monitor_id, f.origin_key, f.fact_key, f.revision, f.delivery_id
				 FROM monitor_delivery_facts f
				 WHERE f.delivery_id = ? AND NOT EXISTS (
				     SELECT 1 FROM monitor_delivered_facts d
				     WHERE d.monitor_id = f.monitor_id AND d.origin_key = f.origin_key
				       AND d.fact_key = f.fact_key AND d.revision = f.revision
				 )
				 ON CONFLICT(monitor_id, origin_key, fact_key, revision) DO NOTHING`,
			)
			.run(tx, deliveryId);
	}

	getMany(deliveryIds: readonly string[]): DeliveryRow[] {
		const ids = [...new Set(deliveryIds)];
		if (ids.length === 0) return [];
		const rows = this.#db
			.prepare(`SELECT ${DELIVERY_COLUMNS} FROM deliveries WHERE delivery_id IN (SELECT value FROM json_each(?))`)
			.all(JSON.stringify(ids)) as DeliveryDbRow[];
		const byId = new Map(rows.map((row) => [row.delivery_id, this.#toRow(row)]));
		const ordered: DeliveryRow[] = [];
		for (const id of ids) {
			const row = byId.get(id);
			if (row) ordered.push(row);
		}
		return ordered;
	}

	prune(tx: WriteTx, deliveredOlderThanMs: number, now = Date.now()): number {
		const ids = this.#db
			.prepare(
				`SELECT delivery_id FROM deliveries WHERE state = 'confirmed' AND updated_at < ? AND ${UNLINKED_ESCALATION_NOTICE} AND ${UNLINKED_ACTIVE_TERMINAL_CLAIM}`,
			)
			.all(new Date(now - deliveredOlderThanMs).toISOString()) as Array<{ delivery_id: string }>;
		return this.#delete(tx, ids);
	}

	counts(now = Date.now()): {
		pending: number;
		oldestPendingAgeMs: number | null;
		expired: number;
		recentExpired: readonly ExpiredDeliveryRow[];
		recentPending: readonly UnsettledDeliveryRow[];
	} {
		const open = this.#db
			.prepare(
				"SELECT COUNT(*) AS n, MIN(created_at) AS oldest FROM deliveries WHERE state IN ('pending','inflight','failed_ambiguous')",
			)
			.get() as { n: number; oldest: string | null };
		const expiredCount = (
			this.#db.prepare("SELECT COUNT(*) AS n FROM deliveries WHERE state = 'expired'").get() as { n: number }
		).n;
		const expiredRows = this.#db
			.prepare(
				"SELECT delivery_id, origin_key, attempts, updated_at, last_error FROM deliveries WHERE state = 'expired' ORDER BY updated_at DESC, delivery_id LIMIT 5",
			)
			.all() as Array<{
			delivery_id: string;
			origin_key: string;
			attempts: number;
			updated_at: string;
			last_error: string | null;
		}>;
		const pendingRows = this.#db
			.prepare(
				`SELECT ${DELIVERY_COLUMNS} FROM deliveries WHERE state IN ('pending','inflight','failed_ambiguous') ORDER BY created_at LIMIT 5`,
			)
			.all() as DeliveryDbRow[];
		return {
			pending: open.n,
			oldestPendingAgeMs: open.oldest === null ? null : now - Date.parse(open.oldest),
			expired: expiredCount,
			recentExpired: expiredRows.map((row) => ({
				deliveryId: row.delivery_id,
				originKey: row.origin_key,
				attempts: row.attempts,
				expiredAt: row.updated_at,
				lastError: row.last_error as DeliveryErrorCode | null,
			})),
			recentPending: pendingRows.map((raw) => {
				const row = this.#toRow(raw);
				return {
					deliveryId: row.deliveryId,
					originKey: row.originKey,
					state: row.state as UnsettledDeliveryRow["state"],
					attempts: row.attempts,
					lastError: row.lastError,
					nextRetryAt: row.nextRetryAt,
					createdAt: row.createdAt,
				};
			}),
		};
	}

	get(deliveryId: string): DeliveryRow | undefined {
		const row = this.#db
			.prepare(`SELECT ${DELIVERY_COLUMNS} FROM deliveries WHERE delivery_id = ?`)
			.get(deliveryId) as DeliveryDbRow | null;
		return row ? this.#toRow(row) : undefined;
	}

	/** Raw rows for persistence diagnostics and compatibility-free test assertions. */
	rows(): DeliveryDbRow[] {
		return this.#db.prepare(`SELECT ${DELIVERY_COLUMNS} FROM deliveries ORDER BY created_at`).all() as DeliveryDbRow[];
	}

	/** Cross-post ledger rows in every state, including settled rows needing projection repair. */
	postRows(): DeliveryRow[] {
		const where = POST_DELIVERY_ID_PREFIXES.map(() => "delivery_id LIKE ?").join(" OR ");
		const rows = this.#db
			.prepare(`SELECT ${DELIVERY_COLUMNS} FROM deliveries WHERE ${where} ORDER BY created_at`)
			.all(...POST_DELIVERY_ID_PREFIXES.map((prefix) => `${prefix}%`)) as DeliveryDbRow[];
		return rows.map((row) => this.#toRow(row));
	}

	stateCounts(): Array<{ state: string; n: number }> {
		return this.#db.prepare("SELECT state, COUNT(*) AS n FROM deliveries GROUP BY state").all() as Array<{
			state: string;
			n: number;
		}>;
	}

	unsettledByOrigin(nowMs: number): Array<{ origin_key: string; n: number; oldest_ms: number }> {
		return this.#db
			.prepare(
				"SELECT origin_key, COUNT(*) AS n, MAX((? - CAST(strftime('%s', created_at) AS INTEGER)) * 1000) AS oldest_ms FROM deliveries WHERE state IN ('pending','inflight','failed_ambiguous') GROUP BY origin_key",
			)
			.all(Math.floor(nowMs / 1000)) as Array<{ origin_key: string; n: number; oldest_ms: number }>;
	}

	/** Confirmed non-reaction replies for one canonical origin, excluding deliveries already represented in context. */
	confirmedConversation(
		originKey: string,
		floorAt: string,
		limit: number,
	): Array<{ created_at: string; payload_json: string }> {
		return this.#db
			.prepare(
				"SELECT created_at, payload_json FROM deliveries WHERE origin_key = ? AND state = 'confirmed' AND json_extract(payload_json, '$.reaction') IS NULL AND created_at >= ? AND NOT EXISTS (SELECT 1 FROM conversation_context WHERE conversation_context.message_id = 'post/' || deliveries.delivery_id) ORDER BY created_at DESC LIMIT ?",
			)
			.all(originKey, floorAt, limit) as Array<{ created_at: string; payload_json: string }>;
	}

	unsettledTerminalDeliveryIds(): string[] {
		const rows = this.#db
			.prepare(
				"SELECT DISTINCT d.delivery_id FROM inbound_messages i JOIN json_each(i.terminal_delivery_id) terminal JOIN deliveries d ON d.delivery_id = terminal.value WHERE i.turn_role = 'trigger' AND i.turn_state = 'done' AND d.state IN ('pending','inflight','failed_ambiguous') ORDER BY d.created_at, d.delivery_id",
			)
			.all() as Array<{ delivery_id: string }>;
		return rows.map((row) => row.delivery_id);
	}

	hasForTurn(turnId: string): boolean {
		return this.#db.prepare("SELECT 1 FROM deliveries WHERE turn_id = ? LIMIT 1").get(turnId) != null;
	}

	terminalForTurns(turnIds: readonly string[]): Array<{ delivery_id: string; turn_id: string; state: string }> {
		const ids = [...new Set(turnIds)];
		if (ids.length === 0) return [];
		return this.#db
			.prepare(
				"SELECT delivery_id, turn_id, state FROM deliveries WHERE turn_id IN (SELECT value FROM json_each(?)) AND state IN ('confirmed','expired')",
			)
			.all(JSON.stringify(ids)) as Array<{ delivery_id: string; turn_id: string; state: string }>;
	}

	sweep(tx: WriteTx, cutoffs: { deliveryCutoff: string; historyCutoff: string; batch: number }): number {
		const ids = this.#db
			.prepare(
				`SELECT delivery_id FROM deliveries WHERE ((state = 'confirmed' AND updated_at < ? AND ${UNLINKED_ESCALATION_NOTICE} AND ${UNLINKED_ACTIVE_TERMINAL_CLAIM}) OR (state = 'expired' AND updated_at < ?)) AND ${UNLINKED_REQUESTER_ANSWER} ORDER BY rowid LIMIT ?`,
			)
			.all(cutoffs.deliveryCutoff, cutoffs.historyCutoff, cutoffs.batch) as Array<{ delivery_id: string }>;
		return this.#delete(tx, ids);
	}

	/** Every column of every delivery row, as the journal snapshots them. */
	projectionRows(): DeliveryDbRow[] {
		return this.#db
			.prepare(`SELECT ${JOURNAL_PROJECTIONS.delivery.columns.join(", ")} FROM deliveries ORDER BY delivery_id`)
			.all() as DeliveryDbRow[];
	}

	/** Make the outbox projection equal to the journaled snapshots; returns the number of rows rewritten. */
	replayProjection(tx: WriteTx, deliveries: ReadonlyMap<string, JournalRows["delivery"] | null>): number {
		const stale = staleJournalKeys("delivery", this.projectionRows(), deliveries);
		for (const deliveryId of stale) {
			this.#db.prepare("DELETE FROM monitor_delivery_facts WHERE delivery_id = ?").run(tx, deliveryId);
			this.#db.prepare("DELETE FROM deliveries WHERE delivery_id = ?").run(tx, deliveryId);
		}
		for (const deliveryId of stale) {
			const row = deliveries.get(deliveryId);
			if (row)
				this.#db
					.prepare(`INSERT INTO deliveries (${DELIVERY_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
					.run(
						tx,
						row.delivery_id,
						row.turn_id,
						row.origin_key,
						row.payload_json,
						row.coordinator_origin_key,
						row.state,
						row.attempts,
						row.handed_off,
						row.created_at,
						row.updated_at,
						row.last_error,
					);
			else {
				this.#core.metaDelete(failureNoticeDeliveryKey(deliveryId));
				this.#core.metaDelete(postProjectionPreservedKey(deliveryId));
			}
		}
		return stale.length;
	}

	/** Current failure rows carry a meta marker; base rows are admitted only with failure provenance. */
	#isFailureNoticeRow(deliveryId: string, originKey: string, text: string): boolean {
		if (this.#core.metaGet(failureNoticeDeliveryKey(deliveryId)) !== undefined) return true;
		if (!isTurnFailureNotice(text)) return false;
		if (LEGACY_MODEL_REFUSAL_DELIVERY_ID.test(deliveryId)) return true;
		if (!LEGACY_TERMINAL_DELIVERY_ID.test(deliveryId)) return false;
		return this.#isLegacyTerminalFailureNotice(deliveryId, originKey);
	}

	/**
	 * A base-version terminal failure notice used the trigger's deterministic
	 * slot-0 delivery id without claiming the slot; an ordinary terminal reply
	 * always claims it before it is persisted. Without a surviving trigger row
	 * there is no such proof, so the row is not treated as a notice.
	 */
	#isLegacyTerminalFailureNotice(deliveryId: string, originKey: string): boolean {
		const triggers = this.#db
			.prepare(
				`SELECT message_id, turn_op_ref, terminal_delivery_id FROM inbound_messages
				 WHERE origin_key = ? AND turn_role = 'trigger'`,
			)
			.all(originKey) as Array<{
			message_id: string;
			turn_op_ref: string | null;
			terminal_delivery_id: string | null;
		}>;
		const trigger = triggers.find(
			(row) => deterministicTerminalDeliveryId(originKey, row.message_id, 0) === deliveryId,
		);
		if (!trigger || trigger.terminal_delivery_id?.includes(deliveryId)) return false;
		// A closed link names another delivery or why there is none. A crash before
		// the link closed leaves only the failed-turn record.
		return (
			trigger.terminal_delivery_id !== null ||
			(trigger.turn_op_ref !== null &&
				this.#core.metaGet(`turn-failed:${originKey}:${trigger.turn_op_ref}`) !== undefined)
		);
	}

	#delete(tx: WriteTx, rows: readonly { readonly delivery_id: string }[]): number {
		const removeFacts = this.#db.prepare("DELETE FROM monitor_delivery_facts WHERE delivery_id = ?");
		const remove = this.#db.prepare("DELETE FROM deliveries WHERE delivery_id = ?");
		for (const row of rows) {
			removeFacts.run(tx, row.delivery_id);
			remove.run(tx, row.delivery_id);
			this.#core.metaDelete(failureNoticeDeliveryKey(row.delivery_id));
			this.#core.metaDelete(postProjectionPreservedKey(row.delivery_id));
			this.#journal.record(tx, "delivery", row.delivery_id, "delivery_deleted");
		}
		return rows.length;
	}

	#update(
		tx: WriteTx,
		deliveryId: string,
		eventType: WorkJournalEventType,
		state: DeliveryState,
		attempts?: number,
		lastError?: DeliveryErrorCode,
		handedOff = false,
	): void {
		this.#db
			.prepare(
				"UPDATE deliveries SET state = ?, attempts = COALESCE(?, attempts), last_error = COALESCE(?, last_error), handed_off = CASE WHEN ? THEN 1 ELSE handed_off END, updated_at = ? WHERE delivery_id = ?",
			)
			.run(tx, state, attempts ?? null, lastError ?? null, handedOff ? 1 : 0, new Date().toISOString(), deliveryId);
		this.#journal.record(tx, "delivery", deliveryId, eventType);
	}

	unsettledRows(): DeliveryRow[] {
		return (
			this.#db
				.prepare(
					`SELECT ${DELIVERY_COLUMNS} FROM deliveries WHERE state IN ('pending','inflight','failed_ambiguous') ORDER BY created_at`,
				)
				.all() as DeliveryDbRow[]
		).map((row) => this.#toRow(row));
	}

	#toRow(row: DeliveryDbRow): DeliveryRow {
		const state = row.state as DeliveryState;
		return {
			deliveryId: row.delivery_id,
			turnId: row.turn_id,
			originKey: row.origin_key,
			payloadJson: row.payload_json,
			state,
			attempts: row.attempts,
			createdAt: row.created_at,
			updatedAt: row.updated_at,
			lastError: row.last_error as DeliveryErrorCode | null,
			nextRetryAt:
				state === "confirmed" || state === "expired"
					? null
					: new Date(Date.parse(row.updated_at) + retryBackoffMs(row.attempts)).toISOString(),
		};
	}
}

function retryBackoffMs(attempts: number): number {
	if (attempts === 0) return 0;
	return Math.min(RETRY_BACKOFF_BASE_MS * 2 ** Math.max(0, attempts - 1), RETRY_BACKOFF_CAP_MS);
}
