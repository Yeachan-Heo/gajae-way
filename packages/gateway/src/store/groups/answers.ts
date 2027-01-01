import { createHash } from "node:crypto";
import {
	isChatPlatform,
	type OriginRef,
	originKey,
	ProtocolError,
	type RequesterAnswer,
	validateOriginRef,
} from "@gajae-gateway/protocol";
import { visibleReplyText } from "../../delivery/delivery";
import type { GroupDb, StoreCore } from "../core";
import type { WriteTx } from "../tx";
import { editedOriginalId } from "./inbox";
import type { OutboxGroup } from "./outbox";
import { resolveLaneReportOrigin } from "./work";

export const ANSWER_CHECK_MS = 15 * 60_000;
const MAX_RECOVERY_ROWS = 50;
/** Bound accumulated work attempts in one persisted answer and every RPC projection. */
export const MAX_ANSWER_WORK_LINKS = 20;
/** Serialized byte budget for one `work.answers` result (envelope + request id fit well within 1 MiB). */
export const ANSWER_LIST_MAX_RESPONSE_BYTES = 512 * 1024;

function boundedAnswer(answer: RequesterAnswer): RequesterAnswer {
	if (answer.work.length <= MAX_ANSWER_WORK_LINKS) return answer;
	return { ...answer, work: answer.work.slice(-MAX_ANSWER_WORK_LINKS) };
}

function decodeAnswer(recordJson: string): RequesterAnswer {
	return boundedAnswer(JSON.parse(recordJson) as RequesterAnswer);
}

function expiredAnswerError(deliveryId: string): ProtocolError {
	return new ProtocolError(
		"invalid_params",
		`Answer delivery expired. Ask an operator to verify no receipt before running gajaeway ops redeliver ${deliveryId}`,
	);
}

function answerDeliveryOrigin(origin: OriginRef, replyToMessageId?: unknown): OriginRef {
	if (origin.platform !== "slack") return origin;
	const channel = origin.kind === "thread" ? origin.parentId : origin.conversationId;
	const root = origin.kind === "thread" ? origin.conversationId : replyToMessageId;
	if (root === undefined) return origin;
	const normalize = (value: unknown): string => {
		if (typeof value !== "string") throw new ProtocolError("invalid_params", "invalid Slack answer reply target");
		const id = /^\d+\.\d+$/.test(value) ? `${channel}:${value}` : value;
		if (!/^[A-Z][A-Z0-9]+:\d+\.\d+$/.test(id) || !id.startsWith(`${channel}:`))
			throw new ProtocolError("invalid_params", "Slack answer reply target does not match its conversation");
		return id;
	};
	const messageId = normalize(root);
	if (replyToMessageId !== undefined && normalize(replyToMessageId) !== messageId)
		throw new ProtocolError("invalid_params", "Slack answer thread and reply target disagree");
	return validateOriginRef({ platform: "slack", kind: "thread", conversationId: messageId, parentId: channel });
}

/** Request obligations are independent of attempts, parent inbox consumption, and human acknowledgement. */
export class AnswersGroup {
	readonly #db: GroupDb;
	readonly #outbox: OutboxGroup | undefined;
	constructor(core: StoreCore, outbox?: OutboxGroup) {
		this.#db = core.groupDb("answers");
		this.#outbox = outbox;
	}

	get(requestId: string): RequesterAnswer | undefined {
		const row = this.#db.prepare("SELECT record_json FROM requester_answers WHERE request_id = ?").get(requestId) as {
			record_json: string;
		} | null;
		return row ? decodeAnswer(row.record_json) : undefined;
	}

	quarantined(requestId: string): boolean {
		return (
			this.#db
				.prepare(
					"SELECT 1 WHERE EXISTS (SELECT 1 FROM broker_quarantine q WHERE q.kind = 'inbound' AND q.subject_id = ?) OR EXISTS (SELECT 1 FROM requester_answers a, json_each(a.record_json, '$.work') link JOIN broker_quarantine q ON q.kind = 'work' AND q.subject_id = json_extract(link.value, '$.jobId') WHERE a.request_id = ?) LIMIT 1",
				)
				.get(requestId, requestId) !== null
		);
	}

	openCount(): number {
		return (this.#db.prepare("SELECT COUNT(*) AS n FROM requester_answers WHERE state = 'open'").get() as { n: number })
			.n;
	}

	list(origin: string, offset = 0): RequesterAnswer[] {
		const rows = this.#db
			.prepare(
				"SELECT record_json FROM requester_answers WHERE origin_key = ? ORDER BY created_at, request_id LIMIT 100 OFFSET ?",
			)
			.all(origin, offset) as Array<{ record_json: string }>;
		const answers: RequesterAnswer[] = [];
		let bytes = Buffer.byteLength('{"answers":[]}');
		for (const row of rows) {
			const answer = decodeAnswer(row.record_json);
			const size = Buffer.byteLength(JSON.stringify(answer)) + (answers.length > 0 ? 1 : 0);
			if (answers.length > 0 && bytes + size > ANSWER_LIST_MAX_RESPONSE_BYTES) break;
			answers.push(answer);
			bytes += size;
		}
		return answers;
	}

	validateRequest(requestId: string, owner: string): { originRefJson: string; answerOriginKey: string } {
		const request = this.#db
			.prepare(
				"SELECT origin_ref_json, origin_key, source, turn_state, engagement_json FROM inbound_messages WHERE message_id = ? AND NOT EXISTS (SELECT 1 FROM broker_quarantine q WHERE q.kind = 'inbound' AND q.subject_id = inbound_messages.message_id)",
			)
			.get(requestId) as {
			origin_ref_json: string;
			origin_key: string;
			source: string;
			turn_state: string | null;
			engagement_json: string | null;
		} | null;
		if (
			request?.source !== "platform" ||
			request.origin_key !== owner ||
			!["accepted", "done"].includes(request.turn_state ?? "")
		)
			throw new ProtocolError(
				"unauthorized",
				"request must be an accepted platform message in the caller conversation",
			);
		const existing = this.get(requestId);
		if (existing && this.quarantined(requestId))
			throw new ProtocolError("unauthorized", "request evidence is quarantined");
		if (existing && existing.state !== "open")
			throw new ProtocolError("invalid_params", "request answer is already closed");
		const origin = validateOriginRef(JSON.parse(request.origin_ref_json));
		if (originKey(origin) !== owner)
			throw new ProtocolError("unauthorized", "request origin evidence does not match its owner");
		if (!isChatPlatform(origin.platform))
			throw new ProtocolError("invalid_params", "requester answers require a chat adapter");
		const engagement = request.engagement_json ? JSON.parse(request.engagement_json) : undefined;
		const routedOrigin = answerDeliveryOrigin(origin, engagement?.replyTo?.messageId);
		const originRefJson = resolveLaneReportOrigin(
			{ kind: "persona", originKey: owner, origin, triggerMessageId: editedOriginalId(requestId) ?? requestId },
			JSON.stringify(routedOrigin),
		);
		return { originRefJson, answerOriginKey: originKey(validateOriginRef(JSON.parse(originRefJson))) };
	}

	admit(tx: WriteTx, requestId: string, owner: string, jobId: string, opRef: string, at: string): void {
		const route = this.validateRequest(requestId, owner);
		const existing = this.get(requestId);
		if (existing) {
			this.#linkWork(tx, requestId, opRef);
			if (!existing.work.some((link) => link.opRef === opRef))
				this.put(tx, {
					...existing,
					work: boundedAnswer({ ...existing, work: [...existing.work, { jobId, opRef }] }).work,
					lastProgressAt: at,
				});
			return;
		}
		this.put(tx, {
			requestId,
			originKey: owner,
			...route,
			work: [{ jobId, opRef }],
			state: "open",
			createdAt: at,
			lastProgressAt: at,
			nextCheckAt: new Date(Date.parse(at) + ANSWER_CHECK_MS).toISOString(),
			lastRecoveryAt: null,
			recoverySequence: 0,
			blocker: null,
			nextAction: "await_work",
			deliveryId: null,
			deliveredAt: null,
			acknowledgedAt: null,
		});
		this.#linkWork(tx, requestId, opRef);
	}

	/** Fallback-suppression membership survives bounded work-history pruning until the attempt settles. */
	#linkWork(tx: WriteTx, requestId: string, opRef: string): void {
		this.#db
			.prepare("INSERT OR IGNORE INTO requester_answer_links(request_id, op_ref) VALUES (?, ?)")
			.run(tx, requestId, opRef);
	}

	settleWorkLink(tx: WriteTx, opRef: string): void {
		this.#db.prepare("DELETE FROM requester_answer_links WHERE op_ref = ?").run(tx, opRef);
	}

	put(tx: WriteTx, row: RequesterAnswer): void {
		const bounded = boundedAnswer(row);
		this.#db
			.prepare(
				"INSERT INTO requester_answers (request_id, origin_key, state, created_at, next_check_at, delivery_id, record_json) VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT(request_id) DO UPDATE SET state=excluded.state, next_check_at=excluded.next_check_at, delivery_id=excluded.delivery_id, record_json=excluded.record_json",
			)
			.run(
				tx,
				bounded.requestId,
				bounded.originKey,
				bounded.state,
				bounded.createdAt,
				bounded.nextCheckAt,
				bounded.deliveryId,
				JSON.stringify(bounded),
			);
		if (bounded.state !== "open")
			this.#db.prepare("DELETE FROM requester_answer_links WHERE request_id = ?").run(tx, bounded.requestId);
	}

	correlate(tx: WriteTx, owner: string, requestIds: readonly string[], deliveryId: string, at: string): void {
		if (
			requestIds.every((id) => {
				const row = this.get(id);
				return row?.originKey === owner && row.deliveryId === deliveryId && row.state === "delivered";
			})
		)
			return;
		const delivery = this.#db
			.prepare(
				"SELECT origin_key, state, payload_json, updated_at FROM deliveries WHERE delivery_id = ? AND coordinator_origin_key = ?",
			)
			.get(deliveryId, owner) as { origin_key: string; state: string; payload_json: string; updated_at: string } | null;
		if (!delivery) throw new ProtocolError("invalid_params", "unknown or non-coordinator answer delivery");
		const payload = JSON.parse(delivery.payload_json) as {
			text?: unknown;
			reaction?: unknown;
			origin?: unknown;
			replyToMessageId?: unknown;
		};
		if (
			!payload.origin ||
			originKey(validateOriginRef(payload.origin as Parameters<typeof validateOriginRef>[0])) !== delivery.origin_key
		)
			throw new ProtocolError("invalid_params", "answer delivery origin evidence is inconsistent");
		const answerOrigin = answerDeliveryOrigin(validateOriginRef(payload.origin as OriginRef), payload.replyToMessageId);
		const answerOriginKey = originKey(answerOrigin);
		if (
			typeof payload.text !== "string" ||
			!payload.text.trim() ||
			visibleReplyText(payload.text, answerOrigin.platform) === undefined ||
			payload.reaction !== undefined
		)
			throw new ProtocolError("invalid_params", "answer delivery must contain a coordinator response");
		const rows = requestIds.map((id) => {
			const row = this.get(id);
			if (!row || this.quarantined(id) || row.originKey !== owner || row.answerOriginKey !== answerOriginKey)
				throw new ProtocolError("unauthorized", "answer and requests must belong to the caller conversation");
			if (row.deliveryId && row.deliveryId !== deliveryId) {
				const previous = this.#db
					.prepare("SELECT state, attempts, handed_off FROM deliveries WHERE delivery_id = ?")
					.get(row.deliveryId) as { state: string; attempts: number; handed_off: number } | null;
				// markInflight is the handoff fence: a pending row with zero attempts and no
				// handoff proves no adapter could have posted it. An expired row is terminal and
				// never replayed automatically; a separately confirmed same-route delivery is
				// positive evidence that the request was answered, so it can settle the open
				// obligation while preserving the expired row as evidence. Inflight or ambiguous
				// rows that have not expired remain blocked.
				const supersedable =
					delivery.state === "confirmed" &&
					previous !== null &&
					(previous.state === "expired" ||
						(previous.state === "pending" && previous.attempts === 0 && previous.handed_off === 0));
				if (!supersedable) {
					if (previous?.state === "expired") throw expiredAnswerError(row.deliveryId);
					throw new ProtocolError(
						"invalid_params",
						"request already has a correlated delivery; reconcile it rather than resend",
					);
				}
				return { row, supersedes: row.deliveryId };
			}
			return { row, supersedes: undefined };
		});
		if (delivery.state === "expired") throw expiredAnswerError(deliveryId);
		const confirmed = delivery.state === "confirmed";
		const superseded = new Set(rows.flatMap((entry) => (entry.supersedes === undefined ? [] : [entry.supersedes])));
		const updates = new Map(rows.map(({ row }) => [row.requestId, row]));
		// One resolution can link a shared delivery to several requests. Re-home every still-open
		// request before expiring it; expiring with a remaining open link would either strand that
		// request or leave the superseded payload dispatchable alongside the replacement.
		for (const oldDeliveryId of superseded) {
			const remaining = this.#db
				.prepare("SELECT request_id FROM requester_answers WHERE delivery_id = ? AND state = 'open'")
				.all(oldDeliveryId) as Array<{ request_id: string }>;
			for (const { request_id } of remaining) {
				if (updates.has(request_id)) continue;
				const row = this.get(request_id);
				if (!row || this.quarantined(request_id) || row.originKey !== owner || row.answerOriginKey !== answerOriginKey)
					throw new ProtocolError("unauthorized", "answer and requests must belong to the caller conversation");
				updates.set(request_id, row);
			}
		}
		for (const row of updates.values()) {
			this.put(tx, {
				...row,
				deliveryId,
				state: confirmed ? "delivered" : "open",
				deliveredAt: confirmed ? delivery.updated_at : null,
				nextCheckAt: at,
				blocker: confirmed ? null : "delivery_unconfirmed",
				nextAction: confirmed ? "none" : "reconcile_delivery",
			});
		}
		for (const oldDeliveryId of superseded) this.#outbox?.expireSuperseded(tx, oldDeliveryId);
	}

	/**
	 * A replay-suppressed silent delivery never reached an adapter; detach it from
	 * its open obligation so a corrected `work.answers.resolve --text` can link a
	 * fresh delivery instead of failing against the expired one.
	 */
	releaseSilentDelivery(tx: WriteTx, deliveryId: string): void {
		const rows = this.#db
			.prepare("SELECT record_json FROM requester_answers WHERE delivery_id = ? AND state = 'open'")
			.all(deliveryId) as Array<{ record_json: string }>;
		for (const row of rows) {
			const answer = decodeAnswer(row.record_json);
			this.put(tx, {
				...answer,
				deliveryId: null,
				deliveredAt: null,
				blocker: "answer_unverified",
				nextAction: "retrieve_result_or_blocker",
			});
		}
	}

	/** Receipt reconciliation never sends or requeues a delivery. Closure is persisted before retention can remove proof. */
	reconcileConfirmed(tx: WriteTx): void {
		const rows = this.#db
			.prepare(
				"SELECT a.record_json, d.updated_at FROM requester_answers a JOIN deliveries d ON d.delivery_id = a.delivery_id WHERE a.state = 'open' AND d.state = 'confirmed'",
			)
			.all() as Array<{ record_json: string; updated_at: string }>;
		for (const row of rows) {
			const answer = decodeAnswer(row.record_json);
			this.put(tx, { ...answer, state: "delivered", deliveredAt: row.updated_at, blocker: null, nextAction: "none" });
		}
	}

	due(at: string): RequesterAnswer[] {
		return (
			this.#db
				.prepare(
					"SELECT record_json FROM requester_answers WHERE state = 'open' AND next_check_at <= ? ORDER BY next_check_at, request_id LIMIT ?",
				)
				.all(at, MAX_RECOVERY_ROWS) as Array<{ record_json: string }>
		).map((row) => decodeAnswer(row.record_json));
	}

	nudgeId(row: RequesterAnswer): string {
		return `requester-answer/${createHash("sha256").update(row.requestId).digest("hex")}/${row.recoverySequence + 1}`;
	}
}
