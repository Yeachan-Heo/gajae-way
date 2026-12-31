import {
	type ChatMessagePayload,
	type FileRef,
	fileFallbackText,
	isSilentOutput,
	type OriginRef,
	originKey,
	type ReactionRef,
} from "@gajae-gateway/protocol";
import type { DeliveryRow, ExpiredDeliveryRow, LedgerOutcome } from "../store/groups/outbox";
import { failureNoticeDeliveryKey } from "../store/groups/outbox";
import type { Store } from "../store/store";
import type { WriteTx } from "../store/tx";

export { ACK_TIMEOUT_MS, classifyDeliveryError } from "../store/groups/outbox";

const DELIVERY_FRESHNESS_MS = 24 * 60 * 60 * 1_000;

/**
 * Repeated identical `[turn failed]` notices are one outage, not one message
 * each: keep at most one unsettled notice per origin+text. After it confirms,
 * withhold the same notice for this long while it is still the origin's latest
 * delivery, so a persistent fault cannot spam a channel.
 */
export const FAILURE_NOTICE_COALESCE_WINDOW_MS = 5 * 60_000;

/** Admin turn views classify a failed diagnostic by this prefix; keep it one predicate. */
export function isTurnFailureNotice(text: string): boolean {
	return text.trimStart().startsWith("[turn failed]");
}

/**
 * Deterministic cross-post delivery ids: deterministicPostDeliveryId /
 * deterministicHeldPostDeliveryId / deterministicSummonMirrorDeliveryId (the
 * auto-mirrored thread-root summon answer is a cross-post too, through this
 * same preparePost path).
 */
export function isPostDeliveryId(deliveryId: string): boolean {
	return deliveryId.startsWith("gw-po-") || deliveryId.startsWith("gw-ph-") || deliveryId.startsWith("gw-sm-");
}

const REPAIRED_POST_AUTHOR = "you (posted here from another conversation)";

export interface DeliverySweep {
	readonly payloads: readonly ChatMessagePayload[];
	readonly expired: readonly ExpiredDeliveryRow[];
}

export interface DeliveryRequeue {
	readonly requeued: readonly string[];
	readonly payloads: readonly ChatMessagePayload[];
}

/**
 * Pure construction shared by ordinary dispatch and atomic work settlement.
 * `final` is false for mid-turn speech: adapters keep the turn's working
 * status alive through it and tear it down only on the terminal reply (or the
 * final progress tick).
 */
export function buildDeliveryPayload(
	turnId: string,
	origin: OriginRef,
	text: string,
	deliveryId: string,
	replyToMessageId?: string,
	final = true,
): ChatMessagePayload | undefined {
	if (isSilentOutput(text)) return undefined;
	originKey(origin);
	return {
		turnId,
		origin,
		role: "assistant",
		text,
		final,
		deliveryId,
		...(replyToMessageId ? { replyToMessageId } : {}),
	};
}

export interface PostDailyCapture {
	readonly id: string;
	readonly originRefJson: string;
	readonly userText: string;
	readonly replyText: string;
}

export interface PreparedPost {
	readonly payload: ChatMessagePayload;
	readonly memoryIntentId: string;
	readonly created: boolean;
}

export class DeliveryService {
	readonly #store: Store;
	readonly #redactContext: (text: string) => string;
	constructor(store: Store, redactContext: (text: string) => string = (text) => text) {
		this.#store = store;
		this.#redactContext = redactContext;
	}

	/**
	 * True when this `[turn failed]` notice repeats one the origin already has, so
	 * the caller logs it instead of preparing another delivery.
	 */
	repeatsFailureNotice(origin: OriginRef, text: string): boolean {
		return (
			isTurnFailureNotice(text) &&
			this.#store.outbox.hasRecentIdenticalNotice(
				originKey(origin),
				text,
				new Date(Date.now() - FAILURE_NOTICE_COALESCE_WINDOW_MS).toISOString(),
			)
		);
	}

	prepare(
		turnId: string,
		origin: OriginRef,
		text: string,
		replyToMessageId?: string,
		deliveryId: string = crypto.randomUUID(),
		final = true,
		coordinatorOriginKey?: string,
	): ChatMessagePayload | undefined {
		const payload = buildDeliveryPayload(turnId, origin, text, deliveryId, replyToMessageId, final);
		if (!payload) return undefined;
		if (
			!this.#store.transaction((tx) =>
				this.#store.outbox.create(tx, {
					deliveryId,
					turnId,
					originKey: originKey(origin),
					coordinatorOriginKey,
					payloadJson: JSON.stringify(payload),
				}),
			)
		)
			return undefined;
		return payload;
	}

	/**
	 * Prepare a failure notice whose ledger row carries failure-notice provenance,
	 * so only failure-path notices participate in coalescing and outbox row matches.
	 */
	prepareFailureNotice(
		turnId: string,
		origin: OriginRef,
		text: string,
		deliveryId: string,
	): ChatMessagePayload | undefined {
		const payload = buildDeliveryPayload(turnId, origin, text, deliveryId);
		if (!payload) return undefined;
		const created = this.#store.transaction((tx) => {
			const inserted = this.#store.outbox.create(tx, {
				deliveryId,
				turnId,
				originKey: originKey(origin),
				payloadJson: JSON.stringify(payload),
			});
			if (inserted) this.#store.core.metaSet(failureNoticeDeliveryKey(deliveryId), "1");
			return inserted;
		});
		return created ? payload : undefined;
	}

	persistInTransaction(tx: WriteTx, payload: ChatMessagePayload): boolean {
		if (isSilentOutput(payload.text)) throw new Error("silent payload cannot be persisted");
		if (!payload.deliveryId) throw new Error("delivery id is required");
		return this.#store.outbox.enqueue(tx, {
			deliveryId: payload.deliveryId,
			turnId: payload.turnId,
			originKey: originKey(payload.origin),
			payloadJson: JSON.stringify(payload),
		});
	}

	get(deliveryId: string) {
		return this.#store.outbox.get(deliveryId);
	}
	list(filters: { readonly since?: string; readonly state?: string; readonly limit?: number } = {}) {
		return this.#store.outbox.list(filters);
	}
	getMany(deliveryIds: readonly string[]) {
		return this.#store.outbox.getMany(deliveryIds);
	}
	listUndelivered(freshnessMs: number, now = Date.now(), ignoreBackoff = false) {
		return this.#store.outbox.listUndelivered(freshnessMs, now, ignoreBackoff);
	}
	createPending(row: { deliveryId: string; turnId: string; originKey: string; payloadJson: string }): boolean {
		return this.#store.transaction((tx) => this.#store.outbox.create(tx, row));
	}
	createPendingInTransaction(
		tx: WriteTx,
		row: {
			deliveryId: string;
			turnId: string;
			originKey: string;
			payloadJson: string;
		},
	): boolean {
		return this.#store.outbox.enqueue(tx, row);
	}

	/**
	 * A cross-post ([POST:]) ledger row, its `post/<deliveryId>` context row, and
	 * its daily-capture memory intent are committed atomically: a crash cannot
	 * leave a recovered delivery whose context or memory capture is missing.
	 * Re-preparing an existing id repairs a missing context row and creates a
	 * missing intent idempotently, returning the existing intent id so the caller
	 * can schedule it.
	 */
	preparePost(
		turnId: string,
		origin: OriginRef,
		text: string,
		deliveryId: string,
		authorName: string,
		dailyCapture: PostDailyCapture,
	): PreparedPost | undefined {
		const payload = buildDeliveryPayload(turnId, origin, text, deliveryId, undefined, false);
		if (!payload) return undefined;
		const targetKey = originKey(origin);
		const created = this.#store.transaction((tx) => {
			const inserted = this.#store.outbox.create(tx, {
				deliveryId,
				turnId,
				originKey: targetKey,
				payloadJson: JSON.stringify(payload),
			});
			// A retry can carry a regenerated answer, but the ledger's first-write
			// payload is the content that was actually posted. Restore a missing
			// context row or daily capture from that persisted delivery instead of
			// the retry body.
			const persistedText = inserted ? undefined : this.#persistedPostText(deliveryId, targetKey);
			const effectiveText = persistedText ?? text;
			this.#store.inbox.contextRecord(tx, {
				messageId: `post/${deliveryId}`,
				originKey: targetKey,
				authorName,
				body: this.#redactContext(effectiveText),
			});
			if (!this.#store.memory.get(dailyCapture.id)) {
				this.#store.memory.createIntent(tx, {
					id: dailyCapture.id,
					kind: "daily_capture",
					payloadJson: JSON.stringify({
						kind: "daily_capture",
						originRefJson: dailyCapture.originRefJson,
						userText: dailyCapture.userText,
						replyText: persistedText ?? dailyCapture.replyText,
					}),
				});
			}
			return inserted;
		});
		return { payload, memoryIntentId: dailyCapture.id, created };
	}

	#persistedPostText(deliveryId: string, targetKey: string): string | undefined {
		const row = this.#store.outbox.get(deliveryId);
		if (row) {
			try {
				const text = (JSON.parse(row.payloadJson) as { text?: unknown }).text;
				if (typeof text === "string" && text.length > 0) return text;
			} catch {
				// Fall back to the first-write context row below.
			}
		}
		const context = this.#store.inbox.contextRowByMessage(row?.originKey ?? targetKey, `post/${deliveryId}`);
		return context && context.body.length > 0 ? context.body : undefined;
	}

	#repairPostContext(tx: WriteTx, row: DeliveryRow): void {
		if (!isPostDeliveryId(row.deliveryId)) return;
		const messageId = `post/${row.deliveryId}`;
		if (this.#store.inbox.contextRowByMessage(row.originKey, messageId)) return;
		let text: unknown;
		try {
			text = (JSON.parse(row.payloadJson) as { text?: unknown }).text;
		} catch {
			return;
		}
		if (typeof text !== "string" || text.length === 0) return;
		this.#store.inbox.contextRecord(tx, {
			messageId,
			originKey: row.originKey,
			authorName: REPAIRED_POST_AUTHOR,
			body: this.#redactContext(text),
			receivedAt: row.createdAt,
		});
	}

	/** A reaction is a durable delivery; reconnects replay it and adapter settlement is idempotent. */
	prepareReaction(turnId: string, origin: OriginRef, reaction: ReactionRef): ChatMessagePayload {
		const deliveryId = crypto.randomUUID();
		const payload: ChatMessagePayload = {
			turnId,
			origin,
			role: "assistant",
			text: reaction.emoji,
			final: false,
			deliveryId,
			reaction,
		};
		this.createPending({ deliveryId, turnId, originKey: originKey(origin), payloadJson: JSON.stringify(payload) });
		return payload;
	}
	/**
	 * A file upload is a ledger delivery for the same reasons a reaction is: the
	 * adapter settles it with delivery.confirm / delivery.fail and it survives a
	 * restart. The caller passes a deterministic id, so a reply re-read on the
	 * terminal pass (or replayed after a restart) cannot upload the file twice.
	 *
	 * Mid-turn by construction (`final: false`): the turn's text reply or final
	 * progress tick ends the working status, not an attachment.
	 */
	prepareFile(
		turnId: string,
		origin: OriginRef,
		file: FileRef,
		deliveryId: string,
		replyToMessageId?: string,
	): ChatMessagePayload | undefined {
		const payload: ChatMessagePayload = {
			turnId,
			origin,
			role: "assistant",
			text: fileFallbackText(file),
			final: false,
			deliveryId,
			...(replyToMessageId ? { replyToMessageId } : {}),
			file,
		};
		if (
			!this.createPending({
				deliveryId,
				turnId,
				originKey: originKey(origin),
				payloadJson: JSON.stringify(payload),
			})
		)
			return undefined;
		return payload;
	}
	markInflight(deliveryId: string): void {
		this.#store.transaction((tx) => this.#store.outbox.markInflight(tx, deliveryId));
	}
	confirm(deliveryId: string): LedgerOutcome {
		return this.#store.transaction((tx) => this.#store.outbox.confirm(tx, deliveryId));
	}
	fail(deliveryId: string, ambiguous = false, reason?: string): LedgerOutcome {
		return this.#store.transaction((tx) => this.#store.outbox.fail(tx, deliveryId, ambiguous, reason));
	}
	expireStale(freshnessMs: number, now = Date.now()): ExpiredDeliveryRow[] {
		return this.#store.transaction((tx) => this.#store.outbox.expireStale(tx, freshnessMs, now));
	}
	requeueById(deliveryId: string): string[] {
		return this.#store.transaction((tx) => this.#store.outbox.requeue(tx, deliveryId));
	}
	requeueSince(since: string): string[] {
		const timestamp = Date.parse(since);
		if (!Number.isFinite(timestamp)) throw new TypeError("since must be an ISO timestamp");
		return this.#store.transaction((tx) => this.#store.outbox.requeueSince(tx, new Date(timestamp).toISOString()));
	}
	pruneOlderThan(deliveredOlderThanMs: number, now = Date.now()): number {
		return this.#store.transaction((tx) => this.#store.outbox.prune(tx, deliveredOlderThanMs, now));
	}
	counts(now = Date.now()) {
		return this.#store.outbox.counts(now);
	}

	/** Applies the age TTL, then returns replay candidates under the ledger retry and ACK policy. */
	sweep(now = Date.now(), onConnect = false, redeliver = true): DeliverySweep {
		const expired = this.expireStale(DELIVERY_FRESHNESS_MS, now);
		return { payloads: redeliver ? this.#redeliveries(now, onConnect) : [], expired };
	}
	requeue(deliveryId?: string, since?: string): DeliveryRequeue {
		if ((deliveryId === undefined) === (since === undefined))
			throw new TypeError("exactly one of deliveryId or since is required");
		const requeued = deliveryId === undefined ? this.requeueSince(since as string) : this.requeueById(deliveryId);
		const rows = new Map(this.getMany(requeued).map((row) => [row.deliveryId, row]));
		if (rows.size > 0) {
			this.#store.transaction((tx) => {
				for (const row of rows.values()) this.#repairPostContext(tx, row);
			});
		}
		return {
			requeued,
			payloads: requeued.flatMap((id) => {
				const row = rows.get(id);
				return row
					? [{ ...(JSON.parse(row.payloadJson) as ChatMessagePayload), redelivered: true, duplicateWarning: true }]
					: [];
			}),
		};
	}
	redeliveries(): ChatMessagePayload[] {
		return this.#redeliveries();
	}
	prune(deliveredOlderThanMs = 7 * 24 * 60 * 60 * 1000, now = Date.now()): number {
		return this.pruneOlderThan(deliveredOlderThanMs, now);
	}
	status() {
		return this.counts();
	}
	#redeliveries(now = Date.now(), ignoreBackoff = false): ChatMessagePayload[] {
		const rows = this.listUndelivered(DELIVERY_FRESHNESS_MS, now, ignoreBackoff);
		if (rows.some((row) => isPostDeliveryId(row.deliveryId))) {
			this.#store.transaction((tx) => {
				for (const row of rows) this.#repairPostContext(tx, row);
			});
		}
		return rows.map((row) => ({
			...(JSON.parse(row.payloadJson) as ChatMessagePayload),
			redelivered: true,
			...(row.state === "inflight" || row.state === "failed_ambiguous" ? { duplicateWarning: true } : {}),
		}));
	}
}
