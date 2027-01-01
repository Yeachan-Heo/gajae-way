import { basename } from "node:path";
import {
	type ChatMessagePayload,
	type FileRef,
	fileFallbackText,
	isSilentOutput,
	type OriginRef,
	OUTBOUND_NATIVE_MEDIA_PER_MESSAGE_CAP,
	originKey,
	parseFileReply,
	platformSupportsFiles,
	type ReactionRef,
	splitBreakParts,
} from "@gajae-gateway/protocol";
import { isTurnFailureNotice } from "../delivery-identity";
import type { DeliveryRow, ExpiredDeliveryRow, LedgerOutcome } from "../store/groups/outbox";
import { failureNoticeDeliveryKey } from "../store/groups/outbox";
import type { PostProjectionInput, Store } from "../store/store";
import type { WriteTx } from "../store/tx";
import { reclassifyLegacyWorkReportText } from "../work-output";

export { ACK_TIMEOUT_MS, classifyDeliveryError } from "../store/groups/outbox";

const DELIVERY_FRESHNESS_MS = 24 * 60 * 60 * 1_000;

/**
 * Repeated identical `[turn failed]` notices are one outage, not one message
 * each: keep at most one unsettled notice per origin+text. After it confirms,
 * withhold the same notice for this long while it is still the origin's latest
 * delivery, so a persistent fault cannot spam a channel.
 */
export const FAILURE_NOTICE_COALESCE_WINDOW_MS = 5 * 60_000;

export { isTurnFailureNotice };

/**
 * Deterministic cross-post delivery ids: deterministicPostDeliveryId /
 * deterministicHeldPostDeliveryId / deterministicSummonMirrorDeliveryId (the
 * auto-mirrored thread-root summon answer is a cross-post too, through this
 * same preparePost path).
 */
export const POST_DELIVERY_ID_PREFIXES = ["gw-po-", "gw-ph-", "gw-sm-"] as const;

export function isPostDeliveryId(deliveryId: string): boolean {
	return POST_DELIVERY_ID_PREFIXES.some((prefix) => deliveryId.startsWith(prefix));
}

/** Identity of a cross-post delivery's daily-capture memory intent. */
export function deterministicPostMemoryIntentId(deliveryId: string): string {
	return `post-daily-capture:${deliveryId}`;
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
	if (isSilentOutput(text)) {
		console.info(`gateway delivery suppressed turn=${turnId} reason=silent`);
		return undefined;
	}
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

/** Counts the MEDIA lines an adapter would attach; lines inside a fenced block are text. */
function countStandaloneMediaDirectives(text: string): number {
	let count = 0;
	let fence: { character: string; length: number } | undefined;
	for (const line of text.split(/\r?\n/)) {
		const fenceLine = line.match(/^ {0,3}(`{3,}|~{3,})(.*)$/);
		const delimiter = fenceLine?.[1];
		const suffix = fenceLine?.[2] ?? "";
		if (fence) {
			if (delimiter?.charAt(0) === fence.character && delimiter.length >= fence.length && /^[ \t]*$/.test(suffix))
				fence = undefined;
			continue;
		}
		if (delimiter && (delimiter.charAt(0) !== "`" || !suffix.includes("`"))) {
			fence = { character: delimiter.charAt(0), length: delimiter.length };
			continue;
		}
		if (line.startsWith("MEDIA:") && line.slice("MEDIA:".length).trim().length > 0) count++;
	}
	return count;
}

/**
 * Drops the silent `[BREAK]` parts of a reply under the current silence policy.
 * Native MEDIA paths of a dropped part are kept on platforms whose adapter reads
 * them from the text. Returns undefined when nothing speakable or attachable
 * remains, and the original text when nothing was dropped.
 */
export function visibleReplyText(text: string, platform: OriginRef["platform"] | undefined): string | undefined {
	const parts = splitBreakParts(text)
		.map((part) => part.trim())
		.filter((part) => part.length > 0);
	if (parts.length === 0) return text;
	const preserveMedia = platform !== undefined && !platformSupportsFiles(platform);
	const visible: string[] = [];
	const visibleMedia = new Set<string>();
	const silentMedia: string[] = [];
	for (const part of parts) {
		const parsed = parseFileReply(part);
		if (isSilentOutput(part) || (parsed !== undefined && isSilentOutput(parsed.body))) {
			if (preserveMedia) silentMedia.push(...(parsed?.paths ?? []));
			continue;
		}
		visible.push(part);
		for (const path of parsed?.paths ?? []) visibleMedia.add(path);
	}
	if (visible.length === parts.length) return text;
	const visibleText = visible.join("\n[BREAK]\n");
	const preserved = [...new Set(silentMedia.filter((path) => !visibleMedia.has(path)))];
	const capacity =
		platform === "discord"
			? Math.max(0, OUTBOUND_NATIVE_MEDIA_PER_MESSAGE_CAP - countStandaloneMediaDirectives(visibleText))
			: preserved.length;
	const mediaLines = preserved
		.slice(0, capacity)
		.map((path) => `MEDIA:${path}`)
		.join("\n");
	const overflowNotices = preserved
		.slice(capacity)
		.map(
			(path) =>
				`(file not sent: ${basename(path)} - at most ${OUTBOUND_NATIVE_MEDIA_PER_MESSAGE_CAP} files per message)`,
		);
	return [visibleText, mediaLines, ...overflowNotices].filter((block) => block !== "").join("\n") || undefined;
}

/** Revalidates a persisted legacy payload, leaving an unchanged one untouched. */
function revalidateLegacyPayload(payload: ChatMessagePayload): ChatMessagePayload | undefined {
	if (payload.reaction !== undefined || payload.file !== undefined) return payload;
	if (typeof payload.text !== "string") return payload;
	const text = visibleReplyText(payload.text, payload.origin?.platform);
	if (text === undefined) return undefined;
	return text === payload.text ? payload : { ...payload, text };
}

interface RevalidatedDelivery {
	readonly row: DeliveryRow;
	readonly payload: ChatMessagePayload;
}

export class DeliveryService {
	readonly #store: Store;
	readonly #redactContext: (text: string) => string;
	readonly #onPostSuppressed?: (deliveryIds: readonly string[]) => void;
	#settledPostProjectionsRepaired = false;
	constructor(
		store: Store,
		redactContext: (text: string) => string = (text) => text,
		onPostSuppressed?: (deliveryIds: readonly string[]) => void,
	) {
		this.#store = store;
		this.#redactContext = redactContext;
		this.#onPostSuppressed = onPostSuppressed;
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
						deliveryId,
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

	#repairPostContext(tx: WriteTx, row: DeliveryRow, payloadText?: string): void {
		if (!isPostDeliveryId(row.deliveryId)) return;
		const messageId = `post/${row.deliveryId}`;
		if (this.#store.inbox.contextRowByMessage(row.originKey, messageId)) return;
		const text = payloadText ?? this.#payloadText(row);
		if (typeof text !== "string" || text.length === 0) return;
		this.#store.inbox.contextRecord(tx, {
			messageId,
			originKey: row.originKey,
			authorName: REPAIRED_POST_AUTHOR,
			body: this.#redactContext(text),
			receivedAt: row.createdAt,
		});
	}

	#payloadText(row: DeliveryRow): string | undefined {
		try {
			const text = (JSON.parse(row.payloadJson) as { text?: unknown }).text;
			return typeof text === "string" ? text : undefined;
		} catch {
			return undefined;
		}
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
		this.repairSettledPostProjections();
		const stale = this.#store.outbox.listExpiringStale(freshnessMs, now);
		// Reclassify legacy silent rows before age/ACK expiry so unattempted linked
		// open requester answers are released instead of stranded on an expired row;
		// handed-off or ambiguous ones stay linked pending receipt reconciliation.
		this.#revalidateLegacy(stale);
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
		this.repairSettledPostProjections();
		const expired = this.expireStale(DELIVERY_FRESHNESS_MS, now);
		return { payloads: redeliver ? this.#redeliveries(now, onConnect) : [], expired };
	}
	requeue(deliveryId?: string, since?: string): DeliveryRequeue {
		if ((deliveryId === undefined) === (since === undefined))
			throw new TypeError("exactly one of deliveryId or since is required");
		this.repairSettledPostProjections();
		const requeued = deliveryId === undefined ? this.requeueSince(since as string) : this.requeueById(deliveryId);
		const rows = this.getMany(requeued);
		const deliverable = this.#revalidateLegacy(rows);
		if (deliverable.length > 0) {
			this.#store.transaction((tx) => {
				for (const { row, payload } of deliverable) this.#repairPostContext(tx, row, payload.text);
			});
		}
		return {
			requeued: deliverable.map(({ row }) => row.deliveryId),
			payloads: deliverable.map(({ payload }) => ({
				...payload,
				redelivered: true,
				duplicateWarning: true,
			})),
		};
	}
	redeliveries(): ChatMessagePayload[] {
		this.repairSettledPostProjections();
		return this.#redeliveries();
	}
	prune(deliveredOlderThanMs = 7 * 24 * 60 * 60 * 1000, now = Date.now()): number {
		return this.pruneOlderThan(deliveredOlderThanMs, now);
	}
	status() {
		return this.counts();
	}
	#redeliveries(now = Date.now(), ignoreBackoff = false): ChatMessagePayload[] {
		const entries = this.#revalidateLegacy(this.listUndelivered(DELIVERY_FRESHNESS_MS, now, ignoreBackoff));
		if (entries.some(({ row }) => isPostDeliveryId(row.deliveryId))) {
			this.#store.transaction((tx) => {
				for (const { row, payload } of entries) this.#repairPostContext(tx, row, payload.text);
			});
		}
		return entries.map(({ row, payload }) => ({
			...payload,
			redelivered: true,
			...(row.state === "inflight" || row.state === "failed_ambiguous" ? { duplicateWarning: true } : {}),
		}));
	}

	/**
	 * Revalidate persisted payloads against the current silence policy before any
	 * adapter handoff. A legacy row that is now wholly silent is terminally
	 * suppressed instead of replaying or retrying indefinitely; a mixed row keeps
	 * its visible parts and native MEDIA paths.
	 */
	#revalidateLegacy(rows: readonly DeliveryRow[]): RevalidatedDelivery[] {
		const deliverable: RevalidatedDelivery[] = [];
		const silent: DeliveryRow[] = [];
		const rewrites: {
			readonly row: DeliveryRow;
			readonly payloadJson: string;
			readonly preservePostProjection: boolean;
		}[] = [];
		const postProjections: PostProjectionInput[] = [];
		let captures: PostProjectionInput["captures"] | undefined;
		for (const row of rows) {
			let payload = JSON.parse(row.payloadJson) as ChatMessagePayload;
			const previousText = typeof payload.text === "string" ? payload.text : undefined;
			let changed = false;
			const runtime = this.#store.work.workAttemptByDeliveryId(
				row.deliveryId,
				row.turnId,
				typeof payload.text === "string" ? payload.text : undefined,
				row.createdAt,
			);
			if (runtime === null) {
				// A corrupt source runtime cannot prove the hidden report was
				// speakable; fail closed instead of replaying it.
				silent.push(row);
				continue;
			}
			if (runtime && typeof payload.text === "string") {
				const text = reclassifyLegacyWorkReportText(
					payload.text,
					runtime.output,
					runtime.deliveryId === row.deliveryId,
					runtime.terminal?.reasonCode,
				);
				if (text === undefined) {
					silent.push(row);
					continue;
				}
				if (text !== payload.text) {
					payload = { ...payload, text };
					changed = true;
				}
			}
			const revalidated = revalidateLegacyPayload(payload);
			if (revalidated === undefined) {
				silent.push(row);
				continue;
			}
			if (revalidated !== payload) changed = true;
			deliverable.push({ row, payload: revalidated });
			if (!changed) continue;
			const postRow = isPostDeliveryId(row.deliveryId);
			const neverHandedOff = postRow && this.#store.outbox.neverHandedOff(row.deliveryId);
			rewrites.push({
				row,
				payloadJson: JSON.stringify(revalidated),
				preservePostProjection: postRow && !neverHandedOff,
			});
			if (!neverHandedOff) continue;
			captures ??= this.#store.memory.postCaptures();
			postProjections.push(this.#postProjection(row, revalidated, previousText, captures));
		}
		if (silent.length > 0 || rewrites.length > 0) {
			const revokedPosts: string[] = [];
			const suppressedPosts: string[] = [];
			this.#store.transaction((tx) => {
				for (const rewrite of rewrites) {
					const updated = this.#store.outbox.updateRevalidatedPayload(tx, rewrite.row.deliveryId, rewrite.payloadJson);
					if (updated && rewrite.preservePostProjection)
						this.#store.outbox.markPostProjectionPreserved(rewrite.row.deliveryId);
				}
				for (const projection of postProjections) {
					if (this.#store.reconcilePostProjection(tx, projection)) revokedPosts.push(projection.deliveryId);
				}
				for (const row of silent) {
					if (this.#store.suppressSilentDelivery(tx, row.deliveryId).projectionsRevoked)
						suppressedPosts.push(row.deliveryId);
				}
			});
			for (const row of silent) console.info(`gateway delivery suppressed deliveryId=${row.deliveryId} reason=silent`);
			const affectedPosts = [...suppressedPosts, ...revokedPosts];
			if (affectedPosts.length > 0) this.#onPostSuppressed?.(affectedPosts);
		}
		return deliverable;
	}

	/**
	 * One-time repair for cross-post rows whose payload was already sanitized by
	 * an earlier build while their context/capture projections kept the
	 * suppressed prose. Rows with unsanitized text are left alone: undelivered
	 * ones are revalidated by the sweep, and settled ones were really delivered.
	 */
	repairSettledPostProjections(): void {
		if (this.#settledPostProjectionsRepaired) return;
		const projections: PostProjectionInput[] = [];
		let captures: PostProjectionInput["captures"] | undefined;
		for (const row of this.#store.outbox.postRows()) {
			let payload: ChatMessagePayload;
			try {
				payload = JSON.parse(row.payloadJson) as ChatMessagePayload;
			} catch {
				continue;
			}
			if (typeof payload.text !== "string") continue;
			if (this.#store.outbox.postProjectionPreserved(row.deliveryId)) continue;
			const revalidated = revalidateLegacyPayload(payload);
			let projectedPayload: ChatMessagePayload;
			let previousText: string | undefined;
			if (revalidated === payload) {
				// An already-sanitized payload still has handoff provenance when the
				// adapter may have received the pre-sanitization projection.
				if (
					this.#store.outbox.handedOff(row.deliveryId) ||
					(row.state !== "confirmed" && !this.#store.outbox.neverHandedOff(row.deliveryId))
				)
					continue;
				projectedPayload = payload;
				previousText = undefined;
			} else if (row.state === "expired" && this.#store.outbox.neverHandedOff(row.deliveryId)) {
				// Base-expired cross-posts are excluded from stale/undelivered replay
				// selectors; reconcile their context and captures at startup under the
				// current silence policy only when durable state proves they were never
				// handed to an adapter. Confirmed or handed-off posts keep their
				// projections as the uncertain record.
				projectedPayload = revalidated ?? { ...payload, text: "" };
				previousText = payload.text;
			} else {
				continue;
			}
			captures ??= this.#store.memory.postCaptures();
			const projection = this.#postProjection(row, projectedPayload, previousText, captures);
			if (this.#store.postProjectionNeedsRepair(projection)) projections.push(projection);
		}
		if (projections.length > 0) {
			const revoked: string[] = [];
			this.#store.transaction((tx) => {
				for (const projection of projections) {
					if (this.#store.reconcilePostProjection(tx, projection)) revoked.push(projection.deliveryId);
				}
			});
			if (revoked.length > 0) this.#onPostSuppressed?.(revoked);
		}
		this.#settledPostProjectionsRepaired = true;
	}

	#postProjection(
		row: DeliveryRow,
		payload: ChatMessagePayload,
		previousText: string | undefined,
		captures: PostProjectionInput["captures"],
	): PostProjectionInput {
		const sanitize = (text: string) => revalidateLegacyPayload({ ...payload, text })?.text;
		const previousBodies =
			previousText === undefined || previousText === payload.text
				? []
				: [previousText, this.#redactContext(previousText)];
		return {
			deliveryId: row.deliveryId,
			originKey: row.originKey,
			contextBody: this.#redactContext(payload.text),
			captures,
			isStale: (text) => previousBodies.includes(text) || sanitize(text) !== text,
			matchesPost: (text) => text === previousText || sanitize(text) === payload.text,
		};
	}
}
