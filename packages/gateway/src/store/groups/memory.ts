import { originKey, validateOriginRef } from "@gajae-gateway/protocol";
import type { GroupDb, StoreCore } from "../core";
import type { WriteTx } from "../tx";

export interface MemoryIntentDbRow {
	readonly id: string;
	readonly kind: string;
	readonly payload_json: string;
	readonly state: "queued" | "written" | "committed" | "receipted" | "quarantined";
	readonly attempts: number;
	readonly quarantine_reason: string | null;
	readonly created_at: string;
	readonly updated_at: string;
}

/** A suppressed cross-post capture is permanently revoked; its quarantine reason marks the link. */
export const SUPPRESSED_DELIVERY_REASON_PREFIX = "delivery_suppressed:";
const SUPPRESSED_DELIVERY_REVOKED_SUFFIX = ":revoked";
const POST_CAPTURE_USER_PREFIX = "(posted here from ";

export function isSuppressedDeliveryReason(reason: string | null | undefined): boolean {
	return reason !== null && reason !== undefined && reason.startsWith(SUPPRESSED_DELIVERY_REASON_PREFIX);
}

interface CapturePayload {
	readonly raw: Record<string, unknown>;
	readonly originRefJson?: string;
	readonly userText?: string;
	readonly replyText?: string;
	readonly deliveryId?: string;
}

function parseCapturePayload(json: string): CapturePayload | undefined {
	try {
		const raw: unknown = JSON.parse(json);
		if (typeof raw !== "object" || raw === null || Array.isArray(raw)) return undefined;
		const record = raw as Record<string, unknown>;
		return {
			raw: record,
			originRefJson: typeof record.originRefJson === "string" ? record.originRefJson : undefined,
			userText: typeof record.userText === "string" ? record.userText : undefined,
			replyText: typeof record.replyText === "string" ? record.replyText : undefined,
			deliveryId: typeof record.deliveryId === "string" ? record.deliveryId : undefined,
		};
	} catch {
		return undefined;
	}
}

function captureOriginKey(originRefJson: string | undefined): string | undefined {
	if (originRefJson === undefined) return undefined;
	try {
		return originKey(validateOriginRef(JSON.parse(originRefJson) as never));
	} catch {
		return undefined;
	}
}

/** Persistence for durable memory-closure intents. */
export class MemoryGroup {
	readonly #db: GroupDb;

	constructor(core: StoreCore) {
		this.#db = core.groupDb("memory");
	}

	intentCounts(): Array<{ state: string; n: number }> {
		return this.#db.prepare("SELECT state, COUNT(*) AS n FROM memory_intents GROUP BY state").all() as Array<{
			state: string;
			n: number;
		}>;
	}

	/**
	 * Permanently revoke a cross-post's linked daily capture before it can enter
	 * prompts or memory. Quarantining stops queued/written processing; the
	 * memory closure also purges any capture already written to the corpus.
	 */
	suppressDeliveryCapture(tx: WriteTx, intentId: string, deliveryId: string): boolean {
		const row = this.get(intentId);
		if (!row || row.kind !== "daily_capture") return false;
		this.#db
			.prepare("UPDATE memory_intents SET state = 'quarantined', quarantine_reason = ?, updated_at = ? WHERE id = ?")
			.run(tx, `${SUPPRESSED_DELIVERY_REASON_PREFIX}${deliveryId}`, new Date().toISOString(), intentId);
		return true;
	}

	/**
	 * Resolve every daily capture linked to a cross-post delivery. New posts
	 * persist their delivery id in the capture payload, while base-era summon
	 * mirrors (gw-sm-) created a random-UUID capture with no delivery id. Recover
	 * that link from the persisted delivery text/origin when exactly one unlinked
	 * post capture matches, and backfill the delivery id into its payload.
	 */
	#deliveryCaptureIds(
		tx: WriteTx,
		input: {
			readonly deliveryId: string;
			readonly primaryIntentId: string;
			readonly originKey: string;
			readonly text: string | undefined;
		},
	): string[] {
		const linked = new Set<string>();
		const primary = this.get(input.primaryIntentId);
		if (primary?.kind === "daily_capture") linked.add(primary.id);
		const legacyMatches: Array<{ readonly row: MemoryIntentDbRow; readonly payload: CapturePayload }> = [];
		for (const row of this.#deliveryCaptureCandidates(input.deliveryId, input.text)) {
			if (row.id === input.primaryIntentId) continue;
			const payload = parseCapturePayload(row.payload_json);
			if (!payload) continue;
			if (payload.deliveryId === input.deliveryId) {
				linked.add(row.id);
				continue;
			}
			// Already owned by another delivery: never steal its capture.
			if (payload.deliveryId !== undefined) continue;
			if (input.text === undefined || payload.replyText !== input.text) continue;
			if (payload.userText === undefined || !payload.userText.startsWith(POST_CAPTURE_USER_PREFIX)) continue;
			if (captureOriginKey(payload.originRefJson) !== input.originKey) continue;
			legacyMatches.push({ row, payload });
		}
		// A delivery with its own capture must not claim an identical one from another post.
		if (linked.size === 0 && legacyMatches.length > 0) {
			if (legacyMatches.length === 1) {
				const match = legacyMatches[0]!;
				this.#db
					.prepare("UPDATE memory_intents SET payload_json = ?, updated_at = ? WHERE id = ?")
					.run(
						tx,
						JSON.stringify({ ...match.payload.raw, deliveryId: input.deliveryId }),
						new Date().toISOString(),
						match.row.id,
					);
			}
			for (const match of legacyMatches) linked.add(match.row.id);
		}
		return [...linked];
	}

	/**
	 * Quarantine every daily capture linked to a suppressed cross-post delivery.
	 */
	suppressDeliveryCaptures(
		tx: WriteTx,
		input: {
			readonly deliveryId: string;
			readonly primaryIntentId: string;
			readonly originKey: string;
			readonly text: string | undefined;
		},
	): string[] {
		const linked = this.#deliveryCaptureIds(tx, input);
		for (const id of linked) this.suppressDeliveryCapture(tx, id, input.deliveryId);
		return linked;
	}

	/**
	 * Match daily captures linked to a cross-post delivery, including legacy
	 * random-ID captures matched by persisted text or re-sanitizing their reply.
	 */
	#deliveryCaptureMatches(input: {
		readonly deliveryId: string;
		readonly primaryIntentId: string;
		readonly originKey: string;
		readonly texts: readonly (string | undefined)[];
		readonly sanitizedText: string;
		readonly matchesSanitized?: (replyText: string) => boolean;
	}): { readonly linked: Set<string>; readonly legacyMatches: MemoryIntentDbRow[] } {
		const linked = new Set<string>();
		const primary = this.get(input.primaryIntentId);
		if (primary?.kind === "daily_capture") linked.add(primary.id);
		const candidates = new Map<string, MemoryIntentDbRow>();
		if (input.matchesSanitized) {
			// A redacted or already-clean context can hide the raw pre-sanitized
			// prose, so inspect post-era daily captures for a sanitized match.
			const all = this.#db
				.prepare(
					"SELECT id, kind, payload_json, state, attempts, quarantine_reason, created_at, updated_at FROM memory_intents WHERE kind = 'daily_capture' AND instr(payload_json, ?) > 0",
				)
				.all(POST_CAPTURE_USER_PREFIX) as MemoryIntentDbRow[];
			for (const row of all) candidates.set(row.id, row);
		} else {
			for (const row of this.#deliveryCaptureCandidates(input.deliveryId, undefined)) candidates.set(row.id, row);
			for (const text of input.texts) {
				if (typeof text !== "string" || text.length === 0) continue;
				for (const row of this.#deliveryCaptureCandidates(input.deliveryId, text)) candidates.set(row.id, row);
			}
		}
		const legacyMatches: MemoryIntentDbRow[] = [];
		for (const row of candidates.values()) {
			if (row.id === input.primaryIntentId) continue;
			const payload = parseCapturePayload(row.payload_json);
			if (!payload) continue;
			if (payload.deliveryId === input.deliveryId) {
				linked.add(row.id);
				continue;
			}
			// Already owned by another delivery: never steal its capture.
			if (payload.deliveryId !== undefined) continue;
			if (payload.userText === undefined || !payload.userText.startsWith(POST_CAPTURE_USER_PREFIX)) continue;
			if (captureOriginKey(payload.originRefJson) !== input.originKey) continue;
			const replyText = payload.replyText;
			if (replyText === undefined || replyText === input.sanitizedText) continue;
			const exact = input.texts.some((text) => text !== undefined && text === replyText);
			const sanitizedMatch = input.matchesSanitized?.(replyText) === true;
			if (!exact && !sanitizedMatch) continue;
			legacyMatches.push(row);
		}
		return { linked, legacyMatches };
	}

	#matchedCaptureIds(input: {
		readonly deliveryId: string;
		readonly primaryIntentId: string;
		readonly originKey: string;
		readonly texts: readonly (string | undefined)[];
		readonly sanitizedText: string;
		readonly matchesSanitized?: (replyText: string) => boolean;
	}): Set<string> {
		const { linked, legacyMatches } = this.#deliveryCaptureMatches(input);
		// A delivery with its own capture must not claim an identical one from another post.
		if (linked.size === 0) for (const match of legacyMatches) linked.add(match.id);
		return linked;
	}

	/** Read-only check used to avoid a write transaction when projections are clean. */
	deliveryCapturesNeedReconciliation(input: {
		readonly deliveryId: string;
		readonly primaryIntentId: string;
		readonly originKey: string;
		readonly texts: readonly (string | undefined)[];
		readonly sanitizedText: string;
		readonly matchesSanitized?: (replyText: string) => boolean;
	}): boolean {
		for (const id of this.#matchedCaptureIds(input)) {
			const row = this.get(id);
			if (!row || row.kind !== "daily_capture") continue;
			const payload = parseCapturePayload(row.payload_json);
			if (payload?.replyText === input.sanitizedText) continue;
			if (row.state === "quarantined") {
				if (
					!isSuppressedDeliveryReason(row.quarantine_reason) ||
					!row.quarantine_reason?.endsWith(SUPPRESSED_DELIVERY_REVOKED_SUFFIX)
				)
					return true;
				continue;
			}
			return true;
		}
		return false;
	}

	/**
	 * Revoke linked daily captures that still carry pre-sanitized cross-post
	 * text while leaving captures already matching the sanitized payload alone.
	 * Legacy random-ID captures are matched by any persisted candidate text or,
	 * when a redacted/clean context hides the original prose, by re-sanitizing
	 * the capture's reply text. Returns true when a capture still needs corpus
	 * revocation.
	 */
	reconcileDeliveryCaptures(
		tx: WriteTx,
		input: {
			readonly deliveryId: string;
			readonly primaryIntentId: string;
			readonly originKey: string;
			readonly texts: readonly (string | undefined)[];
			readonly sanitizedText: string;
			readonly matchesSanitized?: (replyText: string) => boolean;
		},
	): boolean {
		const { linked, legacyMatches } = this.#deliveryCaptureMatches(input);
		if (linked.size === 0 && legacyMatches.length === 1) {
			const match = legacyMatches[0]!;
			const payload = parseCapturePayload(match.payload_json);
			if (payload) {
				this.#db
					.prepare("UPDATE memory_intents SET payload_json = ?, updated_at = ? WHERE id = ?")
					.run(
						tx,
						JSON.stringify({ ...payload.raw, deliveryId: input.deliveryId }),
						new Date().toISOString(),
						match.id,
					);
			}
		}
		if (linked.size === 0) for (const match of legacyMatches) linked.add(match.id);
		let revoked = false;
		for (const id of linked) {
			const row = this.get(id);
			if (!row || row.kind !== "daily_capture") continue;
			const payload = parseCapturePayload(row.payload_json);
			if (payload?.replyText === input.sanitizedText) continue;
			if (row.state === "quarantined" && isSuppressedDeliveryReason(row.quarantine_reason)) {
				if (!row.quarantine_reason?.endsWith(SUPPRESSED_DELIVERY_REVOKED_SUFFIX)) revoked = true;
				continue;
			}
			this.suppressDeliveryCapture(tx, id, input.deliveryId);
			revoked = true;
		}
		return revoked;
	}

	#deliveryCaptureCandidates(deliveryId: string, text: string | undefined): MemoryIntentDbRow[] {
		const select =
			"SELECT id, kind, payload_json, state, attempts, quarantine_reason, created_at, updated_at FROM memory_intents";
		const encodedDeliveryId = JSON.stringify(deliveryId);
		if (text === undefined || text.length === 0) {
			return this.#db
				.prepare(`${select} WHERE kind = 'daily_capture' AND instr(payload_json, ?) > 0`)
				.all(encodedDeliveryId) as MemoryIntentDbRow[];
		}
		return this.#db
			.prepare(`${select} WHERE kind = 'daily_capture' AND (instr(payload_json, ?) > 0 OR instr(payload_json, ?) > 0)`)
			.all(encodedDeliveryId, JSON.stringify(text)) as MemoryIntentDbRow[];
	}

	/** Revoked captures whose corpus entry may still exist (not yet purged/revoked). */
	suppressedDeliveryIntents(): MemoryIntentDbRow[] {
		return this.#db
			.prepare(
				`SELECT id, kind, payload_json, state, attempts, quarantine_reason, created_at, updated_at
				 FROM memory_intents
				 WHERE state = 'quarantined'
				   AND substr(quarantine_reason, 1, ?) = ?
				   AND quarantine_reason NOT LIKE ?
				 ORDER BY rowid`,
			)
			.all(
				SUPPRESSED_DELIVERY_REASON_PREFIX.length,
				SUPPRESSED_DELIVERY_REASON_PREFIX,
				`%${SUPPRESSED_DELIVERY_REVOKED_SUFFIX}`,
			) as MemoryIntentDbRow[];
	}

	/** Mark a revoked capture's corpus cleanup complete while keeping it permanently quarantined. */
	markSuppressedDeliveryRevoked(tx: WriteTx, id: string): void {
		this.#db
			.prepare(
				"UPDATE memory_intents SET quarantine_reason = quarantine_reason || ?, updated_at = ? WHERE id = ? AND state = 'quarantined' AND substr(quarantine_reason, 1, ?) = ? AND quarantine_reason NOT LIKE ?",
			)
			.run(
				tx,
				SUPPRESSED_DELIVERY_REVOKED_SUFFIX,
				new Date().toISOString(),
				id,
				SUPPRESSED_DELIVERY_REASON_PREFIX.length,
				SUPPRESSED_DELIVERY_REASON_PREFIX,
				`%${SUPPRESSED_DELIVERY_REVOKED_SUFFIX}`,
			);
	}

	createIntent(tx: WriteTx, row: { id: string; kind: string; payloadJson: string }): void {
		const now = new Date().toISOString();
		this.#db
			.prepare(
				"INSERT INTO memory_intents (id, kind, payload_json, state, created_at, updated_at) VALUES (?, ?, ?, 'queued', ?, ?)",
			)
			.run(tx, row.id, row.kind, row.payloadJson, now, now);
	}

	/** Insertion-order view preserves admission order within the same millisecond. */
	rowsByRowid(): MemoryIntentDbRow[] {
		return this.#db
			.prepare(
				"SELECT id, kind, payload_json, state, attempts, quarantine_reason, created_at, updated_at FROM memory_intents ORDER BY rowid",
			)
			.all() as MemoryIntentDbRow[];
	}

	beginAttempt(tx: WriteTx, id: string): void {
		this.#db
			.prepare("UPDATE memory_intents SET attempts = attempts + 1, updated_at = ? WHERE id = ?")
			.run(tx, new Date().toISOString(), id);
	}

	quarantine(tx: WriteTx, id: string, reason: string): void {
		if (!reason.trim()) throw new Error("memory intent quarantine reason is required");
		this.#db
			.prepare(
				"UPDATE memory_intents SET state = 'quarantined', quarantine_reason = COALESCE(quarantine_reason, ?), updated_at = ? WHERE id = ?",
			)
			.run(tx, reason, new Date().toISOString(), id);
	}

	update(tx: WriteTx, id: string, state: MemoryIntentDbRow["state"]): void {
		this.#db
			.prepare("UPDATE memory_intents SET state = ?, updated_at = ? WHERE id = ?")
			.run(tx, state, new Date().toISOString(), id);
	}

	/** Reset a quarantined intent for one more closure attempt, clearing the prior reason. */
	requeue(tx: WriteTx, id: string, state: "queued" | "written" | "committed"): void {
		this.#db
			.prepare(
				"UPDATE memory_intents SET state = ?, quarantine_reason = NULL, updated_at = ? WHERE id = ? AND state = 'quarantined'",
			)
			.run(tx, state, new Date().toISOString(), id);
	}

	/**
	 * Count a redrive that failed before requeueing, leaving the row quarantined.
	 * `attempts` and `updated_at` drive the exponential retry delay, so a persistent
	 * preflight fault (Git lock, timeout, unreadable corpus) backs off instead of
	 * being retried on every eligible sweep. The state and prior reason stay intact.
	 */
	recordRedriveFailure(tx: WriteTx, id: string): void {
		this.#db
			.prepare(
				"UPDATE memory_intents SET attempts = attempts + 1, updated_at = ? WHERE id = ? AND state = 'quarantined'",
			)
			.run(tx, new Date().toISOString(), id);
	}

	rows(): MemoryIntentDbRow[] {
		return this.#db
			.prepare(
				"SELECT id, kind, payload_json, state, attempts, quarantine_reason, created_at, updated_at FROM memory_intents ORDER BY created_at, id",
			)
			.all() as MemoryIntentDbRow[];
	}

	/** Every row not yet receipted, in admission order; recovery does not need receipted history. */
	openRows(): MemoryIntentDbRow[] {
		return this.#db
			.prepare(
				"SELECT id, kind, payload_json, state, attempts, quarantine_reason, created_at, updated_at FROM memory_intents WHERE state <> 'receipted' ORDER BY created_at, id",
			)
			.all() as MemoryIntentDbRow[];
	}

	quarantinedRows(): MemoryIntentDbRow[] {
		return this.#db
			.prepare(
				"SELECT id, kind, payload_json, state, attempts, quarantine_reason, created_at, updated_at FROM memory_intents WHERE state = 'quarantined' ORDER BY created_at, id",
			)
			.all() as MemoryIntentDbRow[];
	}

	get(id: string): MemoryIntentDbRow | undefined {
		return (
			(this.#db
				.prepare(
					"SELECT id, kind, payload_json, state, attempts, quarantine_reason, created_at, updated_at FROM memory_intents WHERE id = ?",
				)
				.get(id) as MemoryIntentDbRow | null) ?? undefined
		);
	}

	/** Deterministic id probe plus legacy payload scan for pre-deterministic ids. */
	coversEvent(eventId: string): boolean {
		if (this.get(`monitor-event-intent:${eventId}`)) return true;
		return (
			this.#db
				.prepare(
					"SELECT 1 AS one FROM memory_intents WHERE kind = 'monitor-event' AND instr(payload_json, ?) > 0 LIMIT 1",
				)
				.get(eventId) !== null
		);
	}
}
