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

function isRevokedDeliveryReason(reason: string | null | undefined): boolean {
	return isSuppressedDeliveryReason(reason) && reason?.endsWith(SUPPRESSED_DELIVERY_REVOKED_SUFFIX) === true;
}

export interface PostCaptureReconciliation {
	readonly deliveryId: string;
	readonly primaryIntentId: string;
	readonly originKey: string;
	readonly captures: readonly MemoryIntentDbRow[];
	/** Whether a stored projection still carries prose the silence policy suppresses. */
	readonly isStale: (text: string) => boolean;
	/** Whether stale text is this post's own text before its silent parts were removed. */
	readonly matchesPost: (text: string) => boolean;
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
		// Only a uniquely attributable legacy capture can be linked. Multiple
		// matching unlinked captures may belong to distinct source posts with
		// identical text, so leave every ambiguous candidate untouched.
		if (linked.size === 0 && legacyMatches.length === 1) {
			const match = legacyMatches[0]!;
			this.#db
				.prepare("UPDATE memory_intents SET payload_json = ?, updated_at = ? WHERE id = ?")
				.run(
					tx,
					JSON.stringify({ ...match.payload.raw, deliveryId: input.deliveryId }),
					new Date().toISOString(),
					match.row.id,
				);
			linked.add(match.row.id);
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

	/** Every cross-post daily capture. Load once per batch: this scans all captures. */
	postCaptures(): MemoryIntentDbRow[] {
		return this.#db
			.prepare(
				"SELECT id, kind, payload_json, state, attempts, quarantine_reason, created_at, updated_at FROM memory_intents WHERE kind = 'daily_capture' AND instr(payload_json, ?) > 0",
			)
			.all(POST_CAPTURE_USER_PREFIX) as MemoryIntentDbRow[];
	}

	/**
	 * Captures of this delivery that still carry suppressed prose. Unlinked legacy
	 * random-ID captures count only when the delivery has no capture of its own.
	 */
	#staleDeliveryCaptures(input: PostCaptureReconciliation): {
		readonly rows: readonly MemoryIntentDbRow[];
		readonly legacy: boolean;
	} {
		const linked = new Map<string, MemoryIntentDbRow>();
		const primary = this.get(input.primaryIntentId);
		if (primary?.kind === "daily_capture") linked.set(primary.id, primary);
		const legacyMatches: MemoryIntentDbRow[] = [];
		for (const candidate of input.captures) {
			if (candidate.id === input.primaryIntentId) continue;
			const candidatePayload = parseCapturePayload(candidate.payload_json);
			const unlinked = candidatePayload?.deliveryId === undefined;
			if (!unlinked && candidatePayload.deliveryId !== input.deliveryId) continue;
			if (unlinked && !(candidatePayload?.replyText !== undefined && input.isStale(candidatePayload.replyText)))
				continue;
			// The batch snapshot can predate a link made earlier in this transaction.
			const row = this.get(candidate.id);
			const payload = row && parseCapturePayload(row.payload_json);
			if (!row || !payload) continue;
			if (payload.deliveryId === input.deliveryId) {
				linked.set(row.id, row);
				continue;
			}
			// Already owned by another delivery: never steal its capture.
			if (payload.deliveryId !== undefined) continue;
			if (payload.userText === undefined || !payload.userText.startsWith(POST_CAPTURE_USER_PREFIX)) continue;
			if (captureOriginKey(payload.originRefJson) !== input.originKey) continue;
			if (payload.replyText === undefined || !input.matchesPost(payload.replyText)) continue;
			legacyMatches.push(row);
		}
		if (linked.size === 0) {
			// Ambiguous legacy candidates are preserved: destination, author prefix,
			// and reply text do not establish which source post produced this capture.
			return legacyMatches.length === 1 ? { rows: legacyMatches, legacy: true } : { rows: [], legacy: true };
		}
		return {
			rows: [...linked.values()].filter((row) => {
				const replyText = parseCapturePayload(row.payload_json)?.replyText;
				return replyText !== undefined && input.isStale(replyText);
			}),
			legacy: false,
		};
	}

	/** Read-only check used to avoid a write transaction when captures are clean. */
	deliveryCapturesNeedReconciliation(input: PostCaptureReconciliation): boolean {
		return this.#staleDeliveryCaptures(input).rows.some(
			(row) => !(row.state === "quarantined" && isRevokedDeliveryReason(row.quarantine_reason)),
		);
	}

	/**
	 * Revoke this delivery's daily captures that still carry suppressed prose and
	 * leave every other capture alone. Returns true when a capture still needs
	 * corpus revocation.
	 */
	reconcileDeliveryCaptures(tx: WriteTx, input: PostCaptureReconciliation): boolean {
		const { rows, legacy } = this.#staleDeliveryCaptures(input);
		if (legacy && rows.length === 1) {
			const match = rows[0]!;
			this.#db
				.prepare("UPDATE memory_intents SET payload_json = ?, updated_at = ? WHERE id = ?")
				.run(
					tx,
					JSON.stringify({ ...parseCapturePayload(match.payload_json)?.raw, deliveryId: input.deliveryId }),
					new Date().toISOString(),
					match.id,
				);
		}
		let revoked = false;
		for (const row of rows) {
			if (row.state === "quarantined" && isSuppressedDeliveryReason(row.quarantine_reason)) {
				if (!isRevokedDeliveryReason(row.quarantine_reason)) revoked = true;
				continue;
			}
			this.suppressDeliveryCapture(tx, row.id, input.deliveryId);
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

	/**
	 * Captures revoked with their suppressed cross-post. Their corpus entries must not
	 * enter prompts while the asynchronous purge is pending. A capture quarantined for
	 * another reason, such as a failed commit, is still valid memory.
	 */
	suppressedCaptureIntentIds(): ReadonlySet<string> {
		const rows = this.#db
			.prepare("SELECT id FROM memory_intents WHERE state = 'quarantined' AND substr(quarantine_reason, 1, ?) = ?")
			.all(SUPPRESSED_DELIVERY_REASON_PREFIX.length, SUPPRESSED_DELIVERY_REASON_PREFIX) as Array<{
			readonly id: string;
		}>;
		return new Set(rows.map((row) => row.id));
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
