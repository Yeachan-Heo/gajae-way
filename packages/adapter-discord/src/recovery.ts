import { Buffer } from "node:buffer";
import { randomUUID } from "node:crypto";
import { open, readFile, rename, unlink } from "node:fs/promises";
import { dirname, join } from "node:path";
import { parseOriginKey } from "@gajae-gateway/protocol";
import { adapterHome } from "./config";
import { ensureDurableDirectory, IMAGE_REPLAY_RETENTION_MS, syncDirectory } from "./image-outbox";
import type { DiscordInboundMessage } from "./main";

/**
 * Restart/reconnect recovery for Discord (issue #33): messages the adapter missed while
 * offline are replayed through the same decideInbound -> chat.send path as live events.
 *
 * Exactly-once rests on two durable layers that already existed: the gateway's
 * inbound_messages/conversation_context tables dedupe on the platform message id, and this
 * module's per-conversation recovery watermark keeps the refetch window tight.
 *
 * The watermark is *recovery* progress only: it records the highest id a recovery pass
 * actually walked past (delivered, known-duplicate, or deliberately skipped). Live sends
 * never write it, because a live message is no proof that the older messages behind it were
 * ever seen — advancing on live traffic is exactly how issue #33 recurs after a partial
 * backfill.
 */

/**
 * How a failed recovery send is classified. Only `terminal-message` may ever be discarded,
 * and only with per-payload evidence (this message's own content/size) plus proof that the
 * failure is NOT uniform across messages: `retryable` and `write-path-unknown` leave the gap
 * intact so nothing is lost when the gateway write path might be degraded or contract-broken.
 */
export type RecoveryFailureClass = "retryable" | "terminal-message" | "write-path-unknown";

/** Durable record of a message recovery gave up on. Persisted next to the cursors. */
export interface RecoveryDeadLetter {
	readonly messageId: string;
	readonly conversationId: string;
	readonly classification: RecoveryFailureClass;
	readonly attempts: number;
	/** ISO-8601 timestamp of the discard. */
	readonly at: string;
	readonly summary: string;
}

/**
 * Per-conversation discard aggregate. Survives dead-letter eviction, so a mass-discard event
 * stays auditable even after the bounded record list has rolled over.
 */
export interface RecoveryDeadLetterDigest {
	readonly conversationId: string;
	readonly classification: RecoveryFailureClass;
	readonly count: number;
	readonly firstMessageId: string;
	readonly lastMessageId: string;
	readonly firstAt: string;
	readonly lastAt: string;
}

/** A parked watermark plus the insertion sequence its retention bound sorts on. */
export interface QuarantinedWatermark {
	readonly watermark: string;
	readonly seq: number;
}

/** Cross-pass attempt accounting for one missed message id. */
export interface RecoveryAttemptRecord {
	readonly conversationId: string;
	/** Failed send attempts across every pass. */
	readonly attempts: number;
	/** Subset of `attempts` classified `terminal-message`; only these can reach discard. */
	readonly terminalAttempts: number;
	/** Epoch ms of the first failure; absent on records written before it was tracked. */
	readonly firstAt?: number;
	readonly seq: number;
	readonly summary: string;
}

/** A DM conversation observed live and eligible for bounded restart recovery. */
export interface KnownDmConversation {
	readonly lastSeenAt: string;
	readonly seq: number;
}

/** One durably acknowledged message id, retaining the origin that accepted it when known. */
export interface RecoveryAcknowledgedEntry {
	readonly seq: number;
	/**
	 * Gateway origin key the acknowledged chat.send was sent under. Legacy records
	 * persisted by older adapters carry no origin and must be reconciled with the
	 * gateway before a thread root barrier treats them as thread-origin acceptance.
	 */
	readonly originKey?: string;
	/** The gateway explicitly declined this id; recovery must preserve that disposition. */
	readonly declined?: boolean;
	/**
	 * The declined id must rebuild its context row: it survived a gateway database
	 * restore, or a base-era ACK was classified from pre-receipt legacy context evidence.
	 */
	readonly contextRepair?: boolean;
	/**
	 * Accepted image source identity captured with the acknowledgement. Only a
	 * matching identity proves the currently observed attachment bytes were what
	 * the gateway accepted; a legacy ID/origin-only ACK carries no such evidence.
	 */
	readonly sourceIdentity?: string;
	/** Message text captured with sourceIdentity. */
	readonly sourceText?: string;
	/**
	 * An accepted ACK survived a gateway database restore. Its source evidence must
	 * be matched against the recovered message before replay or refusal; a legacy
	 * source-less ACK can never be treated as replayable image evidence.
	 */
	readonly restoredUnverified?: boolean;
	/**
	 * A legacy ACK whose disposition could not be established against the restored
	 * gateway. It is neither accepted nor declined: later recovery must not promote
	 * it or complete it as context-only until the disposition is resolved.
	 */
	readonly legacyUnresolved?: boolean;
	/**
	 * An accepted source-less image ACK whose completion tombstone could not be
	 * stored because the completed-row budget was full. The durable acknowledgement
	 * is the unknown-payload replay fence: it is never replayable image evidence and
	 * is preserved across cap eviction and restores.
	 */
	readonly payloadUnknown?: boolean;
}

export interface RecoveryCursorState {
	/** Highest message id a recovery pass walked past, per recoverable conversation. */
	readonly recoveredThrough: Readonly<Record<string, string>>;
	/**
	 * Watermarks for conversations recovery does not currently iterate: channels removed
	 * from config, plus thread/DM ids that never get backfill. Kept (not deleted) so a
	 * channel re-added to config resumes instead of replaying the bootstrap window, and
	 * bounded to RECOVERY_QUARANTINE_CAP entries, lowest `seq` (oldest) pruned first.
	 */
	readonly quarantined: Readonly<Record<string, QuarantinedWatermark>>;
	/** DMs cannot be enumerated from Discord, so live inbound records a bounded recovery set. */
	readonly knownDms: Readonly<Record<string, KnownDmConversation>>;
	/**
	 * Cross-pass per-message attempt ledger, so a message that alternates terminal and
	 * transient failures still reaches its discard threshold instead of blocking its
	 * channel forever. Bounded by RECOVERY_ATTEMPT_LEDGER_CAP, lowest `seq` pruned first.
	 */
	readonly attempts: Readonly<Record<string, RecoveryAttemptRecord>>;
	/**
	 * Message ids the gateway acknowledged live or during a recovery attempt, with their
	 * insertion sequence and accepted origin when known. Persisted separately from
	 * recoveredThrough so a restart can skip duplicate image preparation without claiming
	 * recovery progress it never made.
	 * Bounded by RECOVERY_ACKNOWLEDGED_CAP, lowest `seq` pruned first; declined
	 * dispositions are instead retained for the replay horizon and never evicted by cap.
	 */
	readonly acknowledged: Readonly<Record<string, RecoveryAcknowledgedEntry>>;
	/** Bounded discard log, oldest pruned first (RECOVERY_DEAD_LETTER_CAP). */
	readonly deadLetters: readonly RecoveryDeadLetter[];
	/** Per-conversation discard aggregates; never evicted. */
	readonly deadLetterDigest: Readonly<Record<string, RecoveryDeadLetterDigest>>;
	/** Monotonic allocator for the `seq` fields above. */
	readonly sequence: number;
	/** Inode of the gateway database seen at the last cursor write; detects operator restore. */
	readonly gatewayDbIdentity?: string;
	/** Parents whose as-yet undiscovered threads need the full replay lookback. */
	readonly restoredThreadParents?: readonly string[];
	/** Gateway-declined DM targets that still need a context-only history repair pass. */
	readonly restoredContextDms?: readonly string[];
	/** Gateway-declined guild channels that still need a context-only history repair pass. */
	readonly restoredContextGuildChannels?: readonly string[];
}

export type RecoveryGateResult = "acked" | "declined" | "duplicate" | "unavailable";

const EMPTY_STATE: RecoveryCursorState = {
	recoveredThrough: {},
	quarantined: {},
	knownDms: {},
	attempts: {},
	acknowledged: {},
	deadLetters: [],
	deadLetterDigest: {},
	sequence: 0,
};

export function recoveryCursorPath(home: string = adapterHome()): string {
	return join(home, "adapters", "discord", "recovery-cursor.json");
}

/** Snowflake-keyed in-flight/acked gate shared by the live and recovery send paths. */
export class RecoveryGate {
	readonly #pending = new Map<string, Promise<RecoveryGateResult>>();
	// An outbox completion write may fail after acknowledgement. Retain the
	// disposition so retrying the write cannot charge a decline to the quota.
	readonly #acked = new Map<string, "acked" | "declined">();
	#generation = 0;

	constructor(readonly limit = 10_000) {
		if (!Number.isSafeInteger(limit) || limit < 1) throw new Error("recovery gate limit must be a positive integer");
	}

	/**
	 * Joins an in-flight attempt for this id when one exists (live and recovery converge on
	 * one send), otherwise runs `attempt`. Only an acked attempt marks the id; a rejected
	 * send leaves it unmarked so a later recovery retries instead of trusting a poisoned
	 * LRU entry.
	 */
	join(messageId: string, attempt: () => Promise<RecoveryGateResult>): Promise<RecoveryGateResult> {
		const pending = this.#pending.get(messageId);
		if (pending) return pending;
		const cached = this.#acked.get(messageId);
		if (cached) return Promise.resolve(cached === "declined" ? cached : "duplicate");
		const generation = this.#generation;
		const attemptPromise = Promise.resolve()
			.then(attempt)
			.then(
				(verdict) => {
					this.#pending.delete(messageId);
					if (verdict === "acked" || verdict === "declined") {
						if (generation !== this.#generation) return "unavailable";
						this.#acked.set(messageId, verdict);
						this.forgetBeyond(this.limit);
					}
					return verdict;
				},
				(error: unknown) => {
					this.#pending.delete(messageId);
					throw error;
				},
			);
		this.#pending.set(messageId, attemptPromise);
		return attemptPromise;
	}

	/** True when the gateway already acknowledged this id in this process. */
	acked(messageId: string): boolean {
		return this.#acked.has(messageId);
	}

	/** Forget process-local acknowledgements after the gateway database is replaced. */
	resetAcknowledged(): void {
		this.#acked.clear();
		this.#generation++;
	}

	/** The in-flight attempt for this id, or undefined; lets callers join before extra work. */
	pending(messageId: string): Promise<RecoveryGateResult> | undefined {
		return this.#pending.get(messageId);
	}

	/** Bounded memory: forget acked ids beyond the limit (least-recently added first). */
	forgetBeyond(limit: number): void {
		while (this.#acked.size > limit) this.#acked.delete(this.#acked.keys().next().value as string);
	}
}

export async function loadRecoveryCursors(path: string): Promise<RecoveryCursorState> {
	let raw: unknown;
	try {
		raw = JSON.parse(await readFile(path, "utf8"));
	} catch (error) {
		if ((error as { code?: unknown }).code === "ENOENT") {
			// Missing cursor = first run for this install; bootstrap lookback bounds the gap.
			return EMPTY_STATE;
		}
		if (error instanceof SyntaxError) return EMPTY_STATE;
		throw error;
	}
	if (typeof raw !== "object" || raw === null || Array.isArray(raw)) return EMPTY_STATE;
	const record = raw as Record<string, unknown>;
	const quarantined = readQuarantined(record.quarantined);
	const knownDms = readKnownDms(record.knownDms);
	const attempts = readAttempts(record.attempts);
	const acknowledged = readAcknowledged(record.acknowledged);
	const seqs = [
		...Object.values(quarantined).map((entry) => entry.seq),
		...Object.values(knownDms).map((entry) => entry.seq),
		...Object.values(attempts).map((entry) => entry.seq),
		...Object.values(acknowledged).map((entry) => entry.seq),
	];
	const stored = typeof record.sequence === "number" && Number.isSafeInteger(record.sequence) ? record.sequence : 0;
	return {
		recoveredThrough: readWatermarks(record.recoveredThrough),
		quarantined,
		knownDms,
		attempts,
		acknowledged,
		deadLetters: readDeadLetters(record.deadLetters),
		deadLetterDigest: readDigest(record.deadLetterDigest),
		// Never hand back a sequence below anything already stored, or fresh entries would
		// collide with old ones and the retention order would be wrong after a restart.
		sequence: Math.max(stored, ...seqs, 0),
		...(typeof record.gatewayDbIdentity === "string" ? { gatewayDbIdentity: record.gatewayDbIdentity } : {}),
		...(Array.isArray(record.restoredThreadParents)
			? { restoredThreadParents: record.restoredThreadParents.filter((id): id is string => typeof id === "string") }
			: {}),
		...(Array.isArray(record.restoredContextDms)
			? { restoredContextDms: record.restoredContextDms.filter((id): id is string => typeof id === "string") }
			: {}),
		...(Array.isArray(record.restoredContextGuildChannels)
			? {
					restoredContextGuildChannels: record.restoredContextGuildChannels.filter(
						(id): id is string => typeof id === "string",
					),
				}
			: {}),
	};
}

function readWatermarks(entries: unknown): Record<string, string> {
	const watermarks: Record<string, string> = {};
	if (typeof entries === "object" && entries !== null && !Array.isArray(entries)) {
		for (const [id, value] of Object.entries(entries)) {
			if (typeof value === "string" && /^\d+$/.test(value)) watermarks[id] = value;
		}
	}
	return watermarks;
}

function readQuarantined(entries: unknown): Record<string, QuarantinedWatermark> {
	const parked: Record<string, QuarantinedWatermark> = {};
	if (typeof entries === "object" && entries !== null && !Array.isArray(entries)) {
		for (const [id, value] of Object.entries(entries)) {
			if (typeof value !== "object" || value === null) continue;
			const entry = value as Record<string, unknown>;
			if (typeof entry.watermark !== "string" || !/^\d+$/.test(entry.watermark)) continue;
			parked[id] = {
				watermark: entry.watermark,
				seq: typeof entry.seq === "number" && Number.isSafeInteger(entry.seq) ? entry.seq : 0,
			};
		}
	}
	return parked;
}

function readKnownDms(entries: unknown): Record<string, KnownDmConversation> {
	const known: Record<string, KnownDmConversation> = {};
	if (typeof entries === "object" && entries !== null && !Array.isArray(entries)) {
		for (const [id, value] of Object.entries(entries)) {
			if (typeof value !== "object" || value === null) continue;
			const entry = value as Record<string, unknown>;
			if (typeof entry.lastSeenAt !== "string" || !Number.isFinite(Date.parse(entry.lastSeenAt))) continue;
			known[id] = {
				lastSeenAt: entry.lastSeenAt,
				seq: typeof entry.seq === "number" && Number.isSafeInteger(entry.seq) ? entry.seq : 0,
			};
		}
	}
	return known;
}

/** Prunes expired and oldest known DMs without observing a new conversation. */
export function pruneKnownDms(
	state: RecoveryCursorState,
	nowMs: number,
	cap = RECOVERY_KNOWN_DM_CAP,
	ttlMs = RECOVERY_KNOWN_DM_TTL_MS,
): RecoveryCursorState {
	const cutoff = nowMs - ttlMs;
	const retained = Object.entries(state.knownDms)
		.filter(([, entry]) => Date.parse(entry.lastSeenAt) >= cutoff)
		.sort((a, b) => b[1].seq - a[1].seq)
		.slice(0, cap);
	const knownDms = Object.fromEntries(retained);
	if (Object.keys(knownDms).length === Object.keys(state.knownDms).length) return state;
	return { ...state, knownDms };
}

/** Records a live DM and prunes stale/oldest entries so Discord's non-enumerable DM set stays bounded. */
export function rememberKnownDm(
	state: RecoveryCursorState,
	conversationId: string,
	nowMs: number,
	cap = RECOVERY_KNOWN_DM_CAP,
	ttlMs = RECOVERY_KNOWN_DM_TTL_MS,
): RecoveryCursorState {
	const sequence = state.sequence + 1;
	return pruneKnownDms(
		{
			...state,
			knownDms: {
				...state.knownDms,
				[conversationId]: { lastSeenAt: new Date(nowMs).toISOString(), seq: sequence },
			},
			sequence,
		},
		nowMs,
		cap,
		ttlMs,
	);
}

function readAcknowledged(entries: unknown): Record<string, RecoveryAcknowledgedEntry> {
	const acknowledged: Record<string, RecoveryAcknowledgedEntry> = {};
	if (typeof entries === "object" && entries !== null && !Array.isArray(entries)) {
		for (const [id, value] of Object.entries(entries)) {
			// Legacy cursor files stored only the insertion sequence; no origin was recorded.
			if (typeof value === "number" && Number.isSafeInteger(value) && value >= 0) {
				acknowledged[id] = { seq: value };
				continue;
			}
			if (typeof value !== "object" || value === null || Array.isArray(value)) continue;
			const entry = value as Record<string, unknown>;
			if (typeof entry.seq !== "number" || !Number.isSafeInteger(entry.seq) || entry.seq < 0) continue;
			const originKey = typeof entry.originKey === "string" && entry.originKey ? entry.originKey : undefined;
			const sourceIdentity = typeof entry.sourceIdentity === "string" ? entry.sourceIdentity : undefined;
			const sourceText = typeof entry.sourceText === "string" ? entry.sourceText : undefined;
			acknowledged[id] = {
				seq: entry.seq,
				...(originKey ? { originKey } : {}),
				...(entry.declined === true ? { declined: true } : {}),
				...(entry.contextRepair === true ? { contextRepair: true } : {}),
				...(entry.legacyUnresolved === true ? { legacyUnresolved: true } : {}),
				...(entry.restoredUnverified === true ? { restoredUnverified: true } : {}),
				...(entry.payloadUnknown === true ? { payloadUnknown: true } : {}),
				...(sourceIdentity !== undefined ? { sourceIdentity } : {}),
				...(sourceText !== undefined ? { sourceText } : {}),
			};
		}
	}
	return acknowledged;
}

/** Discord snowflake creation time in epoch milliseconds; undefined for a malformed id. */
function snowflakeMessageTimestamp(messageId: string): number | undefined {
	try {
		return Number((BigInt(messageId) >> 22n) + 1_420_070_400_000n);
	} catch {
		return undefined;
	}
}

/**
 * Prunes declined fences past the replay horizon. Unresolved legacy acknowledgements expire
 * through `expireUnresolvedLegacyAcknowledgements` instead, because removing one must also
 * advance the recovery boundary that was held behind it.
 */
function pruneExpiredDeclinedAcknowledged(
	acknowledged: Record<string, RecoveryAcknowledgedEntry>,
	now = Date.now(),
): void {
	const floor = snowflakeFromTimestamp(now - IMAGE_REPLAY_RETENTION_MS);
	for (const [id, entry] of Object.entries(acknowledged)) {
		if (entry.declined !== true) continue;
		try {
			if (snowflakeIsAfter(floor, id)) delete acknowledged[id];
		} catch {
			// Non-snowflake test/legacy ids cannot be aged by message timestamp; keep them.
		}
	}
}

/**
 * Recovery conversation keys whose watermark may have been held behind an acknowledged
 * message. The ACK's stored origin names its own conversation; Discord thread starters
 * are also visible under the parent channel (and channel-origin starters under their
 * thread id, which equals the starter message id).
 */
function expiryConversationKeys(messageId: string, originKey: string | undefined): readonly string[] {
	if (originKey === undefined) return [];
	try {
		const origin = parseOriginKey(originKey);
		const keys = new Set<string>([origin.conversationId]);
		if (origin.platform === "discord") {
			if (origin.kind === "thread" && origin.conversationId === messageId && origin.parentId !== undefined)
				keys.add(origin.parentId);
			else if (origin.kind === "channel") keys.add(messageId);
		}
		return [...keys];
	} catch {
		return [];
	}
}

/**
 * Removes unresolved legacy acknowledgements past the replay horizon and advances only
 * the persisted recovery watermark of the conversation each ACK belonged to. Unresolved
 * ACKs hold the durable recovery cursor before their message; deleting one without that
 * checkpoint would let the next scan replay a previously context-only message under
 * current engagement policy, or replay messages beyond the intended horizon. An ACK
 * without parseable origin provenance cannot be attributed to a conversation, so it
 * stays held rather than risk advancing another conversation past its own history.
 * Malformed ids cannot be aged and stay held.
 */
export function expireUnresolvedLegacyAcknowledgements(
	state: RecoveryCursorState,
	nowMs = Date.now(),
): RecoveryCursorState {
	const cutoff = nowMs - IMAGE_REPLAY_RETENTION_MS;
	let acknowledged: Record<string, RecoveryAcknowledgedEntry> | undefined;
	const expired = new Map<string, { newestId: string; count: number }>();
	const checkpoints = new Map<string, string>();
	for (const [id, entry] of Object.entries(state.acknowledged)) {
		if (entry.legacyUnresolved !== true) continue;
		const timestamp = snowflakeMessageTimestamp(id);
		if (timestamp === undefined || timestamp >= cutoff) continue;
		const conversationIds = expiryConversationKeys(id, entry.originKey);
		if (conversationIds.length === 0) continue;
		acknowledged ??= { ...state.acknowledged };
		delete acknowledged[id];
		const provenance = entry.originKey ?? "unknown";
		const seen = expired.get(provenance);
		expired.set(provenance, {
			newestId: seen === undefined || snowflakeIsAfter(id, seen.newestId) ? id : seen.newestId,
			count: (seen?.count ?? 0) + 1,
		});
		for (const conversationId of conversationIds) {
			const existing = checkpoints.get(conversationId);
			if (existing === undefined || snowflakeIsAfter(id, existing)) checkpoints.set(conversationId, id);
		}
	}
	if (acknowledged === undefined) return state;
	const recoveredThrough = { ...state.recoveredThrough };
	const quarantined = { ...state.quarantined };
	for (const [conversationId, checkpoint] of checkpoints) {
		const watermark = recoveredThrough[conversationId];
		if (watermark !== undefined && snowflakeIsAfter(checkpoint, watermark))
			recoveredThrough[conversationId] = checkpoint;
		const parked = quarantined[conversationId];
		if (parked !== undefined && snowflakeIsAfter(checkpoint, parked.watermark))
			quarantined[conversationId] = { ...parked, watermark: checkpoint };
	}
	let next: RecoveryCursorState = { ...state, acknowledged, recoveredThrough, quarantined };
	// These messages are never replayed, so leave the operator a record of the gap. One
	// record per conversation keeps a large expiry from evicting other dead letters.
	const at = new Date(nowMs).toISOString();
	for (const [conversationId, { newestId, count }] of expired)
		next = recordDeadLetter(next, {
			messageId: newestId,
			conversationId,
			classification: "write-path-unknown",
			attempts: 0,
			at,
			summary: `${count} message(s) up to this id were acknowledged by an older version and expired without gateway evidence that they were handled`,
		});
	return next;
}

/**
 * Records a gateway-acknowledged message id durably so a restart can recognize it before
 * image preparation. Deliberately does not touch recoveredThrough: only a completed
 * recovery pass may advance the recovery watermark. A legacy record without an origin is
 * upgraded in place when a later confirmation supplies the origin that accepted it.
 * Declined dispositions are retained for the replay horizon and are never evicted by cap.
 */
export function recordAcknowledged(
	state: RecoveryCursorState,
	messageId: string,
	originKey?: string,
	cap = RECOVERY_ACKNOWLEDGED_CAP,
	source?: { readonly sourceIdentity?: string; readonly sourceText?: string },
): RecoveryCursorState {
	const current = expireUnresolvedLegacyAcknowledgements(state);
	const existing = current.acknowledged[messageId];
	const sourceIdentity = existing?.sourceIdentity ?? source?.sourceIdentity;
	const sourceText = existing?.sourceText ?? source?.sourceText;
	const addsSource =
		(existing?.sourceIdentity === undefined && sourceIdentity !== undefined) ||
		(existing?.sourceText === undefined && sourceText !== undefined);
	const clearsRestore = existing?.restoredUnverified === true;
	if (
		existing !== undefined &&
		existing.legacyUnresolved !== true &&
		(originKey === undefined || existing.originKey !== undefined) &&
		!addsSource &&
		!clearsRestore
	)
		return current;
	const isNew = existing === undefined;
	const sequence = isNew ? current.sequence + 1 : current.sequence;
	const acknowledged: Record<string, RecoveryAcknowledgedEntry> = {
		...current.acknowledged,
		[messageId]: {
			seq: existing?.seq ?? sequence,
			...((existing?.originKey ?? originKey) ? { originKey: existing?.originKey ?? originKey } : {}),
			...(existing?.declined === true ? { declined: true } : {}),
			...(existing?.contextRepair === true ? { contextRepair: true } : {}),
			...(existing?.payloadUnknown === true && !addsSource ? { payloadUnknown: true } : {}),
			...(sourceIdentity !== undefined ? { sourceIdentity } : {}),
			...(sourceText !== undefined ? { sourceText } : {}),
		},
	};
	pruneExpiredDeclinedAcknowledged(acknowledged);
	if (isNew) {
		let overflow = Object.keys(acknowledged).length - cap;
		if (overflow > 0) {
			// Never evict a declined fence, an unresolved legacy acknowledgement, or an ACK
			// awaiting restore revalidation: the first is restore-safe dedupe evidence,
			// the second must not resurface as replayable work while its disposition is
			// unknown, and the third must stay available until recovery compares it.
			// Evict ordinary acknowledgements first; declined and legacy-unresolved entries
			// age out by the replay horizon above.
			const oldest = Object.entries(acknowledged)
				.filter(
					([, entry]) =>
						entry.declined !== true &&
						entry.legacyUnresolved !== true &&
						entry.restoredUnverified !== true &&
						entry.payloadUnknown !== true,
				)
				.sort((a, b) => a[1].seq - b[1].seq);
			for (const [id] of oldest) {
				if (overflow <= 0) break;
				delete acknowledged[id];
				overflow--;
			}
		}
	}
	return { ...current, acknowledged, sequence };
}

/**
 * Marks an already-acknowledged source-less image id as an unknown-payload fence
 * when its completion tombstone could not be stored within the completed budget.
 * The fence survives cap eviction and restores so replay remains blocked without
 * growing the image journal. Only the newest `cap` fences inside the replay horizon
 * keep that protection; the rest become ordinary acknowledgements, which still
 * dedupe until the ordinary cap evicts them.
 */
export function recordPayloadUnknownAcknowledged(
	state: RecoveryCursorState,
	messageId: string,
	cap = RECOVERY_PAYLOAD_UNKNOWN_CAP,
	nowMs = Date.now(),
): RecoveryCursorState {
	const existing = state.acknowledged[messageId];
	if (existing === undefined || existing.declined === true || existing.legacyUnresolved === true) return state;
	if (existing.payloadUnknown === true) return state;
	const acknowledged: Record<string, RecoveryAcknowledgedEntry> = {
		...state.acknowledged,
		[messageId]: { ...existing, payloadUnknown: true },
	};
	const cutoff = nowMs - IMAGE_REPLAY_RETENTION_MS;
	const fences = Object.entries(acknowledged)
		.filter(([, entry]) => entry.payloadUnknown === true)
		.sort((a, b) => b[1].seq - a[1].seq);
	let kept = 0;
	for (const [id, entry] of fences) {
		const timestamp = snowflakeMessageTimestamp(id);
		if ((timestamp === undefined || timestamp >= cutoff) && kept < cap) {
			kept++;
			continue;
		}
		const { payloadUnknown: _unknown, ...ordinary } = entry;
		acknowledged[id] = ordinary;
	}
	return { ...state, acknowledged };
}

/**
 * Records explicit accepted evidence for an id. Unlike {@link recordAcknowledged},
 * this overrides a conflicting declined fence because accepted identity outranks
 * a context-only decline receipt written against an already-accepted message.
 */
export function recordAcceptedAcknowledged(
	state: RecoveryCursorState,
	messageId: string,
	originKey?: string,
	cap = RECOVERY_ACKNOWLEDGED_CAP,
	source?: { readonly sourceIdentity?: string; readonly sourceText?: string },
): RecoveryCursorState {
	const next = recordAcknowledged(state, messageId, originKey, cap, source);
	const existing = next.acknowledged[messageId];
	if (
		existing === undefined ||
		(existing.declined !== true && existing.contextRepair !== true && existing.legacyUnresolved !== true)
	)
		return next;
	const {
		declined: _declined,
		contextRepair: _repair,
		legacyUnresolved: _unresolved,
		restoredUnverified: _restored,
		...accepted
	} = existing;
	return {
		...next,
		acknowledged: {
			...next.acknowledged,
			[messageId]: {
				...accepted,
				...(accepted.originKey === undefined && originKey !== undefined ? { originKey } : {}),
			},
		},
	};
}

function declinedAcknowledgedUsage(acknowledged: Readonly<Record<string, RecoveryAcknowledgedEntry>>): {
	readonly count: number;
	readonly bytes: number;
} {
	let count = 0;
	let bytes = 0;
	for (const [id, entry] of Object.entries(acknowledged)) {
		if (entry.declined !== true) continue;
		count++;
		bytes += Buffer.byteLength(JSON.stringify({ [id]: entry }), "utf8");
	}
	return { count, bytes };
}

/**
 * Record a durable declined disposition before any fallible completion rewrite.
 * Later recovery preserves the decline even when the outbox write failed or a policy
 * change would otherwise admit the image as a fresh turn. New declined ids obey an
 * independent count and byte bound so this overflow cannot grow the cursor without
 * limit; when the bound is exhausted the original state is returned unchanged and
 * the caller must keep its retryable intent instead of acknowledging the message.
 */
export function recordDeclinedAcknowledged(
	state: RecoveryCursorState,
	messageId: string,
	originKey?: string,
	cap = RECOVERY_ACKNOWLEDGED_CAP,
	declinedCap = RECOVERY_DECLINED_ACKNOWLEDGED_CAP,
	declinedBytesCap = RECOVERY_DECLINED_ACKNOWLEDGED_BYTES_CAP,
): RecoveryCursorState {
	const next = recordAcknowledged(state, messageId, originKey, cap);
	const existing = next.acknowledged[messageId];
	if (existing === undefined || existing.declined === true) {
		if (existing?.declined === true && next !== state) {
			const usage = declinedAcknowledgedUsage(next.acknowledged);
			if (usage.count > declinedCap || usage.bytes > declinedBytesCap) return state;
		}
		return next;
	}
	const { legacyUnresolved: _unresolved, ...resolved } = existing;
	const acknowledged = { ...next.acknowledged, [messageId]: { ...resolved, declined: true } };
	pruneExpiredDeclinedAcknowledged(acknowledged);
	const usage = declinedAcknowledgedUsage(acknowledged);
	if (usage.count > declinedCap || usage.bytes > declinedBytesCap) return state;
	return { ...next, acknowledged };
}

function readAttempts(entries: unknown): Record<string, RecoveryAttemptRecord> {
	const ledger: Record<string, RecoveryAttemptRecord> = {};
	if (typeof entries === "object" && entries !== null && !Array.isArray(entries)) {
		for (const [id, value] of Object.entries(entries)) {
			if (typeof value !== "object" || value === null) continue;
			const entry = value as Record<string, unknown>;
			if (typeof entry.conversationId !== "string") continue;
			ledger[id] = {
				conversationId: entry.conversationId,
				attempts: typeof entry.attempts === "number" ? entry.attempts : 0,
				terminalAttempts: typeof entry.terminalAttempts === "number" ? entry.terminalAttempts : 0,
				...(typeof entry.firstAt === "number" ? { firstAt: entry.firstAt } : {}),
				seq: typeof entry.seq === "number" && Number.isSafeInteger(entry.seq) ? entry.seq : 0,
				summary: typeof entry.summary === "string" ? entry.summary : "",
			};
		}
	}
	return ledger;
}

function readDeadLetters(entries: unknown): RecoveryDeadLetter[] {
	if (!Array.isArray(entries)) return [];
	const letters: RecoveryDeadLetter[] = [];
	for (const entry of entries) {
		if (typeof entry !== "object" || entry === null) continue;
		const candidate = entry as Record<string, unknown>;
		if (typeof candidate.messageId !== "string" || typeof candidate.conversationId !== "string") continue;
		if (candidate.classification !== "terminal-message") continue;
		letters.push({
			messageId: candidate.messageId,
			conversationId: candidate.conversationId,
			classification: "terminal-message",
			attempts: typeof candidate.attempts === "number" ? candidate.attempts : 0,
			at: typeof candidate.at === "string" ? candidate.at : "",
			summary: typeof candidate.summary === "string" ? candidate.summary : "",
		});
	}
	return letters.slice(Math.max(0, letters.length - RECOVERY_DEAD_LETTER_CAP));
}

function readDigest(entries: unknown): Record<string, RecoveryDeadLetterDigest> {
	const digest: Record<string, RecoveryDeadLetterDigest> = {};
	if (typeof entries === "object" && entries !== null && !Array.isArray(entries)) {
		for (const [id, value] of Object.entries(entries)) {
			if (typeof value !== "object" || value === null) continue;
			const entry = value as Record<string, unknown>;
			if (typeof entry.count !== "number" || entry.count <= 0) continue;
			digest[id] = {
				conversationId: typeof entry.conversationId === "string" ? entry.conversationId : id,
				classification: entry.classification === "retryable" ? "retryable" : "terminal-message",
				count: entry.count,
				firstMessageId: typeof entry.firstMessageId === "string" ? entry.firstMessageId : "",
				lastMessageId: typeof entry.lastMessageId === "string" ? entry.lastMessageId : "",
				firstAt: typeof entry.firstAt === "string" ? entry.firstAt : "",
				lastAt: typeof entry.lastAt === "string" ? entry.lastAt : "",
			};
		}
	}
	return digest;
}

/**
 * Atomic write (tmp + rename) plus an fsync of the temp file, the directory hierarchy it
 * was created in, and the renamed directory entry, so a completed save survives a host
 * crash and never leaves a truncated file behind.
 */
export async function saveRecoveryCursors(
	path: string,
	state: RecoveryCursorState,
	openFile: typeof open = open,
): Promise<void> {
	const payload = `${JSON.stringify(state, null, "\t")}\n`;
	const directory = dirname(path);
	await ensureDurableDirectory(directory, openFile);
	const tmp = `${path}.${process.pid}.${randomUUID()}.tmp`;
	try {
		const handle = await openFile(tmp, "w", 0o600);
		try {
			await handle.writeFile(payload, "utf8");
			await handle.sync();
		} finally {
			await handle.close();
		}
		await rename(tmp, path);
	} finally {
		await unlink(tmp).catch(() => {});
	}
	await syncDirectory(directory, openFile);
}

/**
 * Partitions every known watermark by whether recovery currently iterates it. Nothing is
 * dropped for being unrecoverable: keys move into `quarantined` so a channel removed from
 * config and later re-added resumes from its watermark instead of replaying the bootstrap
 * window, and a quarantined key becomes live again the moment its channel is configured.
 *
 * Unbounded growth (thread/DM ids, long-dead channels) is the thing that is bounded:
 * `quarantined` keeps at most `cap` entries and drops the lowest `seq` first. Ordering is
 * explicit metadata, never JS object key order (numeric-looking ids reorder there).
 */
export function retainRecoveryCursors(
	state: RecoveryCursorState,
	recoverable: Iterable<string>,
	cap = RECOVERY_QUARANTINE_CAP,
): RecoveryCursorState {
	const allowed = new Set(recoverable);
	const recoveredThrough: Record<string, string> = {};
	const quarantined: Record<string, QuarantinedWatermark> = {};
	let sequence = state.sequence;
	for (const [id, value] of Object.entries(state.recoveredThrough)) {
		if (allowed.has(id)) recoveredThrough[id] = value;
		else quarantined[id] = { watermark: value, seq: ++sequence };
	}
	for (const [id, entry] of Object.entries(state.quarantined)) {
		// A previously parked key keeps its original seq (it is genuinely older); a key that
		// became recoverable again graduates back to the live map.
		if (allowed.has(id)) recoveredThrough[id] ??= entry.watermark;
		else quarantined[id] = entry;
	}
	const parked = Object.entries(quarantined).sort((a, b) => a[1].seq - b[1].seq);
	for (const [id] of parked.slice(0, Math.max(0, parked.length - cap))) delete quarantined[id];
	return { ...state, recoveredThrough, quarantined, sequence };
}

/**
 * Records one failed send attempt for `messageId`, accumulating across passes so an
 * alternating terminal/transient failure still reaches the discard threshold.
 *
 * Cap eviction never resets an ACTIVE entry: the message just recorded, each conversation's
 * head-of-line blocker (its numerically lowest message id, the one recovery keeps retrying)
 * and each conversation's most recent entry are protected. Only inactive entries are evicted,
 * lowest `seq` first, because dropping an active entry would silently reset the very counts
 * that let a blocked channel eventually drain. If every entry is active the ledger is left
 * over its cap and the overflow is logged loudly instead.
 */
export function recordAttempt(
	state: RecoveryCursorState,
	messageId: string,
	conversationId: string,
	classification: RecoveryFailureClass,
	summary: string,
	cap = RECOVERY_ATTEMPT_LEDGER_CAP,
): RecoveryCursorState {
	const previous = state.attempts[messageId];
	const sequence = previous ? state.sequence : state.sequence + 1;
	const attempts: Record<string, RecoveryAttemptRecord> = {
		...state.attempts,
		[messageId]: {
			conversationId,
			attempts: (previous?.attempts ?? 0) + 1,
			terminalAttempts: (previous?.terminalAttempts ?? 0) + (classification === "terminal-message" ? 1 : 0),
			firstAt: previous?.firstAt ?? Date.now(),
			seq: previous?.seq ?? sequence,
			summary,
		},
	};
	let overflow = Object.keys(attempts).length - cap;
	if (overflow > 0) {
		const active = activeLedgerIds(attempts, messageId);
		const evictable = Object.entries(attempts)
			.filter(([id]) => !active.has(id))
			.sort((a, b) => a[1].seq - b[1].seq);
		for (const [id] of evictable) {
			if (overflow <= 0) break;
			delete attempts[id];
			overflow--;
		}
		if (overflow > 0) {
			console.error(
				`Discord recovery attempt ledger is ${overflow} entry(s) over its ${cap}-entry cap with every entry still active; keeping them rather than resetting a blocked message's attempt counts.`,
			);
		}
	}
	return { ...state, attempts, sequence };
}

/** Ledger ids that must survive cap eviction: the current one, plus per-conversation
 * head-of-line and most-recent entries. */
function activeLedgerIds(attempts: Record<string, RecoveryAttemptRecord>, current: string): Set<string> {
	const active = new Set<string>([current]);
	const headOfLine = new Map<string, string>();
	const newest = new Map<string, { id: string; seq: number }>();
	for (const [id, entry] of Object.entries(attempts)) {
		const head = headOfLine.get(entry.conversationId);
		if (head === undefined || snowflakeIsAfter(head, id)) headOfLine.set(entry.conversationId, id);
		const latest = newest.get(entry.conversationId);
		if (latest === undefined || entry.seq > latest.seq) newest.set(entry.conversationId, { id, seq: entry.seq });
	}
	for (const id of headOfLine.values()) active.add(id);
	for (const entry of newest.values()) active.add(entry.id);
	return active;
}

/** Drops the attempt ledger entry for a message that finally landed (or was discarded). */
export function clearAttempt(state: RecoveryCursorState, messageId: string): RecoveryCursorState {
	if (!state.attempts[messageId]) return state;
	const attempts = { ...state.attempts };
	delete attempts[messageId];
	return { ...state, attempts };
}

/**
 * Appends a discard record (at most `cap` entries, oldest dropped first) and updates the
 * per-conversation digest, which is never evicted so mass discards stay auditable. Recording
 * is idempotent per message id within the retained window: a crash between the discard
 * persist and the end of the pass re-sends the id, and the replay must not double-count it.
 */
export function recordDeadLetter(
	state: RecoveryCursorState,
	entry: RecoveryDeadLetter,
	cap = RECOVERY_DEAD_LETTER_CAP,
): RecoveryCursorState {
	if (state.deadLetters.some((existing) => existing.messageId === entry.messageId)) return state;
	const deadLetters = [...state.deadLetters, entry];
	const previous = state.deadLetterDigest[entry.conversationId];
	const digest: RecoveryDeadLetterDigest = {
		conversationId: entry.conversationId,
		classification: entry.classification,
		count: (previous?.count ?? 0) + 1,
		firstMessageId: previous?.firstMessageId ?? entry.messageId,
		lastMessageId: entry.messageId,
		firstAt: previous?.firstAt ?? entry.at,
		lastAt: entry.at,
	};
	return {
		...state,
		deadLetters: deadLetters.slice(Math.max(0, deadLetters.length - cap)),
		deadLetterDigest: { ...state.deadLetterDigest, [entry.conversationId]: digest },
	};
}

/**
 * Protocol error codes that can only fail because of THIS message's own payload.
 * `payload_too_large` is raised by the local encodeFrame for this frame's bytes, so it is
 * per-payload evidence. Codes like invalid_params / malformed_frame / unsupported_frame_type
 * are deliberately NOT here: the gateway raises invalid_params for contract violations
 * ("non-loopback chat.send requires engagement", "requires a valid origin"), which fail every
 * message deterministically — treating those as terminal would discard a whole backfill.
 */
const TERMINAL_ERROR_CODES = new Set(["payload_too_large"]);
/** Protocol error codes that describe a transient link/gateway condition. */
const RETRYABLE_ERROR_CODES = new Set([
	"gateway_shutting_down",
	"negotiation_required",
	"incompatible_profile_version",
	"missing_required_capability",
]);
const RETRYABLE_ERRNO = /^(ECONN|EPIPE|ETIMEDOUT|ENOTCONN|EAGAIN|EBUSY|SQLITE_BUSY|SQLITE_LOCKED)/;
/**
 * Content faults that name THIS message's own payload (size/encoding of its text). Contract
 * wording like "invalid params" or "requires engagement" is excluded on purpose: it describes
 * the caller's contract, not the message, and hits every message alike.
 */
const TERMINAL_TEXT = /payload too large|message too long|content too long|content exceeds|frame exceeds/i;
const RETRYABLE_TEXT =
	/timed out|timeout|econnreset|econnrefused|epipe|enotconn|socket hang up|sqlite_busy|sqlite_locked|database is locked|queue (is )?(saturated|full)|backpressure|temporarily|try again|unavailable|\b5\d{2}\b/i;

/**
 * Classifies a failed `chat.send`. The default is deliberately `write-path-unknown`: a
 * failure nobody recognized may have partially applied on the gateway write path, so the
 * caller must retry it and MUST NOT advance the cursor past it. `terminal-message` means only
 * "the evidence points at this payload"; the caller must still prove the failure is not
 * uniform across messages before discarding anything (see recoverConversation).
 */
export function classifyRecoveryFailure(error: unknown): RecoveryFailureClass {
	const code = (error as { code?: unknown } | null | undefined)?.code;
	if (typeof code === "string") {
		if (TERMINAL_ERROR_CODES.has(code)) return "terminal-message";
		if (RETRYABLE_ERROR_CODES.has(code) || RETRYABLE_ERRNO.test(code)) return "retryable";
	}
	const text = error instanceof Error ? error.message : typeof error === "string" ? error : "";
	if (TERMINAL_TEXT.test(text)) return "terminal-message";
	if (RETRYABLE_TEXT.test(text)) return "retryable";
	return "write-path-unknown";
}

/** Short, bounded, secret-free error summary for the dead-letter record. */
export function summarizeRecoveryFailure(error: unknown): string {
	const code = (error as { code?: unknown } | null | undefined)?.code;
	const text = error instanceof Error ? error.message : String(error);
	return `${typeof code === "string" ? `${code}: ` : ""}${text}`.slice(0, 200);
}

/** Discord snowflakes are time-ordered 64-bit ints; compare numerically, not lexically. */
export function snowflakeIsAfter(a: string, b: string): boolean {
	return BigInt(a) > BigInt(b);
}

/**
 * Snowflake for `timestamp`, used as the bootstrap cursor when a conversation has no
 * stored ack point. Discord encodes ms-since-epoch in the top 42 bits.
 */
export function snowflakeFromTimestamp(timestampMs: number): string {
	return (BigInt(timestampMs - 1_420_070_400_000) << 22n).toString();
}

export const RECOVERY_PAGE_LIMIT = 100;
export const RECOVERY_MAX_PAGES = 5;
export const RECOVERY_BOOTSTRAP_LOOKBACK_MS = 24 * 60 * 60 * 1000;
/**
 * Cross-pass terminal-failure budget for one message id. Once a message has burned this many
 * `terminal-message` attempts it becomes a discard *candidate*; the discard only commits when
 * a later message in the same pass succeeds (proof the failure is not uniform).
 */
export const RECOVERY_MAX_ATTEMPTS = 3;
/** Backoff floor between per-message send attempts inside one recovery pass. */
export const RECOVERY_ATTEMPT_BACKOFF_MS = 500;
/** Backoff floor/ceiling for re-running a failed or truncated recovery pass. */
export const RECOVERY_RETRY_BASE_MS = 1_000;
export const RECOVERY_RETRY_MAX_MS = 60_000;
/** Retention bound for watermarks of conversations recovery does not iterate. */
export const RECOVERY_QUARANTINE_CAP = 100;
/** Retention bound for the durable discard log. */
export const RECOVERY_DEAD_LETTER_CAP = 50;
/** Retention bound for the cross-pass per-message attempt ledger. */
export const RECOVERY_ATTEMPT_LEDGER_CAP = 200;
/** Retention bound for durable gateway-acknowledged message ids. */
export const RECOVERY_ACKNOWLEDGED_CAP = 10_000;
/** Bound on unknown-payload image fences that are exempt from the acknowledgement cap. */
export const RECOVERY_PAYLOAD_UNKNOWN_CAP = 2_000;
/**
 * Separate hard bound for declined acknowledgements whose outbox fence could not be
 * stored. Declined entries are retained for the replay horizon instead of being
 * evicted by the ordinary cap, so this overflow has its own count and byte budget;
 * callers must backpressure retryable intent when it is exhausted.
 */
export const RECOVERY_DECLINED_ACKNOWLEDGED_CAP = 1_000;
export const RECOVERY_DECLINED_ACKNOWLEDGED_BYTES_CAP = 256 * 1024;
/**
 * How many consecutive discard candidates (distinct message ids, no success in between) mean
 * "this looks uniform, not message-specific". At that point the pass bails out without
 * discarding anything and without advancing the cursor.
 */
export const RECOVERY_UNIFORM_FAILURE_LIMIT = 3;

/** The slice of a discord.js text-based channel recovery needs: forward paged history. */
/** Maximum non-enumerable DM conversations retained for restart recovery. */
export const RECOVERY_KNOWN_DM_CAP = 100;
/** DMs with no live inbound for this long leave the restart-recovery set. */
export const RECOVERY_KNOWN_DM_TTL_MS = 30 * 24 * 60 * 60 * 1000;
export interface RecoverableChannel {
	readonly messages: {
		/**
		 * Fetches messages after `after` with the given limit. Discord's REST `after`
		 * filter paginates forward from the anchor; the recovery loop sorts numerically
		 * anyway, so a Collection shape (entries, not values) or a reverse-ordered page
		 * cannot break the replay. Fake channels in tests return plain arrays.
		 */
		fetch(options: {
			after?: string;
			limit: number;
		}): Promise<Iterable<DiscordInboundMessage> | { entries(): Iterable<[string, DiscordInboundMessage]> }>;
	};
}

/**
 * Per-message delivery verdict handed back by the caller's send path.
 *
 * - `acked`: a chat.send just landed. This is the ONLY write-path evidence recovery accepts.
 * - `duplicate`: some earlier attempt already covered this id — a previous pass, or just the
 *   in-process RecoveryGate acked cache. It says nothing about the write path right now and
 *   can never justify a discard.
 * - `skip`: nothing to send (no engagement, empty content); the cursor advances.
 * - `hold`: the message cannot be settled yet (an ambiguous legacy ACK whose disposition is
 *   unresolved). The scan may continue past it, but the durable cursor must stay before it.
 * - `discard-candidate`: this message burned its terminal-failure budget and looks
 *   message-specific. It is NOT discarded here: it is held until a fresh `acked` lands later
 *   in the same pass, which is the only proof the failure is not uniform.
 */
export type RecoveryDelivery = "acked" | "duplicate" | "unavailable" | "skip" | "hold" | "discard-candidate";

export interface RecoveryOutcome {
	/**
	 * Highest message id this run may durably advance past (delivered, duplicate, skipped or
	 * discarded). Stays before the first `hold` so an ambiguous message can be revisited.
	 */
	readonly advancedTo: string;
	/**
	 * Set when a `hold` kept `advancedTo` back: how far the run got otherwise. A caller that
	 * retries passes it back so a page-bounded run does not rewalk the same pages forever.
	 */
	readonly resumeFrom?: string;
	readonly delivered: number;
	/** Messages already acknowledged by an earlier live or recovery attempt. */
	readonly duplicates: number;
	/** Messages the run walked past without a send (empty content or caller `skip`). */
	readonly skipped: number;
	/** Discards committed this run (candidate + a later FRESH acked in the same pass). */
	readonly discarded: number;
	/** Distinct candidates still held at the end of the run: not discarded, not advanced past. */
	readonly held: number;
	/** True when the gap exceeded the page bound; older messages may remain unrecovered. */
	readonly truncated: boolean;
	/** True when the run could not finish (unavailable delivery, uniform failure, fetch error). */
	readonly failed: boolean;
	/** Set when the history fetch itself threw; the caller logs it and retries the channel. */
	readonly fetchError?: string;
	/**
	 * True when `fetchError` is the kind no retry can fix (unknown channel, no access);
	 * the caller quarantines the conversation instead of re-running it every pass.
	 */
	readonly fetchErrorPermanent?: boolean;
}

export interface RecoveryOptions {
	readonly cursor?: string;
	/** Progress past an earlier `hold`: scanning starts here while `cursor` stays the durable position. */
	readonly resumeFrom?: string;
	readonly nowMs: number;
	readonly pageLimit?: number;
	readonly maxPages?: number;
	readonly uniformFailureLimit?: number;
	deliver(message: DiscordInboundMessage): Promise<RecoveryDelivery>;
	/** Called once per committed discard, before the cursor moves past the message. */
	onDiscard?(message: DiscordInboundMessage): void;
	/**
	 * Treats empty/whitespace-only content (thread starters, system entries) as intentional
	 * non-text: skipped without a send, cursor advances past them. Default: skip.
	 */
	readonly skipEmptyContent?: boolean;
}

/**
 * Discord failures that no retry can fix: the channel is gone, or the bot no longer has
 * access to it. Callers quarantine these instead of retrying them forever.
 */
export function isPermanentDiscordUnreadable(error: unknown): boolean {
	const candidate = error as { readonly code?: unknown; readonly status?: unknown; readonly httpStatus?: unknown };
	return (
		candidate?.code === 10_003 ||
		candidate?.code === 50_001 ||
		candidate?.code === 50_013 ||
		candidate?.status === 403 ||
		candidate?.status === 404 ||
		candidate?.httpStatus === 403 ||
		candidate?.httpStatus === 404
	);
}

/**
 * A Discord response that proves the target no longer exists, as opposed to a
 * permission problem the operator can repair. Replay verification terminalizes
 * only these; access failures keep the intent retryable.
 */
export function isDefinitiveDiscordNotFound(error: unknown): boolean {
	const candidate = error as { readonly code?: unknown; readonly status?: unknown; readonly httpStatus?: unknown };
	return (
		candidate?.code === 10_003 ||
		candidate?.code === 10_008 ||
		candidate?.status === 404 ||
		candidate?.httpStatus === 404
	);
}

/**
 * Replays the bounded gap after `cursor` in ascending id order, delivering each message and
 * advancing only past finished ones. Stops early on an unavailable delivery or when discard
 * candidates pile up (uniform failure); reports `truncated` when `maxPages` full pages were
 * consumed. A throwing history fetch is contained here: it ends this conversation's run with
 * `failed` + `fetchError`, never the caller's whole pass.
 */
export async function recoverConversation(
	channel: RecoverableChannel,
	options: RecoveryOptions,
): Promise<RecoveryOutcome> {
	const pageLimit = options.pageLimit ?? RECOVERY_PAGE_LIMIT;
	const maxPages = options.maxPages ?? RECOVERY_MAX_PAGES;
	const uniformLimit = options.uniformFailureLimit ?? RECOVERY_UNIFORM_FAILURE_LIMIT;
	const skipEmpty = options.skipEmptyContent ?? true;
	const start = options.cursor ?? snowflakeFromTimestamp(options.nowMs - RECOVERY_BOOTSTRAP_LOOKBACK_MS);
	let cursor = options.resumeFrom ?? start;
	// The durable cursor stays behind held candidates. The scan cursor still advances through
	// the fetched window so one blocked tail message cannot make every later page refetch the
	// already-processed prefix in the same pass.
	let scanCursor = cursor;
	// A `hold` freezes the durable position here while `cursor` keeps tracking progress.
	let holdAt = options.resumeFrom === undefined ? undefined : start;
	const position = () => (holdAt === undefined ? { advancedTo: cursor } : { advancedTo: holdAt, resumeFrom: cursor });
	let delivered = 0;
	let duplicates = 0;
	let skipped = 0;
	let discarded = 0;
	// Candidates whose discard is not yet justified, keyed by message id so a refetched page
	// can neither inflate the uniform-failure limit nor fire onDiscard twice for one id. They
	// sit between the cursor and the message being delivered, so nothing advances past them
	// until a FRESH acked send lands later in this same pass.
	const held = new Map<string, DiscordInboundMessage>();
	const commitHeld = (): void => {
		for (const candidate of held.values()) {
			options.onDiscard?.(candidate);
			discarded++;
		}
		held.clear();
	};
	for (let page = 0; page < maxPages; page++) {
		let fetched: Awaited<ReturnType<RecoverableChannel["messages"]["fetch"]>>;
		try {
			fetched = await channel.messages.fetch({ after: scanCursor, limit: pageLimit });
		} catch (error) {
			return {
				...position(),
				delivered,
				duplicates,
				skipped,
				discarded,
				held: held.size,
				truncated: false,
				failed: true,
				fetchError: error instanceof Error ? error.message : String(error),
				fetchErrorPermanent: isPermanentDiscordUnreadable(error),
			};
		}
		// discord.js returns a Collection (entries); fake channels return arrays. Normalize
		// to values first, then sort numerically so either API ordering is safe.
		const rawBatch = [
			...(Symbol.iterator in fetched
				? fetched
				: (fetched as { entries(): Iterable<[string, DiscordInboundMessage]> }).entries()),
		].map((entry) => (Array.isArray(entry) ? (entry[1] as DiscordInboundMessage) : (entry as DiscordInboundMessage)));
		const batch = rawBatch.filter((message) => snowflakeIsAfter(message.id, scanCursor));
		if (rawBatch.length >= pageLimit && batch.length === 0) {
			// A broken/repeated page must not spin until the bound while pretending to
			// make progress. Leave the cursor unchanged so the next reconnect retries it.
			return {
				...position(),
				delivered,
				duplicates,
				skipped,
				discarded,
				held: held.size,
				truncated: true,
				failed: held.size > 0,
			};
		}
		batch.sort((a, b) => {
			const ai = BigInt(a.id);
			const bi = BigInt(b.id);
			return ai < bi ? -1 : ai > bi ? 1 : 0;
		});
		if (batch.length === 0) {
			return {
				...position(),
				delivered,
				duplicates,
				skipped,
				discarded,
				held: held.size,
				truncated: false,
				failed: held.size > 0,
			};
		}
		for (const message of batch) {
			if (skipEmpty && message.content.trim() === "") {
				// Thread starters / system entries carry no text: skip without a send. This is
				// not delivery evidence, so it cannot justify a held discard: keep holding.
				if (held.size === 0) cursor = message.id;
				scanCursor = message.id;
				skipped++;
				continue;
			}
			const verdict = await options.deliver(message);
			if (verdict === "unavailable") {
				return {
					...position(),
					delivered,
					duplicates,
					skipped,
					discarded,
					held: held.size,
					truncated: false,
					failed: true,
				};
			}
			if (verdict === "discard-candidate") {
				held.set(message.id, message);
				scanCursor = message.id;
				if (held.size >= uniformLimit) {
					// The same terminal-looking failure on `uniformLimit` DISTINCT ids with no
					// fresh ack in between: that is a write-path problem, not a payload problem.
					// Drop the held candidates without discarding and leave the cursor alone.
					return {
						...position(),
						delivered,
						duplicates,
						skipped,
						discarded,
						held: held.size,
						truncated: false,
						failed: true,
					};
				}
				continue;
			}
			if (verdict === "hold") {
				// Ambiguous disposition: the in-pass scan continues so newer messages are not
				// blocked, but the durable cursor never advances past this id.
				scanCursor = message.id;
				holdAt ??= cursor;
				if (held.size === 0) cursor = message.id;
				skipped++;
				continue;
			}
			if (verdict === "skip" || verdict === "duplicate") {
				// Neither is proof that the write path works right now. `skip` sent nothing at
				// all, and `duplicate` only says some earlier attempt — possibly in a previous
				// pass, possibly just the in-process gate's acked cache — already covered this
				// id. Held candidates keep being held and the durable cursor stays behind them,
				// but the in-pass scan moves forward so later pages do not refetch this prefix.
				scanCursor = message.id;
				if (held.size === 0) cursor = message.id;
				if (verdict === "duplicate") duplicates++;
				else skipped++;
				continue;
			}
			// A fresh chat.send just returned acked, in this pass, after the held candidates
			// failed. That is the only accepted evidence that the write path works, so those
			// candidates really are message-specific: commit their discards and advance.
			// This id is never discarded on the strength of its own ack: a refetched page can
			// put an id in `held` and then land it on a later attempt.
			held.delete(message.id);
			commitHeld();
			cursor = message.id;
			scanCursor = message.id;
			delivered++;
		}
		if (batch.length < pageLimit) {
			return {
				...position(),
				delivered,
				duplicates,
				skipped,
				discarded,
				held: held.size,
				truncated: false,
				failed: held.size > 0,
			};
		}
	}
	return {
		...position(),
		delivered,
		duplicates,
		skipped,
		discarded,
		held: held.size,
		truncated: true,
		failed: held.size > 0,
	};
}
