import { createHash } from "node:crypto";
import {
	originKey as formatOriginKey,
	isChatPlatform,
	type OpsCycleResult,
	parseOriginKey,
} from "@gajae-gateway/protocol";
import type { GroupDb, StoreCore } from "../core";
import { BrokerAuthorityError } from "../errors";
import type { WriteTx } from "../tx";

export const INBOUND_TURN_STATES = ["bound", "accepted", "done"] as const;
export type InboundTurnState = (typeof INBOUND_TURN_STATES)[number];
export const INBOUND_TURN_ROLES = ["trigger", "steer"] as const;
export type InboundTurnRole = (typeof INBOUND_TURN_ROLES)[number];

export const INBOX_RECONCILIATION_PREFIX = "inbox_reconciliation:";
export type InboxReconciliationReceipt = OpsCycleResult["inboxReconciliations"][number];

export function inboxReconciliationKey(messageId: string, epoch: number, opRef?: string): string {
	return `${INBOX_RECONCILIATION_PREFIX}${JSON.stringify(opRef === undefined ? [messageId, epoch] : [messageId, epoch, opRef])}`;
}

export function inboxReconciliationNoticeId(messageId: string, epoch: number): string {
	return `gw-s-${createHash("sha256").update(inboxReconciliationKey(messageId, epoch)).digest("hex").slice(0, 32)}`;
}

/** One durable platform or lane-report message and its turn lifecycle. */
export interface InboundMessageRow {
	readonly message_id: string;
	readonly source: "platform" | "lane_report";
	readonly origin_key: string;
	readonly origin_ref_json: string;
	readonly body: string;
	readonly engagement_json: string | null;
	readonly images_json: string | null;
	readonly history_json: string | null;
	readonly state: "pending" | "processing" | "done";
	readonly received_at: string;
	readonly turn_role: InboundTurnRole | null;
	readonly turn_epoch: number | null;
	readonly turn_state: InboundTurnState | null;
	readonly turn_op_ref: string | null;
	readonly bound_session_id: string | null;
	readonly dispatched_at: string | null;
	readonly terminal_delivery_id: string | null;
}

/** Claim fences on one inbound row used to decide whether a cross-origin retry may move it. */
export interface InboundAdmissionRow extends InboundMessageRow {
	readonly send_attempted_at: string | null;
	readonly send_context_json: string | null;
}

/** The original platform message an edit row (`edit:<id>:<hash>`) carries new text for. */
export function editedOriginalId(inboundMessageId: string): string | undefined {
	return /^edit:(.+):[0-9a-f]{16}$/.exec(inboundMessageId)?.[1];
}

/** Characters an edit row id adds around the original id: `edit:` plus `:` and the 16-hex hash. */
const EDIT_ID_AFFIX_LENGTH = "edit:".length + 1 + 16;

export interface CrossSessionWatchRow {
	readonly watch_id: string;
	readonly watcher_origin_key: string;
	readonly watcher_origin_ref_json: string;
	readonly watched_origin_key: string;
	readonly watched_origin_ref_json: string;
	readonly handoff_chain_json: string;
	readonly reason: string;
	readonly expires_at: string;
	readonly state: "pending" | "fired" | "expired";
	readonly registered_at: string;
	readonly triggered_message_id: string | null;
	readonly triggered_at: string | null;
}

export type WatchRegistration =
	| { readonly kind: "registered" | "replayed"; readonly watch: CrossSessionWatchRow }
	| { readonly kind: "already_watching"; readonly watch: CrossSessionWatchRow };

export type TerminalUnlinkedReason = "silent" | "loopback" | "turn_failed" | "retired" | "no_delivery";

export const SUMMON_MIRROR_CLAIM_KEY = "summon-mirror";

export function terminalDeliveryIds(json: string | null): string[] {
	if (!json) return [];
	try {
		const parsed: unknown = JSON.parse(json);
		if (typeof parsed !== "object" || parsed === null) return [];
		return Object.entries(parsed)
			.filter(([part, id]) => /^\d+$/.test(part) && typeof id === "string" && id.length > 0)
			.map(([, id]) => id as string);
	} catch {
		return [];
	}
}

export interface InboundTurn {
	readonly originKey: string;
	readonly epoch: number;
	readonly state: Extract<InboundTurnState, "bound" | "accepted">;
	readonly opRef: string;
	readonly sessionId: string | null;
	readonly triggerMessageId: string;
}

export class InboundTurnConflictError extends Error {
	constructor(originKey: string, epoch: number) {
		super(`origin ${originKey} already has a nonterminal turn in epoch ${epoch}`);
		this.name = "InboundTurnConflictError";
	}
}

export const CONVERSATION_DIFF_MAX_ROWS = 60;
export const CONVERSATION_DIFF_MAX_AGE_MS = 6 * 60 * 60 * 1000;
export const CONVERSATION_CONTEXT_RETENTION_MS = 7 * 24 * 60 * 60 * 1000;
export const HISTORY_RETENTION_MS = 30 * 24 * 60 * 60 * 1000;
export const RETENTION_BATCH_ROWS = 500;
const CHAT_DECLINED_RECEIPT_PREFIX = "chat-declined:";
const CHAT_GATE_PENDING_PREFIX = "chat-gate-pending:";
const LEGACY_CONTEXT_FLOOR_KEY = "chat-legacy-context-floor";

function parseChatDeclinedReceipt(
	raw: string | undefined,
): { readonly originKey: string; readonly recordedAt: number } | undefined {
	if (raw === undefined) return undefined;
	try {
		const parsed = JSON.parse(raw) as { originKey?: unknown; recordedAt?: unknown };
		if (typeof parsed.originKey !== "string" || typeof parsed.recordedAt !== "number") return undefined;
		return { originKey: parsed.originKey, recordedAt: parsed.recordedAt };
	} catch {
		return undefined;
	}
}

/**
 * Origin keys whose evidence describes the same platform message as `originKey`.
 * Discord thread starters are visible as their parent-channel root and as the
 * thread origin whose conversation id is the starter's message id.
 */
function dispositionOriginKeys(originKey: string, messageId: string): readonly string[] {
	const keys = [originKey];
	let origin: ReturnType<typeof parseOriginKey>;
	try {
		origin = parseOriginKey(originKey);
	} catch {
		return keys;
	}
	if (origin.platform !== "discord") return keys;
	if (origin.kind === "thread" && origin.parentId && origin.conversationId === messageId) {
		try {
			keys.push(formatOriginKey({ platform: "discord", kind: "channel", conversationId: origin.parentId }));
		} catch {}
	} else if (origin.kind === "channel") {
		try {
			keys.push(
				formatOriginKey({
					platform: "discord",
					kind: "thread",
					conversationId: messageId,
					parentId: origin.conversationId,
				}),
			);
		} catch {}
	}
	return keys;
}

export interface ConversationContextRow {
	readonly message_id: string;
	readonly author_id: string | null;
	readonly author_name: string | null;
	readonly body: string;
	readonly received_at: string;
	readonly author_is_bot?: number | null;
}

export interface ConversationContextDiagnostics {
	readonly unread: number;
	readonly expired: number;
	readonly truncated: number;
	readonly omittedOldestAt: string | null;
	readonly omittedNewestAt: string | null;
	readonly floorAt: string | null;
}

export interface ConversationContextWindow {
	readonly rows: readonly ConversationContextRow[];
	readonly selectedMessageIds: readonly string[];
	readonly effectiveFloor: string;
	readonly expiredCount: number;
	readonly truncatedCount: number;
	readonly omittedOldestAt: string | null;
	readonly omittedNewestAt: string | null;
	readonly omissionRevision: number;
	readonly diagnostics: ConversationContextDiagnostics;
}

const REPLAYABLE_INBOUND =
	"NOT EXISTS (SELECT 1 FROM broker_quarantine q WHERE q.kind = 'inbound' AND q.subject_id = inbound_messages.message_id)";
/**
 * A trigger whose escalation notice (#686) is still undelivered keeps its row:
 * the notice is posted from it. Mirrors persona-session's
 * `escalation-notice:<originKey>#<opRef>` intent key.
 */
const ESCALATION_NOTICE_KEY_SQL =
	"'escalation-notice:' || inbound_messages.origin_key || '#' || inbound_messages.turn_op_ref";
const INBOUND_COLUMNS =
	"message_id, source, origin_key, origin_ref_json, body, engagement_json, images_json, history_json, state, received_at, turn_role, turn_epoch, turn_state, turn_op_ref, bound_session_id, dispatched_at, terminal_delivery_id";
/**
 * A Discord thread's starter message is the root row whose message id equals the
 * thread id. It must run before replies in that thread even when a reconciled
 * parent-channel row has a later `received_at` than a child already queued.
 */
const DISCORD_THREAD_STARTER_FIRST =
	"CASE WHEN json_extract(origin_ref_json, '$.platform') = 'discord' AND json_extract(origin_ref_json, '$.kind') = 'thread' AND json_extract(origin_ref_json, '$.conversationId') = message_id THEN 0 ELSE 1 END";

/** Persistence for inbound queueing, turn lifecycle, conversation context, and recall. */
export class InboxGroup {
	readonly #db: GroupDb;
	readonly #core: StoreCore;

	constructor(core: StoreCore) {
		this.#core = core;
		this.#db = core.groupDb("inbox");
	}

	discordSweptOrigin(messageId: string): string | undefined {
		return this.#core.metaGet(`discord-swept:${messageId}`);
	}

	/**
	 * Durable per-message decline receipt. Once a message was declined (or explicitly
	 * ingested as context-only), replay under a later policy must stay declined instead
	 * of opening the turn it was denied before. Kept alongside the swept-record identity
	 * evidence, independent of message bodies and inbox retention.
	 */
	chatDeclinedReceipt(platform: string, messageId: string, now = Date.now()): string | undefined {
		const key = `${CHAT_DECLINED_RECEIPT_PREFIX}${platform}:${messageId}`;
		const receipt = parseChatDeclinedReceipt(this.#core.metaGet(key));
		if (receipt === undefined) return undefined;
		if (now - receipt.recordedAt > HISTORY_RETENTION_MS) {
			this.#core.metaDelete(key);
			return undefined;
		}
		return receipt.originKey;
	}

	/**
	 * True when the id already has durable accepted inbound or swept identity evidence
	 * for this origin (including a Discord thread-root alias). A later context-only
	 * decline receipt must never supersede it.
	 */
	acceptedInboundEvidence(platform: string, messageId: string, originKey: string): boolean {
		const keys = dispositionOriginKeys(originKey, messageId).filter((key) => key.startsWith(`${platform}/`));
		if (keys.length === 0) return false;
		const placeholders = keys.map(() => "?").join(", ");
		const row = this.#db
			.prepare(
				`SELECT 1 FROM inbound_messages WHERE message_id = ? AND source = 'platform' AND origin_key IN (${placeholders}) LIMIT 1`,
			)
			.get(messageId, ...keys);
		if (row !== null) return true;
		if (platform === "discord") {
			const swept = this.discordSweptOrigin(messageId);
			return swept !== undefined && keys.includes(swept);
		}
		if (platform === "slack") return this.slackSweptOrigin(messageId) === originKey;
		return false;
	}

	/**
	 * Single-id classification authority scoped to one origin (including Discord
	 * thread-root aliases): accepted identity outranks a decline receipt, and evidence
	 * belonging to another origin is never disclosed.
	 */
	inboundDisposition(platform: string, messageId: string, originKey: string): "accepted" | "declined" | undefined {
		if (this.acceptedInboundEvidence(platform, messageId, originKey)) return "accepted";
		const receipt = this.chatDeclinedReceipt(platform, messageId);
		if (
			receipt !== undefined &&
			dispositionOriginKeys(originKey, messageId)
				.filter((key) => key.startsWith(`${platform}/`))
				.includes(receipt)
		)
			return "declined";
		return undefined;
	}

	recordChatDeclinedReceipt(platform: string, messageId: string, originKey: string, now = Date.now()): void {
		if (this.acceptedInboundEvidence(platform, messageId, originKey)) return;
		// Declined receipts are per-message evidence. Never let a caller from an unrelated
		// origin overwrite an existing receipt (or refresh its provenance); an equivalent
		// Discord thread-starter alias is already covered by dispositionOriginKeys.
		if (this.chatDeclinedReceipt(platform, messageId, now) !== undefined) return;
		this.#core.metaSet(
			`${CHAT_DECLINED_RECEIPT_PREFIX}${platform}:${messageId}`,
			JSON.stringify({ originKey, recordedAt: now }),
		);
	}

	/**
	 * Fail-closed per-message marker held while the pre-turn gate judges an engaged
	 * image. One left behind by a crash keeps replay from promoting the id.
	 */
	chatGatePending(platform: string, messageId: string, originKey: string): boolean {
		const raw = this.#core.metaGet(`${CHAT_GATE_PENDING_PREFIX}${platform}:${messageId}`);
		if (raw === undefined) return false;
		const parsed = parseChatDeclinedReceipt(raw);
		if (parsed === undefined) return true;
		return dispositionOriginKeys(originKey, messageId).includes(parsed.originKey);
	}

	recordChatGatePending(platform: string, messageId: string, originKey: string, now = Date.now()): void {
		this.#core.metaSet(
			`${CHAT_GATE_PENDING_PREFIX}${platform}:${messageId}`,
			JSON.stringify({ originKey, recordedAt: now }),
		);
	}

	clearChatGatePending(platform: string, messageId: string, originKey: string): void {
		const key = `${CHAT_GATE_PENDING_PREFIX}${platform}:${messageId}`;
		const parsed = parseChatDeclinedReceipt(this.#core.metaGet(key));
		if (parsed === undefined) return;
		if (!dispositionOriginKeys(originKey, messageId).includes(parsed.originKey)) return;
		this.#core.metaDelete(key);
	}

	/**
	 * Remember, once per database, which context rows predate durable decline receipts.
	 * Later rows need no guess: this version writes a receipt with every declined image.
	 */
	markLegacyContextFloor(): void {
		const { floor } = this.#db
			.prepare("SELECT COALESCE(MAX(context_row_id), 0) AS floor FROM conversation_context")
			.get() as { floor: number };
		this.#core.metaInsert(LEGACY_CONTEXT_FLOOR_KEY, String(floor));
	}

	/**
	 * Whether the id has a context row from before durable decline receipts. Such a row
	 * may be a declined image whose acknowledgement was lost, so an image replay must not
	 * promote it. Check accepted and declined evidence first.
	 */
	legacyContextMessage(platform: string, messageId: string, originKey: string): boolean {
		const floor = Number(this.#core.metaGet(LEGACY_CONTEXT_FLOOR_KEY) ?? 0);
		const keys = dispositionOriginKeys(originKey, messageId).filter((key) => key.startsWith(`${platform}/`));
		if (keys.length === 0) return false;
		const placeholders = keys.map(() => "?").join(", ");
		return (
			this.#db
				.prepare(
					`SELECT 1 FROM conversation_context WHERE message_id = ? AND origin_key IN (${placeholders}) AND context_row_id <= ? LIMIT 1`,
				)
				.get(messageId, ...keys, floor) !== null
		);
	}

	sweepChatDeclinedReceipts(cutoffIso: string, batch: number): { readonly removed: number; readonly more: boolean } {
		const cutoff = Date.parse(cutoffIso);
		if (!Number.isFinite(cutoff) || batch <= 0) return { removed: 0, more: false };
		// The JSON predicate runs in SQL so key discovery is bounded by the batch instead
		// of materializing the whole key range every sweep, for both decline receipts and
		// unresolved pending-gate markers.
		const sweepRange = (start: string, end: string, limit: number) => {
			const rows = this.#db
				.prepare(
					`SELECT key FROM meta
					WHERE key >= ? AND key < ?
						AND CASE WHEN json_valid(value) THEN
							CASE WHEN json_type(value, '$.originKey') = 'text'
								AND json_type(value, '$.recordedAt') IN ('integer', 'real')
							THEN json_extract(value, '$.recordedAt') END
						END < ?
					ORDER BY key LIMIT ?`,
				)
				.all(start, end, cutoff, limit + 1) as Array<{ key: string }>;
			let removed = 0;
			for (const { key } of rows) {
				if (removed >= limit) break;
				const parsed = parseChatDeclinedReceipt(this.#core.metaGet(key));
				if (parsed === undefined || parsed.recordedAt >= cutoff) continue;
				this.#core.metaDelete(key);
				removed++;
			}
			return { removed, more: rows.length > limit };
		};
		const declined = sweepRange(CHAT_DECLINED_RECEIPT_PREFIX, "chat-declined;", batch);
		const pending =
			declined.removed < batch
				? sweepRange(CHAT_GATE_PENDING_PREFIX, "chat-gate-pending;", batch - declined.removed)
				: { removed: 0, more: false };
		return { removed: declined.removed + pending.removed, more: declined.more || pending.more };
	}

	slackSweptOrigin(messageId: string): string | undefined {
		return this.#core.metaGet(`slack-swept:${messageId}`);
	}

	/**
	 * Migration 65 lands the `/monitor` command cutover. A pre-/monitor binary swept
	 * completed Slack rows without a durable identity marker, so messages older than
	 * the history retention window at that migration are legacy chat, not commands.
	 */
	slackMonitorCommandLegacyCutoffMs(): number | undefined {
		const appliedAt = this.#core.schemaMigrationAppliedAt(65);
		if (appliedAt === undefined) return undefined;
		const migratedAtMs = Date.parse(appliedAt);
		return Number.isFinite(migratedAtMs) ? migratedAtMs - HISTORY_RETENTION_MS : undefined;
	}

	discordSweptStarterParent(messageId: string): string | undefined {
		return this.#core.metaGet(`discord-starter-parent:${messageId}`);
	}

	discordLegacyStarterParent(messageId: string): string | undefined {
		return this.#core.metaGet(`discord-legacy-starter-parent:${messageId}`);
	}

	discordCompleted(originKey: string, messageId: string): boolean {
		return (
			this.#db
				.prepare(
					"SELECT 1 FROM inbound_messages WHERE message_id = ? AND origin_key = ? AND source = 'platform' AND state = 'done'",
				)
				.get(messageId, originKey) !== null
		);
	}

	/**
	 * Durable legacy-acknowledgement evidence for candidate ids in this database:
	 * accepted inbound rows or completion identity markers left when a completed
	 * platform row was swept are accepted evidence; declined receipts are reported
	 * separately. Pre-receipt context rows are positive context-only evidence too,
	 * but accepted identity outranks them and an explicit decline receipt is reported
	 * instead so the three sets stay disjoint. Ids with no evidence belong to none.
	 */
	inboundEvidence(
		platform: string,
		messageIds: readonly string[],
	): {
		readonly acceptedMessageIds: string[];
		readonly declinedMessageIds: string[];
		readonly legacyContextMessageIds: string[];
	} {
		if (messageIds.length === 0) return { acceptedMessageIds: [], declinedMessageIds: [], legacyContextMessageIds: [] };
		const placeholders = messageIds.map(() => "?").join(", ");
		const rows = this.#db
			.prepare(
				`SELECT DISTINCT message_id FROM inbound_messages WHERE message_id IN (${placeholders}) AND source = 'platform' AND origin_key LIKE ?`,
			)
			.all(...messageIds, `${platform}/%`) as Array<{ message_id: string }>;
		const accepted = new Set(rows.map((row) => row.message_id));
		const legacyFloor = Number(this.#core.metaGet(LEGACY_CONTEXT_FLOOR_KEY) ?? 0);
		const legacyContext = new Set<string>();
		if (Number.isFinite(legacyFloor) && legacyFloor > 0) {
			const contextRows = this.#db
				.prepare(
					`SELECT DISTINCT message_id FROM conversation_context WHERE message_id IN (${placeholders}) AND origin_key LIKE ? AND context_row_id <= ?`,
				)
				.all(...messageIds, `${platform}/%`, legacyFloor) as Array<{ message_id: string }>;
			for (const row of contextRows) legacyContext.add(row.message_id);
		}
		const acceptedMessageIds: string[] = [];
		const declinedMessageIds: string[] = [];
		const legacyContextMessageIds: string[] = [];
		for (const messageId of messageIds) {
			const swept =
				platform === "discord"
					? this.discordSweptOrigin(messageId)
					: platform === "slack"
						? this.slackSweptOrigin(messageId)
						: undefined;
			// Accepted identity outranks a decline receipt: a context-only receipt
			// written against an already-accepted id must not erase the accepted turn.
			if (accepted.has(messageId) || swept !== undefined) {
				acceptedMessageIds.push(messageId);
				continue;
			}
			if (this.chatDeclinedReceipt(platform, messageId) !== undefined) {
				declinedMessageIds.push(messageId);
				continue;
			}
			if (legacyContext.has(messageId)) legacyContextMessageIds.push(messageId);
		}
		return { acceptedMessageIds, declinedMessageIds, legacyContextMessageIds };
	}

	/** One inbound row by global message id, including the claim fences a retry must respect. */
	admissionMessage(messageId: string): InboundAdmissionRow | undefined {
		const row = this.#db
			.prepare(
				`SELECT ${INBOUND_COLUMNS}, send_attempted_at, send_context_json FROM inbound_messages WHERE message_id = ?`,
			)
			.get(messageId) as InboundAdmissionRow | null;
		return row ?? undefined;
	}

	/**
	 * Moves a pending, never-bound platform row and its conversation-context entry
	 * from the parent-channel origin that first accepted it to the thread-root
	 * origin a retry resolved to. Every claim fence is in the WHERE clause so a row
	 * that started dispatching is never moved underneath its actor; the caller
	 * retries those rows instead of reconciling them.
	 */
	reconcilePendingThreadRoot(
		tx: WriteTx,
		input: {
			readonly messageId: string;
			readonly fromOriginKey: string;
			readonly toOriginKey: string;
			readonly toOriginRefJson: string;
			readonly body: string;
			readonly engagementJson: string | null;
			readonly imagesJson: string | null;
			readonly historyJson: string | null;
		},
	): boolean {
		const changed = this.#db
			.prepare(
				`UPDATE inbound_messages
				 SET origin_key = ?, origin_ref_json = ?, body = ?, engagement_json = ?, images_json = ?, history_json = COALESCE(?, history_json)
				 WHERE message_id = ? AND origin_key = ? AND source = 'platform' AND state = 'pending'
				   AND turn_role IS NULL AND turn_epoch IS NULL AND turn_state IS NULL AND turn_op_ref IS NULL
				   AND bound_session_id IS NULL AND dispatched_at IS NULL AND send_attempted_at IS NULL
				   AND send_context_json IS NULL AND terminal_delivery_id IS NULL`,
			)
			.run(
				tx,
				input.toOriginKey,
				input.toOriginRefJson,
				input.body,
				input.engagementJson,
				input.imagesJson,
				input.historyJson,
				input.messageId,
				input.fromOriginKey,
			).changes;
		if (changed !== 1) return false;
		this.#db
			.prepare("UPDATE conversation_context SET origin_key = ?, body = ? WHERE message_id = ? AND origin_key = ?")
			.run(tx, input.toOriginKey, input.body, input.messageId, input.fromOriginKey);
		return true;
	}

	/**
	 * Preserves a joined-thread history snapshot supplied by a retrying root whose
	 * terminal row already ran under the parent-channel origin. The root is not
	 * redisplayed; the first turn in the joined thread reads it as reference context.
	 */
	retainTerminalThreadRootHistory(
		tx: WriteTx,
		input: { readonly messageId: string; readonly originKey: string; readonly historyJson: string },
	): boolean {
		return (
			this.#db
				.prepare(
					`UPDATE inbound_messages SET history_json = ?
					 WHERE message_id = ? AND origin_key = ? AND source = 'platform' AND state = 'done'`,
				)
				.run(tx, input.historyJson, input.messageId, input.originKey).changes === 1
		);
	}

	originTriggeredTurn(originKey: string): boolean {
		return (
			this.#db
				.prepare("SELECT 1 AS n FROM inbound_messages WHERE origin_key = ? AND turn_role = 'trigger' LIMIT 1")
				.get(originKey) !== null
		);
	}

	/**
	 * Whether `messageId` joined a turn on this origin, either as itself or through an edit of
	 * it. An edit is stored as its own row (`edit:<id>:<hash>`, see `editedOriginalId`), so a
	 * message that only became a turn once the user edited a mention into it has no row under
	 * its platform id; the edit row is the evidence that the persona answered it.
	 */
	messageJoinedTurn(originKey: string, messageId: string): boolean {
		return (
			this.#db
				.prepare(
					`SELECT 1 AS n FROM inbound_messages
					 WHERE origin_key = ? AND turn_role IN ('trigger', 'steer')
					   AND (message_id = ? OR (substr(message_id, 1, 5) = 'edit:'
					        AND substr(message_id, 6, length(message_id) - ${EDIT_ID_AFFIX_LENGTH}) = ?))
					 LIMIT 1`,
				)
				.get(originKey, messageId, messageId) !== null
		);
	}

	isThreadMuted(threadOriginKey: string): boolean {
		return (
			this.#db.prepare("SELECT 1 AS n FROM thread_mutes WHERE thread_origin_key = ? LIMIT 1").get(threadOriginKey) !==
			null
		);
	}

	muteThread(tx: WriteTx, threadOriginKey: string): void {
		const stmt = this.#db.prepare("INSERT OR IGNORE INTO thread_mutes (thread_origin_key, muted_at) VALUES (?, ?)");
		stmt.run(tx, threadOriginKey, new Date().toISOString());
	}

	unmuteThread(tx: WriteTx, threadOriginKey: string): void {
		const stmt = this.#db.prepare("DELETE FROM thread_mutes WHERE thread_origin_key = ?");
		stmt.run(tx, threadOriginKey);
	}

	stateCounts(): Array<{ state: string; n: number }> {
		return this.#db.prepare("SELECT state, COUNT(*) AS n FROM inbound_messages GROUP BY state").all() as Array<{
			state: string;
			n: number;
		}>;
	}

	unquarantinedOrigins(): string[] {
		return (
			this.#db
				.prepare(
					"SELECT DISTINCT origin_key FROM inbound_messages i WHERE NOT EXISTS (SELECT 1 FROM broker_quarantine q WHERE q.kind = 'inbound' AND q.subject_id = i.message_id)",
				)
				.all() as Array<{ origin_key: string }>
		).map((row) => row.origin_key);
	}

	openCount(): number {
		return (
			(
				this.#db
					.prepare(
						`SELECT COUNT(*) AS n FROM inbound_messages WHERE (state <> 'done' OR turn_state IN ('bound','accepted')) AND ${REPLAYABLE_INBOUND}`,
					)
					.get() as { n: number } | null
			)?.n ?? 0
		);
	}

	pendingByOrigin(): Array<{
		origin_key: string;
		n: number;
		oldest_unbound_received_at: string | null;
		active: number;
	}> {
		return this.#db
			.prepare(
				`SELECT origin_key, COUNT(*) AS n,
					MIN(CASE WHEN turn_state IS NULL THEN received_at END) AS oldest_unbound_received_at,
					SUM(CASE WHEN turn_role = 'trigger' AND turn_state IN ('bound', 'accepted') THEN 1 ELSE 0 END) AS active
				FROM inbound_messages WHERE state = 'pending' AND ${REPLAYABLE_INBOUND} GROUP BY origin_key`,
			)
			.all() as Array<{ origin_key: string; n: number; oldest_unbound_received_at: string | null; active: number }>;
	}

	enqueue(
		tx: WriteTx,
		row: {
			readonly messageId: string;
			readonly originKey: string;
			readonly originRefJson: string;
			readonly body: string;
			readonly engagementJson?: string | null;
			readonly imagesJson?: string | null;
			readonly historyJson?: string | null;
			readonly receivedAt?: string;
			readonly source?: "platform" | "lane_report";
		},
	): boolean {
		const receivedAt = row.receivedAt ?? new Date().toISOString();
		if (!Number.isFinite(Date.parse(receivedAt))) throw new Error("inbound receivedAt must be an ISO timestamp");
		const source = row.source ?? "platform";
		if (source === "lane_report" && row.engagementJson !== undefined && row.engagementJson !== null)
			throw new Error("lane report inbound rows cannot carry engagement metadata");
		let imagesJson = row.imagesJson ?? null;
		if (imagesJson !== null) {
			let images: unknown;
			try {
				images = JSON.parse(imagesJson);
			} catch {
				throw new Error("inbound imagesJson must be valid JSON");
			}
			if (!Array.isArray(images)) throw new Error("inbound imagesJson must contain a JSON array");
			if (images.length === 0) imagesJson = null;
		}
		if (source === "lane_report" && imagesJson !== null)
			throw new Error("lane report inbound rows cannot carry images");
		let historyJson = row.historyJson ?? null;
		if (historyJson !== null) {
			let history: unknown;
			try {
				history = JSON.parse(historyJson);
			} catch {
				throw new Error("inbound historyJson must be valid JSON");
			}
			if (!Array.isArray(history)) throw new Error("inbound historyJson must contain a JSON array");
			if (history.length === 0) historyJson = null;
		}
		if (source === "lane_report" && historyJson !== null)
			throw new Error("lane report inbound rows cannot carry a history snapshot");
		return (
			this.#db
				.prepare(
					"INSERT INTO inbound_messages (message_id, source, origin_key, origin_ref_json, body, engagement_json, images_json, history_json, state, received_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?) ON CONFLICT(message_id) DO NOTHING",
				)
				.run(
					tx,
					row.messageId,
					source,
					row.originKey,
					row.originRefJson,
					row.body,
					row.engagementJson ?? null,
					imagesJson,
					historyJson,
					receivedAt,
				).changes > 0
		);
	}

	registerWatch(
		tx: WriteTx,
		input: {
			readonly watchId: string;
			readonly watcherOriginKey: string;
			readonly watcherOriginRefJson: string;
			readonly watchedOriginKey: string;
			readonly watchedOriginRefJson: string;
			readonly handoffChainJson: string;
			readonly reason: string;
			readonly registeredAt: string;
			readonly expiresAt: string;
		},
	): WatchRegistration {
		if (!input.watchId.trim()) throw new Error("watch id must not be empty");
		if (!Number.isFinite(Date.parse(input.registeredAt)) || !Number.isFinite(Date.parse(input.expiresAt)))
			throw new Error("watch timestamps must be valid ISO timestamps");
		if (Date.parse(input.expiresAt) <= Date.parse(input.registeredAt))
			throw new Error("watch expiry must be after registration");
		this.#db
			.prepare(
				"UPDATE cross_session_watches SET state = 'expired' WHERE watcher_origin_key = ? AND watched_origin_key = ? AND state = 'pending' AND expires_at <= ?",
			)
			.run(tx, input.watcherOriginKey, input.watchedOriginKey, input.registeredAt);

		const byId = this.#watch(input.watchId);
		if (byId) return { kind: "replayed", watch: byId };
		const existing = this.#db
			.prepare(
				"SELECT watch_id, watcher_origin_key, watcher_origin_ref_json, watched_origin_key, watched_origin_ref_json, handoff_chain_json, reason, expires_at, state, registered_at, triggered_message_id, triggered_at FROM cross_session_watches WHERE watcher_origin_key = ? AND watched_origin_key = ? AND state = 'pending'",
			)
			.get(input.watcherOriginKey, input.watchedOriginKey) as CrossSessionWatchRow | null;
		if (existing) return { kind: "already_watching", watch: existing };

		this.#db
			.prepare(
				"INSERT INTO cross_session_watches (watch_id, watcher_origin_key, watcher_origin_ref_json, watched_origin_key, watched_origin_ref_json, handoff_chain_json, reason, expires_at, state, registered_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?)",
			)
			.run(
				tx,
				input.watchId,
				input.watcherOriginKey,
				input.watcherOriginRefJson,
				input.watchedOriginKey,
				input.watchedOriginRefJson,
				input.handoffChainJson,
				input.reason,
				input.expiresAt,
				input.registeredAt,
			);
		return { kind: "registered", watch: this.#watch(input.watchId) as CrossSessionWatchRow };
	}

	claimWatchesForOrigin(
		tx: WriteTx,
		watchedOriginKey: string,
		sourceMessageId: string,
		at: string,
	): CrossSessionWatchRow[] {
		if (!Number.isFinite(Date.parse(at))) throw new Error("watch match time must be a valid ISO timestamp");
		this.#db
			.prepare(
				"UPDATE cross_session_watches SET state = 'expired' WHERE watched_origin_key = ? AND state = 'pending' AND expires_at <= ?",
			)
			.run(tx, watchedOriginKey, at);
		const pending = this.#db
			.prepare(
				"SELECT watch_id, watcher_origin_key, watcher_origin_ref_json, watched_origin_key, watched_origin_ref_json, handoff_chain_json, reason, expires_at, state, registered_at, triggered_message_id, triggered_at FROM cross_session_watches WHERE watched_origin_key = ? AND state = 'pending' AND expires_at > ? ORDER BY registered_at, watch_id",
			)
			.all(watchedOriginKey, at) as CrossSessionWatchRow[];
		const claimed: CrossSessionWatchRow[] = [];
		for (const watch of pending) {
			const changes = this.#db
				.prepare(
					"UPDATE cross_session_watches SET state = 'fired', triggered_message_id = ?, triggered_at = ? WHERE watch_id = ? AND state = 'pending' AND expires_at > ?",
				)
				.run(tx, sourceMessageId, at, watch.watch_id, at).changes;
			if (changes === 1)
				claimed.push({ ...watch, state: "fired", triggered_message_id: sourceMessageId, triggered_at: at });
		}
		return claimed;
	}

	sweepWatches(
		tx: WriteTx,
		cutoffs: { readonly now: string; readonly historyCutoff: string; readonly batch: number },
	): { readonly deleted: number; readonly more: boolean } {
		const expired = this.#db
			.prepare(
				"UPDATE cross_session_watches SET state = 'expired' WHERE watch_id IN (SELECT watch_id FROM cross_session_watches WHERE state = 'pending' AND expires_at <= ? LIMIT ?)",
			)
			.run(tx, cutoffs.now, cutoffs.batch).changes;
		const moreExpired =
			this.#db
				.prepare("SELECT 1 AS n FROM cross_session_watches WHERE state = 'pending' AND expires_at <= ? LIMIT 1")
				.get(cutoffs.now) !== null;
		const deleted = this.#db
			.prepare(
				"DELETE FROM cross_session_watches WHERE watch_id IN (SELECT watch_id FROM cross_session_watches WHERE state <> 'pending' AND COALESCE(triggered_at, expires_at) < ? LIMIT ?)",
			)
			.run(tx, cutoffs.historyCutoff, cutoffs.batch).changes;
		const moreDeleted =
			this.#db
				.prepare(
					"SELECT 1 AS n FROM cross_session_watches WHERE state <> 'pending' AND COALESCE(triggered_at, expires_at) < ? LIMIT 1",
				)
				.get(cutoffs.historyCutoff) !== null;
		return { deleted, more: expired >= cutoffs.batch || moreExpired || deleted >= cutoffs.batch || moreDeleted };
	}

	watchRows(): CrossSessionWatchRow[] {
		return this.#db
			.prepare(
				"SELECT watch_id, watcher_origin_key, watcher_origin_ref_json, watched_origin_key, watched_origin_ref_json, handoff_chain_json, reason, expires_at, state, registered_at, triggered_message_id, triggered_at FROM cross_session_watches ORDER BY registered_at, watch_id",
			)
			.all() as CrossSessionWatchRow[];
	}

	#watch(watchId: string): CrossSessionWatchRow | undefined {
		return (
			(this.#db
				.prepare(
					"SELECT watch_id, watcher_origin_key, watcher_origin_ref_json, watched_origin_key, watched_origin_ref_json, handoff_chain_json, reason, expires_at, state, registered_at, triggered_message_id, triggered_at FROM cross_session_watches WHERE watch_id = ?",
				)
				.get(watchId) as CrossSessionWatchRow | null) ?? undefined
		);
	}

	pendingOldest(originKey: string): InboundMessageRow | undefined {
		const row = this.#db
			.prepare(
				`SELECT ${INBOUND_COLUMNS} FROM inbound_messages WHERE origin_key = ? AND state = 'pending' AND turn_state IS NULL AND ${REPLAYABLE_INBOUND} ORDER BY ${DISCORD_THREAD_STARTER_FIRST}, received_at, rowid LIMIT 1`,
			)
			.get(originKey) as InboundMessageRow | null;
		return row ?? undefined;
	}

	/**
	 * Oldest pending row that may be steered into an in-flight turn. Agent-run
	 * notices stay queued for their own turn: their often-silent reply would
	 * otherwise land after the conversation's answer (#980).
	 */
	pendingOldestSteerable(originKey: string): InboundMessageRow | undefined {
		const row = this.#db
			.prepare(
				`SELECT ${INBOUND_COLUMNS} FROM inbound_messages WHERE origin_key = ? AND state = 'pending' AND turn_state IS NULL AND ${REPLAYABLE_INBOUND} AND NOT (source = 'lane_report' AND message_id LIKE 'agent-run/%') ORDER BY ${DISCORD_THREAD_STARTER_FIRST}, received_at, rowid LIMIT 1`,
			)
			.get(originKey) as InboundMessageRow | null;
		return row ?? undefined;
	}

	/** Any prompt journal entry contradicts a missing send stamp; fail closed across authorities. */
	promptJournalPresent(opRef: string): boolean {
		return (
			this.#db
				.prepare("SELECT 1 FROM broker_operations WHERE operation = 'turn.prompt' AND operation_ref = ? LIMIT 1")
				.get(opRef) !== null
		);
	}

	/** Only triggers own terminal receipts. Held steers have separate recovery after terminal. */
	reconciliationCandidates(cutoff: string, cursor: string): InboundMessageRow[] {
		return this.#db
			.prepare(`SELECT ${INBOUND_COLUMNS} FROM inbound_messages
			WHERE state = 'pending' AND turn_role = 'trigger' AND turn_state IN ('bound', 'accepted')
			AND turn_epoch IS NOT NULL AND +turn_op_ref IS NOT NULL AND received_at <= ?
			AND ${REPLAYABLE_INBOUND}
			ORDER BY (received_at, message_id) <= (json_extract(?, '$[0]'), json_extract(?, '$[1]')),
				received_at, message_id LIMIT 100`)
			.all(cutoff, cursor, cursor) as InboundMessageRow[];
	}

	/**
	 * Private operator evidence, not a ledger export: at most 100 receipts / 64 KiB
	 * of JSON, held first, then newest checkedAt, with key as a stable tie-breaker.
	 * Oversized receipts are omitted whole, never stripped of evidence. SQL bounds
	 * both row materialization and bytes before JSON reaches the process.
	 * This is projection compaction only: every durable receipt survives inbox
	 * retention, including omitted/held receipts and the keys suppressing replay.
	 * No age-based deletion is safe evidence of resolution; cycle reads never prune.
	 */
	reconciliationReceipts(): InboxReconciliationReceipt[] {
		const maxBytes = 64 * 1024;
		const rows = this.#db
			.prepare(`SELECT value FROM (
				SELECT *, SUM(bytes + 1) OVER (
					ORDER BY held DESC, checked_at DESC, key ROWS UNBOUNDED PRECEDING
				) AS total_bytes FROM (
					SELECT key, value, length(CAST(value AS BLOB)) AS bytes,
						json_extract(value, '$.outcome') = 'held' AS held,
						json_extract(value, '$.checkedAt') AS checked_at
					FROM meta WHERE key >= ? AND key < ?
					AND length(CAST(value AS BLOB)) <= ?
					ORDER BY held DESC, checked_at DESC, key LIMIT 100
				)
			) WHERE total_bytes + 1 <= ?
			ORDER BY held DESC, checked_at DESC, key`)
			.all(INBOX_RECONCILIATION_PREFIX, "inbox_reconciliation;", maxBytes - 2, maxBytes) as Array<{
			value: string;
		}>;
		const receipts: InboxReconciliationReceipt[] = [];
		let bytes = 2;
		for (const row of rows) {
			const receipt = JSON.parse(row.value) as InboxReconciliationReceipt;
			const size = Buffer.byteLength(JSON.stringify(receipt)) + (receipts.length === 0 ? 0 : 1);
			if (bytes + size > maxBytes) break;
			receipts.push(receipt);
			bytes += size;
		}
		return receipts;
	}

	hasPendingAgentRunNotice(originKey: string): boolean {
		return (
			this.#db
				.prepare(`SELECT 1 FROM inbound_messages WHERE origin_key = ? AND source = 'lane_report'
			AND message_id LIKE 'agent-run/%' AND state = 'pending' AND turn_state IS NULL AND ${REPLAYABLE_INBOUND} LIMIT 1`)
				.get(originKey) !== null
		);
	}

	bindTurn(
		tx: WriteTx,
		input: {
			readonly messageId: string;
			readonly originKey: string;
			readonly epoch: number;
			readonly opRef: string;
			readonly sessionId: string;
			readonly dispatchedAt?: string;
		},
	): InboundMessageRow {
		if (!Number.isSafeInteger(input.epoch) || input.epoch < 0)
			throw new Error("turn epoch must be a non-negative integer");
		if (!input.sessionId) throw new Error("turn session id must not be empty");
		this.#assertNotQuarantined(input.messageId);
		this.#assertReplayableTurn(input.opRef);
		const existing = this.#db
			.prepare(
				"SELECT COUNT(*) AS n FROM inbound_messages WHERE origin_key = ? AND turn_epoch = ? AND turn_role = 'trigger' AND turn_state IN ('bound', 'accepted')",
			)
			.get(input.originKey, input.epoch) as { n: number } | null;
		if ((existing?.n ?? 0) > 0) throw new InboundTurnConflictError(input.originKey, input.epoch);
		const changes = this.#db
			.prepare(
				"UPDATE inbound_messages SET turn_role = 'trigger', turn_epoch = ?, turn_state = 'bound', turn_op_ref = ?, bound_session_id = ?, dispatched_at = ?, send_attempted_at = NULL, send_context_json = NULL, terminal_delivery_id = NULL WHERE message_id = ? AND origin_key = ? AND state = 'pending' AND turn_state IS NULL",
			)
			.run(
				tx,
				input.epoch,
				input.opRef,
				input.sessionId,
				input.dispatchedAt ?? new Date().toISOString(),
				input.messageId,
				input.originKey,
			).changes;
		if (changes !== 1) throw new Error(`inbound ${input.messageId} is not a pending unbound row`);
		return this.turnRow(input.opRef) as InboundMessageRow;
	}

	/**
	 * Durable send intent (#685): stamped immediately before the prompt is
	 * handed to the broker. A bound trigger without it provably never reached
	 * `turn.prompt` and is requeued; with it, only reconcile may settle it.
	 * `contextMessageIds` claims the conversation-context rows the prompt
	 * rendered (#686): once the prompt may have landed they belong to this op.
	 */
	markSendAttempted(
		tx: WriteTx,
		opRef: string,
		contextMessageIds: readonly string[] = [],
		at: string = new Date().toISOString(),
	): boolean {
		return (
			this.#db
				.prepare(
					"UPDATE inbound_messages SET send_attempted_at = COALESCE(send_attempted_at, ?), send_context_json = COALESCE(send_context_json, ?) WHERE turn_op_ref = ? AND turn_role = 'trigger' AND state = 'pending' AND turn_state = 'bound'",
				)
				.run(tx, at, JSON.stringify([...new Set(contextMessageIds)]), opRef).changes === 1
		);
	}

	/** Durable steer send intent: stamped at the pre-write fence so disposal cannot cancel a write that may have landed. */
	markSteerSendAttempted(
		tx: WriteTx,
		input: {
			readonly messageId: string;
			readonly originKey: string;
			readonly opRef: string;
			readonly at?: string;
		},
	): boolean {
		return (
			this.#db
				.prepare(
					"UPDATE inbound_messages SET send_attempted_at = COALESCE(send_attempted_at, ?) WHERE message_id = ? AND origin_key = ? AND turn_role = 'steer' AND state = 'pending' AND turn_state = 'bound' AND turn_op_ref = ?",
				)
				.run(tx, input.at ?? new Date().toISOString(), input.messageId, input.originKey, input.opRef).changes === 1
		);
	}

	sendAttemptedForMessage(messageId: string, originKey: string): string | undefined {
		return (
			(
				this.#db
					.prepare("SELECT send_attempted_at FROM inbound_messages WHERE message_id = ? AND origin_key = ?")
					.get(messageId, originKey) as { send_attempted_at: string | null } | null
			)?.send_attempted_at ?? undefined
		);
	}

	/**
	 * Conversation-context ids a sent op owns: those its prompt claimed, its
	 * trigger, and every steer attributed to it (with the original id of an edit).
	 */
	sentContextIds(opRef: string): string[] {
		const trigger = this.#db
			.prepare(
				"SELECT message_id, send_context_json FROM inbound_messages WHERE turn_op_ref = ? AND turn_role = 'trigger'",
			)
			.get(opRef) as { message_id: string; send_context_json: string | null } | null;
		if (!trigger) throw new Error(`turn ${opRef} has no trigger`);
		// Every stamped trigger carries an explicit claim (schema 39 claims legacy
		// ones at upgrade); a missing or malformed claim is corruption.
		if (trigger.send_context_json === null) throw new Error(`turn ${opRef} has no send context claim`);
		const claimed: unknown = JSON.parse(trigger.send_context_json);
		if (!Array.isArray(claimed) || !claimed.every((id) => typeof id === "string"))
			throw new Error(`turn ${opRef} has a malformed send context claim`);
		const ids = new Set<string>([trigger.message_id, ...claimed]);
		const editedTrigger = editedOriginalId(trigger.message_id);
		if (editedTrigger) ids.add(editedTrigger);
		const steers = this.#db
			.prepare("SELECT message_id FROM inbound_messages WHERE turn_op_ref = ? AND turn_role = 'steer'")
			.all(opRef) as Array<{ message_id: string }>;
		for (const steer of steers) {
			ids.add(steer.message_id);
			const original = editedOriginalId(steer.message_id);
			if (original) ids.add(original);
		}
		return [...ids];
	}

	sendAttemptedAt(opRef: string): string | undefined {
		return (
			(
				this.#db
					.prepare("SELECT send_attempted_at FROM inbound_messages WHERE turn_op_ref = ? AND turn_role = 'trigger'")
					.get(opRef) as { send_attempted_at: string | null } | null
			)?.send_attempted_at ?? undefined
		);
	}

	sendAttempted(opRef: string): boolean {
		return this.sendAttemptedAt(opRef) !== undefined;
	}

	turnAccept(tx: WriteTx, opRef: string): boolean {
		const accepted =
			this.#db
				.prepare(
					"UPDATE inbound_messages SET turn_state = 'accepted' WHERE turn_op_ref = ? AND turn_role = 'trigger' AND state = 'pending' AND turn_state = 'bound'",
				)
				.run(tx, opRef).changes > 0;
		if (accepted)
			this.#db
				.prepare(
					"UPDATE inbound_messages SET state = 'done', turn_state = 'done' WHERE turn_op_ref = ? AND turn_role = 'steer' AND state = 'pending' AND turn_state = 'bound'",
				)
				.run(tx, opRef);
		return accepted;
	}

	turnDispatchedAt(opRef: string): string | undefined {
		return (
			(
				this.#db
					.prepare("SELECT dispatched_at FROM inbound_messages WHERE turn_op_ref = ? AND turn_role = 'trigger'")
					.get(opRef) as { dispatched_at: string | null } | null
			)?.dispatched_at ?? undefined
		);
	}

	claimTerminal(tx: WriteTx, opRef: string, part: number, deliveryId: string): string {
		if (!Number.isSafeInteger(part) || part < 0)
			throw new Error("terminal delivery part must be a non-negative integer");
		this.#assertNotQuarantinedByOpRef(opRef);
		const row = this.#db
			.prepare("SELECT terminal_delivery_id FROM inbound_messages WHERE turn_op_ref = ? AND turn_role = 'trigger'")
			.get(opRef) as { terminal_delivery_id: string | null } | null;
		if (!row) throw new Error(`turn ${opRef} has no trigger`);
		let claims: Record<string, string> = {};
		if (row.terminal_delivery_id) {
			try {
				const parsed: unknown = JSON.parse(row.terminal_delivery_id);
				if (typeof parsed === "object" && parsed !== null && !Array.isArray(parsed))
					claims = parsed as Record<string, string>;
			} catch {
				claims = {};
			}
		}
		const key = String(part);
		const owner = claims[key];
		if (owner) return owner;
		delete claims.none;
		claims[key] = deliveryId;
		this.#db
			.prepare("UPDATE inbound_messages SET terminal_delivery_id = ? WHERE turn_op_ref = ? AND turn_role = 'trigger'")
			.run(tx, JSON.stringify(claims), opRef);
		return deliveryId;
	}

	/**
	 * Link the automatic summon-mirror delivery to the source trigger's terminal
	 * claim under an auxiliary key (ignored by terminalDeliveryIds) so outbox
	 * pruning keeps the confirmed mirror receipt while the trigger is still
	 * recoverable. Sealed terminal-plan validation accepts this auxiliary key
	 * alongside the numeric terminal part slots.
	 */
	linkSummonMirror(tx: WriteTx, opRef: string, deliveryId: string): void {
		this.#assertNotQuarantinedByOpRef(opRef);
		const row = this.#db
			.prepare("SELECT terminal_delivery_id FROM inbound_messages WHERE turn_op_ref = ? AND turn_role = 'trigger'")
			.get(opRef) as { terminal_delivery_id: string | null } | null;
		if (!row) throw new Error(`turn ${opRef} has no trigger`);
		let claims: Record<string, string> = {};
		if (row.terminal_delivery_id) {
			try {
				const parsed: unknown = JSON.parse(row.terminal_delivery_id);
				if (typeof parsed === "object" && parsed !== null && !Array.isArray(parsed))
					claims = parsed as Record<string, string>;
			} catch {
				claims = {};
			}
		}
		if (claims[SUMMON_MIRROR_CLAIM_KEY] === deliveryId) return;
		claims[SUMMON_MIRROR_CLAIM_KEY] = deliveryId;
		this.#db
			.prepare("UPDATE inbound_messages SET terminal_delivery_id = ? WHERE turn_op_ref = ? AND turn_role = 'trigger'")
			.run(tx, JSON.stringify(claims), opRef);
	}

	markUnlinked(tx: WriteTx, opRef: string, reason: TerminalUnlinkedReason): void {
		this.#db
			.prepare(
				"UPDATE inbound_messages SET terminal_delivery_id = ? WHERE turn_op_ref = ? AND turn_role = 'trigger' AND terminal_delivery_id IS NULL",
			)
			.run(tx, JSON.stringify({ none: reason }), opRef);
	}

	terminalLinkAudit(sinceIso: string): { done: number; unlinked: number } {
		const row = this.#db
			.prepare(
				"SELECT COUNT(*) AS done, SUM(terminal_delivery_id IS NULL) AS unlinked FROM inbound_messages WHERE turn_role = 'trigger' AND turn_state = 'done' AND dispatched_at >= ?",
			)
			.get(sinceIso) as { done: number; unlinked: number | null } | null;
		return { done: row?.done ?? 0, unlinked: row?.unlinked ?? 0 };
	}

	turnComplete(tx: WriteTx, opRef: string, unlinkedReason: TerminalUnlinkedReason = "no_delivery"): number {
		const unlinked = JSON.stringify({ none: unlinkedReason });
		const completed = this.#db
			.prepare(
				"UPDATE inbound_messages SET state = 'done', turn_state = 'done', terminal_delivery_id = COALESCE(terminal_delivery_id, ?) WHERE turn_op_ref = ? AND turn_role = 'trigger' AND state = 'pending' AND turn_state IN ('bound', 'accepted')",
			)
			.run(tx, unlinked, opRef).changes;
		if (completed === 0) {
			this.#db
				.prepare(
					"UPDATE inbound_messages SET terminal_delivery_id = ? WHERE turn_op_ref = ? AND turn_role = 'trigger' AND turn_state = 'done' AND terminal_delivery_id IS NULL",
				)
				.run(tx, unlinked, opRef);
		}
		return completed;
	}

	turnRequeue(tx: WriteTx, opRef: string): number {
		return this.#db
			.prepare(
				"UPDATE inbound_messages SET turn_role = NULL, turn_epoch = NULL, turn_state = NULL, turn_op_ref = NULL, bound_session_id = NULL, dispatched_at = NULL, send_attempted_at = NULL, send_context_json = NULL, terminal_delivery_id = NULL WHERE turn_op_ref = ? AND state = 'pending' AND (turn_role = 'trigger' OR (turn_role = 'steer' AND turn_state = 'bound'))",
			)
			.run(tx, opRef).changes;
	}

	steerIssued(
		tx: WriteTx,
		input: { readonly messageId: string; readonly epoch: number; readonly opRef: string },
	): boolean {
		this.#assertNotQuarantined(input.messageId);
		this.#assertReplayableTurn(input.opRef);
		return (
			this.#db
				.prepare(
					"UPDATE inbound_messages SET turn_role = 'steer', turn_epoch = ?, turn_state = 'bound', turn_op_ref = ? WHERE message_id = ? AND state = 'pending' AND (turn_state IS NULL OR (turn_role = 'steer' AND turn_state = 'bound' AND turn_op_ref = ?))",
				)
				.run(tx, input.epoch, input.opRef, input.messageId, input.opRef).changes === 1
		);
	}

	/**
	 * Closes the origin's pending, unbound inbound rows whose exact message a
	 * held op's prompt carried as context: they may already have been acted on
	 * by that op, so they become its done input instead of a fresh trigger
	 * (#686, #698 review). An edit row carries new text, and an image row carries
	 * media absent from the text context; both stay pending.
	 */
	closeClaimedPending(
		tx: WriteTx,
		input: {
			readonly originKey: string;
			readonly epoch: number;
			readonly opRef: string;
			readonly messageIds: readonly string[];
		},
	): InboundMessageRow[] {
		const closed: InboundMessageRow[] = [];
		for (const messageId of new Set(input.messageIds)) {
			const row = this.#db
				.prepare(
					`SELECT ${INBOUND_COLUMNS} FROM inbound_messages WHERE message_id = ? AND origin_key = ? AND state = 'pending' AND turn_state IS NULL`,
				)
				.get(messageId, input.originKey) as InboundMessageRow | null;
			if (!row) continue;
			this.#assertNotQuarantined(messageId);
			if (row.images_json !== null) continue;
			this.#db
				.prepare(
					"UPDATE inbound_messages SET state = 'done', turn_role = 'steer', turn_epoch = ?, turn_state = 'done', turn_op_ref = ? WHERE message_id = ? AND state = 'pending' AND turn_state IS NULL",
				)
				.run(tx, input.epoch, input.opRef, messageId);
			closed.push(row);
		}
		return closed;
	}

	steerAccepted(
		tx: WriteTx,
		input: {
			readonly messageId: string;
			readonly epoch: number;
			readonly opRef: string;
			readonly contextMessageId?: string;
		},
	): boolean {
		const accepted =
			this.#db
				.prepare(
					"UPDATE inbound_messages SET state = 'done', turn_role = 'steer', turn_epoch = ?, turn_state = 'done', turn_op_ref = ? WHERE message_id = ? AND state = 'pending' AND (turn_state IS NULL OR (turn_role = 'steer' AND turn_state = 'bound' AND turn_op_ref = ?))",
				)
				.run(tx, input.epoch, input.opRef, input.messageId, input.opRef).changes === 1;
		if (accepted && input.contextMessageId)
			this.#db
				.prepare("UPDATE conversation_context SET consumed_at = ? WHERE message_id = ? AND consumed_at IS NULL")
				.run(tx, new Date().toISOString(), input.contextMessageId);
		return accepted;
	}

	steerRefused(tx: WriteTx, messageId: string, opRef: string): boolean {
		return (
			this.#db
				.prepare(
					"UPDATE inbound_messages SET turn_role = NULL, turn_epoch = NULL, turn_state = NULL, turn_op_ref = NULL, send_attempted_at = NULL, send_context_json = NULL WHERE message_id = ? AND state = 'pending' AND turn_role = 'steer' AND turn_state = 'bound' AND turn_op_ref = ?",
				)
				.run(tx, messageId, opRef).changes === 1
		);
	}

	steerAbandoned(tx: WriteTx, messageId: string, opRef: string, contextMessageId?: string): boolean {
		const closed =
			this.#db
				.prepare(
					"UPDATE inbound_messages SET state = 'done', turn_state = 'done' WHERE message_id = ? AND state = 'pending' AND turn_role = 'steer' AND turn_state = 'bound' AND turn_op_ref = ?",
				)
				.run(tx, messageId, opRef).changes === 1;
		if (closed && contextMessageId)
			this.#db
				.prepare("UPDATE conversation_context SET consumed_at = ? WHERE message_id = ? AND consumed_at IS NULL")
				.run(tx, new Date().toISOString(), contextMessageId);
		return closed;
	}

	steersHeldAfterTerminal(originKey: string): readonly InboundMessageRow[] {
		return this.#db
			.prepare(
				`SELECT ${INBOUND_COLUMNS} FROM inbound_messages WHERE origin_key = ? AND turn_role = 'steer' AND state = 'pending' AND turn_state = 'bound' AND ${REPLAYABLE_INBOUND} AND EXISTS (SELECT 1 FROM inbound_messages t WHERE t.turn_op_ref = inbound_messages.turn_op_ref AND t.turn_role = 'trigger' AND t.turn_state = 'done') ORDER BY received_at, rowid`,
			)
			.all(originKey) as InboundMessageRow[];
	}

	steersHeld(opRef: string): readonly InboundMessageRow[] {
		return this.#db
			.prepare(
				`SELECT ${INBOUND_COLUMNS} FROM inbound_messages WHERE turn_op_ref = ? AND turn_role = 'steer' AND state = 'pending' AND turn_state = 'bound' AND ${REPLAYABLE_INBOUND} ORDER BY received_at, rowid`,
			)
			.all(opRef) as InboundMessageRow[];
	}

	openHoldPage(prefix: string, offset: number, limit: number) {
		return this.#db
			.prepare(`SELECT i.origin_key, i.turn_epoch, i.turn_op_ref, i.bound_session_id
			FROM meta m JOIN inbound_messages i ON i.turn_op_ref = substr(m.key, length(?) + 1)
			WHERE m.key >= ? AND m.key < ? AND i.turn_role = 'trigger'
				AND i.state = 'pending' AND i.turn_state IN ('bound','accepted')
			ORDER BY m.key LIMIT ? OFFSET ?`)
			.all(prefix, prefix, `${prefix}\uffff`, limit, offset) as Array<{
			origin_key: string;
			turn_epoch: number;
			turn_op_ref: string;
			bound_session_id: string | null;
		}>;
	}

	turnRow(opRef: string): InboundMessageRow | undefined {
		const row = this.#db
			.prepare(`SELECT ${INBOUND_COLUMNS} FROM inbound_messages WHERE turn_op_ref = ? AND turn_role = 'trigger'`)
			.get(opRef) as InboundMessageRow | null;
		return row ?? undefined;
	}

	turnRows(opRef: string): readonly InboundMessageRow[] {
		return this.#db
			.prepare(`SELECT ${INBOUND_COLUMNS} FROM inbound_messages WHERE turn_op_ref = ? ORDER BY received_at, rowid`)
			.all(opRef) as InboundMessageRow[];
	}

	/**
	 * Delayed notices and language policy need the latest human language even after
	 * the triggering turn has settled. Declined platform messages live only in
	 * conversation_context, so the newest positively human message is selected across
	 * both ledgers; legacy rows with unknown provenance are never human evidence.
	 * A thread with no thread-local human message falls back to its human root
	 * stored on the parent channel context (Slack threads, Discord message-started
	 * threads, and Telegram topic/reply-chain roots).
	 */
	latestHumanBody(originKey: string): string | undefined {
		const row = this.#db
			.prepare(
				`SELECT body FROM (
					SELECT COALESCE((
						SELECT c.body FROM conversation_context c
						WHERE c.origin_key = inbound_messages.origin_key
							AND c.message_id = inbound_messages.message_id
							AND c.author_is_bot = 0
					), body) AS body, received_at, 0 AS source_rank, rowid AS source_order
					FROM inbound_messages
					WHERE origin_key = ? AND source = 'platform'
						AND COALESCE(json_extract(engagement_json, '$.authorIsBot'), 0) <> 1
						AND json_extract(engagement_json, '$.handoff') IS NULL
						AND ${REPLAYABLE_INBOUND}
					UNION ALL
					SELECT body, received_at, 1 AS source_rank, context_row_id AS source_order
					FROM conversation_context
					WHERE origin_key = ?
						AND author_is_bot = 0
						AND author_id IS NOT NULL AND trim(author_id) <> '' AND trim(author_id) <> 'you'
						AND (
							author_name IS NULL
							OR (trim(author_name) <> 'you' AND trim(author_name) NOT LIKE 'you (%')
						)
						AND message_id NOT LIKE 'reaction/%'
						AND message_id NOT LIKE 'callback/%'
						AND message_id NOT LIKE 'panel/%'
						AND message_id NOT LIKE 'post/%'
						AND NOT EXISTS (
							SELECT 1 FROM inbound_messages i
							WHERE i.message_id = conversation_context.message_id
								AND i.origin_key = conversation_context.origin_key
								AND i.source = 'platform'
								AND (
									json_extract(i.engagement_json, '$.authorIsBot') = 1
									OR json_extract(i.engagement_json, '$.handoff') IS NOT NULL
								)
						)
				)
				ORDER BY received_at DESC, source_rank ASC, source_order DESC
				LIMIT 1`,
			)
			.get(originKey, originKey) as { body: string } | null;
		if (row) return row.body;
		return this.#parentStoredThreadRootHumanBody(originKey);
	}

	#parentStoredThreadRootHumanBody(threadOriginKey: string): string | undefined {
		let thread: ReturnType<typeof parseOriginKey>;
		try {
			thread = parseOriginKey(threadOriginKey);
		} catch {
			return undefined;
		}
		if (!thread.parentId) return undefined;
		let rootMessageIds: string[];
		if (thread.platform === "slack") {
			if (thread.kind !== "thread") return undefined;
			rootMessageIds = [thread.conversationId];
			const slackId = /^([^:]+):(.+)$/.exec(thread.conversationId);
			if (slackId?.[1] === thread.parentId && slackId[2]) rootMessageIds.push(slackId[2]);
		} else if (thread.platform === "discord") {
			if (thread.kind !== "thread") return undefined;
			// A Discord thread id equals the starter message id that lives on the parent.
			rootMessageIds = [thread.conversationId];
		} else if (thread.platform === "telegram") {
			if (thread.kind !== "topic" && thread.kind !== "thread") return undefined;
			// A Telegram topic `<chat>.<thread>` (or reply-chain thread) is rooted at `telegramInboundMessageId` `<chat>:<thread>`.
			const rootMessageId = thread.conversationId.replace(".", ":");
			rootMessageIds =
				rootMessageId === thread.conversationId ? [rootMessageId] : [rootMessageId, thread.conversationId];
		} else return undefined;
		const parentKey = formatOriginKey({
			platform: thread.platform,
			kind: "channel",
			conversationId: thread.parentId,
		});
		for (const candidate of rootMessageIds) {
			// A Discord forum starter or Telegram forum-topic root lands directly on
			// the thread/topic origin instead of the parent channel.
			const threadContext = this.contextRowByMessage(threadOriginKey, candidate);
			if (threadContext) return this.#humanParentContextBody(threadContext);
			const threadAliased = this.lookupMessageIdAlias(candidate, threadOriginKey);
			if (threadAliased) {
				const threadAliasedContext = this.contextRowByMessage(threadOriginKey, threadAliased);
				if (threadAliasedContext) return this.#humanParentContextBody(threadAliasedContext);
			}
			const parentRow = this.#db
				.prepare(
					`SELECT body, source, engagement_json FROM inbound_messages
					WHERE origin_key = ? AND message_id = ? AND ${REPLAYABLE_INBOUND}
					LIMIT 1`,
				)
				.get(parentKey, candidate) as { body: string; source: string; engagement_json: string | null } | null;
			if (parentRow) {
				if (parentRow.source !== "platform") return undefined;
				let engagement: { authorIsBot?: unknown; handoff?: unknown } | undefined;
				try {
					engagement = parentRow.engagement_json
						? (JSON.parse(parentRow.engagement_json) as { authorIsBot?: unknown; handoff?: unknown })
						: undefined;
				} catch {
					return undefined;
				}
				if (engagement?.authorIsBot === true || engagement?.handoff !== undefined) return undefined;
				return parentRow.body;
			}
			const context = this.contextRowByMessage(parentKey, candidate);
			if (context) return this.#humanParentContextBody(context);
			const aliased = this.lookupMessageIdAlias(candidate, parentKey);
			if (aliased) {
				const aliasedContext = this.contextRowByMessage(parentKey, aliased);
				if (aliasedContext) return this.#humanParentContextBody(aliasedContext);
			}
		}
		return undefined;
	}

	/**
	 * A root context row counts as human only with positive human provenance (0).
	 * Explicit bot rows and legacy rows whose authorship is unknown (NULL) are
	 * rejected, and gateway deliveries ("you") are never human evidence. Migration
	 * 68 backfills provenance from matching inbound rows; unmatched legacy rows
	 * stay NULL and fall back to the configured/default locale.
	 */
	#humanParentContextBody(row: ConversationContextRow): string | undefined {
		if (row.author_is_bot !== 0) return undefined;
		const authorId = row.author_id?.trim();
		if (!authorId || authorId === "you") return undefined;
		const authorName = row.author_name?.trim();
		if (authorName === "you" || authorName?.startsWith("you (")) return undefined;
		return row.body;
	}

	nonterminalTurns(originKey: string, epoch?: number): readonly InboundTurn[] {
		type Row = {
			origin_key: string;
			turn_epoch: number;
			turn_state: Extract<InboundTurnState, "bound" | "accepted">;
			turn_op_ref: string;
			bound_session_id: string | null;
			message_id: string;
		};
		const select =
			"SELECT origin_key, turn_epoch, turn_state, turn_op_ref, bound_session_id, message_id FROM inbound_messages";
		const rows =
			epoch === undefined
				? (this.#db
						.prepare(
							`${select} WHERE origin_key = ? AND turn_role = 'trigger' AND turn_state IN ('bound', 'accepted') AND ${REPLAYABLE_INBOUND} ORDER BY turn_epoch, received_at, message_id`,
						)
						.all(originKey) as Row[])
				: (this.#db
						.prepare(
							`${select} WHERE origin_key = ? AND turn_epoch = ? AND turn_role = 'trigger' AND turn_state IN ('bound', 'accepted') AND ${REPLAYABLE_INBOUND} ORDER BY received_at, message_id`,
						)
						.all(originKey, epoch) as Row[]);
		return rows.map((row) => ({
			originKey: row.origin_key,
			epoch: row.turn_epoch,
			state: row.turn_state,
			opRef: row.turn_op_ref,
			sessionId: row.bound_session_id,
			triggerMessageId: row.message_id,
		}));
	}

	pendingOrigins(): readonly string[] {
		return this.#db
			.prepare(
				`SELECT DISTINCT origin_key FROM inbound_messages WHERE state = 'pending' AND turn_state IS NULL AND ${REPLAYABLE_INBOUND}`,
			)
			.all()
			.map((row) => (row as { origin_key: string }).origin_key);
	}

	pendingRows(): InboundMessageRow[] {
		return this.#db
			.prepare(
				`SELECT ${INBOUND_COLUMNS} FROM inbound_messages WHERE state = 'pending' AND turn_state IS NULL AND ${REPLAYABLE_INBOUND} ORDER BY received_at, rowid`,
			)
			.all() as InboundMessageRow[];
	}

	hasQuarantinedNonterminalTurn(originKey: string): boolean {
		return (
			this.#db
				.prepare(
					"SELECT 1 AS n FROM inbound_messages i JOIN broker_quarantine q ON q.kind = 'inbound' AND q.subject_id = i.message_id WHERE i.origin_key = ? AND i.turn_role = 'trigger' AND i.turn_state IN ('bound','accepted') LIMIT 1",
				)
				.get(originKey) !== null
		);
	}

	/**
	 * Platform origins a person is plausibly watching: one with a turn still in
	 * flight, or one where a non-bot author spoke at or after `since`. The origin
	 * ref is the most recent row's, so a notice lands where the talk last was.
	 */
	activeConversationOrigins(since: string): Array<{ readonly origin_key: string; readonly origin_ref_json: string }> {
		return this.#db
			.prepare(
				`SELECT origin_key, origin_ref_json, MAX(rowid) AS last_row FROM inbound_messages WHERE source = 'platform' AND (turn_state IN ('bound', 'accepted') OR (received_at >= ? AND COALESCE(json_extract(engagement_json, '$.authorIsBot'), 0) <> 1)) AND ${REPLAYABLE_INBOUND} GROUP BY origin_key ORDER BY origin_key`,
			)
			.all(since) as Array<{ origin_key: string; origin_ref_json: string }>;
	}

	/**
	 * Platform messages from non-bot authors still pending since `cutoff` or
	 * earlier. Bound/accepted obligations need individual settlement; otherwise
	 * a confirmed reply on their origin since arrival suffices (#688).
	 * Gateway hold notices (gw-h-) and silence alerts (gw-s-) are not replies.
	 * Declined (policy-ignored) messages never enter the queue; thread mutes are
	 * judged by the caller with the intake's own per-message mute key.
	 */
	unansweredMessages(cutoff: string): Array<{
		readonly origin_key: string;
		readonly origin_ref_json: string;
		readonly message_id: string;
		readonly received_at: string;
		readonly engagement_json: string | null;
	}> {
		return this.#db
			.prepare(
				`SELECT origin_key, origin_ref_json, message_id, received_at, engagement_json
				FROM inbound_messages
				WHERE source = 'platform' AND state = 'pending' AND received_at <= ?
					AND COALESCE(json_extract(engagement_json, '$.authorIsBot'), 0) <> 1
					AND ${REPLAYABLE_INBOUND}
					AND (turn_state IN ('bound', 'accepted') OR NOT EXISTS (
						SELECT 1 FROM deliveries d
						WHERE d.origin_key = inbound_messages.origin_key AND d.state = 'confirmed'
							AND d.created_at >= inbound_messages.received_at
							AND d.delivery_id NOT LIKE 'gw-h-%' AND d.delivery_id NOT LIKE 'gw-s-%'
				))
				ORDER BY origin_key, received_at, rowid`,
			)
			.all(cutoff) as Array<{
			origin_key: string;
			origin_ref_json: string;
			message_id: string;
			received_at: string;
			engagement_json: string | null;
		}>;
	}

	/** Lane reports pending past the cutoff that may contribute to origin_silent (#766). */
	unansweredLaneReports(cutoff: string): Array<{
		readonly origin_key: string;
		readonly origin_ref_json: string;
		readonly message_id: string;
		readonly received_at: string;
	}> {
		return this.#db
			.prepare(
				`SELECT origin_key, origin_ref_json, message_id, received_at
				FROM inbound_messages
				WHERE source = 'lane_report' AND state = 'pending' AND received_at <= ? AND ${REPLAYABLE_INBOUND}
				ORDER BY origin_key, received_at, rowid`,
			)
			.all(cutoff) as Array<{
			origin_key: string;
			origin_ref_json: string;
			message_id: string;
			received_at: string;
		}>;
	}

	/** Base settled pending results with a single terminal claim and no watch. */
	recentTerminalNotices(since: string, through: string) {
		return this.#db
			.prepare(`
			SELECT i.origin_key, i.message_id, i.turn_op_ref, d.delivery_id, d.created_at,
				CASE WHEN json_valid(d.payload_json) THEN json_extract(d.payload_json, '$.text') END AS text
			FROM deliveries d JOIN inbound_messages i ON i.origin_key = d.origin_key
				AND i.terminal_delivery_id = json_object('0', d.delivery_id)
			WHERE d.created_at > ? AND d.created_at <= ?
				AND i.turn_role = 'trigger' AND i.turn_state = 'done' AND i.state = 'done'
				AND i.turn_op_ref IS NOT NULL AND i.bound_session_id IS NOT NULL AND i.turn_epoch IS NOT NULL
				AND NOT EXISTS (SELECT 1 FROM broker_quarantine q WHERE q.kind = 'inbound' AND q.subject_id = i.message_id)
		`)
			.all(since, through) as Array<{
			origin_key: string;
			message_id: string;
			turn_op_ref: string;
			delivery_id: string;
			created_at: string;
			text: string | null;
		}>;
	}

	nonterminalOrigins(): readonly string[] {
		return this.#db
			.prepare(
				`SELECT DISTINCT origin_key FROM inbound_messages WHERE turn_role = 'trigger' AND turn_state IN ('bound', 'accepted') AND ${REPLAYABLE_INBOUND} ORDER BY origin_key`,
			)
			.all()
			.map((row) => (row as { origin_key: string }).origin_key);
	}

	heldSteerOrigins(): readonly string[] {
		return this.#db
			.prepare(
				"SELECT DISTINCT origin_key FROM inbound_messages WHERE turn_role = 'steer' AND state = 'pending' AND turn_state = 'bound' AND turn_op_ref IN (SELECT turn_op_ref FROM inbound_messages WHERE turn_role = 'trigger' AND turn_state = 'done') ORDER BY origin_key",
			)
			.all()
			.map((row) => (row as { origin_key: string }).origin_key);
	}

	nonterminalTurnCount(): number {
		return (
			(
				this.#db
					.prepare(
						`SELECT COUNT(*) AS n FROM inbound_messages WHERE turn_role = 'trigger' AND turn_state IN ('bound', 'accepted') AND ${REPLAYABLE_INBOUND}`,
					)
					.get() as { n: number } | null
			)?.n ?? 0
		);
	}

	/** Pending lane-report rows with their persisted bodies for legacy replay revalidation. */
	pendingUnsubmittedLaneReports(): readonly {
		readonly messageId: string;
		readonly body: string;
		readonly receivedAt: string;
	}[] {
		return (
			this.#db
				.prepare(
					`SELECT i.message_id, i.body, i.received_at FROM inbound_messages i
					WHERE i.source = 'lane_report' AND i.state = 'pending'
						AND (i.turn_state IS NULL OR (i.turn_state = 'bound' AND i.send_attempted_at IS NULL))
						AND NOT EXISTS (SELECT 1 FROM broker_quarantine q WHERE q.kind = 'inbound' AND q.subject_id = i.message_id)
					ORDER BY i.rowid`,
				)
				.all() as Array<{ message_id: string; body: string; received_at: string }>
		).map((row) => ({ messageId: row.message_id, body: row.body, receivedAt: row.received_at }));
	}

	/** Refresh a pending lane-report trigger body after legacy silence reclassification. */
	updatePendingLaneReportBody(tx: WriteTx, messageId: string, body: string): boolean {
		if (Buffer.byteLength(body, "utf8") > 2048) return false;
		if (this.cancelableLaneReportIds([messageId]).length === 0) return false;
		return (
			this.#db
				.prepare(
					"UPDATE inbound_messages SET body = ? WHERE message_id = ? AND source = 'lane_report' AND state = 'pending' AND (turn_state IS NULL OR (turn_state = 'bound' AND send_attempted_at IS NULL))",
				)
				.run(tx, body, messageId).changes === 1
		);
	}

	/**
	 * Lane-report rows still eligible for disposal cancellation: unbound rows and
	 * bound triggers or steers whose send intent was never stamped.
	 */
	cancelableLaneReportIds(messageIds: readonly string[]): readonly string[] {
		const ids = [...new Set(messageIds)];
		if (ids.length === 0) return [];
		return (
			this.#db
				.prepare(
					"SELECT message_id FROM inbound_messages WHERE message_id IN (SELECT value FROM json_each(?)) AND source = 'lane_report' AND state = 'pending' AND (turn_state IS NULL OR (turn_state = 'bound' AND send_attempted_at IS NULL))",
				)
				.all(JSON.stringify(ids)) as Array<{ message_id: string }>
		).map((row) => row.message_id);
	}

	/**
	 * Persistently cancels pending lane-report rows for a disposed lane's hold
	 * reports and attempt reports, including triggers or steers already bound by a
	 * persona consumer that has not yet stamped send intent. Marking them done and
	 * finishing any unsubmitted bound row removes them from pending-origin
	 * recovery and inbox dispatch and makes bindTurn/markSendAttempted/steer fences reject them.
	 */
	cancelPendingLaneReports(tx: WriteTx, messageIds: readonly string[]): number {
		const ids = [...new Set(messageIds)];
		if (ids.length === 0) return 0;
		return this.#db
			.prepare(
				"UPDATE inbound_messages SET state = 'done', turn_state = CASE WHEN turn_state = 'bound' THEN 'done' ELSE turn_state END WHERE message_id IN (SELECT value FROM json_each(?)) AND source = 'lane_report' AND state = 'pending' AND (turn_state IS NULL OR (turn_state = 'bound' AND send_attempted_at IS NULL))",
			)
			.run(tx, JSON.stringify(ids)).changes;
	}

	/** Retains history/dedupe and a no-delivery receipt without inventing a dispatched turn. */
	cancelPending(tx: WriteTx, restartId: string, messageIds: readonly string[]): string[] {
		const receipt = JSON.stringify({ none: "operator_cancelled", restartId, cancelledAt: new Date().toISOString() });
		const pending: string[] = [];
		for (const messageId of messageIds) {
			this.#assertNotQuarantined(messageId);
			const row = this.#db
				.prepare(`SELECT ${INBOUND_COLUMNS} FROM inbound_messages WHERE message_id = ?`)
				.get(messageId) as InboundMessageRow | null;
			if (
				row === null ||
				row.source !== "platform" ||
				!isChatPlatform(JSON.parse(row.origin_ref_json).platform) ||
				row.turn_role !== null ||
				row.turn_epoch !== null ||
				row.turn_state !== null ||
				row.turn_op_ref !== null ||
				row.bound_session_id !== null ||
				row.dispatched_at !== null
			)
				throw new Error(`inbound ${messageId} is not an unbound external chat message`);
			if (row.state === "done" && row.terminal_delivery_id) {
				try {
					const previous: unknown = JSON.parse(row.terminal_delivery_id);
					if (
						typeof previous === "object" &&
						previous !== null &&
						"none" in previous &&
						previous.none === "operator_cancelled" &&
						"restartId" in previous &&
						previous.restartId === restartId
					)
						continue;
				} catch {
					// A malformed receipt is not evidence of a successful cancellation.
				}
			}
			if (row.state !== "pending" || row.terminal_delivery_id !== null)
				throw new Error(`inbound ${messageId} is not pending or was cancelled by a different operation`);
			pending.push(messageId);
		}
		// A different trigger may have sent a still-unbound row as context.
		// Its durable claim survives actor settlement and process restart.
		const claimed = this.#db
			.prepare(
				`SELECT claim.value AS message_id FROM inbound_messages AS trigger_row,
					json_each(trigger_row.send_context_json) AS claim
				WHERE trigger_row.send_context_json IS NOT NULL
					AND claim.value IN (SELECT value FROM json_each(?)) LIMIT 1`,
			)
			.get(JSON.stringify(pending)) as { message_id: string } | null;
		if (claimed) throw new Error(`inbound ${claimed.message_id} was already claimed by a prompt`);
		const update = this.#db.prepare(
			"UPDATE inbound_messages SET state = 'done', terminal_delivery_id = ? WHERE message_id = ? AND state = 'pending' AND turn_state IS NULL AND terminal_delivery_id IS NULL",
		);
		// recentContext includes consumed rows. Remove only the prompt projection;
		// inbound_messages remains the durable history and replay receipt.
		const removeContext = this.#db.prepare("DELETE FROM conversation_context WHERE message_id = ?");
		for (const messageId of pending) {
			if (update.run(tx, receipt, messageId).changes !== 1)
				throw new Error(`inbound ${messageId} changed during cancellation`);
			removeContext.run(tx, messageId);
		}
		return [...messageIds];
	}

	discardBefore(tx: WriteTx, originKey: string, floorAt: string): string[] {
		const ids = this.#db
			.prepare(
				`SELECT message_id FROM inbound_messages WHERE origin_key = ? AND source = 'platform' AND state = 'pending' AND turn_state IS NULL AND received_at <= ? AND ${REPLAYABLE_INBOUND}`,
			)
			.all(originKey, floorAt)
			.map((row) => (row as { message_id: string }).message_id);
		this.#db
			.prepare(
				`UPDATE inbound_messages SET state = 'done' WHERE origin_key = ? AND source = 'platform' AND state = 'pending' AND turn_state IS NULL AND received_at <= ? AND ${REPLAYABLE_INBOUND}`,
			)
			.run(tx, originKey, floorAt);
		return ids;
	}

	contextRecord(
		tx: WriteTx,
		row: {
			readonly messageId: string;
			readonly originKey: string;
			readonly authorId?: string;
			readonly authorName?: string;
			readonly authorIsBot?: boolean;
			readonly body: string;
			readonly receivedAt?: string;
		},
	): void {
		this.#db
			.prepare(
				// Adapter redelivery records context before inbox deduplication.
				`INSERT INTO conversation_context (message_id, origin_key, author_id, author_name, author_is_bot, body, received_at)
				SELECT ?, ?, ?, ?, ?, ?, ? WHERE NOT EXISTS (
					SELECT 1 FROM inbound_messages WHERE message_id = ? AND state = 'done'
					AND CASE WHEN json_valid(terminal_delivery_id) THEN json_extract(terminal_delivery_id, '$.none') END = 'operator_cancelled'
				) ON CONFLICT(message_id) DO NOTHING`,
			)
			.run(
				tx,
				row.messageId,
				row.originKey,
				row.authorId ?? null,
				row.authorName ?? null,
				row.authorIsBot === undefined ? null : row.authorIsBot ? 1 : 0,
				row.body,
				row.receivedAt ?? new Date().toISOString(),
				row.messageId,
			);
	}

	/**
	 * Upserts durable context for a gateway-posted message. Unlike `contextRecord` (which is
	 * first-write-wins for inbound messages), an editable root's body follows later edits.
	 */
	contextUpsert(
		tx: WriteTx,
		row: {
			readonly messageId: string;
			readonly originKey: string;
			readonly authorId?: string;
			readonly authorName?: string;
			readonly authorIsBot?: boolean;
			readonly body: string;
			readonly receivedAt?: string;
		},
	): void {
		this.#db
			.prepare(
				"INSERT INTO conversation_context (message_id, origin_key, author_id, author_name, author_is_bot, body, received_at) VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT(message_id) DO UPDATE SET body = excluded.body",
			)
			.run(
				tx,
				row.messageId,
				row.originKey,
				row.authorId ?? null,
				row.authorName ?? null,
				row.authorIsBot === undefined ? null : row.authorIsBot ? 1 : 0,
				row.body,
				row.receivedAt ?? new Date().toISOString(),
			);
	}

	contextMaintain(
		tx: WriteTx,
		now = new Date(),
		retentionMs = CONVERSATION_CONTEXT_RETENTION_MS,
	): { expired: number; deleted: number } {
		if (!Number.isSafeInteger(retentionMs) || retentionMs < CONVERSATION_DIFF_MAX_AGE_MS)
			throw new Error("context retention must cover the unread relevance window");
		const at = now.toISOString();
		const relevanceCutoff = new Date(now.getTime() - CONVERSATION_DIFF_MAX_AGE_MS).toISOString();
		const groups = this.#db
			.prepare(
				"SELECT origin_key, COUNT(*) AS count, MIN(received_at) AS oldest, MAX(received_at) AS newest FROM conversation_context WHERE consumed_at IS NULL AND received_at < ? GROUP BY origin_key",
			)
			.all(relevanceCutoff) as Array<{
			origin_key: string;
			count: number;
			oldest: string | null;
			newest: string | null;
		}>;
		let expired = 0;
		for (const group of groups) {
			this.#db
				.prepare(
					"UPDATE conversation_context SET consumed_at = ? WHERE origin_key = ? AND consumed_at IS NULL AND received_at < ?",
				)
				.run(tx, at, group.origin_key, relevanceCutoff);
			this.#recordContextOmissions(
				tx,
				group.origin_key,
				{ count: group.count, oldest: group.oldest, newest: group.newest },
				{ count: 0, oldest: null, newest: null },
				at,
			);
			expired += group.count;
		}
		const deleteCutoff = new Date(now.getTime() - retentionMs).toISOString();
		let deleted = 0;
		while (true) {
			const batch = this.#db
				.prepare(
					"DELETE FROM conversation_context WHERE rowid IN (SELECT rowid FROM conversation_context WHERE consumed_at IS NOT NULL AND received_at < ? LIMIT ?)",
				)
				.run(tx, deleteCutoff, RETENTION_BATCH_ROWS).changes;
			deleted += batch;
			if (batch < RETENTION_BATCH_ROWS) break;
		}
		this.sweepAliases(tx, RETENTION_BATCH_ROWS);
		return { expired, deleted };
	}

	contextUnread(originKey: string, limit = 100): ConversationContextRow[] {
		return this.#db
			.prepare(
				"SELECT message_id, author_id, author_name, body, received_at FROM conversation_context WHERE origin_key = ? AND consumed_at IS NULL ORDER BY received_at, message_id, rowid LIMIT ?",
			)
			.all(originKey, limit) as ConversationContextRow[];
	}

	contextFloorAt(originKey: string): string | undefined {
		return (
			(
				this.#db.prepare("SELECT floor_at FROM conversation_context_state WHERE origin_key = ?").get(originKey) as {
					floor_at: string | null;
				} | null
			)?.floor_at ?? undefined
		);
	}

	/**
	 * Recent INBOUND messages only, oldest first, for judging one message against
	 * what people said around it. Deliberately excludes the persona's own replies:
	 * they are long, and including them cost 5 of 14 real owner messages a false
	 * skip (#243). A [POST:] from another conversation (`post/` row) is the
	 * persona's own words too. Read-only - it consumes nothing and sets no floor.
	 */
	recentInbound(
		originKey: string,
		limit: number,
		sinceIso: string,
	): Array<{ id: string; at: string; author: string; body: string }> {
		return this.#recentContextRows(originKey, limit, sinceIso, false);
	}

	/**
	 * Recent conversation rows for a fresh session: the last `limit` context rows
	 * (consumed or not, oldest first) INCLUDING the persona's own `post/` rows, so
	 * a [POST:] from another conversation appears once as its context row and not
	 * also as a delivery. Read-only - it consumes nothing and sets no floor.
	 */
	recentContext(
		originKey: string,
		limit: number,
		sinceIso: string,
	): Array<{ id: string; at: string; author: string; body: string }> {
		return this.#recentContextRows(originKey, limit, sinceIso, true);
	}

	#recentContextRows(
		originKey: string,
		limit: number,
		sinceIso: string,
		includePosts: boolean,
	): Array<{ id: string; at: string; author: string; body: string }> {
		const state = this.#db
			.prepare("SELECT floor_at, floor_row_id FROM conversation_context_state WHERE origin_key = ?")
			.get(originKey) as { floor_at: string | null; floor_row_id: number | null } | null;
		const floorAt = [state?.floor_at ?? "", sinceIso].sort().at(-1) ?? sinceIso;
		const postsFilter = includePosts ? "" : " AND message_id NOT LIKE 'post/%'";
		return this.#db
			.prepare(
				`SELECT message_id, author_name, author_id, body, received_at FROM conversation_context WHERE origin_key = ? AND body NOT LIKE '[reaction]%'${postsFilter} AND received_at >= ? AND rowid > ? ORDER BY received_at DESC LIMIT ?`,
			)
			.all(originKey, floorAt, state?.floor_row_id ?? 0, limit)
			.map((value) => {
				const row = value as {
					message_id: string;
					author_name: string | null;
					author_id: string | null;
					body: string;
					received_at: string;
				};
				return {
					id: row.message_id,
					at: row.received_at,
					author: row.author_name ?? row.author_id ?? "unknown",
					body: row.body,
				};
			})
			.reverse();
	}

	contextWindow(
		tx: WriteTx,
		originKey: string,
		triggerMessageId: string,
		now = new Date(),
		limit = CONVERSATION_DIFF_MAX_ROWS,
		maxAgeMs = CONVERSATION_DIFF_MAX_AGE_MS,
	): ConversationContextWindow {
		if (!Number.isSafeInteger(limit) || limit < 1) throw new Error("context window limit must be positive");
		if (!Number.isSafeInteger(maxAgeMs) || maxAgeMs < 0) throw new Error("context max age must be non-negative");
		const state = this.#db
			.prepare("SELECT floor_at, floor_row_id FROM conversation_context_state WHERE origin_key = ?")
			.get(originKey) as { floor_at: string | null; floor_row_id: number | null } | null;
		const floorRowId = state?.floor_row_id ?? 0;
		const ageFloor = new Date(now.getTime() - maxAgeMs).toISOString();
		const effectiveFloor = [ageFloor, state?.floor_at]
			.filter((value): value is string => value !== undefined && value !== null)
			.sort()
			.at(-1) as string;
		const expired = this.#contextAggregate(
			tx,
			"origin_key = ? AND consumed_at IS NULL AND message_id <> ? AND (received_at < ? OR rowid <= ?)",
			[originKey, triggerMessageId, effectiveFloor, floorRowId],
		);
		if (expired.count > 0)
			this.#db
				.prepare(
					"UPDATE conversation_context SET consumed_at = ? WHERE origin_key = ? AND consumed_at IS NULL AND message_id <> ? AND (received_at < ? OR rowid <= ?)",
				)
				.run(tx, now.toISOString(), originKey, triggerMessageId, effectiveFloor, floorRowId);

		const newest = this.#db
			.prepare(
				"SELECT rowid AS row_id, message_id, author_id, author_name, body, received_at FROM conversation_context WHERE origin_key = ? AND consumed_at IS NULL AND message_id <> ? AND received_at >= ? AND rowid > ? ORDER BY received_at DESC, message_id DESC, rowid DESC LIMIT ?",
			)
			.all(originKey, triggerMessageId, effectiveFloor, floorRowId, limit) as Array<
			ConversationContextRow & { row_id: number }
		>;
		const boundary = newest[newest.length - 1];
		const truncated = boundary
			? this.#contextAggregate(
					tx,
					"origin_key = ? AND consumed_at IS NULL AND message_id <> ? AND received_at >= ? AND (received_at < ? OR (received_at = ? AND message_id < ?) OR (received_at = ? AND message_id = ? AND rowid < ?))",
					[
						originKey,
						triggerMessageId,
						effectiveFloor,
						boundary.received_at,
						boundary.received_at,
						boundary.message_id,
						boundary.received_at,
						boundary.message_id,
						boundary.row_id,
					],
				)
			: { count: 0, oldest: null, newest: null };
		if (boundary && truncated.count > 0)
			this.#db
				.prepare(
					"UPDATE conversation_context SET consumed_at = ? WHERE origin_key = ? AND consumed_at IS NULL AND message_id <> ? AND received_at >= ? AND (received_at < ? OR (received_at = ? AND message_id < ?) OR (received_at = ? AND message_id = ? AND rowid < ?))",
				)
				.run(
					tx,
					now.toISOString(),
					originKey,
					triggerMessageId,
					effectiveFloor,
					boundary.received_at,
					boundary.received_at,
					boundary.message_id,
					boundary.received_at,
					boundary.message_id,
					boundary.row_id,
				);
		this.#recordContextOmissions(tx, originKey, expired, truncated, now.toISOString());
		const pending = this.#pendingContextEvidence(originKey);
		const rows = newest
			.slice()
			.reverse()
			.map(({ row_id: _rowId, ...row }) => row);
		return {
			rows,
			selectedMessageIds: rows.map((row) => row.message_id),
			effectiveFloor,
			expiredCount: pending.expired,
			truncatedCount: pending.truncated,
			omittedOldestAt: pending.oldest,
			omittedNewestAt: pending.newest,
			omissionRevision: pending.revision,
			diagnostics: this.contextDiagnostics(originKey),
		};
	}

	contextSetFloor(tx: WriteTx, originKey: string, floorAt: string, failedOps: ReadonlySet<string>): void {
		const maxRowId =
			(
				this.#db
					.prepare("SELECT COALESCE(MAX(rowid), 0) AS row_id FROM conversation_context WHERE origin_key = ?")
					.get(originKey) as { row_id: number } | null
			)?.row_id ?? 0;
		const carriedIds = this.#unansweredTailRowIds(originKey, floorAt, failedOps);
		const carriedJson = carriedIds.length > 0 ? JSON.stringify(carriedIds) : null;
		const expireWhere =
			carriedJson !== null
				? "origin_key = ? AND consumed_at IS NULL AND (received_at < ? OR rowid <= ?) AND rowid NOT IN (SELECT value FROM json_each(?))"
				: "origin_key = ? AND consumed_at IS NULL AND (received_at < ? OR rowid <= ?)";
		const expireParams: (string | number)[] =
			carriedJson !== null ? [originKey, floorAt, maxRowId, carriedJson] : [originKey, floorAt, maxRowId];
		const expired = this.#contextAggregate(tx, expireWhere, expireParams);
		if (expired.count > 0)
			this.#db
				.prepare(`UPDATE conversation_context SET consumed_at = ? WHERE ${expireWhere}`)
				.run(tx, floorAt, ...expireParams);
		const oldestCarried = carriedIds[0];
		let stateFloorAt = floorAt;
		let stateFloorRowId = maxRowId;
		if (oldestCarried !== undefined) {
			this.#db
				.prepare("UPDATE conversation_context SET consumed_at = NULL WHERE rowid IN (SELECT value FROM json_each(?))")
				.run(tx, carriedJson);
			stateFloorAt =
				(
					this.#db.prepare("SELECT received_at FROM conversation_context WHERE rowid = ?").get(oldestCarried) as {
						received_at: string;
					} | null
				)?.received_at ?? floorAt;
			stateFloorRowId = oldestCarried - 1;
		}
		this.#db
			.prepare(
				"INSERT INTO conversation_context_state (origin_key, floor_at, floor_row_id) VALUES (?, ?, ?) ON CONFLICT(origin_key) DO UPDATE SET floor_at = excluded.floor_at, floor_row_id = excluded.floor_row_id",
			)
			.run(tx, originKey, stateFloorAt, stateFloorRowId);
		this.#recordContextOmissions(tx, originKey, expired, { count: 0, oldest: null, newest: null }, floorAt);
	}

	contextCommitWindow(tx: WriteTx, originKey: string, messageIds: readonly string[], omissionRevision: number): void {
		const now = new Date().toISOString();
		for (const id of messageIds)
			this.#db.prepare("UPDATE conversation_context SET consumed_at = ? WHERE message_id = ?").run(tx, now, id);
		this.#db
			.prepare(
				"UPDATE conversation_context_state SET pending_expired_count = 0, pending_truncated_count = 0, pending_omitted_oldest_at = NULL, pending_omitted_newest_at = NULL WHERE origin_key = ? AND omission_revision = ?",
			)
			.run(tx, originKey, omissionRevision);
	}

	contextDiagnostics(originKey?: string): ConversationContextDiagnostics {
		const unread = originKey
			? ((
					this.#db
						.prepare("SELECT COUNT(*) AS n FROM conversation_context WHERE origin_key = ? AND consumed_at IS NULL")
						.get(originKey) as { n: number } | null
				)?.n ?? 0)
			: ((
					this.#db.prepare("SELECT COUNT(*) AS n FROM conversation_context WHERE consumed_at IS NULL").get() as {
						n: number;
					} | null
				)?.n ?? 0);
		const state = originKey
			? (this.#db
					.prepare(
						"SELECT expired_count AS expired, truncated_count AS truncated, omitted_oldest_at AS oldest, omitted_newest_at AS newest, floor_at AS floor FROM conversation_context_state WHERE origin_key = ?",
					)
					.get(originKey) as {
					expired: number;
					truncated: number;
					oldest: string | null;
					newest: string | null;
					floor: string | null;
				} | null)
			: (this.#db
					.prepare(
						"SELECT COALESCE(SUM(expired_count), 0) AS expired, COALESCE(SUM(truncated_count), 0) AS truncated, MIN(omitted_oldest_at) AS oldest, MAX(omitted_newest_at) AS newest, NULL AS floor FROM conversation_context_state",
					)
					.get() as {
					expired: number;
					truncated: number;
					oldest: string | null;
					newest: string | null;
					floor: null;
				} | null);
		return {
			unread,
			expired: state?.expired ?? 0,
			truncated: state?.truncated ?? 0,
			omittedOldestAt: state?.oldest ?? null,
			omittedNewestAt: state?.newest ?? null,
			floorAt: state?.floor ?? null,
		};
	}

	contextDiagnosticsByOrigin(): Map<string, ConversationContextDiagnostics> {
		const unreadByOrigin = new Map<string, number>();
		const unreadRows = this.#db
			.prepare(
				"SELECT origin_key, COUNT(*) AS n FROM conversation_context WHERE consumed_at IS NULL GROUP BY origin_key",
			)
			.all() as Array<{ origin_key: string; n: number }>;
		for (const row of unreadRows) unreadByOrigin.set(row.origin_key, row.n);
		const stateByOrigin = new Map<
			string,
			{ expired: number; truncated: number; oldest: string | null; newest: string | null; floor: string | null }
		>();
		const stateRows = this.#db
			.prepare(
				"SELECT origin_key, expired_count AS expired, truncated_count AS truncated, omitted_oldest_at AS oldest, omitted_newest_at AS newest, floor_at AS floor FROM conversation_context_state",
			)
			.all() as Array<{
			origin_key: string;
			expired: number;
			truncated: number;
			oldest: string | null;
			newest: string | null;
			floor: string | null;
		}>;
		for (const row of stateRows) stateByOrigin.set(row.origin_key, row);
		const origins = this.#db
			.prepare("SELECT origin_key FROM conversation_context UNION SELECT origin_key FROM conversation_context_state")
			.all() as Array<{ origin_key: string }>;
		const result = new Map<string, ConversationContextDiagnostics>();
		for (const { origin_key } of origins) {
			const state = stateByOrigin.get(origin_key);
			result.set(origin_key, {
				unread: unreadByOrigin.get(origin_key) ?? 0,
				expired: state?.expired ?? 0,
				truncated: state?.truncated ?? 0,
				omittedOldestAt: state?.oldest ?? null,
				omittedNewestAt: state?.newest ?? null,
				floorAt: state?.floor ?? null,
			});
		}
		return result;
	}

	/**
	 * Remove a suppressed cross-post's context projection and any aliases that point
	 * at it, so later prompt context selection and history cannot admit it.
	 */
	suppressPostContext(tx: WriteTx, originKey: string, deliveryId: string): number {
		const messageId = `post/${deliveryId}`;
		const removed = this.#db
			.prepare("DELETE FROM conversation_context WHERE origin_key = ? AND message_id = ?")
			.run(tx, originKey, messageId).changes;
		this.#db
			.prepare("DELETE FROM message_id_aliases WHERE origin_key = ? AND alias_target = ?")
			.run(tx, originKey, messageId);
		return removed;
	}

	contextConsume(tx: WriteTx, messageIds: readonly string[]): void {
		if (messageIds.length === 0) return;
		const now = new Date().toISOString();
		for (const id of messageIds)
			this.#db.prepare("UPDATE conversation_context SET consumed_at = ? WHERE message_id = ?").run(tx, now, id);
	}

	knownMessage(originKey: string, messageId: string): boolean {
		return (
			((
				this.#db
					.prepare(
						"SELECT (SELECT COUNT(*) FROM inbound_messages WHERE origin_key = ? AND message_id = ?) + (SELECT COUNT(*) FROM conversation_context WHERE origin_key = ? AND message_id = ?) AS n",
					)
					.get(originKey, messageId, originKey, messageId) as { n: number } | null
			)?.n ?? 0) > 0
		);
	}

	updateContextBody(tx: WriteTx, originKey: string, messageId: string, body: string): boolean {
		return (
			this.#db
				.prepare("UPDATE conversation_context SET body = ? WHERE origin_key = ? AND message_id = ?")
				.run(tx, body, originKey, messageId).changes > 0
		);
	}

	pendingCount(originKey: string): number {
		return (
			(
				this.#db
					.prepare(
						`SELECT COUNT(*) AS n FROM inbound_messages WHERE origin_key = ? AND state = 'pending' AND ${REPLAYABLE_INBOUND}`,
					)
					.get(originKey) as { n: number } | null
			)?.n ?? 0
		);
	}

	/** The inbound row of one message in this origin, whatever its state. */
	messageRow(messageId: string, originKey: string): InboundMessageRow | undefined {
		const row = this.#db
			.prepare(`SELECT ${INBOUND_COLUMNS} FROM inbound_messages WHERE message_id = ? AND origin_key = ?`)
			.get(messageId, originKey) as InboundMessageRow | null;
		return row ?? undefined;
	}

	messageExists(messageId: string): boolean {
		return this.#db.prepare("SELECT 1 FROM inbound_messages WHERE message_id = ?").get(messageId) !== null;
	}

	messagePending(messageId: string): boolean {
		return (
			this.#db.prepare("SELECT 1 FROM inbound_messages WHERE message_id = ? AND state <> 'done'").get(messageId) !==
			null
		);
	}

	/** Undefined means absent in this origin; null means an existing text-only message. */
	messageImagesJson(messageId: string, originKey: string): string | null | undefined {
		const row = this.#db
			.prepare("SELECT images_json FROM inbound_messages WHERE message_id = ? AND origin_key = ?")
			.get(messageId, originKey) as { images_json: string | null } | null;
		return row?.images_json;
	}

	hasQuarantinedTurn(opRef: string): boolean {
		return (
			this.#db
				.prepare(
					"SELECT 1 FROM inbound_messages i WHERE i.turn_op_ref = ? AND EXISTS (SELECT 1 FROM broker_quarantine q WHERE q.kind = 'inbound' AND q.subject_id = i.message_id) LIMIT 1",
				)
				.get(opRef) !== null
		);
	}

	sweep(
		tx: WriteTx,
		cutoffs: { historyCutoff: string; batch: number },
	): { readonly deleted: number; readonly receipts: number; readonly more: boolean } {
		const receipts = this.sweepChatDeclinedReceipts(cutoffs.historyCutoff, cutoffs.batch);
		const deleted = this.#db
			.prepare(
				`DELETE FROM inbound_messages WHERE rowid IN (SELECT rowid FROM inbound_messages WHERE state = 'done' AND received_at < ? AND (CASE WHEN json_valid(terminal_delivery_id) THEN CASE WHEN json_extract(terminal_delivery_id, '$.none') = 'operator_cancelled' THEN COALESCE(json_extract(terminal_delivery_id, '$.cancelledAt'), received_at) ELSE received_at END ELSE received_at END) < ? AND ${REPLAYABLE_INBOUND} AND NOT EXISTS (SELECT 1 FROM requester_answers a WHERE a.request_id = inbound_messages.message_id AND a.state = 'open') AND NOT EXISTS (SELECT 1 FROM inbound_messages s WHERE s.turn_op_ref = inbound_messages.turn_op_ref AND s.state <> 'done') AND NOT EXISTS (SELECT 1 FROM meta m WHERE m.key = ${ESCALATION_NOTICE_KEY_SQL}) AND NOT EXISTS (SELECT 1 FROM meta m WHERE m.key = 'terminal-text-late:' || inbound_messages.origin_key || '#' || inbound_messages.turn_op_ref) LIMIT ?) RETURNING message_id, origin_key, source, origin_ref_json`,
			)
			.allWithWrite(tx, cutoffs.historyCutoff, cutoffs.historyCutoff, cutoffs.batch) as {
			message_id: string;
			origin_key: string;
			source: string;
			origin_ref_json: string;
		}[];
		// Recovery can lag indefinitely. Commit identity evidence with the deletion, never the payload.
		for (const row of deleted) {
			if (row.source !== "platform") continue;
			if (row.origin_key.startsWith("slack/")) {
				this.#core.metaSet(`slack-swept:${row.message_id}`, row.origin_key);
				continue;
			}
			if (!row.origin_key.startsWith("discord/")) continue;
			this.#core.metaSet(`discord-swept:${row.message_id}`, row.origin_key);
			// Discord assigns a public thread the ID of its starter in parent history.
			// Visibility is not part of the canonical origin key.
			if (row.origin_key.startsWith("discord/thread/")) {
				const origin = JSON.parse(row.origin_ref_json);
				if (origin.kind === "thread" && origin.conversationId === row.message_id && origin.parentId) {
					if (origin.threadVisibility === "public")
						this.#core.metaSet(`discord-starter-parent:${row.message_id}`, origin.parentId);
					// Legacy producers omitted visibility. Preserve only the exact starter identity;
					// do not upgrade missing visibility to public.
					else if (origin.threadVisibility === undefined)
						this.#core.metaSet(`discord-legacy-starter-parent:${row.message_id}`, origin.parentId);
				}
			}
		}
		return {
			deleted: deleted.length,
			receipts: receipts.removed,
			more: deleted.length >= cutoffs.batch || receipts.removed >= cutoffs.batch || receipts.more,
		};
	}

	addRecall(tx: WriteTx, originKey: string, originRefJson: string, text: string, dedupeKey?: string): void {
		this.#db
			.prepare(
				"INSERT OR IGNORE INTO recall_snippets (origin_key, origin_ref_json, text, at, dedupe_key) VALUES (?, ?, ?, ?, ?)",
			)
			.run(tx, originKey, originRefJson, text.slice(0, 1000), new Date().toISOString(), dedupeKey ?? null);
		this.#db
			.prepare(
				"DELETE FROM recall_snippets WHERE origin_key = ? AND id NOT IN (SELECT id FROM recall_snippets WHERE origin_key = ? ORDER BY id DESC LIMIT 20)",
			)
			.run(tx, originKey, originKey);
	}

	recallRows(options?: {
		readonly excludeOriginKey?: string;
		readonly limit?: number;
	}): Array<{ origin_key: string; origin_ref_json: string; text: string; at: string }> {
		const exclude = options?.excludeOriginKey;
		const limit = options?.limit;
		if (exclude !== undefined && limit !== undefined) {
			return this.#db
				.prepare(
					"SELECT origin_key, origin_ref_json, text, at FROM recall_snippets WHERE origin_key <> ? ORDER BY id DESC LIMIT ?",
				)
				.all(exclude, limit) as Array<{ origin_key: string; origin_ref_json: string; text: string; at: string }>;
		}
		if (limit !== undefined) {
			return this.#db
				.prepare("SELECT origin_key, origin_ref_json, text, at FROM recall_snippets ORDER BY id DESC LIMIT ?")
				.all(limit) as Array<{ origin_key: string; origin_ref_json: string; text: string; at: string }>;
		}
		if (exclude !== undefined) {
			return this.#db
				.prepare(
					"SELECT origin_key, origin_ref_json, text, at FROM recall_snippets WHERE origin_key <> ? ORDER BY id DESC",
				)
				.all(exclude) as Array<{ origin_key: string; origin_ref_json: string; text: string; at: string }>;
		}
		return this.#db
			.prepare("SELECT origin_key, origin_ref_json, text, at FROM recall_snippets ORDER BY id DESC")
			.all() as Array<{ origin_key: string; origin_ref_json: string; text: string; at: string }>;
	}

	/**
	 * Get a specific message from conversation context.
	 * Returns undefined if the message is not found in the conversation context.
	 */
	contextRowByMessage(originKey: string, messageId: string): ConversationContextRow | undefined {
		const row = this.#db
			.prepare(
				"SELECT message_id, author_id, author_name, author_is_bot, body, received_at FROM conversation_context WHERE origin_key = ? AND message_id = ?",
			)
			.get(originKey, messageId) as ConversationContextRow | null;
		return row ?? undefined;
	}

	/**
	 * Check if an origin has had any trigger or steer turns whose prompts were actually sent
	 * (send_attempted_at is stamped immediately before the prompt is handed to the broker).
	 * A bound trigger without send_attempted_at provably never reached turn.prompt and was
	 * requeued; local preflight rejections do not stamp it. Only when a prompt was actually
	 * sent should root insertion be suppressed on subsequent turns.
	 * Optionally exclude a specific message (useful when checking on the first turn).
	 */
	hasThreadTurns(originKey: string, excludeMessageId?: string): boolean {
		const params: [string, ...string[]] = [originKey];
		const whereClause = excludeMessageId ? "AND message_id != ?" : "";
		if (excludeMessageId) params.push(excludeMessageId);

		return (
			this.#db
				.prepare(
					`SELECT 1 AS n FROM inbound_messages WHERE origin_key = ? ${whereClause} AND turn_role IN ('trigger', 'steer') AND send_attempted_at IS NOT NULL LIMIT 1`,
				)
				.get(...params) !== null
		);
	}

	#assertNotQuarantined(messageId: string): void {
		if (this.#db.prepare("SELECT 1 FROM broker_quarantine WHERE kind = 'inbound' AND subject_id = ?").get(messageId))
			throw new BrokerAuthorityError("quarantined");
	}

	#assertNotQuarantinedByOpRef(opRef: string): void {
		if (this.hasQuarantinedTurn(opRef)) throw new BrokerAuthorityError("quarantined");
	}

	#assertReplayableTurn(opRef: string): void {
		if (this.hasQuarantinedTurn(opRef)) throw new BrokerAuthorityError("quarantined");
	}

	#unansweredTailRowIds(originKey: string, floorAt: string, failedOps: ReadonlySet<string>): number[] {
		if (failedOps.size === 0) return [];
		const relevanceCutoff = new Date(Date.parse(floorAt) - CONVERSATION_DIFF_MAX_AGE_MS).toISOString();
		const triggers = this.#db
			.prepare(
				"SELECT turn_op_ref FROM inbound_messages WHERE origin_key = ? AND turn_role = 'trigger' AND state = 'done' AND turn_op_ref IS NOT NULL AND received_at >= ? AND received_at < ? ORDER BY received_at, rowid",
			)
			.all(originKey, relevanceCutoff, floorAt) as Array<{ turn_op_ref: string }>;
		const carryOps: string[] = [];
		for (const { turn_op_ref: opRef } of triggers) {
			if (failedOps.has(opRef)) carryOps.push(opRef);
			else carryOps.length = 0;
		}
		if (carryOps.length === 0) return [];
		return this.#db
			.prepare(
				"SELECT c.rowid AS row_id FROM conversation_context c WHERE c.origin_key = ? AND c.received_at >= ? AND c.received_at < ? AND c.message_id IN (SELECT message_id FROM inbound_messages WHERE origin_key = ? AND turn_op_ref IN (SELECT value FROM json_each(?))) ORDER BY c.rowid",
			)
			.all(originKey, relevanceCutoff, floorAt, originKey, JSON.stringify(carryOps))
			.map((value) => (value as { row_id: number }).row_id);
	}

	#contextAggregate(
		tx: WriteTx,
		where: string,
		params: (string | number)[],
	): { count: number; oldest: string | null; newest: string | null } {
		const row = this.#db
			.prepare(
				`SELECT COUNT(*) AS count, MIN(received_at) AS oldest, MAX(received_at) AS newest FROM conversation_context WHERE ${where}`,
			)
			.getWithWrite(tx, ...params) as { count: number; oldest: string | null; newest: string | null } | null;
		return row ?? { count: 0, oldest: null, newest: null };
	}

	#recordContextOmissions(
		tx: WriteTx,
		originKey: string,
		expired: { count: number; oldest: string | null; newest: string | null },
		truncated: { count: number; oldest: string | null; newest: string | null },
		at: string,
	): void {
		if (expired.count === 0 && truncated.count === 0) return;
		const oldest =
			[expired.oldest, truncated.oldest].filter((value): value is string => value !== null).sort()[0] ?? null;
		const newest =
			[expired.newest, truncated.newest]
				.filter((value): value is string => value !== null)
				.sort()
				.at(-1) ?? null;
		this.#db.prepare("INSERT OR IGNORE INTO conversation_context_state (origin_key) VALUES (?)").run(tx, originKey);
		this.#db
			.prepare(
				"UPDATE conversation_context_state SET expired_count = expired_count + ?, truncated_count = truncated_count + ?, pending_expired_count = pending_expired_count + ?, pending_truncated_count = pending_truncated_count + ?, omission_revision = omission_revision + 1, omitted_oldest_at = CASE WHEN omitted_oldest_at IS NULL OR ? < omitted_oldest_at THEN ? ELSE omitted_oldest_at END, omitted_newest_at = CASE WHEN omitted_newest_at IS NULL OR ? > omitted_newest_at THEN ? ELSE omitted_newest_at END, pending_omitted_oldest_at = CASE WHEN pending_omitted_oldest_at IS NULL OR ? < pending_omitted_oldest_at THEN ? ELSE pending_omitted_oldest_at END, pending_omitted_newest_at = CASE WHEN pending_omitted_newest_at IS NULL OR ? > pending_omitted_newest_at THEN ? ELSE pending_omitted_newest_at END, last_omitted_at = ? WHERE origin_key = ?",
			)
			.run(
				tx,
				expired.count,
				truncated.count,
				expired.count,
				truncated.count,
				oldest,
				oldest,
				newest,
				newest,
				oldest,
				oldest,
				newest,
				newest,
				at,
				originKey,
			);
	}

	#pendingContextEvidence(originKey: string): {
		expired: number;
		truncated: number;
		oldest: string | null;
		newest: string | null;
		revision: number;
	} {
		return (
			(this.#db
				.prepare(
					"SELECT pending_expired_count AS expired, pending_truncated_count AS truncated, pending_omitted_oldest_at AS oldest, pending_omitted_newest_at AS newest, omission_revision AS revision FROM conversation_context_state WHERE origin_key = ?",
				)
				.get(originKey) as {
				expired: number;
				truncated: number;
				oldest: string | null;
				newest: string | null;
				revision: number;
			} | null) ?? { expired: 0, truncated: 0, oldest: null, newest: null, revision: 0 }
		);
	}

	/**
	 * Record an alias from a platform message ID to a post/<deliveryId> message.
	 * Used when delivery.confirm provides platformMessageId to enable thread root lookup
	 * for messages posted by the gateway (#892).
	 */
	recordMessageIdAlias(tx: WriteTx, platformMessageId: string, aliasTarget: string, originKey: string): void {
		this.#db
			.prepare(
				"INSERT INTO message_id_aliases (platform_message_id, alias_target, origin_key) VALUES (?, ?, ?) ON CONFLICT(origin_key, platform_message_id) DO NOTHING",
			)
			.run(tx, platformMessageId, aliasTarget, originKey);
	}

	/**
	 * Delete aliases whose target row is gone (its 7-day context or delivery retention
	 * elapsed). Runs in the caller's transaction so a pruned target never leaves a
	 * dangling alias behind.
	 */
	sweepAliases(tx: WriteTx, batch = RETENTION_BATCH_ROWS): number {
		return this.#db
			.prepare(
				`DELETE FROM message_id_aliases WHERE rowid IN (
					SELECT a.rowid FROM message_id_aliases a
					WHERE NOT EXISTS (
						SELECT 1 FROM conversation_context c
						WHERE c.origin_key = a.origin_key AND c.message_id = a.alias_target
					)
					AND NOT EXISTS (
						SELECT 1 FROM deliveries d
						WHERE a.alias_target LIKE 'post/%'
							AND d.delivery_id = substr(a.alias_target, 6)
							AND d.origin_key = a.origin_key
					)
					LIMIT ?
				)`,
			)
			.run(tx, batch).changes;
	}

	/**
	 * Look up the alias target for a platform message ID, returning the post/<deliveryId>
	 * message ID if one exists, or undefined if no alias is found.
	 */
	lookupMessageIdAlias(platformMessageId: string, originKey: string): string | undefined {
		const row = this.#db
			.prepare("SELECT alias_target FROM message_id_aliases WHERE platform_message_id = ? AND origin_key = ?")
			.get(platformMessageId, originKey) as { alias_target: string } | null;
		return row?.alias_target;
	}
}
