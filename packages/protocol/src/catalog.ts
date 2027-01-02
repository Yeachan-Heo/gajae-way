import { ProtocolError } from "./errors";
import type { FileRef } from "./files";
import type { OriginRef } from "./origin";
import { parseReactionReply, type ReactionAction, type ReactionRef } from "./reactions";

/**
 * Typed verb + event catalogs for profile v0.1. Catalogs grow additively per
 * phase inside the fixed generic envelope (ARCH-006). The gateway action
 * registry must cover every entry here — enforced by sdk-coverage-inventory.
 *
 * P1 additions: non-loopback chat origins, engagement metadata, ledger-backed
 * delivery settlement verbs, and redelivery labeling on chat.message.
 */

/**
 * Allowlisted classification of a failed delivery attempt. Adapter failure
 * reasons are free text (platform bodies, credentials); only this code is kept.
 */
export type DeliveryErrorCode =
	| "rate_limited"
	| "timeout"
	| "network"
	| "not_found"
	| "forbidden"
	| "invalid_request"
	| "other";

export type FunctionalReadinessCategory = "session_create" | "turn" | "delivery" | "monitor_delivery" | "monitor_bind";

export interface FunctionalReadinessFailure {
	readonly category: FunctionalReadinessCategory;
	readonly code: string;
	readonly detail: string;
	readonly at: string;
	readonly origin?: string;
	readonly consecutiveFailures: number;
}

export interface GatewayReadinessResult {
	readonly ready: boolean;
	readonly state: "ready" | "degraded";
	readonly windowMs: number;
	readonly failureThreshold: number;
	readonly reason: string | null;
	readonly failure: FunctionalReadinessFailure | null;
}

/**
 * `gateway.adapterOwners` (#862 finding 3): an authenticated adapter's live
 * replacement for the owner set it announced on hello. Sent only by the
 * adapter that reported those owners; the gateway keeps it per connection.
 */
export interface AdapterOwnersParams {
	/** Platform the ids belong to; must match the connection's declared platform. */
	readonly platform: string;
	/** The replacement owner ids. Omitted (or empty) clears the set: revocation fails closed. */
	readonly ownerIds?: readonly string[];
}

export interface AdapterOwnersResult {
	readonly recorded: true;
	/** The set the gateway now holds: the filtered ids, or undefined when cleared. */
	readonly ownerIds?: readonly string[];
}

/**
 * `gateway.adapterRecovery`: an authenticated adapter reports the end of a
 * recovery pass so the gateway can admit legacy Discord parent-channel roots
 * after thread-origin reconciliation had its chance. The platform must match
 * the connection's declared platform. `complete: false` records progress
 * without releasing the hold and returns one frame-bounded page of pending
 * roots; pass the previous result's `nextCursor` back as `cursor` until
 * `nextCursor` is absent. A failed or replaced query page is not completion.
 *
 * An adapter may also query durable legacy-acknowledgement evidence for a bounded
 * batch of platform message ids (`messageIds`) when reconciling a cursor written
 * before accepted/context-only dispositions were recorded. Ids with an accepted
 * inbound row or completion identity marker are returned in `acceptedMessageIds`;
 * pre-receipt context-only rows are reported in `legacyContextMessageIds` after
 * accepted and declined evidence.
 */
export interface AdapterRecoveryParams {
	readonly platform: string;
	readonly complete: boolean;
	/**
	 * Last pending-root message id already received from the previous page.
	 * Only valid with `complete: false` on a coordinating Discord connection.
	 */
	readonly cursor?: string;
	/**
	 * Candidate legacy acknowledgement ids to classify against durable accepted,
	 * declined, and pre-receipt context evidence in precedence order. At most
	 * ADAPTER_RECOVERY_EVIDENCE_MAX_IDS; read-only query mode, so it requires
	 * `complete: false` and cannot be combined with `cursor`. No pending-root page
	 * or completion hold is returned/released for this mode.
	 */
	readonly messageIds?: readonly string[];
}

/** Maximum ids one gateway.adapterRecovery evidence query accepts. */
export const ADAPTER_RECOVERY_EVIDENCE_MAX_IDS = 500;

/** A startup-held legacy Discord parent-channel root still awaiting thread reconciliation. */
export interface PendingLegacyThreadRoot {
	readonly messageId: string;
	readonly channelId: string;
}

export interface AdapterRecoveryResult {
	readonly recorded: true;
	/**
	 * Startup legacy roots still pending under their parent-channel origin for
	 * this page, ordered by message id. Returned to a coordinating Discord
	 * adapter (normally on complete: false) so recovery can reconcile roots the
	 * persisted watermark already skipped.
	 */
	readonly pendingThreadRoots?: readonly PendingLegacyThreadRoot[];
	/** Last message id in this page when more pending roots remain; `cursor` for the next query. */
	readonly nextCursor?: string;
	/**
	 * Subset of `messageIds` with durable accepted-inbound evidence in this
	 * gateway database. Present only when `messageIds` was queried.
	 */
	readonly acceptedMessageIds?: readonly string[];
	/**
	 * Subset of `messageIds` with a durable declined receipt and no durable accepted
	 * inbound/swept evidence in this gateway database (accepted identity outranks a
	 * conflicting decline receipt, so an id is never listed in both). Present only
	 * when `messageIds` was queried.
	 */
	readonly declinedMessageIds?: readonly string[];
	/**
	 * Subset of `messageIds` with a pre-decline-receipt context row in this gateway
	 * database and no durable accepted/swept or declined evidence (accepted identity
	 * outranks legacy context, and an explicit decline receipt is reported instead,
	 * so the evidence sets stay disjoint). Present only when `messageIds` was queried.
	 */
	readonly legacyContextMessageIds?: readonly string[];
}

/**
 * Maximum pre-listener startup window after acquiring the gateway lease. Covers
 * the two bounded broker waits (10 minutes each) plus boot overhead while still
 * bounding a stalled pre-bind startup: status probes fail past it and the
 * daemon boot watchdog exits for a supervisor restart.
 */
export const GATEWAY_STARTING_GRACE_MS = 25 * 60_000;

export type GatewayRestartExitCause =
	| "running"
	| "shutdown"
	| "owner_restart"
	| "signal"
	| "broker_unreachable"
	| "boot_failure"
	| "event_loop_stalled"
	| "uncaught_exception"
	| "unhandled_rejection"
	| "unexpected_exit"
	| "unclean_exit";

/** One gateway process generation in the durable restart history. */
export interface GatewayRestartRecord {
	readonly bootId: string;
	readonly pid: number;
	readonly startedAt: string;
	readonly stoppedAt: string | null;
	readonly exitCause: GatewayRestartExitCause;
	readonly stopReason: string | null;
}

export interface GatewayStatusResult {
	readonly profileVersion: string;
	readonly capabilities: readonly string[];
	readonly pid: number;
	readonly startedAt: string;
	readonly schemaVersion: number;
	/** Present on a CLI fallback while the gateway lease is held but the socket is not accepting. */
	readonly lifecycle?: "starting" | "stopping";
	/** Most recent gateway process generations, newest last. */
	readonly restartHistory?: readonly GatewayRestartRecord[];
	/** Functional health when reported; older gateways may omit this additive field. */
	readonly readiness?: GatewayReadinessResult;
	/**
	 * Identity of the gateway database file this process opened (`dev:ino`). A change
	 * between status polls means an operator replaced the file (the supported restore
	 * path swaps it), so durable client cursors written against the previous database
	 * may now skip messages. Absent on older gateways and when the file cannot be
	 * stat'ed.
	 */
	readonly database?: { readonly identity: string };
	/** Session census (grows in later phases). */
	readonly sessions: { readonly active: number };
	/** Delivery ledger health (P1+). */
	readonly delivery?: {
		readonly pending: number;
		readonly oldestPendingAgeMs: number | null;
		readonly expired: number;
		readonly recentExpired: readonly {
			readonly deliveryId: string;
			readonly originKey: string;
			readonly attempts: number;
			readonly expiredAt: string;
			readonly lastError: DeliveryErrorCode | null;
		}[];
		/** The five oldest unsettled rows with their retry diagnostics (metadata only). */
		readonly recentPending: readonly {
			readonly deliveryId: string;
			readonly originKey: string;
			readonly state: "pending" | "inflight" | "failed_ambiguous";
			readonly attempts: number;
			readonly lastError: DeliveryErrorCode | null;
			readonly nextRetryAt: string | null;
			readonly createdAt: string;
		}[];
	};
	/** Aggregate-only conversation diff health; never includes message bodies. */
	readonly contextDiff?: ConversationContextDiagnostics;
	/**
	 * Operator counters for the bot-audience guard: addressed messages declined by
	 * the consecutive-turn budget, and admissions stopped by the runaway rate limit.
	 */
	readonly engagement?: { readonly botAudienceDeclines: number; readonly botAudienceRateLimited: number };
	/**
	 * Connected clients with their process generation. `staleGeneration` marks a
	 * client whose process predates this gateway process: the adapter survived a
	 * gateway-only restart and is serving the previous generation.
	 */
	readonly clients?: readonly {
		readonly name: string;
		readonly startedAt?: string;
		readonly connectedAt: string;
		readonly staleGeneration: boolean;
	}[];
}

export interface ConversationContextDiagnostics {
	readonly unread: number;
	readonly expired: number;
	readonly truncated: number;
	readonly omittedOldestAt: string | null;
	readonly omittedNewestAt: string | null;
	/** Durable reset floor for a specific origin; null on aggregate projections. */
	readonly floorAt: string | null;
}

/**
 * The message an inbound message replies to, when the platform reports one.
 *
 * A reply is the only signal that says *which* of the many messages in a busy
 * room is being answered, so it is carried as metadata rather than folded into
 * engagement decisions. Every field except `messageId` is optional on purpose:
 * platforms hand out the reference id eagerly but the referenced author and
 * text only when they are already resolved, and an adapter must never delay
 * inbound handling on an extra API fetch to fill this in. Absent beats guessed.
 */
export interface ReplyContext {
	/** Platform-scoped id of the referenced message. Always known when a reply exists. */
	readonly messageId: string;
	/** Platform-scoped author id of the referenced message, when it is already resolved. */
	readonly authorId?: string;
	/** Display name of the referenced author, resolved with the same precedence as `authorName`. */
	readonly authorName?: string;
	/**
	 * True when the referenced message was authored by our own agent account,
	 * false when it was authored by somebody else. Absent means the referenced
	 * author is unknown, so ownership could not be decided — never assume false.
	 */
	readonly fromSelf?: boolean;
	/** Short single-line excerpt of the referenced text, when the platform included it. */
	readonly excerpt?: string;
}

/** Inbound engagement metadata supplied by adapters for group-capable origins. */
export interface EngagementContext {
	/** True when channel-policy admission considers the message addressed; open channels may set this for all messages. */
	readonly mentioned: boolean;
	/** True only for a literal @mention; unlike `mentioned`, this excludes open-channel admission and replies. */
	readonly explicitMention?: boolean;
	/**
	 * The message must be recorded but must never open a turn. Set by an adapter
	 * that backfills a message it knows the room has already moved past - e.g. a
	 * catch-up after an outage where the message is old and the persona has since
	 * answered in that conversation. Without it, a recovery pass answers hours-old
	 * messages as if they were new (live, 2026-09-17: a 16:21 mention re-answered
	 * at 18:29 after a gateway restart). Overrides every other gate.
	 */
	readonly contextOnly?: boolean;
	/** True when the origin is a group surface (channel/thread/topic), false for DMs. */
	readonly group: boolean;
	/** Platform-scoped author id of the inbound message. */
	readonly authorId: string;
	/** True when the platform marks the author as a bot/automation account. */
	readonly authorIsBot?: boolean;
	/**
	 * Name to address the author by: the per-surface display name a reader in the
	 * room actually sees, not the account handle. On Discord that is the guild
	 * nickname, then the global display name, then the handle.
	 */
	readonly authorName?: string;
	/**
	 * Raw platform handle, kept separately for identification and logs. Prefer
	 * `authorName` when speaking to or about the author.
	 */
	readonly authorHandle?: string;
	/**
	 * Server/clan tag the author wears next to their name, when the platform has
	 * such a badge and the author enabled it. On Discord this is the primary
	 * guild tag (`User#primaryGuild.tag`), which is exactly what a reader in the
	 * room sees and what tells them which server that account belongs to — the
	 * persona was blind to it while every human could read it.
	 */
	readonly authorServerTag?: string;
	/** Human-readable conversation label (channel/group name) when available. */
	readonly channelLabel?: string;
	/** Human-readable server/guild/workspace label when the platform has one above the channel. */
	readonly serverLabel?: string;
	/**
	 * The message this one replies to, when the platform reports a reply. Absent
	 * for every message that is not a reply, so existing payloads are unchanged.
	 * A platform adapter may treat `fromSelf` as an addressed signal alongside a
	 * real mention; the gateway still applies the configured mode and audience.
	 */
	readonly replyTo?: ReplyContext;
	/**
	 * Author trust set by the Slack adapter and honored only for Slack origins: "guest"
	 * for Slack guests and Slack Connect strangers, "unverified" when the author lookup
	 * failed. Subject to the gateway's `slack.guestPolicy`.
	 */
	readonly trust?: "member" | "guest" | "unverified";
}

export interface PromptImage {
	readonly data: string;
	readonly mimeType: "image/jpeg";
}

/**
 * Engagement check before preparing inbound media; does not reserve admission. A negative
 * non-loopback result with a messageId persists a durable decline receipt before responding.
 */
export interface ChatPreflightParams {
	readonly origin: OriginRef;
	readonly engagement?: EngagementContext;
	/** Platform message id, when known, so accepted inbound/swept evidence outranks decline receipts. */
	readonly messageId?: string;
}

export interface ChatPreflightResult {
	/** True when this id may proceed as an engaged turn, including an already-accepted duplicate. */
	readonly engaged: boolean;
	/** The id already has durable accepted inbound or swept evidence; never classify it as declined. */
	readonly duplicate?: boolean;
}

/** One earlier message attached to a trigger as read-only reference history. */
export interface ChatHistoryEntry {
	/** Platform message id; unchanged so normal delivery still handles the message. */
	readonly messageId: string;
	readonly authorId?: string;
	readonly authorName?: string;
	readonly authorIsBot?: boolean;
	/** Existing text body (attachment descriptions included; image bytes excluded). */
	readonly body: string;
	/** Platform event time as an ISO timestamp. */
	readonly receivedAt: string;
}

export interface ChatSendParams {
	readonly origin: OriginRef;
	readonly text: string;
	/** Prepared, bounded JPEG images attached to the prompt. */
	readonly images?: readonly PromptImage[];
	/** Read-only history of earlier messages in a thread this trigger joined. */
	readonly history?: readonly ChatHistoryEntry[];
	/** Stable platform message id for idempotent live/backfill ingestion. */
	readonly messageId?: string;
	/** Discord backfill may acknowledge a completed message despite changed image bytes. */
	readonly recovery?: boolean;
	/** Platform event time, when available; ordering and age policy use this value. */
	readonly receivedAt?: string;
	/** Required for non-loopback origins; the gateway applies engagement policy. */
	readonly engagement?: EngagementContext;
}

/**
 * A platform message the gateway already ingested was edited. The edit is not
 * a new message: the gateway streams it into the same session as an update of
 * a `[MESSAGE POINTER: <messageId>]`, steered into the running turn or sent
 * as the next one. An edit of a message the gateway never saw is ignored.
 */
export interface ChatEditParams {
	readonly origin: OriginRef;
	/** Platform id of the message that was edited (the original `chat.send` messageId). */
	readonly messageId: string;
	/** The full new body. */
	readonly text: string;
	/** Platform edit time, when available. */
	readonly receivedAt?: string;
	/** Required for non-loopback origins; the gateway applies engagement policy. */
	readonly engagement?: EngagementContext;
}

export interface ChatEditResult {
	/** Gateway-assigned turn id for the update, or null when it was declined or the message is unknown. */
	readonly turnId: string | null;
	readonly engaged: boolean;
}

/**
 * What a working turn is doing right now, for the presence hint. `tool` names
 * the tool being run (with the model's stated intent or a short argument
 * summary as `detail`); `thinking` is the model reading a tool result;
 * `writing` is assistant text being produced. Labels are bounded, single-line
 * and control-character free: they are rendered verbatim into chat.
 */
export interface ChatProgressActivity {
	readonly kind: "tool" | "thinking" | "writing";
	readonly label: string;
	readonly detail?: string;
}

/** Periodic liveness for a long-running turn: the persona is working, not gone. */
export interface ChatProgressPayload {
	readonly turnId: string;
	readonly origin: OriginRef;
	/** Wall-clock milliseconds since the turn was accepted. */
	readonly elapsedMs: number;
	/** Tool executions the turn has started so far. */
	readonly toolCalls: number;
	/** Output tokens produced so far (exact per completed message, estimated between). */
	readonly outputTokens: number;
	/** The current activity, when the tail has reported one. Absent before the first tool/text frame. */
	readonly activity?: ChatProgressActivity;
	/**
	 * True on the last progress event of a turn, including a turn that ends with a
	 * silence token and therefore delivers nothing.
	 *
	 * Adapters render progress as a temporary message and clear it when the reply
	 * lands. A suppressed turn has no delivery, so without this flag the "working"
	 * message is orphaned in the channel forever - which is exactly what happened
	 * in every `open` channel where the persona chose to stay silent.
	 */
	readonly final?: boolean;
}

export interface ChatSendResult {
	/**
	 * Gateway-assigned turn id, or null when engagement policy declined the
	 * message (not mentioned in a mention-gated group). Declined messages are
	 * still context, never commands.
	 */
	readonly turnId: string | null;
	readonly engaged: boolean;
	/**
	 * True when the id already had durable accepted inbound or swept evidence and
	 * this response only acknowledged that duplicate. Context-only ingestion
	 * reports `engaged:false` with `duplicate:true` so it is not mistaken for a
	 * fresh turn; normal duplicate sends retain `engaged:true` without this field.
	 */
	readonly duplicate?: boolean;
}

export interface ChatMessagePayload {
	readonly turnId: string;
	readonly origin: OriginRef;
	readonly role: "assistant";
	readonly text: string;
	/**
	 * True when this is the final message of the turn. Mid-work speech and
	 * reactions are `false`: the turn is still running, so adapters keep its
	 * working status (typing, presence) up. A reply that already streamed
	 * mid-turn is not re-sent, so the final progress tick is the authoritative
	 * end-of-turn signal.
	 */
	readonly final: boolean;
	/**
	 * Ledger delivery id when this message requires platform delivery
	 * settlement (non-loopback origins). Adapters MUST settle it via
	 * delivery.confirm / delivery.fail.
	 */
	readonly deliveryId?: string;
	/** Platform message id this message replies to (reply-threading), when the persona chose one. */
	readonly replyToMessageId?: string;
	/** True when re-emitted from the ledger after a restart. */
	readonly redelivered?: boolean;
	/**
	 * True when the original send was mid-flight at crash time: the platform
	 * may already have the message, so adapters must deliver with a visible
	 * duplicate label (honest at-least-once, spec fact 14).
	 */
	readonly duplicateWarning?: boolean;
	/**
	 * When present this delivery is a REACTION, not a message: the adapter must
	 * react to `reaction.targetMessageId` and post nothing. `text` still carries
	 * the bare unicode emoji so an adapter without reaction support degrades to a
	 * visible acknowledgement instead of a lost delivery.
	 */
	readonly reaction?: ReactionRef;
	/**
	 * When present this delivery is a FILE UPLOAD: the adapter uploads `file.path`
	 * into the conversation (inside `replyToMessageId`'s thread when set) and posts
	 * no other message. `text` carries a short "📎 name" line so an adapter without
	 * upload support degrades to a visible mention instead of a lost delivery.
	 */
	readonly file?: FileRef;
	/**
	 * When present the adapter must ALSO post this text as a spoken voice
	 * message, in addition to delivering `text` normally.
	 *
	 * Set when the turn was triggered by a voice message: the owner asked for a
	 * voice reply to be paired with its text automatically, decided by the
	 * inbound modality rather than by anything the persona has to remember.
	 * The two cannot share one platform message — Discord requires empty content
	 * on a voice message — so the adapter sends text first, then the audio.
	 *
	 * Absent on redelivery after a restart: the modality lives with the in-flight
	 * turn, not in the delivery ledger, so a recovered delivery degrades to
	 * text-only. Text is the deliverable and voice is the courtesy, so that is
	 * the safe direction to lose.
	 */
	readonly voiceText?: string;
	/**
	 * When present, this delivery is an interactive panel for asking the user to
	 * select from predefined options (e.g., buttons). Adapters render this as an
	 * interactive UI element with a plain-text fallback if interactivity is unavailable.
	 * The panel expires after `expiresAt` and becomes read-only.
	 */
	readonly askUserPanel?: {
		/** Unique identifier for this panel instance. */
		panelId: string;
		/** Question to display to the user. */
		question: string;
		/** ISO-8601 timestamp when this panel expires and becomes non-interactive. */
		expiresAt: string;
		/** Selectable options the user can choose from. */
		options: readonly {
			/** Unique identifier for this option. */
			id: string;
			/** Display label for this option. */
			label: string;
		}[];
	};
	/**
	 * When present, this delivery is an interactive approval panel for permission decisions.
	 * Adapters render the offered options as interactive buttons with a plain-text fallback if
	 * interactivity is unavailable. The panel expires after `expiresAt` and becomes read-only.
	 */
	readonly approvalPanel?: {
		/** Unique identifier for this panel instance. */
		panelId: string;
		/** Message describing what requires approval. */
		message: string;
		/** ISO-8601 timestamp when this panel expires and becomes non-interactive. */
		expiresAt: string;
		/** Offered permission options; empty if not a permission request. */
		options?: readonly {
			/** Unique identifier for this option. */
			optionId: string;
			/** Display name for this option. */
			name: string;
			/** Option kind (e.g., 'allow_once', 'reject_once'). */
			kind: string;
		}[];
	};
}

export interface DeliveryConfirmParams {
	readonly deliveryId: string;
	/**
	 * Platform message ID of the delivered message, in the same format as inbound message IDs.
	 * Slack: `<channel>:<timestamp>`, Discord: message id, Telegram: `<chat_id>:<message_id>`.
	 * Optional for backward compatibility with older adapters.
	 */
	readonly platformMessageId?: string;
	/**
	 * Additional top-level platform message IDs that carry this delivery's visible content
	 * (for example Slack long-message chunks). Each can become a thread root.
	 */
	readonly platformMessageIds?: readonly string[];
	/**
	 * The rendered text of the delivery's editable platform message when it differs from the
	 * delivery payload (for example a Slack live reply edited to fold later parts).
	 */
	readonly contextText?: string;
}

export interface DeliveryFailParams {
	readonly deliveryId: string;
	readonly reason: string;
	/** True when the send may have reached the platform (ambiguous outcome). */
	readonly ambiguous?: boolean;
}

export interface OpsRedeliverParams {
	readonly deliveryId?: string;
	readonly since?: string;
}

/**
 * Cross-session recall (P2, spec fact 10): on-demand, bounded, source-cited.
 * Never returns raw transcripts; snippets are working-memory digests and every
 * snippet names its source origin.
 */
export interface SessionRecallParams {
	/** Free-text relevance query; empty returns most-recent snippets. */
	readonly query?: string;
	/** Max snippets returned; server clamps to its own ceiling. */
	readonly limit?: number;
	/** Origin the request is made on behalf of; excluded from results. */
	readonly requestingOrigin?: OriginRef;
}

export interface RecallSnippet {
	/** Source origin citation — always present (spec fact 10). */
	readonly origin: OriginRef;
	/** Bounded digest text, never raw transcript. */
	readonly text: string;
	readonly at: string;
}

export interface SessionRecallResult {
	readonly snippets: readonly RecallSnippet[];
}

/**
 * One page of `session.list`, oldest `createdAt` first. Paged and filtered on
 * the gateway because a home accumulates a session row per conversation and
 * work lane without bound, and the full projection outgrows the 1 MiB frame
 * (#814): a client-side `--limit` never shrinks the response. Specify `limit`
 * or `offset` (including zero) to accept a partial list. Without either, the
 * gateway returns the complete listing if it fits one frame, or an error.
 */
export interface SessionListParams {
	/** 1..SESSION_LIST_MAX_LIMIT; defaults to SESSION_LIST_DEFAULT_LIMIT. */
	readonly limit?: number;
	/** Rows to skip; defaults to 0. */
	readonly offset?: number;
	/** Only the session with this canonical origin key (`sessions inspect <key>`). */
	readonly originKey?: string;
}
export const SESSION_LIST_DEFAULT_LIMIT = 100;
export const SESSION_LIST_MAX_LIMIT = 500;
/** Bootstrap section/diagnostic entries returned per session; the rest is counted, not sent. */
export const SESSION_LIST_MAX_BOOTSTRAP_ITEMS = 16;
/**
 * Serialized bytes of one page's sessions. A page stops early at this budget
 * (always holding at least one row), so continue from `offset + sessions.length`.
 */
export const SESSION_LIST_MAX_RESPONSE_BYTES = 512 * 1024;

export interface SessionListResult {
	/** Matching session rows in the home, not just this page. */
	readonly total: number;
	/** The requested offset; this page may hold fewer than `limit` rows (byte budget). */
	readonly offset: number;
	readonly sessions: readonly {
		readonly origin: OriginRef;
		readonly createdAt: string;
		readonly lastActivityAt: string | null;
		readonly epoch: number;
		readonly bootstrap: SessionBootstrapProjection;
	}[];
}

/**
 * `/model set` choices (session.modelChoices): preset names from the gjc
 * profile's `models.yml` `profiles:` map plus the configured gateway selector,
 * then the `provider/model` ids gjc lists (`gjc --list-models`). Fails soft: an
 * unreadable catalog yields fewer (or no) choices, never an error. Preset names
 * are private to the owner: the result is empty unless `authorId` is the
 * configured owner (`ownerTarget.origin.peerId`) or an owner the Discord
 * adapter resolved from the application (`adapter.ownerIds`, issue #862).
 */
export interface SessionModelChoicesParams {
	/** Platform user id of whoever is typing the `/model set` choice. */
	readonly authorId?: string;
	/**
	 * Platform the typing user speaks on, when the caller is an adapter
	 * (#862). Adapter-reported application owners are authority only for this
	 * platform; omitting it still matches the configured `ownerTarget`.
	 */
	readonly originPlatform?: "discord";
}

export interface SessionModelChoicesResult {
	readonly choices: readonly string[];
}

export interface SessionBootstrapProjection {
	readonly epoch: number;
	readonly pending: boolean;
	readonly appliedAt: string | null;
	readonly includedSections: readonly string[];
	readonly byteCount: number;
	readonly truncated: boolean;
	readonly diagnostics: readonly string[];
}

/**
 * Memory system surface (P3, spec fact 8): filesystem-first Markdown memory.
 * memory.audit runs the structural validator; memory.autolink commits canonical
 * crosslinks; memory.search is map-then-BM25 retrieval over the canonical tree.
 * Audit and autolink return an operation ID immediately and expose the outcome
 * through memory.status, so client request timeouts do not imply operation failure.
 */
export interface MemoryOperationAccepted {
	readonly opRef: string;
}

export interface MemoryAuditResult {
	readonly ok: boolean;
	readonly issues: readonly {
		readonly code: string;
		readonly path: string;
		readonly message: string;
	}[];
}

export interface MemoryAutolinkResult {
	readonly filesChanged: number;
	readonly linksAdded: number;
	readonly aliases: number;
	readonly commitSha: string | null;
	readonly elapsedMs: number;
}

export interface MemoryOperationStatusResult {
	readonly status: "pending" | "completed" | "failed";
	readonly elapsedMs: number;
	readonly result?: MemoryAuditResult | MemoryAutolinkResult;
	readonly error?: string;
}

export interface MemorySearchParams {
	readonly query: string;
	readonly limit?: number;
}

export interface MemorySearchResult {
	readonly hits: readonly {
		readonly path: string;
		readonly score: number;
		readonly excerpt: string;
	}[];
}

/**
 * Monitor surface (P4, spec facts 7/11/12/19): unified Monitor abstraction.
 * A cron is a Monitor with a periodic static trigger. Event types are declared
 * at creation, never inferred; unknown types route to the catch-all session.
 */
export type TriggerSpec =
	| {
			readonly kind: "cron";
			readonly schedule: string;
			readonly timezone?: string;
			readonly coverageCheckpoints?: readonly MonitorCoverageCheckpoint[];
	  }
	| {
			readonly kind: "webhook";
			readonly route: string;
			readonly auth?: { readonly kind: "hmac" | "bearer"; readonly credentialFile: string };
	  }
	| {
			readonly kind: "watcher";
			readonly root: string;
			readonly debounceMs?: number;
			readonly coverageCheckpoints?: readonly MonitorCoverageCheckpoint[];
	  }
	| {
			readonly kind: "script";
			readonly command: readonly string[];
			readonly intervalMs: number;
			readonly coverageCheckpoints?: readonly MonitorCoverageCheckpoint[];
			/**
			 * Opt-in typed pre-author change check (#940). When set to "json-v1", the
			 * allowlisted script emits a typed JSON observation on stdout and only a
			 * complete, proven-unchanged observation skips admission and model authoring.
			 */
			readonly preAuthorCheck?: MonitorPreAuthorCheckMode;
	  };

export type MonitorPreAuthorCheckMode = "json-v1";

export interface MonitorPreAuthorObservation {
	readonly observedAt: string;
	readonly outcome: "unchanged" | "changed" | "fallback";
	readonly revision?: string;
	readonly proofRef?: string;
	readonly reason?: string;
}

export interface MonitorPreAuthorDiagnostic {
	readonly processedRevision?: string;
	readonly processedAt?: string;
	readonly skippedTotal: number;
	readonly lastSkippedAt?: string;
	readonly lastObservation?: MonitorPreAuthorObservation;
}

/** Trusted operator-declared interval for an exact native notification source. */
export interface MonitorCoverageCheckpoint {
	/** Canonical UTC cron slot, trimmed successful script stdout, or emitted watcher path. */
	readonly source: string;
	readonly from: string;
	readonly to: string;
}

export type BurstPolicyKind = "coalesce" | "dedupe" | "serialize" | "drop";
export type MonitorOverlapPolicy = "queue" | "skip";
export type MonitorModelSelection = string | { readonly preset: string };
export type MonitorServiceTier =
	| "none"
	| "auto"
	| "default"
	| "flex"
	| "scale"
	| "priority"
	| "openai-only"
	| "claude-only";

/**
 * Where a monitor's authored output goes. Destination and mentions are typed
 * fields so they are never encoded into an event type or recovered from
 * instruction prose (issue #180).
 */
export interface MonitorChannelTarget {
	readonly origin: OriginRef;
	/** Explicit inbound Telegram callback binding, in chatId:messageId form. */
	readonly callbackMessageId?: string;
	/**
	 * Platform user ids pinged at the start of every delivered note, as `<@id>`.
	 * Discord and Slack targets only.
	 */
	readonly mentionUserIds?: readonly string[];
}

/**
 * Explicit publication choice for monitor authored output.
 * - `none`: no external publication (via adapter callbacks or outbox admission), even with global owner.
 * - `owner`: publish to the global owner target when configured.
 * - `target`: publish to an explicitly named channel target.
 */
export type MonitorPublication =
	| { readonly kind: "none" }
	| { readonly kind: "owner" }
	| { readonly kind: "target"; readonly target: MonitorChannelTarget };
export interface MonitorCoverageInterval {
	from: string;
	to: string;
}
export interface MonitorCoverageClaim extends MonitorCoverageInterval {
	claimId: string;
	evidence: string;
	actor: "socket-peer" | "monitor";
	eventType?: string;
}
export interface MonitorCoverageState {
	pending: Array<{ eventId: string; eventType: string; interval: MonitorCoverageInterval }>;
	gaps: Array<{
		eventId: string;
		eventType: string;
		interval: MonitorCoverageInterval;
		remaining: MonitorCoverageInterval[];
		reason: string;
		openedAt: string;
		escalated: boolean;
		claims: MonitorCoverageClaim[];
	}>;
	claims: MonitorCoverageClaim[];
}

export interface MonitorSpec {
	/**
	 * Explicit payload.coverage intervals are owed until verified, except that
	 * reconciling a terminal authored_no_delivery result with a blank or
	 * `[SILENT]` note waives that interval as routine success: it creates no gap,
	 * removes the pending entry (including pre-upgrade pending entries), cannot
	 * close existing gaps, and leaves no inspection or removal obligation.
	 * Already materialized gaps remain obligations until resolved.
	 */
	readonly continuousCoverage?: boolean;
	readonly name: string;
	readonly trigger: TriggerSpec;
	/** Declared event types this monitor may emit (spec fact 19). */
	readonly eventTypes: readonly string[];
	/** Burst policy; coalesce when unspecified (spec fact 12). */
	readonly burstPolicy?: BurstPolicyKind;
	/**
	 * What a new fire does while an earlier event of the same monitor is still
	 * awaiting authoring (admitted, batched, dispatched or failed-and-retrying).
	 * `queue` (default) admits it behind the predecessor; `skip` records it as
	 * the terminal stage `skipped` and never authors it, so a monitor slower
	 * than its own cadence cannot stack stale reports (issue #83).
	 */
	readonly overlap?: MonitorOverlapPolicy;
	/** Channel target for authored output: at most one (spec fact 7). */
	readonly channelTarget?: MonitorChannelTarget | null;
	/**
	 * Explicit publication choice for this monitor's authored output.
	 * Defaults to inferring from channelTarget for backward compatibility:
	 * - channelTarget present -> { kind: "target", target: channelTarget }
	 * - channelTarget null/absent -> { kind: "owner" }
	 */
	readonly publication?: MonitorPublication;
	/**
	 * Per-monitor execution instruction handed to the authoring turn. Without it
	 * a monitor's session only learns that an event fired, so it can do nothing
	 * but write a receipt note. Free text, bounded length; the JSON-array
	 * response contract is unaffected.
	 */
	readonly instruction?: string;
	/**
	 * Procedure/doctrine files this monitor follows, relative to the session
	 * workspace (`memory/...` reaches the memory corpus). They are re-read on
	 * EVERY firing and their current content is handed to the authoring turn, so
	 * an edit reaches a long-lived event-type session on the very next firing.
	 */
	readonly procedureFiles?: readonly string[];
	/** Absent means inherit the gateway default; present overrides this monitor's authoring session. */
	readonly model?: MonitorModelSelection;
	/** Absent means inherit the gateway default; present overrides this monitor's request tier. */
	readonly serviceTier?: MonitorServiceTier;
	/**
	 * After an answered authoring turn at or above this session context size in
	 * tokens, arm a roll. The next fresh dispatch starts a new session epoch
	 * seeded with the monitor digest. Unset means never roll on context size.
	 */
	readonly contextRollTokens?: number;
	/** Inject reportable results into this conversation. Omit on creation to follow a chat or loopback channelTarget.origin as it changes. Set an origin to pin it, or null to suppress internal reports. */
	readonly reportTo?: OriginRef | null;
	/**
	 * When true, suppress delivery of authored notes with duplicate fact key and revision.
	 * The authoring turn should provide structured `factKey` and `revision` fields in each
	 * JSON response entry when enabled. Pending and last confirmed revisions are
	 * suppressed per monitor, target origin and fact. See issue #930.
	 */
	readonly changeOnlyPolicy?: boolean;
	/**
	 * Opaque typed canonical repository identity binding this repo-followup
	 * monitor's disposal scope. Returned forms are `:remote:<host>/<path>` for a
	 * hosted remote, `:remote:/<owner>/<repo>` for a hostless bare token, and
	 * `:local:<path>` for an absolute local path (including `~` expansion,
	 * decoded `file://` URLs, and lexically resolved `.`/`..` segments; escaping
	 * dot segments are rejected). It is not a plain `owner/repo` string. Set only
	 * when creating the monitor from a direct local operator connection with a
	 * server-verified operator credential (session principals, including the
	 * configured owner's session, and token-less connections cannot bind it); the
	 * scope is immutable for an existing monitor ID, so bind or change it by
	 * creating a new monitor ID.
	 */
	readonly canonicalRepository?: string;
	readonly enabled?: boolean;
}

export interface MonitorRecord extends MonitorSpec {
	readonly monitorId: string;
	readonly createdAt: string;
	readonly burstPolicy: BurstPolicyKind;
	readonly overlap: MonitorOverlapPolicy;
	readonly enabled: boolean;
}

/**
 * A stored monitor that has an invalid cron schedule or does not load at all.
 * The `loadable` flag indicates whether the monitor can be repaired (true) or must be removed (false).
 */
export interface MonitorInvalidRecord {
	readonly monitorId: string;
	readonly name: string;
	readonly reason: string;
	/** True when the row still loads (repair with `update`); false when it can only be removed. */
	readonly loadable: boolean;
}

/**
 * Writable monitor fields for an existing monitor ID. Repository scope
 * (`canonicalRepository`) is intentionally absent: it is immutable once the
 * monitor exists, and binding or changing it requires a new monitor ID.
 */
export interface MonitorUpdateParams
	extends Partial<Omit<MonitorSpec, "trigger" | "contextRollTokens" | "canonicalRepository">> {
	readonly monitorId: string;
	/** Null clears the observed-usage roll threshold on update. */
	readonly contextRollTokens?: number | null;
	/** Replace the trigger spec; use schedule to change only a cron schedule. */
	readonly trigger?: TriggerSpec;
	/** Change the schedule while retaining the monitor's existing cron trigger. */
	readonly schedule?: string;
}
export interface MonitorScheduleProjection {
	readonly effectiveTimezone: string | null;
	readonly nextFireAt: { readonly local: string; readonly utc: string } | null;
}

export const PROTOCOL_FAILURE_REASONS = [
	"protocol_response_not_array",
	"protocol_entry_missing_field",
	"protocol_unknown_event",
	"protocol_duplicate_event",
	"protocol_omitted_event",
	"protocol_unparseable_json",
	"protocol_off_contract",
] as const;
export type ProtocolFailureReason = (typeof PROTOCOL_FAILURE_REASONS)[number];

export interface MonitorProtocolFailureRecord {
	readonly reason: ProtocolFailureReason;
	readonly failedAt: string;
	readonly responseByteLength: number;
	/** Null when the invalid response could not be parsed as an array. */
	readonly responseEntryCount: number | null;
}

export interface MonitorEventRecovery {
	readonly protocolFailures: readonly MonitorProtocolFailureRecord[];
	readonly firstFailedAt: string;
	readonly deliveredAt: string | null;
	readonly recoveryLatencyMs: number | null;
	readonly dispatchAttempts: number;
}

/**
 * Operator resolution of a held protocol-failure settlement. The events axis is
 * only one tool surface, so a clean scan is not proof on its own: the operator
 * must record the evidence that the authoring turn left no committed effect on
 * any axis before the event becomes retryable.
 */
export interface MonitorEventSettlementResolution {
	readonly evidence: string;
	/** The rescan backing this resolution walked the whole events axis without a match. */
	readonly scan: "complete";
	readonly resolvedAt: string;
}

/**
 * Durable settlement state for a protocol-invalid authoring response. A turn
 * that already committed its authored event file is terminal and must never be
 * re-authored blindly; `idempotencyKey` is the stable key for its side effects.
 */
export interface MonitorEventSettlement {
	/**
	 * Every non-committed outcome is held terminally without replay. A complete
	 * events-axis scan cannot prove that the turn wrote nothing to another axis
	 * (tasks, ops), so `side_effects_unverified` is not permission to retry;
	 * `side_effect_scan_incomplete` could not even prove the events axis clean.
	 */
	readonly outcome: "committed_envelope_unreadable" | "side_effects_unverified" | "side_effect_scan_incomplete";
	readonly committed: boolean;
	readonly idempotencyKey: string;
	readonly eventFile?: string;
	readonly protocolReason: ProtocolFailureReason;
	readonly detectedAt: string;
	/** Present only after an operator resolved the hold with evidence; permits retry. */
	readonly resolution?: MonitorEventSettlementResolution;
}

/** Public settlement projection: operator-supplied free-form evidence never leaves the gateway. */
export type MonitorEventSettlementPublic = Omit<MonitorEventSettlement, "resolution"> & {
	readonly resolution?: Omit<MonitorEventSettlementResolution, "evidence">;
};

export interface MonitorTestParams {
	readonly monitorId: string;
	readonly eventType?: string;
	readonly payload?: unknown;
}

/** Cron slots refused by catch-up policy after downtime; never silently dropped (issue #157). */
export interface MonitorCatchUpDiagnostic {
	readonly skippedTotal: number;
	readonly lastSkip: {
		readonly count: number;
		readonly oldest: string;
		readonly newest: string;
		readonly recordedAt: string;
	};
}
export interface MonitorEventRecord {
	readonly eventId: string;
	readonly monitorId: string;
	readonly eventType: string;
	readonly firedAt: string;
	readonly stage: string;
	/** For a `skipped` event: the event ID of the in-flight predecessor blocking overlap or the newer scheduled successor covering this slot. */
	readonly skippedBy?: string;
	/** Historical authority hold; stage remains the recorded historical stage. */
	readonly quarantined?: boolean;
	readonly reason?: string;
	/** Procedure file versions the authoring turn was given; present once authored with declared procedure files. */
	readonly procedure?: readonly MonitorProcedureVersion[];
	readonly recovery?: MonitorEventRecovery;
	/** Explicit disposition when a protocol-invalid response followed committed side effects. */
	readonly settlement?: MonitorEventSettlementPublic;
}

/** Result of an operator action on one monitor event. */
export interface MonitorEventOperatorResult {
	readonly eventId: string;
	readonly done: boolean;
	readonly previousStage?: string;
	readonly reason?: string;
}

/** Version of one declared procedure file as read for one firing. */
export interface MonitorProcedureVersion {
	readonly path: string;
	readonly status: "ok" | "truncated" | "missing" | "unreadable" | "too_large" | "outside_root";
	/** sha256 of the full file bytes, when the file was read. */
	readonly sha256?: string;
	readonly mtime?: string;
}

/** Authenticated SDK refusal codes; some can refer to already-admitted logical work. */
export const WORK_REFUSAL_CODES: ReadonlySet<string> = new Set([
	"busy",
	"steer_refused",
	"invalid_params",
	"not_running",
	"no_active_turn",
	"client_ref_conflict",
	"session_not_found",
]);

/** Settlement/terminal reason codes accepted for a work attempt and rendered in reports. */
export const WORK_REASON_CODES: ReadonlySet<string> = new Set([
	"end_turn",
	"prompt_deadline_exceeded",
	"provider_transport",
	"cancelled",
	"max_tokens",
	"max_turn_requests",
	"refusal",
	"stopped_incomplete",
	"sdk_failed",
	"send_rejected",
	"send_undelivered",
	"terminal_missing_receipt",
	"terminal_uncertain",
	"session_dead",
	"session_disowned",
	"host_lost",
	"recovery_indeterminate",
	"output_unavailable",
	"operator_abandoned",
	"held_wait_exceeded",
]);

/** Safe diagnostics include the redacted fallback, which is not itself proof of refusal. */
export function isWorkRefusalCause(value: unknown): value is string {
	return typeof value === "string" && (value === "sdk_refused" || WORK_REFUSAL_CODES.has(value));
}

/** A worker gjc session run: an isolated coding-register session doing delegated work. */
export interface WorkRunParams {
	/** Stable worker name; the same name resumes the same gjc session. */
	readonly name: string;
	readonly text: string;
	/** Working directory for the worker session (e.g. a repo checkout). */
	readonly cwd?: string;
	/** Absolute local Git repository path or Git URL used for the worktree and its push remote (issue #480). */
	readonly repo?: string;
	/** Base branch or ref for worktree creation when repo is specified (issue #480). */
	readonly base?: string;
	/**
	 * Explicit operator acknowledgement that lets a new attempt start while
	 * the durable job is awaiting_operator (issue #10 hold semantics).
	 */
	readonly resume?: boolean;
	/**
	 * Explicit operator-authorized successor in a distinct checkout; valid only
	 * for work.start, with repo and an immutable full SHA base, and without cwd
	 * or resume. The original unresolved execution is NOT stopped. The operator
	 * must review and isolate external effects before authorizing this recovery.
	 * A response-only predecessor retains its null report route; its captured
	 * authorization owner is checked independently of the delivery destination.
	 */
	readonly successorOf?: {
		readonly name: string;
		readonly opRef: string;
		readonly sessionId: string;
		readonly acknowledgeUnresolved: true;
	};
	/** Startup model: an explicit model id or a model profile preset; applied at session create and on every send. */
	readonly model?: string | { readonly preset: string };
	/** Untrusted routing hint linking this request to the calling GJC session. */
	readonly callerSessionId?: string;
}

/** Asynchronous starts and synchronous runs share the same caller metadata. */
export interface WorkStartParams extends WorkRunParams {
	/** Explicit accepted inbound message whose final answer this work owes. */
	readonly requestId?: string;
}

export interface RequesterAnswer {
	readonly requestId: string;
	readonly originKey: string;
	readonly originRefJson: string;
	readonly answerOriginKey: string;
	/** Most recent work attempts linked to this request, bounded per record. */
	readonly work: readonly { readonly jobId: string; readonly opRef: string }[];
	readonly state: "open" | "delivered";
	readonly createdAt: string;
	readonly lastProgressAt: string;
	readonly nextCheckAt: string;
	readonly lastRecoveryAt: string | null;
	readonly recoverySequence: number;
	readonly blocker: string | null;
	readonly nextAction: "await_work" | "retrieve_result_or_blocker" | "reconcile_delivery" | "restore_owner" | "none";
	readonly deliveryId: string | null;
	readonly deliveredAt: string | null;
	/** Delivery confirmation is not human acknowledgement. */
	readonly acknowledgedAt: string | null;
}

export interface WorkAnswersParams {
	readonly action: "list" | "resolve";
	/** Untrusted routing hint; authorization comes from the connection's authenticated session principal. */
	readonly callerSessionId?: string;
	readonly requestIds?: readonly string[];
	readonly deliveryId?: string;
	/** Concise coordinator-authored answer, atomically linked before delivery. Mutually exclusive with deliveryId. */
	readonly text?: string;
	readonly offset?: number;
}
export interface WorkAnswersResult {
	readonly answers: readonly RequesterAnswer[];
}

export type WorkStartResult =
	| {
			readonly started: true;
			readonly jobId: string;
			readonly opRef: string;
			readonly sessionKey: string;
			readonly sessionId: string;
			/** Exact task/model successor retry: the original accepted operation, never a new send. */
			readonly alreadyStarted?: true;
	  }
	| {
			readonly started: false;
			readonly held: true;
			readonly jobId: string;
			readonly state: string;
			readonly reason: string;
			/**
			 * Stable machine code for a hold a caller may retry after its cause clears
			 * (`helper_jobs_live`, `helper_jobs_unknown`); absent for operator holds.
			 */
			readonly reasonCode?: string;
	  };

export interface WorkQueueAddParams {
	readonly name: string;
	readonly text: string;
	readonly cwd?: string;
	readonly repo?: string;
	readonly base?: string;
	readonly model?: WorkRunParams["model"];
	readonly notifyOriginKey?: string;
	readonly callerSessionId?: string;
}

export type WorkQueueAddResult =
	| { readonly queued: true; readonly id: string }
	| { readonly queued: false; readonly reason: string };

export interface WorkQueueListParams {
	readonly callerSessionId?: string;
}

export interface WorkQueueListItem {
	readonly id: string;
	readonly name: string;
	readonly state: "queued" | "started" | "removed";
	readonly createdAt: string;
	readonly laneAttemptName?: string;
	readonly lastError?: string;
}

export interface WorkQueueListResult {
	readonly entries: readonly WorkQueueListItem[];
}

export interface WorkQueueRemoveParams {
	readonly name: string;
	readonly callerSessionId?: string;
}

export type WorkQueueRemoveResult = { readonly removed: true } | { readonly removed: false; readonly reason: string };

export interface WorkQueueLimitParams {
	readonly limit?: number;
	readonly callerSessionId?: string;
}

export type WorkQueueLimitResult =
	| { readonly current: number }
	| { readonly set: true; readonly limit: number }
	| { readonly set: false; readonly reason: string };

/** Public structural projection; protocol must not depend on subsession. */
export interface PromptStatusBody {
	readonly status: "accepted" | "in_flight" | "terminal_ok" | "failed" | "unknown";
	readonly commandId?: string;
	readonly turnId?: string;
	readonly clientRef?: string;
	readonly acceptedAt?: number;
	readonly startedAt?: number;
	readonly terminalAt?: number;
	readonly receiptState?: "absent" | "present" | "missing" | "unknown";
	readonly outcome?: {
		readonly kind?: string;
		readonly reason?: string;
		readonly provenance?: string;
		readonly code?: string;
		readonly providerCode?: string;
		readonly phase?: string;
		readonly category?: string;
		readonly failureCauseDiagnostic?: string;
	};
	/** Gateway-filtered safe failure codes/messages, never raw SDK exceptions. */
	readonly error?: { readonly code?: string; readonly message?: string };
}

export interface WorkStatusParams {
	readonly name: string;
	readonly githubAuth?: boolean;
	readonly operatorToken?: string;
}

/** Read-only durable snapshot plus a matching-binding live operation query. */
export interface WorkStatusResult {
	readonly githubAuth?: "authenticated" | "unauthenticated" | "unavailable";
	readonly disposition?: WorkDisposition;
	readonly jobId: string;
	readonly state: string;
	readonly sessionId: string;
	readonly lastActivityAt: string | null;
	readonly attempt: {
		readonly opRef: string;
		readonly startedAt: string;
		readonly endedAt?: string;
		readonly endState?: string;
	} | null;
	readonly op: PromptStatusBody | null;
	/** Linked recovery remains inspectable when its live operation query is unavailable. */
	readonly opUnavailable?: true;
	readonly recoveryHold?: "execution_end_unproven";
	/** Original lane provenance, retained across later check-repair attempts and session replacement. */
	readonly successorOf?: {
		readonly name: string;
		readonly opRef: string;
		readonly sessionId: string;
		readonly baseSha: string;
		readonly authorizedAt: string;
	};
	readonly successor?: {
		readonly name: string;
		readonly opRef: string;
		readonly sessionId: string;
	};
	/**
	 * A fresh lane whose start is still being admitted (clone, worktree, bind,
	 * send) has no durable record yet: state `admitting`. If that admission
	 * failed, state `admission_failed` carries the bounded reason until the next
	 * start of the name (#707).
	 */
	readonly admission?: {
		readonly startedAt: string;
		readonly failedAt?: string;
		readonly reason?: string;
	};
	/** Repository binding information (issue #480) */
	readonly repository?: {
		/** Repository identity: a Git URL or the absolute local path supplied to work.start. */
		readonly url: string;
		readonly branch: string;
		readonly base?: string;
	};
}

/**
 * Standing operator directives (#604): constraints added mid-conversation that
 * every matching lane must follow. A directive added from a persona session
 * applies to the lanes that conversation started; one added outside any
 * conversation (the host operator) applies to every lane.
 */
/**
 * Read-only lane progress (#814): the tail of the lane's saved session
 * transcript, never a prompt or steer. It answers "how is the lane going"
 * without reaching the lane, so the lane's current turn, its steer queue and
 * its transcript are left exactly as they were. Changing what a lane does is
 * `work.steer`; the two never share a verb.
 */
export interface WorkProgressParams {
	readonly name: string;
	/** Operator-only credential; never supplied by persona or lane sessions. */
	readonly operatorToken: string;
	/** 1..WORK_PROGRESS_MAX_LIMIT assistant texts and tool calls each; defaults to WORK_PROGRESS_DEFAULT_LIMIT. */
	readonly limit?: number;
}
export const WORK_PROGRESS_DEFAULT_LIMIT = 5;
export const WORK_PROGRESS_MAX_LIMIT = 20;
/** Characters kept per assistant text block after redaction. */
export const WORK_PROGRESS_TEXT_MAX_CHARS = 600;
/** Characters kept per tool-call intent (`_i`) after redaction. */
export const WORK_PROGRESS_INTENT_MAX_CHARS = 160;

export interface WorkProgressToolCall {
	readonly name: string;
	/** The call's `_i` intent, redacted and truncated. */
	readonly intent?: string;
	readonly at: string | null;
	/**
	 * `ok`/`error` from the saved tool result; `running` when no result is saved
	 * yet and nothing newer happened in the session; `no_result` when the session
	 * moved on without saving one (an aborted call); `unknown` when a skipped
	 * newer row may have contained the result.
	 */
	readonly status: "ok" | "error" | "running" | "no_result" | "unknown";
}

export interface WorkProgressText {
	readonly at: string | null;
	/** Redacted, then cut to WORK_PROGRESS_TEXT_MAX_CHARS. */
	readonly text: string;
	readonly truncated: boolean;
}

export interface WorkProgressResult {
	readonly name: string;
	readonly jobId: string;
	readonly state: string;
	/** The session whose transcript was read: the bound session, else the last attempt's. */
	readonly sessionId: string;
	readonly lastActivityAt: string | null;
	readonly attempt: WorkStatusResult["attempt"];
	readonly transcript:
		| {
				readonly status: "ok";
				/** Transcript size when it was read; bytes appended later are not part of this view. */
				readonly bytes: number;
				/** Bytes read back from the end; bounded, never the whole file. */
				readonly scannedBytes: number;
				/** False when the bounded scan ended before the turn start and every requested item were found. */
				readonly complete: boolean;
				/** Rows not shown: malformed, or too large to buffer. */
				readonly skippedRows: number;
		  }
		| { readonly status: "unavailable"; readonly reason: "no_session" | "not_found" | "unreadable" };
	/** Time of the newest user message (the prompt or a later steer) in the scanned tail. */
	readonly turnStartedAt: string | null;
	/** The newest tool call that has no saved result and nothing newer after it. */
	readonly toolInFlight: WorkProgressToolCall | null;
	/** Oldest first. */
	readonly assistantTexts: readonly WorkProgressText[];
	/** Oldest first. */
	readonly toolCalls: readonly WorkProgressToolCall[];
}

export interface WorkDirectiveParams {
	readonly action: "add" | "list" | "remove";
	/** The directive text (add). */
	readonly text?: string;
	/** The directive to remove (remove). */
	readonly id?: string;
	readonly callerSessionId?: string;
}

export interface WorkDirective {
	readonly id: string;
	/** `owner` for every lane, otherwise the persona origin key whose lanes it binds. */
	readonly scope: string;
	readonly text: string;
	readonly createdAt: string;
}

export interface WorkDirectiveResult {
	/** Directives visible to the caller after the action. */
	readonly directives: readonly WorkDirective[];
	/** Add only: the open lanes the new directive was steered into. */
	readonly propagated?: readonly { readonly name: string; readonly steered: boolean; readonly reason?: string }[];
}

export interface WorkSteerParams {
	readonly name: string;
	readonly text: string;
}

export type WorkSteerResult =
	| { readonly steered: true; readonly clientRef: string }
	| { readonly steered: false; readonly reason: string };

export interface WorkRetireParams {
	readonly name?: string;
	readonly force?: boolean;
	readonly allDead?: boolean;
}

export interface WorkDisposition {
	readonly key: string;
	readonly opRef: string;
	readonly actor: string;
	readonly reason: string;
	readonly evidence: string;
	readonly at: string;
	readonly priorState: "awaiting_operator";
	/**
	 * Present only when a local operator disposed a disowned or cutover-retired
	 * session with `acceptUnprovenExit`; execution end was not proven. Absent when
	 * proof exists.
	 */
	readonly executionEndUnproven?: true;
}
/**
 * Dispose an unbound `awaiting_operator` obligation with an ended attempt.
 * Disposal authority is derived from the server-verified connection identity,
 * never from the `callerSessionId` routing hint. Only the owning conversation,
 * a verified local-operator connection (direct connection authenticated with
 * the operator credential, without a session token or adapter declaration),
 * or an operator-authorized repo-followup monitor session whose canonical
 * repository identity matches the lane's persisted repository prove
 * authorization. A repository-less lane (no persisted `lane.repository`) cannot
 * be disposed by a monitor session.
 */
export interface WorkDisposeParams {
	readonly name: string;
	readonly opRef: string;
	readonly reason: string;
	readonly evidence: string;
	readonly key: string;
	readonly callerSessionId?: string;
	readonly dryRun?: boolean;
	/**
	 * Verified-local-operator-only explicit override for a disowned or
	 * cutover-retired session with unknown liveness. Records an unproven
	 * execution-end disposition instead of refusing; session, adapter and
	 * token-less connections are rejected.
	 */
	readonly acceptUnprovenExit?: boolean;
}
export interface WorkDisposeResult {
	readonly jobId: string;
	readonly eligible: true;
	readonly dryRun: boolean;
	readonly disposition: WorkDisposition;
}

export interface WorkQuarantineLiftParams {
	readonly name: string;
	readonly reason: string;
	readonly evidence: string;
	readonly key: string;
	readonly dryRun?: boolean;
	/**
	 * Local-operator-only explicit override for a disowned or cutover-retired
	 * session with unknown liveness. Records `executionEndUnproven: true` on the
	 * lift instead of refusing; session and adapter callers are rejected.
	 */
	readonly acceptUnprovenExit?: boolean;
	/** Operator credential; session callers are rejected even when it is valid. */
	readonly operatorToken: string;
}

export interface WorkQuarantineLift {
	readonly liftId: number;
	readonly subjectId: string;
	readonly quarantineCutoverId: string;
	readonly cutoverSeq: number;
	readonly actor: string;
	readonly reason: string;
	readonly evidence: string;
	readonly key: string;
	readonly at: string;
	/**
	 * Present only when a local operator lifted a disowned or cutover-retired
	 * lane with `acceptUnprovenExit`; execution end was not proven. Absent when
	 * proof exists.
	 */
	readonly executionEndUnproven?: true;
}

export interface WorkQuarantineLiftResult {
	readonly jobId: string;
	readonly eligible: true;
	readonly dryRun: boolean;
	readonly lift: WorkQuarantineLift;
}

/**
 * Retirement closes the worker's gjc session and clears the gateway binding,
 * so the next `work.run` for that name creates a fresh session. A lane with an
 * open attempt is never retired from under its turn.
 *
 * When `force` is true, skip attempt-state checks and apply one of two paths:
 * 1. Broker liveness proof the session is dead or disowned: close as `host_lost` and rebind the epoch.
 * 2. Live session with idle foreground activity, unknown broker op status, no running background jobs,
 *    and an open attempt: settle the attempt as `operator_abandoned` and close the session. This abandonment
 *    path may fail if close() errors and the session remains live (binding is preserved).
 * `allDead` retires all dead lanes at once (implies force with path 1).
 */
export type WorkRetireResult =
	| {
			readonly retired: true;
			readonly sessionKey: string;
			readonly sessionId: string;
			readonly closed: boolean;
			readonly forced?: boolean;
			/** Work left on disk because ignored files are present or cleanup could not finish. */
			readonly worktreeKept?: string;
	  }
	| { readonly retired: false; readonly sessionKey: string; readonly reason: string };

/** Structured detail carried by a `lane_capacity` error. */
export interface LaneCapacityDetail {
	readonly maxLanes: number;
	readonly active: number;
	/**
	 * Retirement candidates, idlest first, so the caller can free a slot
	 * deliberately. `idleMs` is -1 when the lane has no recorded activity.
	 * A candidate may still refuse retirement (open attempt, unproven end).
	 */
	readonly candidates: ReadonlyArray<{ readonly name: string; readonly idleMs: number; readonly state: string }>;
}

/**
 * Either a held outcome (the durable job is awaiting_operator after a crash /
 * restart and nothing ran) or a completed attempt carrying its durable job and
 * op identities.
 */
export type WorkRunResult =
	| {
			readonly held: true;
			readonly jobId: string;
			readonly state: string;
			readonly reason: string;
			readonly reasonCode?: string;
	  }
	| {
			readonly held: false;
			readonly text: string;
			readonly sessionKey: string;
			readonly jobId: string;
			readonly opRef: string;
	  };

/**
 * One page of `work.jobs`, newest `updated_at` first. Paged because a home
 * accumulates lane jobs without bound and the full projection outgrows the
 * 1 MiB frame.
 */
export interface WorkJobsParams {
	/** 1..WORK_JOBS_MAX_LIMIT; defaults to WORK_JOBS_DEFAULT_LIMIT. */
	readonly limit?: number;
	/** Rows to skip; defaults to 0. */
	readonly offset?: number;
}
export const WORK_JOBS_DEFAULT_LIMIT = 100;
export const WORK_JOBS_MAX_LIMIT = 500;

/** Operator projection over durable lane jobs (issue #10). */
export interface WorkJobsResult {
	/** Every lane job in the home, not just this page. */
	readonly total: number;
	readonly offset: number;
	readonly jobs: Array<{
		readonly disposition?: WorkDisposition;
		readonly job_id: string;
		readonly lane_key: string;
		readonly state: string;
		/** Historical authority hold; state remains the recorded historical state. */
		readonly quarantined?: boolean;
		readonly reason?: string;
		readonly branch: string;
		readonly worktree_path: string;
		readonly session_id: string;
		readonly last_activity_at: string | null;
		readonly updated_at: string;
		/** Worktree HEAD (issue #67): progress evidence that survives an op dying; null when unreadable. */
		readonly last_commit: { readonly sha: string; readonly subject: string; readonly committed_at: string } | null;
		/** When the job was accepted; absent on a corrupt record. */
		readonly accepted_at?: string;
		/** The current attempt, a detail of the job; absent on a corrupt record. */
		readonly attempt?: { readonly op_ref: string; readonly started_at: string; readonly ended_at?: string } | null;
		readonly reports?: {
			readonly pending: number;
			readonly claimed: number;
			readonly held: number;
			readonly undeliverable: number;
		};
	}>;
}

/**
 * Live config reload. `changed` are the reloadable fields actually applied,
 * `restartRequired` names edited fields only a restart can apply, and `ignored`
 * names edited fields no code reads at all — so the caller is never told a field
 * took effect when it did not.
 */
export type ConfigReloadResult =
	| {
			readonly ok: true;
			readonly changed: readonly string[];
			readonly restartRequired: readonly string[];
			readonly ignored: readonly string[];
	  }
	| {
			readonly ok: false;
			readonly diagnostics: readonly { readonly code: string; readonly message: string }[];
	  };

/**
 * Outbound reaction (chat.react): react to ONE specific message in ONE specific
 * origin. The target message id is required — "react to the last message" is not
 * expressible, because "last" changes under you. `emoji` accepts any allowlisted
 * Outbound reaction (chat.react): react to ONE specific message in ONE specific
 * spelling (`👍`, `thumbsup`, `:thumbsup:`) and is canonicalized by the gateway.
 *
 * Allowlisted is not the same as deliverable: a platform may accept only part of
 * the allowlist (Telegram publishes a fixed reaction set), and the gateway
 * refuses an emoji that origin cannot express rather than queueing a delivery
 * that can only fail. `reactionAllowlistFor(platform)` is what a caller should
 * offer.
 *
 * `action` defaults to "add"; removal is only allowed for reactions the persona
 * itself added (tracked by the gateway). Removal frees budget entries.
 */
export interface ChatReactParams {
	readonly origin: OriginRef;
	readonly targetMessageId: string;
	readonly emoji: string;
	readonly action?: ReactionAction;
}

export interface ChatReactResult {
	/** Ledger delivery id: adapters settle a reaction exactly like a message. */
	readonly deliveryId: string;
	/** Canonical unicode the gateway resolved the requested emoji to. */
	readonly emoji: string;
}

/**
 * Inbound reaction (engagement.reaction): someone reacted to a message, or took
 * their reaction back. This is engagement metadata and NEVER a turn: it is
 * recorded as conversation context for the next engaged turn to read, and it does
 * not wake the persona. `engaged` is therefore always false. Reactions from bots
 * (including this gateway's own progress markers), marked `engagement.authorIsBot`,
 * are not recorded: `recorded` is false so progress noise never reaches unread context.
 */
export interface EngagementReactionParams {
	readonly origin: OriginRef;
	/** Platform id of the message that was reacted to. */
	readonly targetMessageId: string;
	/** Raw platform emoji as the reactor sent it; custom emoji without Unicode use `custom:<name>`. */
	readonly emoji: string;
	readonly action: ReactionAction;
	readonly engagement: EngagementContext;
}

export interface EngagementReactionResult {
	readonly recorded: boolean;
	/** Always false: a reaction is metadata, never a turn. */
	readonly engaged: false;
}

/**
 * Inbound panel response (engagement.panel_response): user answered an interactive
 * ask-user or approval panel question via Slack block actions.
 */
export interface EngagementPanelResponseParams {
	readonly origin: OriginRef;
	/** Unique identifier of the panel that was answered. */
	readonly panelId: string;
	/** Kind of panel response: option selection or approval decision. */
	readonly responseKind: "option_selected" | "approved" | "denied";
	/** Selected option id (for ask-user panels). */
	readonly selectedOptionId?: string;
	/** Slack user id who responded. */
	readonly responderId: string;
	/** Engagement metadata. */
	readonly engagement: EngagementContext;
}

export interface EngagementPanelResponseResult {
	readonly recorded: boolean;
	readonly engaged: false;
}

/**
 * Inbound callback (engagement.callback): user pressed an inline button on a message,
 * usually with a data payload. This is engagement metadata and NEVER a turn: it is
 * recorded as conversation context for the next engaged turn to read, and it does
 * not wake the persona. `engaged` is therefore always false.
 */
export interface EngagementCallbackParams {
	readonly origin: OriginRef;
	/** Platform id of the message that carried the button. */
	readonly targetMessageId: string;
	/** Button data as the platform reports it; callback_query.data for Telegram. */
	readonly data: string;
	/** Stable platform id of this callback event for idempotent admission. */
	readonly sourceEventId?: string;
	readonly engagement: EngagementContext;
}

export interface EngagementCallbackResult {
	readonly recorded: boolean;
	/** Always false: a callback is metadata, never a turn. */
	readonly engaged: false;
}

/**
 * Operator runtime-cycle projection (ops.cycle): a read-only, snapshot view of
 * where every runtime cycle currently stands — durable inbound dispatch,
 * delivery settlement, memory closure, monitor settlement — plus per-session
 * identity with epoch/provenance. Derived, never authoritative: the durable
 * SQLite rows and the delivery ledger remain the source of truth, and this
 * projection adds no writer of its own.
 */
export type CyclePhase = "idle" | "dispatching" | "delivering" | "draining" | "degraded";

/**
 * Fail-closed reason a phase cannot be reported as healthy. The projection
 * must never guess an optimistic phase over missing evidence.
 */
export type CycleGateReason =
	| "stale_session_identity"
	| "delivery_settlement_unknown"
	| "memory_closure_blocked"
	| "memory_git_index_locked"
	| "monitor_settlement_failed"
	| "monitor_settlement_stuck"
	| "monitor_authoring_lost"
	| "lane_capacity_exhausted"
	| "lane_disk_headroom"
	| "lane_disk_unobserved"
	| "inbound_starved"
	| "agent_disk_headroom"
	| "gjc_unverified_version"
	| "monitor_dispatch_failing"
	| "broker_respawn_churn"
	| "broker_index_lock_blocked"
	| "broker_agent_unprovisioned"
	| "origin_silent";

/**
 * Why an unanswered origin is not moving, derived from durable state only:
 * `send_not_attempted` (bound, prompt never sent), `session_busy_wait` (the host
 * refused the prompt as busy), `operation_state_unknown` (sent, acceptance
 * unconfirmed), `turn_running` (accepted, not finished), `dispatch_pending`
 * (nothing bound: waiting on bind, host capacity or dispatch retry).
 */
export type OriginHoldReason =
	| "send_not_attempted"
	| "session_busy_wait"
	| "operation_state_unknown"
	| "turn_running"
	| "dispatch_pending";

/** An origin whose user messages have gone unanswered past the silence threshold (#688). */
export interface SilentOriginView {
	readonly originKey: string;
	/** Oldest unanswered platform message on the origin. */
	readonly oldestMessageId: string;
	readonly oldestPendingAgeMs: number;
	/** Unanswered platform messages older than the threshold. */
	readonly unanswered: number;
	/** Pending lane report backlog (internal diagnostic messages, not user messages). */
	readonly pendingLaneReports?: number;
	/** Oldest pending lane report when the backlog exceeds the threshold (#766). */
	readonly oldestLaneReportAgeMs?: number;
	/** The nonterminal trigger that owns the origin's current epoch; null when none is bound. */
	readonly blockingOpRef: string | null;
	readonly holdReason: OriginHoldReason;
}

/**
 * Free space on the filesystem holding the broker-bound GJC agent directory.
 * GJC owns and never reaps that directory (sessions, recovery snapshots), so
 * the gateway only observes headroom; null bytes mean the probe failed.
 */
export interface AgentDiskView {
	readonly path: string;
	readonly freeBytes: number | null;
	readonly totalBytes: number | null;
}

/**
 * OS-enforced writer-containment capability of the gateway host. Terminal lane
 * worktrees are retained fail-closed whenever it is unavailable; the reason is
 * a bounded code, never host detail.
 */
export interface LaneWriterContainmentView {
	readonly available: boolean;
	readonly provider: "cgroup" | "none";
	readonly platform: string;
	readonly reason: "cgroup" | "platform_without_cgroup" | "cgroup_v2_unavailable" | "provider_unsupported";
}

/** Disk census for gateway-owned work-lane worktrees and their filesystem headroom. */
export interface LaneDiskView {
	readonly path: string;
	/** Allocated bytes below the lane worktree root; null when scanning failed. */
	readonly totalBytes: number | null;
	/** Bytes currently safe to reclaim from stale terminal lanes. */
	readonly reclaimableBytes: number | null;
	readonly filesystemFreeBytes: number | null;
	readonly filesystemTotalBytes: number | null;
	readonly dirtyAttemptEnded: number;
	/**
	 * Clean stale `attempt_ended` lanes retained because integration-base landing
	 * is not proven. This is not a push-state claim.
	 */
	readonly unprovenLandingAttemptEnded: number;
	/** Omitted by gateways older than the containment capability report. */
	readonly writerContainment?: LaneWriterContainmentView;
	readonly lowFreeDisk: boolean;
}

export interface CycleSessionView {
	/** Canonical, opaque origin key (protocol originKey; never reparsed). */
	readonly originKey: string;
	/** Validated origin ref for display provenance. */
	readonly origin: OriginRef;
	readonly epoch: number;
	/**
	 * Bound gjc session id. Empty string means the origin is mid-rebind:
	 * epoch was bumped (or the session was never created), so identity is
	 * stale by construction and turns rebind on dispatch.
	 */
	readonly sessionId: string;
	readonly createdAt: string;
	readonly lastActivityAt: string | null;
	/** Durable inbound messages still awaiting their turn for this origin. */
	readonly pendingInbound: number;
	/** Ledger deliveries not yet confirmed/expired for this origin. */
	readonly unsettledDeliveries: number;
	/** Oldest unsettled delivery age in ms, null when none are unsettled. */
	readonly oldestUnsettledAgeMs: number | null;
	/** Per-origin unread/omission diagnostics; never includes message bodies. */
	readonly contextDiff: ConversationContextDiagnostics;
	/** Durable metadata-only bootstrap projection; source bodies are never exposed. */
	readonly bootstrap: SessionBootstrapProjection;
}
export type SloDayStatus = "ok" | "failed" | "insufficient" | "pending";

export interface SloDayResult {
	readonly date: string;
	readonly status: SloDayStatus;
	readonly complete: boolean;
	readonly aliveMs: number;
	readonly maxUncoveredGapMs: number;
	readonly broker_unavailable: number;
	readonly persona_bind_failed: number;
	readonly excluded: number;
}

export interface OpsSloWindow {
	readonly id: string;
	readonly trigger: string;
	readonly state: string;
	readonly requestedAt: string;
	readonly finishedAt: string | null;
	readonly verified: boolean;
	readonly eligibleStart: string | null;
	readonly eligibleEnd: string | null;
	readonly overCapMs: number;
}

export interface OpsSloResult {
	readonly days: readonly SloDayResult[];
	readonly windows: readonly OpsSloWindow[];
	readonly ok: boolean;
}

/** Bounded, sanitized diagnosis for a recent monitor dispatch failure. */
export interface MonitorFailureDiagnostic {
	readonly eventId: string;
	readonly monitorId: string;
	readonly eventType: string;
	readonly stage: string;
	readonly failedAt: string;
	readonly code: string;
	readonly detail: string;
}

export interface OpsSloParams {
	readonly days?: number;
}

/**
 * One bounded page of per-session cycle details; cycle gates cover every session.
 * A parameterless legacy request errors rather than returning a partial session list.
 */
export interface OpsCycleParams {
	/** 1..OPS_CYCLE_MAX_LIMIT; defaults to OPS_CYCLE_DEFAULT_LIMIT. */
	readonly limit?: number;
	/** Rows to skip; defaults to 0. */
	readonly offset?: number;
}
export const OPS_CYCLE_DEFAULT_LIMIT = 100;
export const OPS_CYCLE_MAX_LIMIT = 500;

/**
 * One durable escalated hold an operator can inspect (`ops.holds`) (#859).
 * Mirrors the gateway's drain-blocking analysis: `wouldBlockDrain` holds are
 * the ones refusing `ops restart-stack`; the others are exempt by proven host
 * exit and recover after a restart. The probe preserves matching accepted or
 * in-flight producer evidence in durable restart-safety state so a later
 * unknown-status drain stays fenced until a matching terminal report, while
 * terminal observations are computed for display without clearing the fence.
 */
export interface GatewayHoldReport {
	readonly originKey: string;
	readonly opRef: string;
	readonly sessionId: string | null;
	readonly triggerState: "pending" | "done" | "other";
	readonly turnState: string | null;
	/** Elapsed milliseconds since the hold was first durably observed; undefined when unstampable. */
	readonly heldForMs?: number;
	readonly escalated: boolean;
	readonly parked: boolean;
	/** Elapsed milliseconds since the hold's host was first read not live. */
	readonly deadForMs?: number;
	/** The escalation notice was confirmed delivered: the user was told. */
	readonly noticeConfirmed: boolean;
	readonly wouldBlockDrain: boolean;
}

export const OPS_HOLDS_DEFAULT_LIMIT = 20;
export const OPS_HOLDS_MAX_LIMIT = 20;

export interface OpsHoldsParams {
	/** 1..OPS_HOLDS_MAX_LIMIT; defaults to OPS_HOLDS_DEFAULT_LIMIT. */
	readonly limit?: number;
	/** Scan offset to resume; defaults to 0. */
	readonly offset?: number;
}

export interface OpsHoldsResult {
	readonly holds: readonly GatewayHoldReport[];
	/** Resume here when present, including after an empty budget-limited page. */
	readonly nextOffset?: number;
}

/**
 * Sampled observation of one currently-active fail-closed gate. Gates are
 * evaluated only at cycle snapshot instants (periodic reconcile sweeps and
 * on-demand ops.cycle reads), so a gate may clear and reactivate between
 * observations without being recorded. This record reports the age of the
 * sampled observed-active run, never a proven continuous degraded duration.
 */
export interface CycleGateObservation {
	readonly gate: CycleGateReason;
	/**
	 * ISO-8601 timestamp of the earliest sample in the current observed-active
	 * run (persisted across restarts within the observation-gap bound).
	 */
	readonly observedSince: string;
	/**
	 * Elapsed milliseconds from `observedSince` to `generatedAt`. This is the
	 * age of the sampled run, not a continuous duration of degradation; 0 when
	 * first observed in this snapshot.
	 */
	readonly sampledAgeMs: number;
	/** Always "sampled": gate continuity between observations is unproven. */
	readonly basis: "sampled";
}

export interface OpsCycleResult {
	/** Aggregate runtime phase; "degraded" is emitted whenever gates is non-empty. */
	readonly phase: CyclePhase;
	/**
	 * Fail-closed gate reasons. Empty iff the cycle is healthy. Unknown
	 * settlement states surface as gates, never as healthy silence.
	 */
	readonly gates: readonly CycleGateReason[];
	/**
	 * Sampled first-observed age for each active gate, in the same order as
	 * `gates`. Reports the observed-active span only; an unobserved clear and
	 * reactivation between samples is not observable and is never asserted away.
	 * Omitted by gateways that predate this diagnostic, so consumers must handle
	 * an absent field.
	 */
	readonly gateObservations?: readonly CycleGateObservation[];
	/**
	 * Bounded diagnostic when persisting `gateObservations` timestamps failed; the
	 * computed cycle result is still returned. Absent on healthy writes.
	 */
	readonly gateObservationPersistenceError?: string;
	readonly generatedAt: string;
	/** Gateway instance id that produced this snapshot (provenance). */
	readonly instanceId: string;
	/** True when a memory-closure drain is in flight at snapshot time. */
	readonly memoryClosing: boolean;
	/** Number of session rows in the home, independent of the requested page. */
	readonly sessionsTotal: number;
	/** Requested offset into the session rows; defaults to 0. */
	readonly sessionsOffset: number;
	readonly sessions: readonly CycleSessionView[];
	/** Settlement census of durable memory intents. */
	readonly memoryIntents: {
		readonly queued: number;
		readonly written: number;
		readonly committed: number;
		readonly receipted: number;
		readonly quarantined: number;
	};
	/** Observation-only memory git lock path and age; null when no lock is present. */
	readonly memoryGitIndexLock: { readonly path: string; readonly ageMs: number } | null;
	/** Monitor events not yet terminally settled, by stage. */
	readonly monitorEvents: { readonly stage: string; readonly count: number }[];
	/** Most recent monitor dispatch failure records, including their sanitized cause details. */
	readonly monitorFailures: readonly MonitorFailureDiagnostic[];
	/**
	 * Event types whose most recent terminal events (last 24h) exhausted retries
	 * with no authored output: `consecutive` lost slots, newest at `lastFiredAt`.
	 */
	readonly monitorAuthoringLost: readonly {
		readonly eventType: string;
		readonly consecutive: number;
		readonly lastFiredAt: string;
	}[];
	/** Origins with user messages unanswered past the silence threshold; non-empty raises `origin_silent`. */
	readonly silentOrigins: readonly SilentOriginView[];
	/**
	 * Metadata-only bounded snapshot, not a complete ledger or semantic completion proof.
	 * At most 100 receipts / 64 KiB JSON; held first, then newest checkedAt, then stable key.
	 * Oversized items are omitted whole. Projection compaction never deletes durable evidence
	 * or replay-suppression keys; omitted receipts remain retained, including unresolved holds.
	 */
	readonly inboxReconciliations: readonly {
		readonly messageId: string;
		readonly originKey: string;
		readonly opRef: string;
		readonly sourceEpoch: number;
		readonly checkedAt: string;
		readonly outcome: "delivered" | "requeued" | "held";
		readonly semanticCompletion: "unverified";
		readonly reason: string;
		readonly nextCheckAt: null;
		readonly intervention: string | null;
		readonly owner: string | null;
		readonly evidence: {
			readonly sessionId: string | null;
			readonly turnState: string | null;
			readonly sendAttempted: boolean;
			readonly promptJournalPresent: boolean;
			readonly terminalDeliveryIds: readonly string[];
		};
	}[];
	/** Delivery ledger census across all states. */
	readonly deliveries: {
		readonly pending: number;
		readonly inflight: number;
		readonly confirmed: number;
		readonly failedAmbiguous: number;
		readonly expired: number;
	};
	/** Durable inbound messages claimed but not completed right now. */
	readonly inFlightInbound: number;
	/** Durable inbound messages still awaiting their turn, across ALL origins. */
	readonly pendingInbound: number;
	/** Aggregate unread/omission diagnostics across origins. */
	readonly contextDiff: ConversationContextDiagnostics;
	/** Worker-lane census against the configured admission cap. */
	readonly lanes: { readonly active: number; readonly max: number };
	/**
	 * Worktree disk census from the latest lane-governor maintenance pass.
	 * `null` means a current gateway has not completed its first observation yet
	 * (gated as `lane_disk_unobserved`); the field is absent from older gateways.
	 */
	readonly laneDisk?: LaneDiskView | null;
	/** Agent-directory disk headroom; null when no broker agent directory is bound. */
	readonly agentDisk: AgentDiskView | null;
	/** Broker-owned copy of the operator's allowlisted GJC agent inputs. */
	readonly brokerAgent: {
		readonly status: "provisioned" | "unprovisioned" | "interrupted";
		readonly provisionedAt: string | null;
		readonly genId: string | null;
		readonly source: string | null;
		readonly entries: readonly {
			readonly name: string;
			readonly kind: string;
			readonly state:
				| "in_sync"
				| "source_changed"
				| "copy_changed"
				| "diverged"
				| "missing_source"
				| "missing_copy"
				| "absent";
		}[];
	} | null;
	/** Durable seven-day broker/persona SLO projection from meta evidence. */
	readonly slo: OpsSloResult;
}

export interface OpsDeliveryRow {
	readonly deliveryId: string;
	readonly turnId: string;
	readonly originKey: string;
	readonly conversationId: string;
	readonly state: string;
	readonly createdAt: string;
	readonly lastError: DeliveryErrorCode | null;
	readonly textPrefix: string;
}

export interface OpsDeliveriesParams {
	readonly since?: string;
	readonly state?: string;
	readonly limit?: number;
}

export interface OpsDeliveriesResult {
	readonly rows: readonly OpsDeliveryRow[];
}

/** Operator cancellation is exact-ID and never releases the matching restart drain. */
export interface OpsCancelInboundParams {
	readonly restartId: string;
	readonly messageIds: readonly string[];
}

export interface OpsCancelInboundResult {
	readonly restartId: string;
	/** Includes same-operation replays whose durable cancellation is already recorded. */
	readonly cancelledMessageIds: readonly string[];
}

export const OPS_CANCEL_INBOUND_MAX_IDS = 100;

export function parseOpsCancelInboundParams(value: unknown): OpsCancelInboundParams {
	if (typeof value !== "object" || value === null || Array.isArray(value))
		throw new ProtocolError("invalid_params", "cancel-inbound requires restartId and messageIds");
	const params = value as Record<string, unknown>;
	if (Object.keys(params).some((key) => key !== "restartId" && key !== "messageIds"))
		throw new ProtocolError("invalid_params", "cancel-inbound received an unknown parameter");
	if (typeof params.restartId !== "string" || !/^[A-Za-z0-9_-]{1,128}$/.test(params.restartId))
		throw new ProtocolError("invalid_params", "restartId must be a non-empty safe identifier");
	if (
		!Array.isArray(params.messageIds) ||
		params.messageIds.length === 0 ||
		params.messageIds.length > OPS_CANCEL_INBOUND_MAX_IDS ||
		params.messageIds.some((id) => typeof id !== "string" || !/^[^\s\p{C}]{1,256}$/u.test(id)) ||
		new Set(params.messageIds).size !== params.messageIds.length
	)
		throw new ProtocolError(
			"invalid_params",
			`messageIds must contain 1..${OPS_CANCEL_INBOUND_MAX_IDS} distinct, non-empty platform IDs`,
		);
	return { restartId: params.restartId, messageIds: params.messageIds };
}

/** Verb catalog: verb name -> { params, result } (documentation-level typing). */
export interface VerbCatalogV01 {
	"gateway.status": { params: undefined; result: GatewayStatusResult };
	"gateway.shutdown": { params: undefined; result: { readonly stopping: true } };
	"gateway.restart.prepare": {
		params: { readonly restartId: string; readonly waitMs?: number };
		result: { readonly ready: true; readonly drained: boolean };
	};
	"gateway.restart.terminalDeliveries": {
		params: { readonly restartId?: string; readonly waitMs?: number };
		result: { readonly ready: true };
	};
	"gateway.restart.cancel": {
		params: { readonly restartId: string };
		result: { readonly cancelled: boolean; readonly transferred?: boolean };
	};
	/**
	 * An authenticated adapter replaces the application-owner set it reported on
	 * its hello (#862 finding 3). Same authority rules as `hello.adapter`: the
	 * platform must match the connection's declared platform, an explicit
	 * `ownerTarget` still supersedes the set, and omitting `ownerIds` clears it
	 * (revocation; lookup failures resolve undefined, never a stale set).
	 */
	"gateway.adapterOwners": { params: AdapterOwnersParams; result: AdapterOwnersResult };
	"gateway.adapterRecovery": { params: AdapterRecoveryParams; result: AdapterRecoveryResult };
	"gateway.reloadConfig": { params: undefined; result: ConfigReloadResult };
	"chat.send": { params: ChatSendParams; result: ChatSendResult };
	"chat.preflight": { params: ChatPreflightParams; result: ChatPreflightResult };
	"chat.edit": { params: ChatEditParams; result: ChatEditResult };
	"delivery.confirm": { params: DeliveryConfirmParams; result: { readonly settled: true } };
	"delivery.fail": { params: DeliveryFailParams; result: { readonly recorded: true } };
	"session.recall": { params: SessionRecallParams; result: SessionRecallResult };
	"session.list": { params: SessionListParams | undefined; result: SessionListResult };
	"session.modelChoices": { params: SessionModelChoicesParams; result: SessionModelChoicesResult };
	"memory.audit": { params: undefined; result: MemoryOperationAccepted };
	"memory.autolink": { params: undefined; result: MemoryOperationAccepted };
	"memory.status": { params: { readonly opRef: string }; result: MemoryOperationStatusResult };
	"memory.search": { params: MemorySearchParams; result: MemorySearchResult };
	"monitor.add": { params: MonitorSpec; result: { readonly monitorId: string; readonly reportTo?: OriginRef | null } };
	"monitor.update": { params: MonitorUpdateParams; result: { readonly monitorId: string } };
	"monitor.list": {
		params: undefined;
		result: {
			readonly monitors: readonly MonitorRecord[];
			readonly schedules: Readonly<Record<string, MonitorScheduleProjection>>;
			/** Stored monitors with invalid cron schedules or that fail to load; see MonitorInvalidRecord. */
			readonly invalid?: readonly MonitorInvalidRecord[];
		};
	};
	"monitor.inspect": {
		params: { readonly monitorId: string; readonly coverageOffset?: number };
		result: {
			readonly monitor: MonitorRecord;
			readonly schedule: MonitorScheduleProjection;
			readonly recentEvents: readonly MonitorEventRecord[];
			/** Optional for compatible gateways predating coverage support. */
			readonly coverage?: MonitorCoverageState & { nextOffset?: number };
			/** Present once a cron catch-up sweep has refused slots under its age/count policy. */
			readonly catchUp?: MonitorCatchUpDiagnostic;
			/** Present for monitors with an opt-in pre-author change check once observed. */
			readonly preAuthor?: MonitorPreAuthorDiagnostic;
		};
	};
	"monitor.test": { params: MonitorTestParams; result: { readonly eventId: string } };
	"monitor.coverage.resolve": {
		params: {
			readonly monitorId: string;
			readonly claimId: string;
			readonly from: string;
			readonly to: string;
			readonly evidence: string;
		};
		result: { readonly done: true };
	};
	"monitor.settle": {
		params: { readonly eventId: string };
		result: MonitorEventOperatorResult;
	};
	"monitor.retry": {
		params: { readonly eventId: string };
		result: MonitorEventOperatorResult;
	};
	"monitor.resolve": {
		params: { readonly eventId: string; readonly evidence: string; readonly operatorToken?: string };
		result: MonitorEventOperatorResult;
	};
	"monitor.remove": { params: { readonly monitorId: string }; result: { readonly removed: true } };
	"ops.backup": {
		params: { readonly path: string };
		result: { readonly path: string; readonly bytes: number };
	};
	"ops.redeliver": { params: OpsRedeliverParams; result: { readonly requeued: readonly string[] } };
	"ops.integrity": { params: undefined; result: { readonly ok: boolean; readonly detail: string } };
	"ops.deliveries": { params: OpsDeliveriesParams; result: OpsDeliveriesResult };
	"ops.cancelInbound": { params: OpsCancelInboundParams; result: OpsCancelInboundResult };
	"work.run": { params: WorkRunParams; result: WorkRunResult };

	"work.start": { params: WorkStartParams; result: WorkStartResult };
	"work.answers": { params: WorkAnswersParams; result: WorkAnswersResult };
	"work.queue.add": { params: WorkQueueAddParams; result: WorkQueueAddResult };
	"work.queue.list": { params: WorkQueueListParams; result: WorkQueueListResult };
	"work.queue.remove": { params: WorkQueueRemoveParams; result: WorkQueueRemoveResult };
	"work.queue.limit": { params: WorkQueueLimitParams; result: WorkQueueLimitResult };
	"work.status": { params: WorkStatusParams; result: WorkStatusResult };
	"work.reports": {
		params: {
			name: string;
			action?: "list" | "recover" | "resolve";
			id?: string;
			key?: string;
			reason?: string;
			evidence?: string;
			callerSessionId?: string;
			/** Operator-only credential for cross-owner inspection or disposition. */
			operatorToken?: string;
		};
		result: {
			reports: readonly {
				id: string;
				opRef: string;
				at: string;
				ageMs: number;
				reason: string;
				state: string;
				actions: readonly string[];
			}[];
		};
	};
	"work.progress": { params: WorkProgressParams; result: WorkProgressResult };
	"work.steer": { params: WorkSteerParams; result: WorkSteerResult };
	"work.jobs": { params: WorkJobsParams | undefined; result: WorkJobsResult };
	"work.retire": { params: WorkRetireParams; result: WorkRetireResult };
	"work.dispose": { params: WorkDisposeParams; result: WorkDisposeResult };
	"work.quarantine.lift": { params: WorkQuarantineLiftParams; result: WorkQuarantineLiftResult };
	"work.directive": { params: WorkDirectiveParams; result: WorkDirectiveResult };
	"chat.react": { params: ChatReactParams; result: ChatReactResult };
	"engagement.reaction": { params: EngagementReactionParams; result: EngagementReactionResult };
	"engagement.callback": { params: EngagementCallbackParams; result: EngagementCallbackResult };
	"engagement.panel_response": { params: EngagementPanelResponseParams; result: EngagementPanelResponseResult };
	"ops.slo": { params: OpsSloParams; result: OpsSloResult };
	"ops.holds": { params: OpsHoldsParams | undefined; result: OpsHoldsResult };

	"ops.cycle": { params: OpsCycleParams | undefined; result: OpsCycleResult };
}

/** Event catalog: event name -> payload. */
export interface EventCatalogV01 {
	"chat.message": ChatMessagePayload;
	"chat.progress": ChatProgressPayload;
	"gateway.stopping": { readonly reason: string };
	"gateway.restart.superseded": { readonly restartId: string; readonly ownerRestartId: string };
	"monitor.event": MonitorEventRecord;
}

export const VERBS_V01 = [
	"gateway.status",
	"gateway.shutdown",
	"gateway.restart.prepare",
	"gateway.restart.terminalDeliveries",
	"gateway.restart.cancel",
	"gateway.adapterOwners",
	"gateway.adapterRecovery",
	"chat.send",
	"chat.preflight",
	"chat.edit",
	"delivery.confirm",
	"delivery.fail",
	"session.recall",
	"session.list",
	"session.modelChoices",
	"memory.audit",
	"memory.autolink",
	"memory.search",
	"memory.status",
	"monitor.add",
	"monitor.update",
	"monitor.list",
	"monitor.inspect",
	"monitor.coverage.resolve",
	"monitor.test",
	"monitor.settle",
	"monitor.retry",
	"monitor.resolve",
	"monitor.remove",
	"ops.backup",
	"ops.redeliver",
	"ops.integrity",
	"ops.deliveries",
	"ops.cancelInbound",
	"work.run",
	"work.start",
	"work.answers",
	"work.queue.add",
	"work.queue.list",
	"work.queue.remove",
	"work.queue.limit",
	"work.status",
	"work.reports",
	"work.progress",
	"work.steer",
	"work.jobs",
	"work.retire",
	"work.dispose",
	"work.quarantine.lift",
	"work.directive",
	"chat.react",
	"engagement.reaction",
	"engagement.callback",
	"engagement.panel_response",
	"gateway.reloadConfig",
	"ops.slo",
	"ops.cycle",
	"ops.holds",
] as const;
export const EVENTS_V01 = [
	"chat.message",
	"chat.progress",
	"gateway.restart.superseded",
	"gateway.stopping",
	"monitor.event",
] as const;

export type VerbName = keyof VerbCatalogV01;
export type EventName = keyof EventCatalogV01;

/**
 * Silence tokens (spec fact 22, Hermes pattern): when a turn's final reply is
 * exactly one of these (after trim), the gateway suppresses outbound delivery
 * while keeping the turn in the session transcript.
 *
 * Matching is bracket-insensitive. `[SILENT]` was the only bracketed spelling
 * in the original list, so an owner or persona writing the equally natural
 * `[NO_REPLY]` produced a literal message in the room instead of silence.
 * Brackets are decoration, not meaning: strip one optional surrounding pair
 * before comparing.
 */
export const SILENCE_TOKENS = ["[SILENT]", "SILENT", "NO_REPLY", "NO REPLY"] as const;

export function isSilenceToken(text: string): boolean {
	const normalized = unbracket(text.trim()).toUpperCase();
	return (SILENCE_TOKENS as readonly string[]).some((t) => unbracket(t).toUpperCase() === normalized);
}

/**
 * Markdown code: closed backtick blocks (which chat clients also open mid-line),
 * closed tilde blocks, then inline spans of any backtick run length. An unclosed
 * fence is prose, so a stray one cannot turn a later silent part into visible text.
 */
const MARKDOWN_CODE = /(`{3,})[\s\S]*?\1`*|^[ \t>]*(~{3,})[^\n]*\n[\s\S]*?^[ \t>]*\2~*[ \t]*\r?$|(`+)[^\n]*?\3/gm;

/** Offsets of Markdown code; control tokens inside it are quoted text. */
export function markdownCodeRanges(text: string): Array<readonly [number, number]> {
	return [...text.matchAll(MARKDOWN_CODE)].map((match) => [match.index, match.index + match[0].length] as const);
}

/**
 * Split a reply on `[BREAK]` delimiters outside Markdown code. Quoted examples
 * keep their literal marker so a fenced `[BREAK]`/`[SILENT]` example cannot
 * promote the text after the fence into a silent fragment.
 */
export function splitBreakParts(text: string): string[] {
	const code = markdownCodeRanges(text);
	const insideCode = (at: number) => code.some(([start, end]) => at >= start && at < end);
	const parts: string[] = [];
	let last = 0;
	for (const match of text.matchAll(/\n\s*\[BREAK\]\s*\n?/g)) {
		const marker = match.index + match[0].indexOf("[BREAK]");
		if (insideCode(marker)) continue;
		parts.push(text.slice(last, match.index));
		last = match.index + match[0].length;
	}
	parts.push(text.slice(last));
	return parts;
}

/**
 * Embedded marker grammar; inspect original content before clipping.
 *
 * Models routinely wrap the control token in a reasoning preamble instead of
 * emitting it alone ("...nothing to add.\n\n[SILENT]", "Nothing to report.
 * [SILENT]"; #260, #338). Such a part is a decision not to speak, so it is
 * silent when the marker CLOSES it: `[SILENT]` / `[silent]` is the last thing
 * on the last non-empty line. A part made only of bracketed control tokens
 * ("[SILENT][REACT:🔥]") carries no prose either and is silent as well, so a
 * misplaced control token never reaches the room verbatim (live leak,
 * 2026-09-02).
 *
 * A marker that LEADS the output is the same decision even when prose follows
 * it: the output is silent when `[SILENT]` / `[silent]` is the first
 * non-whitespace content and is followed by whitespace, a newline, or end,
 * including when leading recognized control tokens precede it
 * ("[REPLY:id] [SILENT] prose"). Arbitrary bracketed labels are prose, not
 * control syntax: "[summary] [SILENT] this is the no-delivery token" explains
 * the marker rather than opting out. A routine report posted this way reached
 * a chat room (live, 2026-12-30). The leading check runs on the original text,
 * never on code-stripped text, so a marker inside or after markdown code
 * cannot be promoted to the leading position.
 *
 * A marker anywhere else is a mention, not a directive:
 *
 *   - inside markdown code: a reply explaining the protocol
 *     ("`[SILENT]`(답하지 않기) 같은 표시를 해석해요") is a real answer. Counting
 *     it silenced two fully written Discord replies whole (live pilot,
 *     2026-09-29);
 *   - inside a sentence, glued to following text ("[SILENT]은 ..."), or
 *     followed by more prose after a non-marker preamble: a persona that
 *     explained its own rules ("...reply with exactly [SILENT] when the message
 *     is not for you...") lost a 1,590-character answer as {"none":"silent"}
 *     (live, 2026-10-12) while any occurrence counted. A marker on its own line
 *     with prose before and after it is the same shape (the reply went on, so
 *     the marker was not the decision to stop) and is likewise delivered.
 */
const SILENCE_MARKER = /\[(?:SILENT|silent)\]/;
const LEADING_SILENCE_TOKEN = /^\[(?:SILENT|silent)\](?=\s|$)/;
/**
 * Bracketed tokens the protocol actually parses. A leading silence marker may
 * follow these prefixes ("[REPLY:id] [SILENT] prose"), but never an ordinary
 * bracketed label such as "[summary]".
 */
const RECOGNIZED_CONTROL_TOKEN =
	/^\[(?:REPLY:[^\]\s]+|(?:POST|SEND|HANDOFF|WATCH|WAKE):[^\]\n]*|SILENT|silent|NO_REPLY|NO REPLY|SHUTUP|BREAK)\]/;
/** Reaction prefixes are accepted only as the complete validated sequence the reply parser produces. */
const LEADING_REACTION_TOKEN = /^\[(?:REACT|UNREACT):/;
const CLOSING_SILENCE_MARKER = /\[(?:SILENT|silent)\]\s*$/;

export function hasLeadingSilenceMarker(text: string): boolean {
	let rest = text.trimStart();
	for (;;) {
		if (LEADING_SILENCE_TOKEN.test(rest)) return true;
		if (LEADING_REACTION_TOKEN.test(rest)) {
			const reaction = parseReactionReply(rest);
			// A malformed or disallowed reaction prefix is prose, so a later
			// [SILENT] stays a mention rather than becoming a leading directive.
			if (!reaction) return false;
			rest = reaction.body.trimStart();
			continue;
		}
		const control = RECOGNIZED_CONTROL_TOKEN.exec(rest);
		if (!control) return false;
		rest = rest.slice(control[0].length).trimStart();
	}
}

function hasOnlyControlTokens(text: string): boolean {
	let rest = text.trim();
	let sawSilence = false;
	while (rest.length > 0) {
		if (LEADING_REACTION_TOKEN.test(rest)) {
			const reaction = parseReactionReply(rest);
			if (!reaction) return false;
			rest = reaction.body.trim();
			continue;
		}
		const control = RECOGNIZED_CONTROL_TOKEN.exec(rest);
		if (!control) return false;
		if (SILENCE_MARKER.test(control[0])) sawSilence = true;
		rest = rest.slice(control[0].length).trim();
	}
	return sawSilence;
}

export function containsSilenceToken(text: string): boolean {
	if (hasLeadingSilenceMarker(text)) return true;
	const prose = text.replace(MARKDOWN_CODE, "");
	return CLOSING_SILENCE_MARKER.test(prose) || hasOnlyControlTokens(prose);
}

/**
 * Unified silence check: a note is silent if it is EITHER an exact match to
 * a silence token OR contains an embedded [SILENT] marker at the start or the
 * end (issue #338). Use this in all delivery and recovery paths to prevent
 * silent content from leaking into deliveries while preserving authored notes
 * in records.
 */
export function isSilentOutput(text: string): boolean {
	return isSilenceToken(text) || containsSilenceToken(text);
}

/**
 * Thread mute token (issue #625): when a turn's final reply contains this,
 * the thread is muted for this bot, suppressing LLM turns for unmentioned follow-ups
 * until the next mention or reply to the bot. The token must be alone in the final
 * reply to trigger muting (like [SILENT]).
 */
export const SHUTUP_TOKENS = ["[SHUTUP]", "SHUTUP"] as const;

export function isShutupToken(text: string): boolean {
	const firstLine = text.split(/\r?\n/, 1)[0]?.trim() ?? "";
	const compactLine = firstLine.replace(/\s/g, "");
	if (!compactLine) return false;
	const controls = firstLine.match(/\[[^[\]\n]*\]|SHUTUP/gi);
	if (!controls || controls.join("").replace(/\s/g, "") !== compactLine) return false;
	return controls.some((control) => unbracket(control).toUpperCase() === "SHUTUP");
}

function unbracket(text: string): string {
	return text.startsWith("[") && text.endsWith("]") && text.length > 2 ? text.slice(1, -1).trim() : text;
}
