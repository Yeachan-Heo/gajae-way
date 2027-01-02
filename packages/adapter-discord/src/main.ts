import { AsyncLocalStorage } from "node:async_hooks";
import { createHash } from "node:crypto";
import { basename, dirname, join } from "node:path";
import { acquireLease, exitOnLeaseHeld, type Lease, LeaseHeldError } from "@gajae-gateway/home";
import { ImagePreparationBudget, ImagePreparationBudgetError } from "@gajae-gateway/images";
import { installStructuredLogging } from "@gajae-gateway/log";
import {
	ADAPTER_RECOVERY_EVIDENCE_MAX_IDS,
	type ChannelEngagementPolicy,
	type ChatHistoryEntry,
	type ChatMessagePayload,
	type ChatProgressPayload,
	type ChatSendParams,
	type EngagementContext,
	encodeFrame,
	type GatewayStatusResult,
	isPlatformMessageId,
	MAX_FRAME_BYTES,
	type OriginRef,
	originKey,
	PRESENCE_ALL_MARKERS,
	PROFILE_VERSION,
	type PresenceState,
	type PromptImage,
	ProtocolError,
	parseOriginKey,
	presenceInitial,
	presenceMarkersFor,
	presenceTransition,
	type ReactionAction,
	type SessionModelChoicesResult,
	validateOriginRef,
} from "@gajae-gateway/protocol";
import { GajaewayClient } from "@gajae-gateway/sdk";
import { type TranscriptResult, withTranscript } from "@gajae-gateway/voice";
import {
	AttachmentBuilder,
	Client,
	DiscordjsError,
	DiscordjsErrorCodes,
	GatewayIntentBits,
	MessageFlags,
	Partials,
	RESTJSONErrorCodes,
} from "discord.js";
import pkg from "../package.json";
import {
	type AttachmentCarrier,
	createDiscordImagePreparer,
	DiscordImagePreparationError,
	describeInboundBody,
	firstVoiceMessage,
	imageSourceIdentity,
	prepareDiscordImages,
	selectNativeImageAttachments,
} from "./attachments";
import { type AuthorLike, resolveDisplayName, resolveServerTag } from "./author";
import {
	adapterHome,
	type DiscordChannelPolicy,
	type GatewayDownAlertConfig,
	type LoadedDiscordAdapterConfig,
	type LoadedDiscordVoiceConfig,
	loadDiscordAdapterConfig,
	type StatusReactionsMode,
} from "./config";
import { GatewayDownAlarm, lastLogLine } from "./down-alert";
import {
	IMAGE_REPLAY_RETENTION_MS,
	ImageOutbox,
	ImageOutboxCapacityError,
	ImageOutboxClosedError,
	imageReplayEvidence,
	type PendingImage,
} from "./image-outbox";
import { type DiscordMessageOriginShape, discordMessageOrigin } from "./origin";
import { loadDiscordMedia, parseDiscordMedia } from "./outgoing-attachments";
import {
	type DiscordInboundReaction,
	type DiscordReactingUser,
	describeInboundReaction,
	GuildEmojiResolver,
	ReactionRateLimiter,
	settleDiscordReaction,
} from "./reactions";
import {
	classifyRecoveryFailure,
	clearAttempt,
	recoveryCursorPath as defaultRecoveryCursorPath,
	expireUnresolvedLegacyAcknowledgements,
	isDefinitiveDiscordNotFound,
	isPermanentDiscordUnreadable,
	loadRecoveryCursors,
	pruneKnownDms,
	RECOVERY_ATTEMPT_BACKOFF_MS,
	RECOVERY_BOOTSTRAP_LOOKBACK_MS,
	RECOVERY_KNOWN_DM_TTL_MS,
	RECOVERY_MAX_ATTEMPTS,
	RECOVERY_MAX_PAGES,
	RECOVERY_PAGE_LIMIT,
	RECOVERY_RETRY_BASE_MS,
	RECOVERY_RETRY_MAX_MS,
	type RecoverableChannel,
	type RecoveryAcknowledgedEntry,
	type RecoveryCursorState,
	type RecoveryDeadLetter,
	type RecoveryDeadLetterDigest,
	type RecoveryDelivery,
	type RecoveryFailureClass,
	RecoveryGate,
	recordAcceptedAcknowledged,
	recordAcknowledged,
	recordAttempt,
	recordDeadLetter,
	recordDeclinedAcknowledged,
	recordPayloadUnknownAcknowledged,
	recoverConversation,
	rememberKnownDm,
	retainRecoveryCursors,
	saveRecoveryCursors,
	snowflakeFromTimestamp,
	snowflakeIsAfter,
	summarizeRecoveryFailure,
} from "./recovery";
import { type ReplyMessageLike, resolveReplyContext } from "./reply";
import { type SpeechConfig, type SpeechPorts, synthesizeVoice } from "./speech";
import { type TranscriptionPorts, transcribeVoiceMessage, type VoiceTranscriptionConfig } from "./voice";

/**
 * Reaction state that must outlive a single delivery: the guild custom-emoji
 * lookup cache and the per-channel request self-throttle. One pair per delivery
 * subscription, so a long-running adapter shares both across every reaction
 * while a direct caller stays independent.
 */
export interface DiscordReactionPorts {
	readonly resolver: GuildEmojiResolver;
	readonly limiter: ReactionRateLimiter;
}

export function createReactionPorts(): DiscordReactionPorts {
	return { resolver: new GuildEmojiResolver(), limiter: new ReactionRateLimiter() };
}

/** Gateway liveness probe cadence; three consecutive failures reconnect. */
const MONITOR_INTERVAL_MS = 30_000;
/** Gateway capability required before a Discord thread-root retry may replace an accepted parent-origin ACK. */
const THREAD_ROOT_RECONCILE_CAPABILITY = "chat.thread-root-reconcile" as const;
/** Gateway capability proving legacy acknowledgement ids can be classified against durable inbound evidence. */
const LEGACY_ACK_EVIDENCE_CAPABILITY = "gateway.adapterRecovery.inboundEvidence" as const;
const MONITOR_RETRY_MS = 5_000;
const MONITOR_STRIKES = 3;
/** Working-status without a progress tick for this long is stale (gateway ticks every 15s). */
const WORKING_STATUS_STALE_MS = 90_000;
/** Consecutive unreadable fetches before a target stops poisoning global recovery completion. */
const RECOVERY_UNREADABLE_QUARANTINE_ATTEMPTS = 3;
/** Active plus recent archived threads recovered per configured parent in one pass. */
const RECOVERY_THREAD_TARGET_CAP = 200;
/** Archived threads older than the DM retention window are outside restart recovery scope. */
const RECOVERY_THREAD_RETENTION_MS = 30 * 24 * 60 * 60 * 1000;

/**
 * A single slow/failed status probe (gateway busy under load) must not tear
 * down a healthy link and its delivery subscription: only a sustained failure
 * (MONITOR_STRIKES consecutive) reconnects. A closed socket is still detected
 * immediately through the client's own close path.
 */
export function monitorFailureDecision(
	strikes: number,
): { action: "retry"; strikes: number } | { action: "reconnect" } {
	return strikes + 1 >= MONITOR_STRIKES ? { action: "reconnect" } : { action: "retry", strikes: strikes + 1 };
}

/** The SDK reports a local request timeout as verb_failed with this exact message shape. */
const GATEWAY_REQUEST_TIMEOUT = /^request timed out after \d+ms(?: \([^)]+\))?$/;

/** A local SDK request timeout may mean the link is wedged even though no error frame arrived. */
function isGatewayRequestTimeout(error: unknown): boolean {
	return error instanceof ProtocolError && error.code === "verb_failed" && GATEWAY_REQUEST_TIMEOUT.test(error.message);
}

/** A gateway application-level refusal proves the link is up; only link failures reconnect. */
function isGatewayApplicationRejection(error: unknown): boolean {
	return (
		error instanceof ProtocolError &&
		((error.code === "verb_failed" && !isGatewayRequestTimeout(error)) ||
			error.code === "invalid_params" ||
			error.code === "unauthorized" ||
			error.code === "action_execution_disabled")
	);
}

/** Refusals that will fail identically on every retry; never arm recovery for them. */
function isNonRetryableGatewayRejection(error: unknown): boolean {
	return (
		error instanceof ProtocolError &&
		(error.code === "invalid_params" || error.code === "unauthorized" || error.code === "action_execution_disabled")
	);
}
const DISCORD_MESSAGE_LIMIT = 2_000;
const DISCORD_DUPLICATE_WARNING = "[recovered - may be a duplicate]";
const DISCORD_DUPLICATE_WARNING_PREFIX = `${DISCORD_DUPLICATE_WARNING} `;
// Discord clears the typing hint after ~10s, so refresh inside that window while a turn is running.
const TYPING_REFRESH_MS = 7_000;
// Hard ceiling above the gateway's 300s gjc turn timeout: a lost turn must not type forever.
const TYPING_MAX_MS = 330_000;
/** Bound on the in-process exactly-once thread lifecycle cache. */
const THREAD_ORIGIN_CACHE_LIMIT = 10_000;
/** Byte budget for retained joined-thread history snapshots; count alone cannot bound memory. */
export const JOINED_THREAD_HISTORY_CACHE_MAX_BYTES = 8 * MAX_FRAME_BYTES;
const REQUIRED_INTENTS = [
	GatewayIntentBits.Guilds,
	GatewayIntentBits.GuildMessages,
	GatewayIntentBits.MessageContent,
	GatewayIntentBits.DirectMessages,
	// Without the reaction intents Discord never dispatches messageReactionAdd /
	// messageReactionRemove at all, so inbound reactions would silently not exist.
	// GUILD_MESSAGE_REACTIONS (1 << 10) carries MESSAGE_REACTION_ADD/REMOVE and
	// DIRECT_MESSAGE_REACTIONS (1 << 13) does the same for DMs; neither is a
	// privileged intent, so no portal approval is needed
	// (https://docs.discord.com/developers/events/gateway, verified 2026-08-27).
	GatewayIntentBits.GuildMessageReactions,
	GatewayIntentBits.DirectMessageReactions,
];
/**
 * Reactions on messages this process never cached (anything from before the last
 * restart) arrive as PARTIAL structures, and discord.js drops those events
 * entirely unless the partials are enabled. Our own outbound messages are exactly
 * the ones people react to, and they are the first thing to fall out of cache.
 */
const REQUIRED_PARTIALS = [Partials.Message, Partials.Channel, Partials.Reaction, Partials.User];

export interface GatewayClientLike {
	request<T = unknown>(verb: string, params?: unknown): Promise<T>;
	onChatMessage(handler: (message: ChatMessagePayload) => void): () => void;
	onChatProgress?(handler: (progress: ChatProgressPayload) => void): () => void;
	close?(): Promise<void>;
}

export interface DiscordTextChannelLike {
	send(
		payload:
			| string
			| {
					content: string;
					reply?: { messageReference: string; failIfNotExists?: boolean };
					nonce?: string;
					enforceNonce?: boolean;
			  }
			// A voice message carries no content: only the attachment and the flag.
			| { files: readonly unknown[]; flags: number; nonce?: string; enforceNonce?: boolean }
			| {
					files: readonly unknown[];
					content?: string;
					reply?: { messageReference: string; failIfNotExists?: boolean };
					nonce?: string;
					enforceNonce?: boolean;
			  },
	): Promise<unknown>;
}

const DISCORD_NONCE_MAX_LENGTH = 25;

/**
 * Deterministic deduplication nonce for one part of a delivery. Discord only checks it
 * for a few minutes, but within that window a replay carrying the same id and part is
 * returned the original message instead of creating a duplicate. It deliberately uses
 * only the delivery id and part, never the body: a replay's `[recovered - may be a
 * duplicate]` prefix changes the first part's text but must still resolve to the
 * original message. Recovery keeps the original chunk boundaries (the warning is
 * inlined only when it fits without moving a boundary, otherwise posted as its own
 * `warning` part), so a part index always names the same logical payload on replay.
 */
export function discordDeliveryNonce(deliveryId: string, part: number | "voice" | "warning"): string {
	return createHash("sha256").update(`${deliveryId}:${part}`).digest("hex").slice(0, DISCORD_NONCE_MAX_LENGTH);
}

/**
 * Everything the delivery path needs to speak a reply.
 *
 * Absent when no voice key is configured, which is what makes the whole feature
 * opt-in: with no `speech` the adapter behaves exactly as it did before, and a
 * `voiceText` on a delivery is simply ignored.
 */
export interface DiscordSpeechPorts {
	readonly config: SpeechConfig;
	readonly ports: SpeechPorts;
}

export interface DiscordTypingChannelLike {
	sendTyping(): Promise<unknown>;
}

export interface TypingPort {
	begin(conversationId: string): void;
	/** Re-sends the hint now for a running turn (a posted message clears it); no-op when none runs. */
	refresh(conversationId: string): void;
	end(conversationId: string): void;
}

export interface DiscordClientLike {
	user?: { id: string | number } | null;
	channels: { fetch(id: string): Promise<unknown> };
	application?: ClientApplicationLike | null;
}

export interface DiscordInboundMessage extends DiscordMessageOriginShape, ReplyMessageLike, AttachmentCarrier {
	readonly id: string;
	readonly content: string;
	readonly createdTimestamp?: number;
	readonly editedTimestamp?: number | null;
	readonly author: {
		readonly id: string;
		readonly bot?: boolean;
		readonly username?: string;
		/** Account-wide display name, shown when a guild has no nickname. */
		readonly globalName?: string | null;
		/** Server tag badge (`primary_guild`), rendered next to the name. */
		readonly primaryGuild?: {
			readonly tag?: string | null;
			readonly identityEnabled?: boolean | null;
			readonly identityGuildId?: string | null;
		} | null;
	};
	readonly mentions?: { has(user: unknown): boolean; readonly repliedUser?: AuthorLike | null };
	readonly guild?: { readonly name?: string } | null;
	/**
	 * Guild membership for this message, present only for guild messages.
	 * `displayName` is what the server actually shows in the member list.
	 */
	readonly member?: {
		readonly nick?: string | null;
		readonly displayName?: string | null;
		readonly nickname?: string | null;
	} | null;
}

/**
 * Resolves the name a reader would see next to the message in this server.
 *
 * Discord shows a per-guild nickname when one is set, then the account's global
 * display name, and only falls back to the raw handle when neither exists.
 * Reporting the handle instead makes the persona address people by a string
 * nobody in the room sees, and it differs per server for the same account.
 */
export function resolveAuthorDisplayName(message: DiscordInboundMessage): string | undefined {
	return resolveDisplayName(message.author, message.member);
}

/** Bounded inbound message-id memory prevents gateway replay/reconnect duplicate turns. */
export class LruSet {
	readonly #values = new Map<string, undefined>();
	constructor(readonly limit = 10_000) {
		if (!Number.isSafeInteger(limit) || limit < 1) throw new Error("LRU limit must be a positive integer");
	}

	addIfAbsent(value: string): boolean {
		if (this.#values.has(value)) {
			this.#values.delete(value);
			this.#values.set(value, undefined);
			return false;
		}
		this.#values.set(value, undefined);
		if (this.#values.size > this.limit) this.#values.delete(this.#values.keys().next().value as string);
		return true;
	}
}

/**
 * Bounded by both entry count and encoded UTF-8 bytes. Snapshots are
 * acknowledged by one trigger each, so an acknowledged/duplicate send releases
 * its snapshot; retryable failures keep it for the recovery retry.
 */
export class JoinedThreadHistoryCache {
	readonly #entries = new Map<string, { readonly entries: readonly ChatHistoryEntry[]; readonly bytes: number }>();
	#bytes = 0;

	constructor(
		readonly limit = THREAD_ORIGIN_CACHE_LIMIT,
		readonly maxBytes = JOINED_THREAD_HISTORY_CACHE_MAX_BYTES,
	) {}

	get(messageId: string): readonly ChatHistoryEntry[] | undefined {
		return this.#entries.get(messageId)?.entries;
	}

	set(messageId: string, entries: readonly ChatHistoryEntry[]): boolean {
		if (entries.length === 0) {
			this.delete(messageId);
			return false;
		}
		const bytes = Buffer.byteLength(JSON.stringify(entries), "utf8");
		this.delete(messageId);
		if (bytes > this.maxBytes) return false;
		while (this.#entries.size >= this.limit || this.#bytes + bytes > this.maxBytes) {
			const oldest = this.#entries.keys().next().value as string | undefined;
			if (oldest === undefined) break;
			this.delete(oldest);
		}
		this.#entries.set(messageId, { entries, bytes });
		this.#bytes += bytes;
		return true;
	}

	delete(messageId: string): void {
		const existing = this.#entries.get(messageId);
		if (!existing) return;
		this.#entries.delete(messageId);
		this.#bytes -= existing.bytes;
	}

	get size(): number {
		return this.#entries.size;
	}

	get bytes(): number {
		return this.#bytes;
	}
}

export function engagementForMessage(message: DiscordInboundMessage, botUser: unknown): EngagementContext {
	const origin = discordMessageOrigin(message);
	const botId = typeof botUser === "object" && botUser !== null && "id" in botUser ? String(botUser.id) : "";
	const contentMention = botId !== "" && new RegExp(`<@!?${escapeRegExp(botId)}>`).test(message.content);
	const explicitMention = Boolean(message.mentions?.has(botUser) || contentMention);
	const displayName = resolveAuthorDisplayName(message);
	const serverTag = resolveServerTag(message.author);
	const replyTo = resolveReplyContext(message, botId);
	return {
		mentioned: explicitMention || replyTo?.fromSelf === true,
		explicitMention,
		group: origin.kind !== "dm",
		authorId: message.author.id,
		...(message.author.bot ? { authorIsBot: true } : {}),
		...(displayName ? { authorName: displayName } : {}),
		...(message.author.username ? { authorHandle: message.author.username } : {}),
		...(serverTag ? { authorServerTag: serverTag } : {}),
		...(message.channel.name ? { channelLabel: `#${message.channel.name}` } : {}),
		...(message.guild?.name ? { serverLabel: message.guild.name } : {}),
		...(replyTo ? { replyTo } : {}),
	};
}

/**
 * Decides whether an incoming Discord message becomes a turn, and with what engagement.
 * Returns undefined when the message must be ignored outright.
 *
 * Only transport-level rejection happens here: malformed events and our own
 * messages are dropped. The gateway is the single authority for channel mode,
 * audience, allowlist, and bounded bot-collaboration decisions.
 */
export function decideInbound(
	message: DiscordInboundMessage,
	botUser: unknown,
	_channels: Readonly<Record<string, ChannelEngagementPolicy>> | undefined,
): EngagementContext | undefined {
	if (message.id === undefined) return undefined;
	const botId = typeof botUser === "object" && botUser !== null && "id" in botUser ? String(botUser.id) : "";
	if (botId !== "" && message.author.id === botId) return undefined;
	return engagementForMessage(message, botUser);
}

/** Queued edits survive a gateway-link outage up to this many messages (oldest dropped with a log line). */
const EDIT_OUTBOX_LIMIT = 256;

export interface PendingEdit {
	readonly messageId: string;
	readonly origin: OriginRef;
	readonly text: string;
	readonly engagement: EngagementContext;
	readonly receivedAt?: string;
}

/** The chat.edit request an edited Discord message becomes, or undefined when it is not ours to forward. */
export interface DescribedMessageEdit {
	readonly messageId: string;
	readonly origin: OriginRef;
	readonly text: string;
	readonly engagement: EngagementContext;
	readonly receivedAt: string;
}

/**
 * Same admission as a new message (our own messages and empty bodies are
 * dropped; open channels promote humans to a mention), on the message's NEW
 * content. Whether the original was ever ingested is the gateway's call: it
 * ignores edits of messages it never saw.
 *
 * discord.js fires `messageUpdate` for far more than user edits: a link
 * preview resolving, an embed being attached, a pin, a flag change. None of
 * those changed what the user said. Only a change in the RENDERED body is an
 * edit; when the previous body is known (cached `before`) and equal, or the
 * message carries no `editedTimestamp` at all, nothing is forwarded.
 */
export function describeMessageEdit(
	message: DiscordInboundMessage & AttachmentCarrier & { readonly editedTimestamp?: number | null },
	botUser: unknown,
	channels: Readonly<Record<string, ChannelEngagementPolicy>> | undefined,
	before?: (AttachmentCarrier & { readonly content?: string | null; readonly partial?: boolean }) | null,
): DescribedMessageEdit | undefined {
	const editedAt = message.editedTimestamp;
	if (typeof editedAt !== "number") return undefined;
	const engagement = decideInbound(message, botUser, channels);
	if (!engagement) return undefined;
	// chat.edit has no image field. Never turn a replacement image into a
	// text-only edit that could leave the gateway's previous image in effect.
	if (selectNativeImageAttachments(message).length > 0 || (before && selectNativeImageAttachments(before).length > 0))
		return undefined;
	const text = describeInboundBody(message);
	if (text === "") return undefined;
	if (before && !before.partial && describeInboundBody({ ...before, content: before.content ?? "" }) === text)
		return undefined;
	return {
		messageId: message.id as string,
		origin: discordMessageOrigin(message),
		text,
		engagement,
		receivedAt: new Date(editedAt).toISOString(),
	};
}

/**
 * When a mentioned message arrives in a channel (not DM, not thread), create a thread on that message.
 * Returns the thread's origin if thread creation succeeds, or the original origin if not or if conditions don't apply.
 * Implements Hermes-like contract: channel mention → auto-thread + new session.
 * A channel whose policy sets `threadOnMention: false` is answered in place; a channel
 * without its own setting follows the adapter-wide default (true when unset).
 * The thread is named after the message; a bare mention leaves the fallback
 * name, and the thread is renamed from the first message that says something.
 * An ambiguous failure can adopt the thread Discord may have created through
 * `recoverAmbiguous`; a caller that cannot adopt falls back to the parent channel.
 */
export async function maybeCreateThreadOnMention(
	message: DiscordInboundMessage,
	engagement: EngagementContext,
	origin: OriginRef,
	policy: DiscordChannelPolicy | undefined,
	unnamed: UnnamedThreads,
	defaultThreadOnMention = true,
	options: {
		readonly recoverAmbiguous?: (messageId: string) => Promise<OriginRef | undefined>;
		readonly onJoinedThread?: (threadOrigin: OriginRef) => Promise<void> | void;
	} = {},
): Promise<OriginRef> {
	// Only thread channel mentions: not DMs, not already in a thread, and bot must be mentioned.
	if (origin.kind !== "channel" || !engagement.mentioned) return origin;
	if (!(policy?.threadOnMention ?? defaultThreadOnMention)) return origin;
	// Partial or synthetic messages need not expose the thread API.
	const carrier = message as unknown as {
		startThread?: (options: { name: string; autoArchiveDuration: number }) => Promise<{ id: string }>;
	};
	if (typeof carrier.startThread !== "function") return origin;

	const name = deriveThreadName(message.content);
	try {
		// discord.js: startThread() creates a thread on this message.
		const thread = await carrier.startThread({
			name: name ?? THREAD_NAME_FALLBACK,
			autoArchiveDuration: 1440, // 24 hours
		});
		if (name === undefined) unnamed.add(thread.id);
		// Return thread origin; session key is now the thread ID.
		return {
			platform: "discord",
			kind: "thread",
			conversationId: thread.id,
			parentId: origin.conversationId,
			threadVisibility: "public",
		};
	} catch (error) {
		if (isExistingThreadCreationError(error)) {
			// A thread started from a message has the same ID as that message, and another
			// bot may own its name: join it without adding it to the rename set.
			const threadOrigin: OriginRef = {
				platform: "discord",
				kind: "thread",
				conversationId: message.id,
				parentId: origin.conversationId,
				threadVisibility: "public",
			};
			if (options.onJoinedThread) {
				try {
					await options.onJoinedThread(threadOrigin);
				} catch (error) {
					console.error(
						`Discord joined thread ${threadOrigin.conversationId} history capture failed: ${error instanceof Error ? error.message : String(error)}; sending trigger without thread history.`,
					);
				}
			}
			return threadOrigin;
		}
		// A timeout may mean Discord created the thread. Recovered image intents must
		// adopt that thread instead of creating a second one.
		if (deliveryFailureIsAmbiguous(error) && options.recoverAmbiguous) {
			const recovered = await options.recoverAmbiguous(message.id);
			if (recovered) return recovered;
			// The thread may exist but be unreadable; the parent channel still delivers,
			// and the gateway's message-id dedupe absorbs any retry.
			console.error(
				`Discord thread adoption failed for message ${message.id} in channel ${origin.conversationId}; using channel.`,
			);
			return origin;
		}
		// Thread creation failed (permissions, rate limits, etc.); continue with channel origin.
		console.error(
			`Discord thread creation failed for message ${message.id} in channel ${origin.conversationId}: ${error instanceof Error ? error.message : String(error)}`,
		);
		return origin;
	}
}

/** Discord's two "this message already has a thread" signals: local throw or API rejection. */
function isExistingThreadCreationError(error: unknown): boolean {
	if (typeof error !== "object" || error === null || !("code" in error)) return false;
	const code = (error as { readonly code?: unknown }).code;
	return (
		code === RESTJSONErrorCodes.ThreadAlreadyCreatedForMessage ||
		(error instanceof DiscordjsError && code === DiscordjsErrorCodes.MessageExistingThread)
	);
}

export const THREAD_NAME_FALLBACK = "Discussion";
/** Discord allows 100; a sidebar entry stays readable at about half that. */
const THREAD_NAME_MAX_CHARS = 50;

/**
 * A thread title from a message: mentions, custom emoji, links, code blocks and
 * markdown markers removed, whitespace collapsed, cut at a word boundary.
 * Undefined when nothing nameable is left (a bare mention, an image).
 */
export function deriveThreadName(text: string): string | undefined {
	const cleaned = text
		.replace(/```[\s\S]*?```/g, " ")
		.replace(/<@[!&]?\d+>|<#\d+>|<a?:\w+:\d+>/g, " ")
		.replace(/https?:\/\/\S+/g, " ")
		.replace(/^\s*(?:>+|#{1,3}|[-*]\s)\s*/gm, "")
		.replace(/\*\*|__|~~|\|\||[`*]/g, "")
		.replace(/\s+/g, " ")
		.trim();
	if (cleaned === "") return undefined;
	const chars = Array.from(cleaned);
	if (chars.length <= THREAD_NAME_MAX_CHARS) return cleaned;
	const head = chars.slice(0, THREAD_NAME_MAX_CHARS).join("");
	const space = head.lastIndexOf(" ");
	return `${(space >= head.length - 20 ? head.slice(0, space) : head).trimEnd()}…`;
}

/** Threads the adapter opened under the fallback name, still waiting for a message to name them. */
export class UnnamedThreads {
	readonly #ids = new Set<string>();
	constructor(readonly limit = 1_000) {}

	add(threadId: string): void {
		this.#ids.add(threadId);
		if (this.#ids.size > this.limit) this.#ids.delete(this.#ids.values().next().value as string);
	}

	/** Claims the one rename a thread gets; false when it is not waiting for one. */
	take(threadId: string): boolean {
		return this.#ids.delete(threadId);
	}
}

/**
 * Renames a fallback-named thread from the first message in it that has
 * something to say. One rename per thread, never awaited by ingress: a failed
 * rename (permissions, rate limit) is logged and the message still goes through.
 */
export async function nameThreadFromMessage(
	message: DiscordInboundMessage,
	origin: OriginRef,
	unnamed: UnnamedThreads,
	log: Pick<Console, "error"> = console,
): Promise<void> {
	if (origin.kind !== "thread") return;
	const name = deriveThreadName(message.content);
	if (name === undefined || !unnamed.take(origin.conversationId)) return;
	const channel = message.channel as { setName?: (name: string) => Promise<unknown> };
	if (typeof channel.setName !== "function") return;
	try {
		await channel.setName(name);
	} catch (error) {
		log.error(
			`Discord thread ${origin.conversationId} rename failed: ${error instanceof Error ? error.message : String(error)}`,
		);
	}
}

/**
 * Preserves arrival order per conversation across asynchronous ingress work.
 *
 * Transcribing a voice message takes a network round-trip, so a short text
 * message arriving right after a long voice message would otherwise reach the
 * gateway first and the persona would read the conversation backwards. Each
 * conversation gets its own chain; separate conversations stay parallel, because
 * one slow transcription must not stall an unrelated room.
 *
 * The chain is dropped as soon as it drains so a long-lived adapter does not
 * accumulate an entry per conversation it has ever seen.
 */
export class OrderedIngress {
	private readonly chains = new Map<string, Promise<void>>();

	run(key: string, task: () => Promise<void>): void {
		const previous = this.chains.get(key) ?? Promise.resolve();
		// A rejected task must not poison the chain for later messages.
		const next = previous
			.then(task)
			.catch((error: unknown) =>
				console.error(`Discord ingress failed: ${error instanceof Error ? error.message : String(error)}`),
			);
		this.chains.set(key, next);
		void next.then(() => {
			if (this.chains.get(key) === next) this.chains.delete(key);
		});
	}

	/** Test seam: settles once nothing is in flight. */
	async drain(): Promise<void> {
		while (this.chains.size > 0) await Promise.all([...this.chains.values()]);
	}
}

/**
 * Transcribes an inbound voice message, or resolves undefined when there is
 * nothing to transcribe or transcription is not configured.
 *
 * Every failure resolves undefined rather than throwing: the message must still
 * be delivered with its url when speech-to-text is unavailable.
 */
export async function transcribeIfVoice(
	message: AttachmentCarrier,
	voice: VoiceTranscriptionConfig | undefined,
	ports: TranscriptionPorts = { fetch, log: (line) => console.error(`Discord ${line}`) },
): Promise<TranscriptResult | undefined> {
	if (!voice) return undefined;
	const url = firstVoiceMessage(message)?.url;
	if (typeof url !== "string" || url === "") return undefined;
	return await transcribeVoiceMessage(url, voice, ports);
}

export function chunkDiscordMessage(text: string): string[] {
	if (text.length === 0) return [""];
	const chunks: string[] = [];
	for (let offset = 0; offset < text.length; offset += DISCORD_MESSAGE_LIMIT) {
		chunks.push(text.slice(offset, offset + DISCORD_MESSAGE_LIMIT));
	}
	return chunks;
}

export function deliveryFailureIsAmbiguous(error: unknown): boolean {
	const code = typeof error === "object" && error !== null && "code" in error ? String(error.code) : "";
	// Discord's known permanent errors have not dispatched anything: unknown channel
	// (10003), unknown message (10008), missing access/permissions (50001, 50013),
	// a request Discord will reject identically forever (50035 Invalid Form Body),
	// and a thread that was archived before the post landed (50083).
	return !new Set(["10003", "10008", "50001", "50013", "50035", "50083"]).has(code);
}

/**
 * Discord's definitive permission refusals: missing access (50001) or missing
 * permissions (50013), including an explicit 403. These happen before Discord
 * accepts the message, so retrying in a channel the bot can post to cannot
 * duplicate anything; unknown/transient failures are deliberately excluded.
 */
function isDiscordPermissionDeniedError(error: unknown): boolean {
	if (typeof error !== "object" || error === null) return false;
	const candidate = error as { readonly code?: unknown; readonly status?: unknown; readonly httpStatus?: unknown };
	return (
		candidate.code === 50_013 ||
		candidate.code === "50013" ||
		candidate.code === 50_001 ||
		candidate.code === "50001" ||
		candidate.status === 403 ||
		candidate.httpStatus === 403
	);
}

/**
 * Keeps Discord's "is typing…" hint alive from the moment an engaged turn is accepted until its
 * reply is delivered. One run per conversation; a failed pulse stops that run rather than retrying,
 * because the typing hint is cosmetic and must never compete with delivery.
 */
export class TypingIndicator implements TypingPort {
	readonly #runs = new Map<string, TypingRun>();

	constructor(
		readonly discord: DiscordClientLike,
		readonly refreshMs = TYPING_REFRESH_MS,
		readonly maxMs = TYPING_MAX_MS,
		readonly log: Pick<Console, "error"> = console,
	) {}

	begin(conversationId: string): void {
		const existing = this.#runs.get(conversationId);
		if (existing) {
			existing.deadline = Date.now() + this.maxMs;
			return;
		}
		const run: TypingRun = { deadline: Date.now() + this.maxMs, timer: undefined, pulsing: false, again: false };
		this.#runs.set(conversationId, run);
		void this.#pulse(conversationId, run);
	}

	refresh(conversationId: string): void {
		const run = this.#runs.get(conversationId);
		if (!run) return;
		// A pulse already in flight may have landed before the message that
		// cleared the hint; it re-pulses as soon as it settles.
		if (run.pulsing) {
			run.again = true;
			return;
		}
		if (run.timer) clearTimeout(run.timer);
		run.timer = undefined;
		void this.#pulse(conversationId, run);
	}

	end(conversationId: string): void {
		const run = this.#runs.get(conversationId);
		if (!run) return;
		if (run.timer) clearTimeout(run.timer);
		this.#runs.delete(conversationId);
	}

	async #pulse(conversationId: string, run: TypingRun): Promise<void> {
		if (this.#runs.get(conversationId) !== run) return;
		run.pulsing = true;
		run.again = false;
		try {
			const channel = await this.discord.channels.fetch(conversationId);
			if (!isDiscordTypingChannel(channel)) {
				this.#runs.delete(conversationId);
				return;
			}
			await channel.sendTyping();
		} catch (error) {
			this.log.error(
				`Discord typing indicator stopped for ${conversationId}: ${error instanceof Error ? error.message : String(error)}`,
			);
			this.#runs.delete(conversationId);
			return;
		} finally {
			run.pulsing = false;
		}
		if (this.#runs.get(conversationId) !== run) return;
		if (Date.now() >= run.deadline) {
			this.#runs.delete(conversationId);
			return;
		}
		if (run.again) {
			void this.#pulse(conversationId, run);
			return;
		}
		run.timer = setTimeout(() => void this.#pulse(conversationId, run), this.refreshMs);
	}
}

type TypingRun = {
	deadline: number;
	timer: ReturnType<typeof setTimeout> | undefined;
	/** A sendTyping round-trip is in flight. */
	pulsing: boolean;
	/** A refresh arrived mid-pulse; pulse again once it settles. */
	again: boolean;
};

/** The slice of a fetched Discord message presence needs: react, and remove our own reaction. */
export interface PresenceMessageLike {
	react(emoji: string): Promise<unknown>;
	readonly reactions?: {
		resolve(emoji: string): { users: { remove(userId: string): Promise<unknown> } } | null | undefined;
	};
}

function isPresenceMessage(value: unknown): value is PresenceMessageLike {
	return typeof value === "object" && value !== null && "react" in value && typeof value.react === "function";
}

type PresenceEntry = {
	readonly conversationId: string;
	/** Channel holding `messageId`; differs from `conversationId` for a thread opened on it. */
	readonly messageChannelId: string;
	readonly messageId: string;
	message?: PresenceMessageLike;
	/** Coalescing state: what the gradient should show. */
	state: PresenceState;
	/** Unicode markers the API confirmed are on the message. */
	readonly shown: Set<string>;
	wanted: boolean;
	reconciling: boolean;
	/** A change arrived while a pass was running; the loop re-diffs before it exits. */
	pending: boolean;
};

/** Bound on re-diff passes in one reconcile run; retirement cleanup runs regardless. */
const RECONCILE_MAX_PASSES = 8;

/**
 * Presence as a reaction gradient on the triggering message.
 *
 * Instead of posting and editing a "working…" message, the adapter reacts to
 * the message it is answering: a phase marker (⏳ queued, 🔧 tool, 💭 thinking,
 * ✍️ writing), a clock face that advances every minute, and an effort digit
 * for tool calls / tokens. Markers are swapped only when their bucket changes
 * and at most once per coalescing window, and every marker is removed when
 * the reply lands (or the turn goes stale). Nothing is posted or edited. The
 * typing indicator still runs alongside: it is free and Discord-native.
 *
 * Desired state (`state`/`wanted`) and applied state (`shown`) are kept apart
 * and reconciled by one loop per message, so a slow Discord call can delay a
 * swap but never lose it, and a failed call leaves the marker un-shown to be
 * retried rather than believed.
 */
export class WorkingStatus {
	readonly #discord: DiscordClientLike;
	readonly #log: Pick<Console, "error">;
	readonly #getBotUser: () => unknown;
	readonly #now: () => number;
	readonly #statusReactionsMode: StatusReactionsMode | undefined;
	readonly #channels: Readonly<Record<string, ChannelEngagementPolicy>>;
	readonly #entries = new Map<string, PresenceEntry>();
	readonly #staleTimers = new Map<string, ReturnType<typeof setTimeout>>();

	constructor(
		discord: DiscordClientLike,
		log: Pick<Console, "error"> = console,
		getBotUser: () => unknown = () => undefined,
		now: () => number = Date.now,
		statusReactionsMode: StatusReactionsMode | undefined = undefined,
		channels: Readonly<Record<string, ChannelEngagementPolicy>> = {},
	) {
		this.#discord = discord;
		this.#log = log;
		this.#getBotUser = getBotUser;
		this.#now = now;
		this.#statusReactionsMode = statusReactionsMode ?? undefined;
		this.#channels = channels;
	}

	#shouldShowReactions(conversationId: string, engagement?: Pick<EngagementContext, "group" | "mentioned">): boolean {
		if (this.#statusReactionsMode === "off") return false;
		if (!engagement) return false;
		if (this.#channels[conversationId]?.audience === "bot-only") return false;
		// Show status reactions for all engaged turns: DMs, channels, threads, mention or not.
		// The gateway's engagement decision is authoritative. Only 'off' mode can disable.
		return true;
	}

	/**
	 * An engaged turn was accepted for `messageId` in `conversationId`. The
	 * queued marker goes on immediately; it is the room's only sign the message
	 * was seen until the first progress tick. When a new message is armed in the
	 * same conversation, prior presence markers are cleaned up. Best-effort, never awaited.
	 * `messageChannelId` names the channel the message lives in when the reply goes
	 * elsewhere (a thread the adapter opened on a channel mention).
	 */
	arm(
		conversationId: string,
		messageId: string,
		engagement?: Pick<EngagementContext, "group" | "mentioned">,
		messageChannelId: string = conversationId,
	): void {
		const prior = this.#entries.get(conversationId);
		if (prior && prior.messageId === messageId) {
			// Same message re-armed (an accepted edit): the markers on it are still
			// ours; restart the gradient from queued without losing ownership.
			prior.wanted = this.#shouldShowReactions(conversationId, engagement);
			prior.state = presenceInitial(this.#now());
			this.#armStale(conversationId);
			void this.#reconcile(prior);
			return;
		}
		if (prior) void this.#retire(prior);
		const entry: PresenceEntry = {
			conversationId,
			messageChannelId,
			messageId,
			state: presenceInitial(this.#now()),
			shown: new Set(),
			wanted: this.#shouldShowReactions(conversationId, engagement),
			reconciling: false,
			pending: false,
		};
		this.#entries.set(conversationId, entry);
		this.#armStale(conversationId);
		void this.#reconcile(entry);
	}

	#armStale(conversationId: string): void {
		const prior = this.#staleTimers.get(conversationId);
		if (prior) clearTimeout(prior);
		const timer = setTimeout(() => {
			this.#staleTimers.delete(conversationId);
			void this.clear(conversationId);
		}, WORKING_STATUS_STALE_MS);
		timer.unref?.();
		this.#staleTimers.set(conversationId, timer);
	}

	async update(progress: ChatProgressPayload): Promise<void> {
		if (progress.origin.platform !== "discord") return;
		const entry = this.#entries.get(progress.origin.conversationId);
		if (!entry?.wanted) return;
		this.#armStale(progress.origin.conversationId);
		const swap = presenceTransition(entry.state, progress, this.#now());
		if (!swap) return;
		entry.state = swap.state;
		await this.#reconcile(entry);
	}

	async clear(conversationId: string): Promise<void> {
		const timer = this.#staleTimers.get(conversationId);
		if (timer) clearTimeout(timer);
		this.#staleTimers.delete(conversationId);
		const entry = this.#entries.get(conversationId);
		if (!entry) return;
		this.#entries.delete(conversationId);
		await this.#retire(entry);
	}

	async #retire(entry: PresenceEntry): Promise<void> {
		entry.wanted = false;
		await this.#reconcile(entry);
	}

	async #resolve(entry: PresenceEntry): Promise<PresenceMessageLike | undefined> {
		if (entry.message) return entry.message;
		const channel = await this.#discord.channels.fetch(entry.messageChannelId);
		const fetched = await (channel as { messages?: { fetch(id: string): Promise<unknown> } }).messages?.fetch(
			entry.messageId,
		);
		if (!isPresenceMessage(fetched)) return undefined;
		entry.message = fetched;
		return fetched;
	}

	/**
	 * Drives `shown` towards the desired set; one loop per entry, re-diffing
	 * after every pass and once more for any change that arrived mid-pass.
	 * Retirement is always driven to completion, even after a failed add.
	 */
	async #reconcile(entry: PresenceEntry): Promise<void> {
		if (entry.reconciling) {
			entry.pending = true;
			return;
		}
		entry.reconciling = true;
		try {
			const botUser = this.#getBotUser() as { id?: unknown } | undefined;
			const botId = typeof botUser?.id === "string" ? botUser.id : undefined;
			for (let pass = 0; pass < RECONCILE_MAX_PASSES; pass++) {
				entry.pending = false;
				const desired = new Set(
					this.#statusReactionsMode === "static"
						? entry.wanted
							? ["⏳"] // Static mode: show only queued phase marker, never transition
							: []
						: entry.wanted
							? presenceMarkersFor(entry.state.snapshot).map((m) => m.unicode)
							: [],
				);
				const remove = [...entry.shown].filter((unicode) => !desired.has(unicode));
				const add = [...desired].filter((unicode) => !entry.shown.has(unicode));
				if (remove.length === 0 && add.length === 0) {
					if (!entry.pending) return;
					continue;
				}
				let message: PresenceMessageLike | undefined;
				try {
					message = await this.#resolve(entry);
				} catch (error) {
					this.#log.error(`Discord presence could not resolve ${entry.conversationId}: ${errorMessage(error)}`);
					return;
				}
				if (!message) return;
				for (const unicode of remove) {
					try {
						if (message.reactions && botId) await message.reactions.resolve(unicode)?.users.remove(botId);
					} catch (error) {
						this.#log.error(
							`Discord presence could not remove ${unicode} on ${entry.conversationId}: ${errorMessage(error)}`,
						);
					}
					entry.shown.delete(unicode);
				}
				let addFailed = false;
				for (const unicode of add) {
					if (!entry.wanted) break;
					try {
						await message.react(unicode);
						entry.shown.add(unicode);
					} catch (error) {
						this.#log.error(
							`Discord presence could not add ${unicode} on ${entry.conversationId}: ${errorMessage(error)}`,
						);
						addFailed = true;
						break;
					}
				}
				if (addFailed && entry.wanted && !entry.pending) return;
			}
			if (!entry.wanted && entry.shown.size > 0 && entry.message?.reactions && botId) {
				const reactions = entry.message.reactions;
				for (const unicode of [...entry.shown]) {
					await reactions
						.resolve(unicode)
						?.users.remove(botId)
						.catch((error: unknown) =>
							this.#log.error(
								`Discord presence could not remove ${unicode} on ${entry.conversationId}: ${errorMessage(error)}`,
							),
						);
					entry.shown.delete(unicode);
				}
			}
		} finally {
			entry.reconciling = false;
		}
	}
}

function errorMessage(error: unknown): string {
	return error instanceof Error ? error.message : String(error);
}

/** True for a unicode reaction the adapter itself puts on messages as presence. */
export function isPresenceReaction(unicode: string): boolean {
	const bare = unicode.replace(/\uFE0F/g, "");
	return PRESENCE_ALL_MARKERS.some((marker) => marker.unicode.replace(/\uFE0F/g, "") === bare);
}

function endDiscordWorkingState(
	conversationId: string,
	status: Pick<WorkingStatus, "clear"> | undefined,
	typing: TypingPort | undefined,
	log: Pick<Console, "error"> = console,
): void {
	typing?.end(conversationId);
	if (!status) return;
	void status
		.clear(conversationId)
		.catch((error) =>
			log.error(`Discord working status clear failed: ${error instanceof Error ? error.message : String(error)}`),
		);
}

/**
 * Sends a delivery's first part, threaded to `reference` when given. failIfNotExists keeps a
 * deleted target from failing the delivery; a malformed reference (Discord 50035 Invalid Form
 * Body, e.g. a non-snowflake id) fails before anything posts, so the part is resent once without
 * the reference instead of losing the text (#763).
 */
function discordMessageId(message: unknown): string | undefined {
	// A deduplicated create returns the original message; its id is the one that was
	// actually posted, and the delivery still settles as sent even if the body differs.
	return message && typeof message === "object" && "id" in message && typeof message.id === "string"
		? message.id
		: undefined;
}

async function sendFirstDiscordPart(
	channel: DiscordTextChannelLike,
	part: { content: string; files?: readonly unknown[] },
	reference: string | undefined,
	nonce: string,
): Promise<string | undefined> {
	const plain = { ...part, nonce, enforceNonce: true };
	let msg: unknown;
	try {
		msg = await channel.send(
			reference ? { ...plain, reply: { messageReference: reference, failIfNotExists: false } } : plain,
		);
	} catch (error) {
		const code = typeof error === "object" && error !== null && "code" in error ? String(error.code) : "";
		if (!reference || code !== "50035") throw error;
		console.log(
			`discord reply_reference_rejected reference=${JSON.stringify(reference.slice(0, 80))}; resending without it`,
		);
		msg = await channel.send(plain);
	}
	return discordMessageId(msg);
}

export async function settleDiscordDelivery(
	gateway: Pick<GatewayClientLike, "request">,
	discord: DiscordClientLike,
	message: ChatMessagePayload,
	typing?: TypingPort,
	status?: WorkingStatus,
	reactions: DiscordReactionPorts = createReactionPorts(),
	speech?: DiscordSpeechPorts,
	mediaDirectories: readonly string[] = [],
): Promise<void> {
	if (message.origin.platform !== "discord" || !message.deliveryId) return;
	const deliveryId = message.deliveryId;
	// A reaction delivery reacts and posts nothing; it settles on the same ledger.
	if (message.reaction) {
		await settleDiscordReaction(gateway, discord, message, reactions.resolver, reactions.limiter);
		return;
	}
	// Parts Discord accepted for this delivery: once one landed, a later failure
	// cannot be retried as if nothing was sent.
	let sentParts = 0;
	let resolved = false;
	let firstMessageId: string | undefined;
	try {
		const resolvedChannel = await resolveDeliveryChannel(discord, message.origin, deliveryId);
		let channel = resolvedChannel.channel;
		const notice = resolvedChannel.notice;
		let onParent = resolvedChannel.onParent === true;
		resolved = true;
		const parsed = parseDiscordMedia(message.text);
		const mediaResult = await loadDiscordMedia(parsed.paths, mediaDirectories);
		const fileNotes = mediaResult.failures.map((f) => `(file not sent: ${basename(f.path)} - ${f.reason})`).join("\n");
		const fullBody = fileNotes ? (parsed.text ? `${parsed.text}\n${fileNotes}` : fileNotes) : parsed.text;
		const text = notice ? `${notice}\n${fullBody}` : fullBody;
		if (mediaResult.failures.length > 0) {
			console.log(
				`discord media refused origin=${message.origin.conversationId}: ${mediaResult.failures.map((f) => `${f.path}: ${f.reason}`).join(", ")}`,
			);
		}
		const chunks = text === "" ? [] : chunkDiscordMessage(text);
		const files = mediaResult.attachments;
		const warningPrefix = message.duplicateWarning ? DISCORD_DUPLICATE_WARNING_PREFIX : undefined;
		// Recovery must not repartition the reply: a shifted chunk would carry text already
		// posted under an earlier part. Inline the warning only when it fits in chunk 0;
		// otherwise post it as its own part and keep every text chunk byte-identical.
		const inlineWarning =
			warningPrefix !== undefined &&
			chunks.length > 0 &&
			(chunks[0] as string).length + warningPrefix.length <= DISCORD_MESSAGE_LIMIT;
		const warningStandalone =
			warningPrefix !== undefined && !inlineWarning && !(files.length > 0 && chunks.length === 0);
		// Reply-threading applies to the first content part only. A reply reference points into the thread, so
		// it is dropped on parent fallback (notice or permission-denied fallback).
		let dispatched = false;
		const postParts = async (
			target: DiscordTextChannelLike,
			targetNotice: string | undefined,
			postToParent: boolean,
		): Promise<void> => {
			const reference =
				message.replyToMessageId && !targetNotice && !postToParent ? message.replyToMessageId : undefined;
			if (warningStandalone) {
				const warningMessage = await target.send({
					content: DISCORD_DUPLICATE_WARNING,
					nonce: discordDeliveryNonce(deliveryId, "warning"),
					enforceNonce: true,
				});
				firstMessageId = discordMessageId(warningMessage);
				dispatched = true;
			}
			if (files.length > 0 && chunks.length === 0) {
				firstMessageId = await sendFirstDiscordPart(
					target,
					{ files, content: warningPrefix ? DISCORD_DUPLICATE_WARNING : "" },
					reference,
					discordDeliveryNonce(deliveryId, 0),
				);
				sentParts++;
				dispatched = true;
			} else {
				for (let index = 0; index < chunks.length; index++) {
					const baseChunk = chunks[index] as string;
					const chunk = index === 0 && inlineWarning ? `${warningPrefix}${baseChunk}` : baseChunk;
					const nonce = discordDeliveryNonce(deliveryId, index);
					if (index === 0)
						firstMessageId = await sendFirstDiscordPart(
							target,
							files.length > 0 ? { content: chunk, files } : { content: chunk },
							reference,
							nonce,
						);
					else await target.send({ content: chunk, nonce, enforceNonce: true });
					sentParts++;
					dispatched = true;
				}
			}
		};
		const parentId =
			message.origin.kind === "thread" &&
			message.origin.threadVisibility === "public" &&
			typeof message.origin.parentId === "string" &&
			message.origin.parentId.length > 0
				? message.origin.parentId
				: undefined;
		try {
			try {
				await postParts(channel, notice, onParent);
			} catch (error) {
				if (dispatched || onParent || parentId === undefined || !isDiscordPermissionDeniedError(error)) throw error;
				const parent = await fetchTextChannel(discord, parentId);
				console.error(
					`Discord delivery ${deliveryId}: thread ${message.origin.conversationId} send refused for missing permission; delivered to parent channel ${parentId} instead.`,
				);
				channel = parent;
				onParent = true;
				await postParts(channel, undefined, true);
			}
		} finally {
			if (!message.final) typing?.refresh(message.origin.conversationId);
		}
		if (sentParts === 0)
			// Nothing to post (an empty reply): confirming settles it; failing it would
			// report a lost delivery for a message that never had content.
			console.log(`discord_delivery_empty deliveryId=${deliveryId} origin=${message.origin.conversationId}`);
		if (message.final) endDiscordWorkingState(message.origin.conversationId, status, typing);
		// Voice rides AFTER the text, and only after the text actually landed:
		// pairing them is for a readable history, so the readable half must be
		// the one that is guaranteed. A synthesis failure is logged and the
		// delivery still confirms — the words arrived, which is the deliverable.
		if (message.voiceText && speech) {
			await sendVoiceMessage(channel, message.voiceText, speech, discordDeliveryNonce(deliveryId, "voice"));
			// A voice post clears Discord's typing hint just like a text post.
			if (!message.final) typing?.refresh(message.origin.conversationId);
		}
	} catch (error) {
		if (message.final) endDiscordWorkingState(message.origin.conversationId, status, typing);
		const failure = deliveryFailure(error, resolved, sentParts);
		console.error(
			`discord delivery failed origin=${message.origin.conversationId} stage=${failure.stage} ambiguous=${failure.ambiguous}: ${failure.reason}`,
		);
		await gateway.request("delivery.fail", { deliveryId, reason: failure.reason, ambiguous: failure.ambiguous });
		return;
	}
	await confirmDiscordDelivery(gateway, deliveryId, firstMessageId);
}

/** Pause before each re-send of a lost `delivery.confirm` (the ledger transition is idempotent). */
const DELIVERY_CONFIRM_RETRY_DELAYS_MS = [100, 500] as const;

/**
 * Every part landed, so the delivery is never reported failed from here. A
 * confirm the gateway does not acknowledge is retried; once retries run out the
 * row stays inflight and the ACK-timeout replay carries the duplicate label.
 */
async function confirmDiscordDelivery(
	gateway: Pick<GatewayClientLike, "request">,
	deliveryId: string,
	platformMessageId?: string,
): Promise<void> {
	for (let attempt = 0; ; attempt++) {
		try {
			await gateway.request("delivery.confirm", { deliveryId, ...(platformMessageId ? { platformMessageId } : {}) });
			return;
		} catch (error) {
			const delay = DELIVERY_CONFIRM_RETRY_DELAYS_MS[attempt];
			if (delay === undefined) {
				console.error(
					`discord delivery_confirm_unconfirmed deliveryId=${deliveryId}: ${error instanceof Error ? error.message : String(error)}`,
				);
				return;
			}
			await Bun.sleep(delay);
		}
	}
}

/**
 * The exact failure a delivery reports. Before any part landed nothing was
 * dispatched: a destination that could not be resolved is a definitive failure
 * (`thread_missing`, `thread_archived_unrestorable`, `resolve_failed`). After a
 * part landed the retry may duplicate it (`partial_send`, ambiguous). A send
 * that failed in an unknown way is ambiguous (`send_unknown`), unless Discord
 * answered with a known permanent refusal, which keeps its own message.
 */
function deliveryFailure(
	error: unknown,
	resolved: boolean,
	sentParts: number,
): { readonly stage: "resolve" | "send"; readonly reason: string; readonly ambiguous: boolean } {
	const message = error instanceof Error ? error.message : String(error);
	if (!resolved) {
		if (error instanceof DeliveryDestinationError) return { stage: "resolve", reason: error.message, ambiguous: false };
		return {
			stage: "resolve",
			reason: deliveryFailureIsAmbiguous(error) ? `resolve_failed: ${message}` : message,
			ambiguous: false,
		};
	}
	if (sentParts > 0) return { stage: "send", reason: `partial_send: ${message}`, ambiguous: true };
	if (deliveryFailureIsAmbiguous(error)) return { stage: "send", reason: `send_unknown: ${message}`, ambiguous: true };
	return { stage: "send", reason: message, ambiguous: false };
}

/** A thread the delivery addressed that cannot receive it; the reply is not moved elsewhere. */
class DeliveryDestinationError extends Error {
	readonly code: unknown;

	constructor(kind: "thread_missing" | "thread_archived_unrestorable", cause: unknown) {
		super(`${kind}: ${errorMessage(cause)}`);
		this.name = "DeliveryDestinationError";
		this.code = typeof cause === "object" && cause !== null && "code" in cause ? cause.code : undefined;
	}
}

interface ArchivableThreadLike {
	readonly archived: boolean | null;
	setArchived(archived: boolean): Promise<unknown>;
}

function isArchivedThread(value: unknown): value is ArchivableThreadLike {
	return (
		typeof value === "object" &&
		value !== null &&
		"archived" in value &&
		value.archived === true &&
		"setArchived" in value &&
		typeof value.setArchived === "function"
	);
}

function isChannelNotFoundError(error: unknown): boolean {
	if (typeof error !== "object" || error === null) return false;
	const candidate = error as { readonly code?: unknown; readonly status?: unknown; readonly httpStatus?: unknown };
	return (
		candidate.code === 10_003 || candidate.code === "10003" || candidate.status === 404 || candidate.httpStatus === 404
	);
}

/** Posts with the adapter's own bot: it keeps its Discord session while the gateway is the thing that is down. */
function gatewayDownAlarm(discord: DiscordClientLike, alert: GatewayDownAlertConfig): GatewayDownAlarm {
	return new GatewayDownAlarm(alert, {
		now: Date.now,
		post: async (text) => {
			await (await fetchTextChannel(discord, alert.channelId)).send(text);
		},
		lastError: async () => (alert.logFile ? lastLogLine(alert.logFile) : undefined),
		log: console,
	});
}

async function fetchTextChannel(discord: DiscordClientLike, id: string): Promise<DiscordTextChannelLike> {
	const channel = await discord.channels.fetch(id);
	if (!isDiscordTextChannel(channel))
		throw Object.assign(new Error(`Discord channel ${id} cannot receive messages`), { code: 10003 });
	return channel;
}

/**
 * Resolves where a delivery is posted. A thread archives after inactivity, and
 * posting into it only auto-unarchives when the bot holds the right permission,
 * so an archived thread is explicitly unarchived first. A real thread that is
 * gone or stays archived fails the delivery with that exact reason: the reply
 * is never moved into the parent channel, where it would answer a conversation
 * the user did not address and the ledger would report a success that did not
 * happen. The failure stays visible through the ledger (pending, then expired
 * with the owner's lost-delivery notice and `ops redeliver`), readiness and the
 * logs. Synthetic handoff/work ids are not Discord threads at all, so their
 * parent channel is their real destination; only origins explicitly proven
 * public fall back into a broader channel — private and legacy unclassified
 * ones never do.
 */
async function resolveDeliveryChannel(
	discord: DiscordClientLike,
	origin: ChatMessagePayload["origin"],
	deliveryId: string,
): Promise<{ readonly channel: DiscordTextChannelLike; readonly notice?: string; readonly onParent?: boolean }> {
	let channel: DiscordTextChannelLike;
	try {
		channel = await fetchTextChannel(discord, origin.conversationId);
	} catch (error) {
		if (origin.kind !== "thread" || !origin.parentId) throw error;
		if (
			!isSyntheticDiscordThreadId(origin.conversationId) &&
			origin.threadVisibility === "public" &&
			isDiscordPermissionDeniedError(error)
		) {
			const parent = await fetchTextChannel(discord, origin.parentId);
			console.error(
				`Discord delivery ${deliveryId}: thread ${origin.conversationId} inaccessible for missing permission; delivered to parent channel ${origin.parentId} instead.`,
			);
			return { channel: parent, onParent: true };
		}
		if (!isChannelNotFoundError(error)) throw error;
		if (!isSyntheticDiscordThreadId(origin.conversationId)) {
			if (origin.threadVisibility !== "public") throw error;
			throw new DeliveryDestinationError("thread_missing", error);
		}
		if (origin.threadVisibility === "private") throw error;
		const parent = await fetchTextChannel(discord, origin.parentId);
		console.error(
			`Discord delivery ${deliveryId}: synthetic thread ${origin.conversationId} does not exist; delivered to parent channel ${origin.parentId} instead.`,
		);
		return {
			channel: parent,
			notice: `[synthetic thread ${origin.conversationId} does not exist; posting here instead]`,
			onParent: true,
		};
	}
	if (origin.kind !== "thread" || !origin.parentId || !isArchivedThread(channel)) return { channel };
	try {
		await channel.setArchived(false);
		return { channel };
	} catch (error) {
		// A transient failure to reopen it is a definitive lookup failure (nothing was
		// sent), retried later; only Discord's refusal makes the thread unrestorable.
		if (origin.threadVisibility !== "public" || deliveryFailureIsAmbiguous(error)) throw error;
		throw new DeliveryDestinationError("thread_archived_unrestorable", error);
	}
}

/** Synthetic work/handoff ids name internal origins, not Discord thread snowflakes. */
function isSyntheticDiscordThreadId(conversationId: string): boolean {
	return /^handoff:[0-9a-f]{32}$/.test(conversationId) || /^lane-report-[0-9a-f]{64}$/.test(conversationId);
}

/**
 * Posts a spoken copy of a reply as a real Discord voice message.
 *
 * Never throws: the text half of this delivery has already been sent and
 * confirmed-in-progress, so failing here would turn a missing courtesy into a
 * failed delivery and a duplicate on retry.
 */
async function sendVoiceMessage(
	channel: DiscordTextChannelLike,
	text: string,
	speech: DiscordSpeechPorts,
	nonce: string,
): Promise<void> {
	try {
		const voice = await synthesizeVoice(text, speech.config, speech.ports);
		if (!voice) return;
		const attachment = new AttachmentBuilder(Buffer.from(voice.ogg), { name: "voice-message.ogg" })
			.setDuration(voice.seconds)
			.setWaveform(voice.waveform);
		// IsVoiceMessage is what makes Discord render a waveform and a play button
		// instead of a file card, and it requires empty content.
		await channel.send({ files: [attachment], flags: MessageFlags.IsVoiceMessage, nonce, enforceNonce: true });
	} catch (error) {
		console.error(`Discord voice reply failed: ${error instanceof Error ? error.message : String(error)}`);
	}
}

export function subscribeDiscordDeliveries(
	gateway: GatewayClientLike,
	discord: DiscordClientLike,
	typing?: TypingPort,
	status?: WorkingStatus,
	log: Pick<Console, "error"> = console,
	speech?: DiscordSpeechPorts,
	mediaDirectories: readonly string[] = [],
): () => void {
	// One reaction port pair per subscription: the emoji cache and the throttle are
	// only useful across deliveries, and a live adapter has exactly one subscription.
	const reactions = createReactionPorts();
	return gateway.onChatMessage((message) => {
		void settleDiscordDelivery(gateway, discord, message, typing, status, reactions, speech, mediaDirectories).catch(
			(error) =>
				log.error(
					`Discord delivery settlement request failed: ${error instanceof Error ? error.message : String(error)}`,
				),
		);
	});
}

export function subscribeDiscordProgress(
	gateway: GatewayClientLike,
	// Structural, not the concrete class: the progress path is the one piece worth
	// testing without a Discord client, and the private message cache is irrelevant here.
	status: Pick<WorkingStatus, "update" | "clear">,
	log: Pick<Console, "error"> = console,
	typing?: TypingPort,
): () => void {
	if (!gateway.onChatProgress) return () => {};
	return gateway.onChatProgress((progress) => {
		// A final tick is unconditional, including silent turns. Terminal delivery
		// settlement also clears commands without progress and replayed replies.
		if (progress.final) {
			// The chat.send response may have resolved earlier in this same read batch.
			// Let its continuation arm typing/status before applying this terminal tick.
			queueMicrotask(() => endDiscordWorkingState(progress.origin.conversationId, status, typing, log));
			return;
		}
		void status
			.update(progress)
			.catch((error) =>
				log.error(`Discord working status update failed: ${error instanceof Error ? error.message : String(error)}`),
			);
	});
}

/**
 * Builds the speech ports from config, or undefined when voice is not set up.
 *
 * The same `voice` section powers inbound transcription and outbound speech: one
 * provider, one key, one place to turn it off.
 *
 * The waveform decoder shells out to ffmpeg and is wired only as an optional
 * port — Discord needs `duration_secs`, which is read from the Ogg stream
 * itself, so a host without ffmpeg still sends a real voice message and only
 * loses the shape of the bar.
 */
export function discordSpeechPorts(voice: LoadedDiscordVoiceConfig | undefined): DiscordSpeechPorts | undefined {
	if (!voice) return undefined;
	// Mapped field by field on purpose. `LoadedDiscordVoiceConfig` structurally
	// satisfies `SpeechConfig`, so passing it straight through type-checks while
	// silently feeding the speech-to-text `endpoint`/`model`/`timeoutMs` into the
	// text-to-speech call. The two services share a key, not a URL.
	return {
		config: {
			apiKey: voice.apiKey,
			...(voice.voiceId ? { voiceId: voice.voiceId } : {}),
			...(voice.speechModel ? { model: voice.speechModel } : {}),
			...(voice.speechEndpoint ? { endpoint: voice.speechEndpoint } : {}),
			...(voice.outputFormat ? { outputFormat: voice.outputFormat } : {}),
			...(voice.maxSpokenChars ? { maxSpokenChars: voice.maxSpokenChars } : {}),
			...(voice.speechTimeoutMs ? { timeoutMs: voice.speechTimeoutMs } : {}),
			...(voice.speechSpeed !== undefined ? { speed: voice.speechSpeed } : {}),
		},
		ports: {
			fetch,
			decodePcm: decodePcmWithFfmpeg,
			log: (line) => console.error(`Discord ${line}`),
		},
	};
}

/** Decodes to mono 8 kHz PCM for waveform peaks only; resolves undefined if ffmpeg is absent. */
async function decodePcmWithFfmpeg(ogg: Uint8Array): Promise<Int16Array | undefined> {
	const child = Bun.spawn(["ffmpeg", "-v", "error", "-i", "pipe:0", "-ac", "1", "-ar", "8000", "-f", "s16le", "-"], {
		stdin: "pipe",
		stdout: "pipe",
		stderr: "pipe",
	});
	child.stdin.write(ogg);
	await child.stdin.end();
	const raw = new Uint8Array(await new Response(child.stdout).arrayBuffer());
	if ((await child.exited) !== 0 || raw.byteLength < 2) return undefined;
	// The byte length can be odd if ffmpeg was cut off; drop the trailing half sample.
	const usable = raw.byteLength - (raw.byteLength % 2);
	return new Int16Array(raw.buffer.slice(raw.byteOffset, raw.byteOffset + usable));
}

/**
 * The Discord snowflakes that own this bot's application (#862): the
 * application's `owner` user, or — when the owner is a Team — the team owner
 * plus every ACCEPTED member with an `admin` or `developer` role. Invited-only
 * and `read_only` members are excluded: an invitation is not ownership, and a
 * read-only member must never gate owner-only verbs. The team owner is added
 * explicitly because the Discord API may report no `admin` role for them even
 * though they administer the team. Guild ownership is never consulted: a
 * server owner and the bot owner are different people, and only the bot owner
 * gates owner-only verbs. Returns undefined when Discord does not answer or
 * resolves nobody, which keeps every gate closed.
 */
/** The slice of discord.js TeamMember the lookup needs (keeps tests stub-shaped). */
export interface ApplicationTeamMemberLike {
	readonly id: string;
	/** TeamMemberMembershipState: 1 = Invited, 2 = Accepted. */
	readonly membershipState?: number;
	/** TeamMemberRole: "admin" | "developer" | "read_only" (#862, finding 1). */
	readonly role?: string;
}

/** The slice of discord.js ClientApplication the lookup needs. */
export interface ClientApplicationLike {
	fetch(): Promise<{
		// owner is User | Team | null in discord.js ClientApplication
		readonly owner?:
			| { readonly id?: string | number }
			| {
					readonly ownerId?: string | number | null;
					readonly members?: Iterable<ApplicationTeamMemberLike> | null;
			  }
			| null;
	} | null>;
}

/**
 * How often the connected adapter re-resolves its application's owners (#862,
 * finding 3): a Team membership change must revoke access on a long-lived
 * gateway connection, not only at the next reconnect. Injectable for tests.
 */
export const APP_OWNER_REFRESH_INTERVAL_MS = 10 * 60_000;

export async function resolveApplicationOwnerIds(
	application: Pick<ClientApplicationLike, "fetch"> | undefined | null,
): Promise<readonly string[] | undefined> {
	if (!application) return undefined;
	let fetched: Awaited<ReturnType<ClientApplicationLike["fetch"]>>;
	try {
		fetched = await application.fetch();
	} catch (error) {
		console.error(
			`Discord application owner lookup failed: ${error instanceof Error ? error.message : String(error)}; ownerTarget stays unset (#862).`,
		);
		return undefined;
	}
	if (!fetched) return undefined;
	const ids = new Set<string>();
	const add = (id: unknown): void => {
		const value = typeof id === "string" ? id : typeof id === "number" ? String(id) : "";
		if (/^\d{17,20}$/.test(value)) ids.add(value);
	};
	const owner = fetched.owner;
	if (owner && typeof owner === "object" && "members" in owner) {
		// owner is a Team: the team owner administrates the team even when the
		// Discord API reports no "admin" role for them, so add them explicitly.
		add((owner as { ownerId?: unknown }).ownerId);
		// Then iterate its members (a discord.js Collection).
		const members = owner.members as unknown;
		if (members && typeof members === "object" && "values" in members) {
			for (const member of (members as { values: () => IterableIterator<unknown> }).values()) {
				const m = member as { membershipState?: unknown; role?: unknown; user?: { id?: unknown } };
				// TeamMemberMembershipState.Accepted === 2 (discord-api-types v10).
				// Only include members with admin or developer roles, not read_only (#862, finding 1).
				if (m.membershipState === 2 && (m.role === "admin" || m.role === "developer")) {
					add(m.user?.id);
				}
			}
		}
	} else if (owner && typeof owner === "object" && "id" in owner) {
		// owner is a User
		add((owner as { id?: unknown }).id);
	}
	return ids.size > 0 ? [...ids] : undefined;
}

/**
 * Builds the messageCreate listener. Exported so the live root/child ingress
 * barrier can be exercised end to end without a Discord gateway connection.
 */
export function createDiscordMessageCreateHandler(
	gateway: ReconnectingGateway,
	options: {
		readonly getBotUser: () => unknown;
		readonly channels: LoadedDiscordAdapterConfig["channels"];
		readonly voice: LoadedDiscordAdapterConfig["voice"];
		readonly prepareImages: typeof prepareDiscordImages;
		readonly ingress?: OrderedIngress;
	},
): (message: DiscordInboundMessage) => void {
	const ingress = options.ingress ?? new OrderedIngress();
	return (message) => {
		const engagement = decideInbound(message, options.getBotUser(), options.channels);
		if (!engagement) return;
		// Attachments are rendered into the body: a voice message or an uncaptioned
		// image has no content at all, and the gateway rejects empty text, so
		// forwarding content alone dropped the message without a trace.
		const rendered = describeInboundBody(message);
		if (rendered === "") return;
		const initialOrigin = discordMessageOrigin(message);
		let origin = initialOrigin;
		const messageChannelId = initialOrigin.conversationId;
		const messageId = message.id as string;
		// A channel mention can open or join a thread whose id is this message id.
		// Register the barrier before any await so a concurrent reply in that thread
		// cannot overtake this root trigger while image prep or history fetch runs.
		const threadRoot = initialOrigin.kind === "channel" && engagement.mentioned;
		if (threadRoot) gateway.registerThreadRoot(messageId, initialOrigin.conversationId);
		const receivedAt =
			typeof message.createdTimestamp === "number" ? new Date(message.createdTimestamp).toISOString() : undefined;
		if (selectNativeImageAttachments(message).length > 0) {
			// Discord can redeliver the same message while its first delivery is
			// still settling. Reserving another ordered turn would queue that turn
			// behind the waiter it is supposed to release.
			if (gateway.imageInFlight(messageId)) return;
			let start!: () => void;
			const turn = new Promise<void>((resolve) => {
				start = resolve;
			});
			const image = gateway.processImage(message, engagement, gateway.unnamedThreads, turn);
			ingress.run(initialOrigin.conversationId, async () => {
				// A restored image replays outside this live chain. Open this image's turn —
				// and only then release every later message in the conversation — after older
				// durable predecessors in the destination conversation settle, so a live image
				// cannot overtake one that survived a restart.
				await gateway.awaitImagePredecessors(messageId, messageChannelId, origin.conversationId, origin);
				start();
				await gateway.waitForImage(message, image);
			});
			return;
		}
		ingress.run(initialOrigin.conversationId, async () => {
			try {
				await gateway.requestPrepared(
					messageId,
					async () => {
						const preparedImages = await options.prepareImages(message);
						// Do not create a thread for an image that cannot be sent.
						// Auto-create thread on mention in channel (Hermes-like contract).
						origin = await gateway.prepareThreadOrigin(message, engagement, origin);
						// A voice message carries no text at all, so without a transcript the
						// history shows a url and nothing about what was said. Doing this in the
						// runtime rather than the persona is a standing owner instruction.
						const body = withTranscript(rendered, await transcribeIfVoice(message, options.voice));
						// The modality of the question decides the modality of the answer: a
						// spoken message is answered in voice and text both, without the
						// persona having to ask for it.
						const spoken = firstVoiceMessage(message) !== undefined;
						// Durable images replay outside this live chain, so a restored image that is
						// still retrying after a restart has no ingress slot of its own. Hold this text
						// behind it instead of letting a newer message reach the gateway first.
						await gateway.awaitImagePredecessors(messageId, messageChannelId, origin.conversationId, origin);
						return gateway.requestInboundResult(
							messageId,
							origin,
							body,
							engagement,
							receivedAt,
							spoken,
							messageChannelId,
							preparedImages.images.length ? preparedImages.images : undefined,
						);
					},
					true,
					undefined,
					() => gateway.prepareThreadOrigin(message, engagement, initialOrigin),
				);
			} catch (error) {
				if (threadRoot)
					gateway.threadRootFailed(
						messageId,
						error instanceof DiscordImagePreparationError && error.disposition === "terminal"
							? "terminal-message"
							: "retryable",
					);
				// The shared helper sanitizes its failure; omit its details here as a
				// final guard against a signed CDN URL reaching logs. No text fallback.
				console.error(`Discord message preparation failed message=${message.id}; no chat.send was issued.`);
			}
		});
	};
}

async function acquireDiscordAdapterLease(home: string): Promise<Lease> {
	try {
		const lease = await acquireLease(home, "adapter-discord");
		console.info(`lease_acquired name=adapter-discord pid=${process.pid}`);
		return lease;
	} catch (error) {
		if (!(error instanceof LeaseHeldError))
			console.error(
				`lease_failed name=adapter-discord detail=${error instanceof Error ? error.message : String(error)}`,
			);
		throw error;
	}
}

export async function startDiscordAdapter(
	config: LoadedDiscordAdapterConfig,
	options: { readonly lease?: Lease } = {},
): Promise<ReconnectingGateway> {
	const ownedLease = options.lease === undefined ? await acquireDiscordAdapterLease(adapterHome()) : undefined;
	try {
		return await startDiscordAdapterSession(config, ownedLease);
	} catch (error) {
		if (ownedLease !== undefined)
			await ownedLease.release().catch((releaseError: unknown) => {
				console.error(
					`Discord adapter lease release failed: ${releaseError instanceof Error ? releaseError.message : String(releaseError)}`,
				);
			});
		throw error;
	}
}

async function startDiscordAdapterSession(
	config: LoadedDiscordAdapterConfig,
	ownedLease: Lease | undefined,
): Promise<ReconnectingGateway> {
	const prepareImages = createDiscordImagePreparer(new ImagePreparationBudget());
	const discord = new Client({
		intents: [...new Set([...REQUIRED_INTENTS, ...(config.intents ?? [])])],
		// DM channels are not cached on a cold start; without the Channel partial
		// discord.js drops messageCreate for uncached DMs, silently losing owner DMs.
		// REQUIRED_PARTIALS carries that Channel partial plus the reaction partials,
		// which uncached reaction events need for the same reason.
		partials: REQUIRED_PARTIALS,
	});
	const typing = new TypingIndicator(discord);
	const status = new WorkingStatus(
		discord,
		console,
		() => discord.user,
		Date.now,
		config.statusReactions,
		config.channels,
	);
	const gateway = new ReconnectingGateway(
		config.gatewaySocket ?? defaultGatewaySocket(),
		discord,
		config,
		typing,
		status,
		join(adapterHome(), "adapters", "discord", "recovery-cursor.json"),
		() => discord.user,
		undefined,
		undefined,
		discordSpeechPorts(config.voice),
		config.gatewayDownAlert ? gatewayDownAlarm(discord, config.gatewayDownAlert) : undefined,
		prepareImages,
	);
	// Transcription makes ingress asynchronous, and two messages in one
	// conversation must not overtake each other while one waits on the network.
	// The gateway serializes turns per origin, but it serializes them in arrival
	// order, so the ordering has to be preserved here, before it hands them over.
	const ingress = new OrderedIngress();
	discord.on(
		"messageCreate",
		createDiscordMessageCreateHandler(gateway, {
			getBotUser: () => discord.user,
			channels: config.channels,
			voice: config.voice,
			prepareImages,
			ingress,
		}),
	);
	// An edit is an update of a message the persona may already have read, not a
	// new message: it goes out as chat.edit and reaches the session as a
	// [MESSAGE POINTER] update. Partial (uncached) messages carry no author or
	// content until fetched; fetching is what makes the edit describable.
	discord.on("messageDelete", (message) => {
		if (message?.id) void gateway.invalidateImageSource(message.id, DELETED_IMAGE_SOURCE_SUMMARY);
	});
	discord.on("messageUpdate", (before, after) => {
		void (async () => {
			const message = after.partial ? await after.fetch().catch(() => undefined) : after;
			if (!message) return;
			const imageEdit =
				selectNativeImageAttachments(message).length > 0 || selectNativeImageAttachments(before).length > 0;
			if (imageEdit) {
				if (typeof message.editedTimestamp === "number" && decideInbound(message, discord.user, config.channels)) {
					console.error(`Discord image edit rejected message=${message.id}; native image edits are unsupported.`);
					void gateway.invalidateImageSource(message.id, "image source message was edited");
				}
				return;
			}
			// Discord's bounded cache can hand the update a partial `before` with no
			// attachments, so an image removal leaves both snapshots image-free even
			// though a durable intent still carries the admitted image source.
			if (await gateway.reconcileImageSourceUpdate(message)) return;
			const edit = describeMessageEdit(message, discord.user, config.channels, before);
			if (!edit) return;
			ingress.run(edit.origin.conversationId, async () => {
				gateway.sendEdit(edit.messageId, edit.origin, edit.text, edit.engagement, edit.receivedAt);
			});
		})();
	});
	// A reaction is engagement metadata, never a turn: it goes out on its own verb.
	discord.on("messageReactionAdd", (reaction, user) => {
		void gateway.sendReaction(reaction, user, "add", discord.user);
	});
	// A REMOVAL means the reactor retracted the signal. It is recorded as its own
	// metadata event rather than erasing the add, because the persona may already
	// have read the add — rewriting history behind it would make its memory of the
	// conversation disagree with what it was told.
	discord.on("messageReactionRemove", (reaction, user) => {
		void gateway.sendReaction(reaction, user, "remove", discord.user);
	});
	// Where dev has it: registered with the other listeners, before login, so an
	// interaction arriving during login/owner-resolution/connect is answered with
	// the gateway-unavailable retryable reply instead of being dropped (finding 2).
	discord.on("interactionCreate", (interaction) => {
		if (interaction.isAutocomplete()) void handleModelAutocomplete(interaction, gateway);
		else if (interaction.isChatInputCommand()) void handleSlashCommand(interaction, gateway);
	});
	discord.once("ready", () => {
		console.log("Discord adapter connected.");
		// Slash-command mapping: /new, /reset and /model are first-class Discord
		// commands that route into the gateway's chat-command verbs for the invoking
		// conversation (typing "/new" as chat text never reaches messageCreate).
		void discord.application?.commands
			.set([...DISCORD_SLASH_COMMANDS])
			.catch((error: unknown) =>
				console.error(
					`Discord slash-command registration failed: ${error instanceof Error ? error.message : String(error)}`,
				),
			);
		void gateway.recoverMissedMessages();
	});
	console.log("Discord adapter starting.");

	await discord.login(config.token);

	// Owner resolution (#862) must complete before the initial gateway hello
	// so that the READY payload includes owners; setAppOwnerIds updates
	// reconnect state only, not an active connection.
	const appOwnerIds = await resolveApplicationOwnerIds(discord.application);
	gateway.setAppOwnerIds(appOwnerIds);

	await gateway.connectInitial();
	console.log(
		appOwnerIds
			? `Discord application owners resolved: ${appOwnerIds.join(", ")}`
			: "Discord application owner lookup resolved nobody; /model stays owner-gated until ownerTarget is set.",
	);

	// Membership-derived owners must stay revocable for the life of the process
	// (#862, finding 3): re-resolve periodically and push changes onto the live
	// gateway connection, not only at the next reconnect.
	const refreshInterval = config.appOwnerRefreshIntervalMs ?? APP_OWNER_REFRESH_INTERVAL_MS;
	const refreshTimer = setInterval(() => {
		void gateway.refreshAppOwnerIds();
	}, refreshInterval);
	refreshTimer.unref?.();
	if (ownedLease !== undefined) gateway.adoptOwnedLease(ownedLease);
	return gateway;
}

/** Discord application-command option types used by the registration below. */
const SUBCOMMAND_OPTION = 1;
const STRING_OPTION = 3;
/**
 * Discord caps an autocomplete response at 25 choices: the
 * APPLICATION_COMMAND_AUTOCOMPLETE_RESULT (type 8) callback's `choices` is
 * "max of 25 choices" (docs.discord.com/developers/interactions/receiving-and-responding).
 * gjc can list hundreds of models, so the typed text narrows them first.
 */
const AUTOCOMPLETE_LIMIT = 25;
/** An application command option choice `name`/`value` string is 1-100 characters; a longer one fails the whole response. */
const AUTOCOMPLETE_CHOICE_MAX_LENGTH = 100;

/**
 * Every slash command the adapter registers. `/model` mirrors the gateway's
 * `/model`, `/model set <choice>` and `/model clear` text commands; the
 * choice autocompletes from the gateway's model catalog so nobody has to
 * remember preset names, but free text is still accepted.
 */
export const DISCORD_SLASH_COMMANDS = [
	{ name: "new", description: "Start a fresh persona session in this conversation" },
	{ name: "reset", description: "Reset this conversation's persona session" },
	{ name: "restart", description: "Restart the gateway process (owner only)" },
	{
		name: "model",
		description: "Show or change the model for this conversation",
		options: [
			{ type: SUBCOMMAND_OPTION, name: "show", description: "Show the effective model and where it comes from" },
			{
				type: SUBCOMMAND_OPTION,
				name: "set",
				description: "Use a gjc preset or model selector for this conversation",
				options: [
					{
						type: STRING_OPTION,
						name: "choice",
						description: "Preset name, provider/model selector, or preset:/model: prefixed name",
						required: true,
						autocomplete: true,
					},
				],
			},
			{ type: SUBCOMMAND_OPTION, name: "clear", description: "Drop this conversation's override" },
		],
	},
] as const satisfies ReadonlyArray<{
	readonly name: string;
	readonly description: string;
	readonly options?: ReadonlyArray<{
		readonly type: number;
		readonly name: string;
		readonly description: string;
		readonly options?: ReadonlyArray<{
			readonly type: number;
			readonly name: string;
			readonly description: string;
			readonly required?: boolean;
			readonly autocomplete?: boolean;
		}>;
	}>;
}>;

/** Duck-typed slice of a Discord autocomplete interaction. */
export interface AutocompleteInteractionLike {
	isAutocomplete?(): boolean;
	readonly commandName?: string;
	readonly user?: { readonly id: string };
	readonly options: { getFocused(): string };
	respond(choices: Array<{ name: string; value: string }>): Promise<unknown>;
}

/**
 * Answers `/model set` autocomplete from the gateway's catalog. The gateway
 * lists choices only to the configured owner (preset names are private), so
 * the invoking user is passed along and anyone else sees no suggestions. Fails
 * soft: an unreachable gateway or unreadable catalog yields an empty list,
 * which Discord shows as "no options" while still accepting a typed choice.
 */
export async function handleModelAutocomplete(
	interaction: AutocompleteInteractionLike,
	gateway: Pick<ReconnectingGateway, "modelChoices">,
	log: Pick<Console, "error"> = console,
): Promise<void> {
	if (!interaction.isAutocomplete?.() || interaction.commandName !== "model") return;
	let choices: readonly string[] = [];
	try {
		if (interaction.user) choices = await gateway.modelChoices(interaction.user.id);
	} catch (error) {
		log.error(`Discord /model autocomplete failed: ${error instanceof Error ? error.message : String(error)}`);
	}
	const needle = interaction.options.getFocused().trim().toLowerCase();
	const matches = choices
		.filter((choice) => choice.length <= AUTOCOMPLETE_CHOICE_MAX_LENGTH && choice.toLowerCase().includes(needle))
		.slice(0, AUTOCOMPLETE_LIMIT)
		.map((choice) => ({ name: choice, value: choice }));
	try {
		await interaction.respond(matches);
	} catch (error) {
		log.error(`Discord /model autocomplete reply failed: ${error instanceof Error ? error.message : String(error)}`);
	}
}

/** Duck-typed slice of a Discord chat-input command interaction. */
export interface SlashInteractionLike {
	isChatInputCommand?(): boolean;
	readonly commandName?: string;
	/** Present for commands with subcommands/options (`/model`). */
	readonly options?: {
		getSubcommand(required?: boolean): string | null;
		getString(name: string, required?: boolean): string | null;
	};
	readonly id: string;
	readonly user?: {
		readonly id: string;
		readonly username?: string;
		readonly globalName?: string | null;
		readonly primaryGuild?: {
			readonly tag?: string | null;
			readonly identityEnabled?: boolean | null;
			readonly identityGuildId?: string | null;
		} | null;
	};
	/** Guild member for the invoking user, when the command ran in a guild. */
	readonly member?: {
		readonly nick?: string | null;
		readonly displayName?: string | null;
		readonly nickname?: string | null;
	} | null;
	readonly channel?: DiscordMessageOriginShape["channel"] | null;
	reply(options: { content: string; ephemeral?: boolean }): Promise<unknown>;
	deferReply(options: { flags: number }): Promise<unknown>;
	editReply(options: { content: string }): Promise<unknown>;
}

/** Same precedence as messages, for a slash command's invoking user. */
export function resolveInteractionDisplayName(
	interaction: Pick<SlashInteractionLike, "user" | "member">,
): string | undefined {
	return resolveDisplayName(interaction.user, interaction.member);
}

export async function handleSlashCommand(
	interaction: SlashInteractionLike,
	gateway: Pick<ReconnectingGateway, "requestInbound" | "gatewayAvailable">,
	log: Pick<Console, "error"> = console,
	/** False when neither `ownerTarget` nor the application lookup resolved an owner (#862). */
	ownerResolved = true,
): Promise<void> {
	if (!interaction.isChatInputCommand?.()) return;
	const command = interaction.commandName;
	if (command !== "new" && command !== "reset" && command !== "model") return;
	if (!interaction.channel || !interaction.user) return;
	// The gateway link can be down (starting up, or mid-reconnect): requestInbound
	// then has no client and the command would look "not authorized" even for the
	// legitimate owner (#862, finding 2). Answer retryably instead of refusing.
	if (!gateway.gatewayAvailable()) {
		await interaction.reply({
			content: "gateway not ready, try again shortly",
			ephemeral: true,
		});
		return;
	}
	// Discord fails an interaction not acknowledged within 3s ("application did
	// not respond") even when the command still applies, so the reply is
	// deferred before the gateway round trip and edited with the outcome.
	let deferredContent: string | undefined;
	try {
		let text = `/${command}`;
		if (command === "model") {
			const subcommand = interaction.options?.getSubcommand(false) ?? "show";
			if (subcommand === "set") {
				const choice = interaction.options?.getString("choice")?.trim() ?? "";
				// An empty choice would reach the gateway as a bare `/model` read and
				// look like an accepted change that did nothing.
				if (!choice) {
					await interaction.reply({ content: "choose a model: `/model set <choice>`", ephemeral: true });
					return;
				}
				text = `/model set ${choice}`;
			} else if (subcommand === "clear") text = "/model clear";
		}
		await interaction.deferReply({ flags: MessageFlags.Ephemeral });
		if (command === "model") {
			deferredContent =
				text === "/model"
					? "The gateway did not confirm the model lookup. Try `/model show` again shortly."
					: "The gateway did not confirm this command. Check `/model show` before retrying.";
		} else {
			deferredContent =
				"The gateway did not confirm the reset. It may already have applied; retrying could reset the session again.";
		}
		const origin = discordMessageOrigin({ author: { id: interaction.user.id }, channel: interaction.channel });
		const interactionServerTag = resolveServerTag(interaction.user);
		const result = await gateway.requestInbound(`slash-${interaction.id}`, origin, text, {
			mentioned: true,
			group: origin.kind !== "dm",
			authorId: interaction.user.id,
			...(resolveInteractionDisplayName(interaction)
				? { authorName: resolveInteractionDisplayName(interaction) as string }
				: {}),
			...(interaction.user.username ? { authorHandle: interaction.user.username } : {}),
			...(interactionServerTag ? { authorServerTag: interactionServerTag } : {}),
		});
		// Honest ack: the gateway declines a command its authorization refuses
		// (non-owner `/model`, non-allowlisted group author) — never claim a change
		// that did not happen. `/model` never resets the session; the gateway posts
		// the resulting selection itself. When no owner is resolvable anywhere
		// (no `ownerTarget` and the application lookup found nothing, #862) the
		// refusal names the fix instead of a dead end.
		if (result === null) {
			deferredContent = "gateway not ready; command not sent, try again shortly";
		} else if (result?.engaged !== undefined) {
			deferredContent = result.engaged
				? command === "model"
					? "🦞 model command accepted"
					: "🦞 session reset"
				: command === "model"
					? ownerResolved
						? "not authorized: /model is owner-only"
						: "not authorized: /model is owner-only (no owner resolved; set ownerTarget)"
					: "not authorized for session commands here";
		}
		await interaction.editReply({ content: deferredContent });
	} catch (error) {
		log.error(`Discord slash command failed: ${error instanceof Error ? error.message : String(error)}`);
		// Retry only the edit, preserving any known verdict even if Discord failed.
		if (deferredContent) await interaction.editReply({ content: deferredContent }).catch(() => undefined);
	}
}

/** Outcome of one recovery send; every failure carries its classification. */
export type RecoveredSendResult =
	| {
			readonly verdict: "acked";
			readonly engaged?: boolean;
			readonly turnId?: string | null;
			readonly duplicate?: boolean;
	  }
	| { readonly verdict: "duplicate" }
	| {
			readonly verdict: "unavailable";
			readonly failure: RecoveryFailureClass;
			readonly summary: string;
			/** True when the gateway link was down before this send was attempted. */
			readonly notSent?: boolean;
	  };

/** Outcome of one image delivery attempt. `unavailable` leaves the intent for retry. */
export type ImageOutcome = "acked" | "skip" | "unavailable";

/**
 * An image intent that has never been acknowledged for this long is dead-lettered.
 * This covers a signed CDN source past its lifetime, but also a deterministic
 * rejection that the classifier cannot prove is per-payload: the alternative is
 * an ingress chain and a recovery watermark wedged forever.
 */
const IMAGE_INTENT_MAX_AGE_MS = 24 * 60 * 60 * 1000;
/** Bounded pre-intent admission attempts before releasing ordered ingress. */
const MAX_IMAGE_ADMISSION_FAILURES = 3;
const DELETED_IMAGE_SOURCE_SUMMARY = "image source message was deleted";
const RESOLVED_TURN: Promise<void> = Promise.resolve();

function isValidChatHistorySnapshot(value: unknown): value is readonly ChatHistoryEntry[] {
	if (!Array.isArray(value) || value.length > RECOVERY_PAGE_LIMIT) return false;
	return value.every((entry) => {
		if (typeof entry !== "object" || entry === null || Array.isArray(entry)) return false;
		const record = entry as Record<string, unknown>;
		if (typeof record.messageId !== "string" || record.messageId.trim() === "") return false;
		if (typeof record.body !== "string") return false;
		if (typeof record.receivedAt !== "string" || !Number.isFinite(Date.parse(record.receivedAt))) return false;
		if (record.authorId !== undefined && typeof record.authorId !== "string") return false;
		if (record.authorName !== undefined && typeof record.authorName !== "string") return false;
		if (record.authorIsBot !== undefined && typeof record.authorIsBot !== "boolean") return false;
		return true;
	});
}

/**
 * Validates the minimum request shape before replay. A request that cannot be
 * dereferenced after the gateway accepted it would retry forever without ever
 * writing its completion tombstone.
 */
function isReplayableImageRequest(request: Readonly<Record<string, unknown>>, messageId: string): boolean {
	try {
		if (request.messageId !== messageId || typeof request.text !== "string") return false;
		const origin = validateOriginRef(request.origin as OriginRef);
		if (origin.platform !== "discord") return false;
		const engagement = request.engagement as Record<string, unknown> | null;
		if (
			engagement === null ||
			typeof engagement !== "object" ||
			typeof engagement.mentioned !== "boolean" ||
			typeof engagement.group !== "boolean" ||
			typeof engagement.authorId !== "string"
		)
			return false;
		if (request.history !== undefined && !isValidChatHistorySnapshot(request.history)) return false;
		const images = request.images;
		return (
			Array.isArray(images) &&
			images.length > 0 &&
			images.every((image) => {
				if (image === null || typeof image !== "object" || Array.isArray(image)) return false;
				const record = image as Record<string, unknown>;
				return (
					record.mimeType === "image/jpeg" &&
					typeof record.data === "string" &&
					record.data.length > 0 &&
					record.data.length <= (96 * 1024 * 4) / 3 &&
					/^[A-Za-z0-9+/]+={0,2}$/.test(record.data)
				);
			})
		);
	} catch {
		return false;
	}
}

function isImageIntentExpired(entry: PendingImage, now = Date.now()): boolean {
	return entry.failureAt !== undefined && now - entry.failureAt >= IMAGE_INTENT_MAX_AGE_MS;
}

/** Order durable intents by the Discord message snowflake, not by journal admission. */
function compareSnowflakeIds(a: string, b: string): number {
	return snowflakeIsAfter(a, b) ? 1 : a === b ? 0 : -1;
}

/** Discord snowflake creation time in epoch milliseconds; 0 for a malformed id. */
function snowflakeTimestamp(messageId: string): number {
	try {
		return Number((BigInt(messageId) >> 22n) + 1_420_070_400_000n);
	} catch {
		return 0;
	}
}

function isImageReplayBeyondDedupe(entry: PendingImage, now = Date.now()): boolean {
	const sourceTime = snowflakeTimestamp(entry.messageId);
	const createdAt = sourceTime > 0 ? sourceTime : entry.createdAt;
	if (createdAt === undefined) return true;
	return now - createdAt >= IMAGE_REPLAY_RETENTION_MS;
}

/** A declined image fence whose context-only continuation has not finalized yet. */
function isDeclinedPendingImage(entry: PendingImage): boolean {
	return (
		entry.completed === true &&
		entry.declined === true &&
		entry.declinedPending === true &&
		entry.adapterDeclined !== true
	);
}

/** A restored declined fence whose queued context repair has not finalized yet. */
function isRestoredDeclinedContextPendingImage(entry: PendingImage): boolean {
	return (
		entry.completed === true &&
		entry.declined === true &&
		entry.restoredContextPending === true &&
		entry.adapterDeclined !== true
	);
}

/** A completed declined fence whose context-only continuation still blocks ingress. */
function isDeclinedContextPendingImage(entry: PendingImage): boolean {
	return isDeclinedPendingImage(entry) || isRestoredDeclinedContextPendingImage(entry);
}

/** Gateway rejects prompt images combined with these control commands as invalid params. */
function isImageControlCommandBody(text: string): boolean {
	return (
		text === "/new" ||
		text === "/reset" ||
		text === "/restart" ||
		text === "/model" ||
		text.startsWith("/model ") ||
		text === "/monitor" ||
		text.startsWith("/monitor ")
	);
}

/**
 * Rendered Discord bodies append attachment descriptor lines after the caption.
 * Control captions must still match when the caption is the first line of such a body.
 */
function isRenderedImageControlCommandBody(text: string): boolean {
	if (isImageControlCommandBody(text)) return true;
	const caption = text.split(/\r?\n/, 1)[0] ?? text;
	return caption !== text && isImageControlCommandBody(caption);
}

/** Internal signal that the active recovery pass must yield before a client-epoch rewind. */
class RecoveryPassUnwind extends Error {
	constructor() {
		super("recovery pass yielded for client reconciliation");
		this.name = "RecoveryPassUnwind";
	}
}

interface ThreadRootBarrier {
	readonly ownerMessageId: string;
	/** Channel that holds the root trigger; recovery revisits configured channels, remembered DMs, and reported roots. */
	readonly channelId?: string;
	readonly aliases: Set<string>;
	readonly promise: Promise<void>;
	readonly resolve: () => void;
	settled: boolean;
}

interface GatewayPendingLegacyRoot {
	readonly channelId: string;
	readonly client: GajaewayClient;
}

interface ThreadDiscoveryHold {
	readonly promise: Promise<void>;
	readonly release: () => void;
}

export class ReconnectingGateway {
	#client: GajaewayClient | undefined;
	#reconnecting = false;
	#reconnectCount = 0;
	#attempt = 0;
	#deliveryOff: (() => void) | undefined;
	#progressOff: (() => void) | undefined;
	readonly #inbound = new RecoveryGate();
	readonly #imageOutbox: ImageOutbox;
	readonly #imageOwners = new Map<string, { promise: Promise<ImageOutcome>; generation: number }>();
	readonly #imageRetries = new Map<string, ReturnType<typeof setTimeout>>();
	readonly #imageRetryAttempts = new Map<string, number>();
	readonly #imageSettled = new Map<string, Set<() => void>>();
	readonly #imageDone = new Set<string>();
	#imageGeneration = 0;
	/** Incremented whenever a newly connected gateway client is installed. */
	#clientEpoch = 0;
	/** Highest client epoch whose database identity reconciliation has settled. */
	#reconciledClientEpoch = 0;
	readonly #clientReconcileWaiters: Array<() => void> = [];
	readonly #imageUnsent = new Set<string>();
	readonly #imageAdmissionFailures = new Map<string, number>();
	readonly #preflightDeclinedIds = new Set<string>();
	readonly #imageTurnOpen = new Set<string>();
	/**
	 * Message ids this process admitted as live image ingress and has not settled yet.
	 * Presence eligibility is process-local: the persisted `live:true` marker survives a
	 * restart and proves only where an intent began, so it cannot grant typing/status to a
	 * replay. A recovery pass that takes over an in-process live intent consults this set.
	 */
	readonly #liveImageIds = new Set<string>();
	/**
	 * Synchronous delete/edit fence for an owner that is still admitting its first
	 * intent or awaiting a declined-context repair. The journal cannot hold the
	 * fence (the row may not exist yet or is already a completed pending row), so it
	 * lives in memory until the terminal or finalized row is durable; it never creates
	 * state for an unrelated non-image message because only an active image owner is fenced.
	 */
	readonly #imageSourceFences = new Map<string, string>();
	readonly #blockedRecoveryChannels = new Set<string>();
	/** Includes image preparation, which must not be repeated for the same inbound id. */
	readonly #pendingPrepared = new Map<string, Promise<RecoveredSendResult>>();
	/** Exactly-once thread create/rename result per inbound id across live and recovery. */
	readonly #threadOrigins = new Map<string, Promise<OriginRef>>();
	readonly unnamedThreads = new UnnamedThreads();
	/** Read-only joined-thread history snapshot attached to the trigger's own chat.send. */
	readonly #joinedThreadHistory: JoinedThreadHistoryCache;
	/** Shared barriers keyed by root message id (and joined thread id); child sends wait for durable root acceptance. */
	readonly #threadRootBarriers = new Map<string, ThreadRootBarrier>();
	/**
	 * Gateway-reported pending legacy roots for the current connection, keyed by
	 * root message id. A retained barrier consults this per-root record until the
	 * root is reconciled or classified, disappears from a complete pending-root
	 * query, or the connection is replaced. Failed/partial queries preserve it.
	 */
	readonly #gatewayPendingLegacyRoots = new Map<string, GatewayPendingLegacyRoot>();
	/** Thread children wait here until this link's pending-root query is answered or the link drops. */
	#threadDiscoveryHold: ThreadDiscoveryHold | undefined;
	/** Barrier waiters woken when the gateway link drops so live children never hang. */
	readonly #linkLossWaiters = new Set<() => void>();
	#cursors: RecoveryCursorState | undefined;
	#cursorLoads: Promise<void> | undefined;
	#loadedKnownDms = false;
	#loadedAcknowledged = false;
	/** Unresolved legacy acknowledgements already reported to the operator in this process. */
	readonly #loggedUnresolvedLegacyAcks = new Set<string>();
	/** Persisted declined fences already checked against gateway evidence in this epoch. */
	readonly #checkedDeclinedEvidence = new Set<string>();
	#cursorFault: string | undefined;
	#cursorSaves: Promise<void> = Promise.resolve();
	#cursorSaveFault = false;
	#recovering = false;
	#activeRecoveryPass: object | undefined;
	#recoveryDone: Promise<void> | undefined;
	#recoveryDoneRelease: (() => void) | undefined;
	readonly #recoveryContext = new AsyncLocalStorage<object>();
	#retryTimer: ReturnType<typeof setTimeout> | undefined;
	#reconnectTimer: ReturnType<typeof setTimeout> | undefined;
	#monitorTimer: ReturnType<typeof setTimeout> | undefined;
	#disposed = false;
	#ownedLease: Lease | undefined;
	#closing: Promise<void> | undefined;
	#outboxDrain: Promise<void> | undefined;
	#retryDelayMs: number | undefined;
	#retryAttempt = 0;
	#retryRequestedDuringPass = false;
	readonly #unreadableRecoveryTargets = new Map<string, number>();
	/** Consecutive passes where a configured parent's thread enumeration was partial. */
	readonly #partialDiscovery = new Map<string, number>();
	/**
	 * Targets that exhausted their unreadable retry budget. They are only probed
	 * again on reconnect, so no scheduled recovery pass will resolve their root
	 * barriers; a readable probe lifts this before any retryable send can fail.
	 */
	readonly #quarantinedRecoveryTargets = new Set<string>();
	/**
	 * Progress of page-bounded recovery past a held message, per conversation. In memory only:
	 * a restart rewalks from the durable cursor, and the gateway dedupes what it already has.
	 */
	readonly #heldRecoveryScans = new Map<string, { readonly cursor: string; readonly resumeFrom: string }>();
	#recoverableIds = new Set<string>();
	/** Channels whose recovery walk completed end to end in the active pass. */
	readonly #recoveryScannedChannels = new Set<string>();
	#appOwnerIds: readonly string[] | undefined;
	/** Set once a gateway connection has been established at least once. */
	#everConnected = false;

	constructor(
		readonly socketPath: string,
		readonly discord: DiscordClientLike,
		readonly config: LoadedDiscordAdapterConfig,
		readonly typing?: TypingPort,
		readonly status?: WorkingStatus,
		readonly recoveryCursorPath: string = defaultRecoveryCursorPath(),
		readonly getBotUser: () => unknown = () => undefined,
		initialClient?: GajaewayClient,
		/** Injectable only so tests do not pay real recovery backoff. */
		readonly sleep: (ms: number) => Promise<void> = (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
		readonly speech?: DiscordSpeechPorts,
		readonly downAlarm?: GatewayDownAlarm,
		readonly prepareImages: typeof prepareDiscordImages = prepareDiscordImages,
		/** Injectable only so tests can interpose a deterministic barrier in the journal, or a byte budget for joined-thread history. */
		historyBytesOrOutbox?: number | ImageOutbox,
		/** Injectable only so tests can hold a cursor write open across a connection replacement. */
		readonly saveCursors: (path: string, state: RecoveryCursorState) => Promise<void> = saveRecoveryCursors,
	) {
		this.#client = initialClient;
		this.#imageOutbox =
			historyBytesOrOutbox instanceof ImageOutbox
				? historyBytesOrOutbox
				: new ImageOutbox(join(dirname(recoveryCursorPath), "image-outbox.json"));
		this.#joinedThreadHistory = new JoinedThreadHistoryCache(
			THREAD_ORIGIN_CACHE_LIMIT,
			typeof historyBytesOrOutbox === "number" ? historyBytesOrOutbox : JOINED_THREAD_HISTORY_CACHE_MAX_BYTES,
		);
		void this.ensureCursors();
	}

	/**
	 * Registers the barrier for a channel message that can open or join a thread.
	 * The thread's id is the Discord starter message id, so replies in that thread
	 * wait here until this root trigger's chat.send is durably accepted.
	 */
	registerThreadRoot(messageId: string, channelId?: string): void {
		if (this.#threadRootBarriers.has(messageId)) return;
		let resolvePromise!: () => void;
		const promise = new Promise<void>((resolve) => {
			resolvePromise = resolve;
		});
		const aliases = new Set<string>([messageId]);
		const barrier: ThreadRootBarrier = {
			ownerMessageId: messageId,
			...(channelId !== undefined ? { channelId } : {}),
			aliases,
			promise,
			settled: false,
			resolve: () => {
				if (barrier.settled) return;
				barrier.settled = true;
				this.#gatewayPendingLegacyRoots.delete(barrier.ownerMessageId);
				for (const alias of barrier.aliases) {
					if (this.#threadRootBarriers.get(alias) === barrier) this.#threadRootBarriers.delete(alias);
				}
				resolvePromise();
			},
		};
		this.#threadRootBarriers.set(messageId, barrier);
		while (this.#threadRootBarriers.size > THREAD_ORIGIN_CACHE_LIMIT) {
			const oldest = this.#threadRootBarriers.keys().next().value as string | undefined;
			if (oldest === undefined) break;
			this.#threadRootBarriers.get(oldest)?.resolve();
		}
	}

	/** Releases a root barrier whose trigger was dropped and will never be accepted. */
	abandonThreadRoot(messageId: string): void {
		this.#threadRootBarriers.get(messageId)?.resolve();
	}

	#clientSupportsPendingLegacyRootDiscovery(client: GajaewayClient | undefined = this.#client): boolean {
		const capabilities = (client as { readonly negotiatedCapabilities?: readonly string[] } | undefined)
			?.negotiatedCapabilities;
		return capabilities?.includes(THREAD_ROOT_RECONCILE_CAPABILITY) === true;
	}

	#beginThreadDiscoveryHold(): ThreadDiscoveryHold {
		const existing = this.#threadDiscoveryHold;
		if (existing) return existing;
		let releasePromise!: () => void;
		const promise = new Promise<void>((resolve) => {
			releasePromise = resolve;
		});
		const hold: ThreadDiscoveryHold = {
			promise,
			release: () => {
				if (this.#threadDiscoveryHold === hold) this.#threadDiscoveryHold = undefined;
				releasePromise();
			},
		};
		this.#threadDiscoveryHold = hold;
		return hold;
	}

	#releaseThreadDiscoveryHold(hold: ThreadDiscoveryHold): void {
		if (this.#threadDiscoveryHold !== hold) return;
		hold.release();
	}

	/**
	 * Registers barriers for discovered pending legacy roots before any root fetch
	 * can await. `byChannel` is always a complete query result; roots previously
	 * reported on this link but absent from it are no longer pending, so their
	 * records and barriers are cleaned up unless a send is in flight.
	 */
	#registerPendingLegacyRoots(byChannel: ReadonlyMap<string, readonly string[]>, client?: GajaewayClient): void {
		const current = client ?? this.#client;
		if (!current || this.#client !== current) return;
		const reported = new Set<string>();
		for (const [channelId, messageIds] of byChannel) {
			for (const messageId of messageIds) {
				reported.add(messageId);
				this.registerThreadRoot(messageId, channelId);
				const barrier = this.#threadRootBarriers.get(messageId);
				if (barrier && !barrier.settled) this.#gatewayPendingLegacyRoots.set(messageId, { channelId, client: current });
			}
		}
		for (const [messageId, record] of [...this.#gatewayPendingLegacyRoots]) {
			if (reported.has(messageId)) continue;
			this.#gatewayPendingLegacyRoots.delete(messageId);
			if (record.client === current) this.#releaseUnreconciledLegacyRootBarrier(messageId, current);
		}
	}

	/** Releases a pending legacy root barrier only once the root was reconciled or classified. */
	#settleLegacyRoot(messageId: string, client?: GajaewayClient): void {
		if (client && this.#client !== client) return;
		this.#gatewayPendingLegacyRoots.delete(messageId);
		const barrier = this.#threadRootBarriers.get(messageId);
		if (barrier?.ownerMessageId === messageId) barrier.resolve();
	}

	#releaseUnreconciledLegacyRootBarrier(messageId: string, client?: GajaewayClient): void {
		if (client && this.#client !== client) return;
		const barrier = this.#threadRootBarriers.get(messageId);
		if (!barrier || barrier.settled || barrier.ownerMessageId !== messageId) return;
		if (this.#pendingPrepared.has(messageId) || this.#inbound.pending(messageId) !== undefined) return;
		barrier.resolve();
	}

	#resetGatewayPendingLegacyRoots(): void {
		const entries = [...this.#gatewayPendingLegacyRoots.keys()];
		this.#gatewayPendingLegacyRoots.clear();
		for (const messageId of entries) this.#releaseUnreconciledLegacyRootBarrier(messageId);
	}

	#notifyLinkLoss(): void {
		this.#resetGatewayPendingLegacyRoots();
		const hold = this.#threadDiscoveryHold;
		if (hold) hold.release();
		const waiters = [...this.#linkLossWaiters];
		this.#linkLossWaiters.clear();
		for (const wake of waiters) wake();
	}

	#subscribeClientDisconnect(client: GajaewayClient, handler: () => void): () => void {
		const subscribe = (client as { readonly onDisconnect?: (callback: (error: Error) => void) => () => void })
			?.onDisconnect;
		if (typeof subscribe !== "function") return () => {};
		try {
			const off = subscribe.call(client, () => handler());
			return typeof off === "function" ? off : () => {};
		} catch {
			return () => {};
		}
	}

	#awaitGate(promise: Promise<void>, client: GajaewayClient | undefined): Promise<"settled" | "link-lost"> {
		if (!client) return Promise.resolve("link-lost");
		return new Promise((resolve) => {
			let done = false;
			let offClient: (() => void) | undefined;
			const finish = (result: "settled" | "link-lost") => {
				if (done) return;
				done = true;
				this.#linkLossWaiters.delete(onLost);
				offClient?.();
				resolve(result);
			};
			const onLost = () => finish("link-lost");
			this.#linkLossWaiters.add(onLost);
			const off = this.#subscribeClientDisconnect(client, onLost);
			if (done) off();
			else offClient = off;
			void promise.then(() => finish("settled"));
		});
	}

	/** Whether a thread child could still overtake a legacy root the gateway has not named. */
	#awaitsThreadDiscovery(origin: OriginRef, messageId: string): boolean {
		return (
			this.#threadDiscoveryHold !== undefined && origin.kind === "thread" && !this.#ownsThreadRootBarrier(messageId)
		);
	}

	/** Gates live thread children until pending-root discovery completes. */
	async #awaitThreadDiscoveryAdmission(origin: OriginRef, messageId: string): Promise<"settled" | "link-lost"> {
		const hold = this.#threadDiscoveryHold;
		if (!hold || !this.#awaitsThreadDiscovery(origin, messageId)) return "settled";
		return await this.#awaitGate(hold.promise, this.#client);
	}

	/** True when the active recovery pass scans this channel as a queue target. */
	#recoveryWillScanParent(conversationId: string): boolean {
		if (this.#quarantinedRecoveryTargets.has(conversationId)) return false;
		if (Object.hasOwn(this.config.channels ?? {}, conversationId)) return true;
		const cursors = this.#cursors;
		if (cursors) {
			if (Object.hasOwn(cursors.knownDms, conversationId)) return true;
			if (cursors.restoredContextDms?.includes(conversationId)) return true;
			if (cursors.restoredContextGuildChannels?.includes(conversationId)) return true;
		}
		for (const record of this.#gatewayPendingLegacyRoots.values()) {
			if (record.channelId === conversationId) return true;
		}
		return this.#recoverableIds.has(conversationId);
	}

	/**
	 * Waits for a thread reply's root barrier (and pending-root discovery) before
	 * engagement is evaluated or a decline is committed. A mention-opened thread's
	 * root may still be awaiting durable chat.send acceptance; judging engagement
	 * first would permanently decline a valid image reply that the accepted root
	 * can no longer promote. Recovery passes never block on a barrier or hold they
	 * must themselves advance: they defer so the root can settle first.
	 */
	private async awaitThreadRootAdmission(
		origin: OriginRef,
		messageId: string,
		requireRecoveredRoot = false,
	): Promise<"settled" | "link-lost" | "deferred"> {
		if (origin.kind !== "thread") return "settled";
		if (this.#ownsThreadRootBarrier(messageId)) return "settled";
		const recovering = this.inActiveRecoveryPass();
		const hold = this.#threadDiscoveryHold;
		if (hold && this.#awaitsThreadDiscovery(origin, messageId)) {
			if (recovering) return "deferred";
			const admission = await this.#awaitGate(hold.promise, this.#client);
			if (admission === "link-lost") return "link-lost";
		}
		const rootBarrier = this.#rootBarrierFor(origin, messageId);
		if (rootBarrier) {
			if (this.#cursors?.acknowledged[rootBarrier.ownerMessageId]?.legacyUnresolved === true) {
				// The unresolved root is skipped, not accepted; never let it hold a child.
				this.skipUnresolvedLegacyAck(rootBarrier.ownerMessageId);
				return "settled";
			}
			if (rootBarrier.settled) return "settled";
			if (recovering) return "deferred";
			return await this.#awaitGate(rootBarrier.promise, this.#client);
		}
		if (requireRecoveredRoot && this.#recovering) {
			// No in-memory barrier does not prove the root was accepted: the active
			// pass may still be about to recover it from the parent channel. Defer
			// until that channel's recovery walk has finished.
			const parentId = origin.parentId;
			if (
				parentId !== undefined &&
				this.#recoveryWillScanParent(parentId) &&
				!this.#recoveryScannedChannels.has(parentId)
			)
				return "deferred";
		}
		return "settled";
	}

	/**
	 * Records a failed root trigger. Retryable failures stay held while a later
	 * recovery pass can still retry them; terminal outcomes and unrecoverable
	 * channels release waiting children.
	 */
	threadRootFailed(messageId: string, failure?: RecoveryFailureClass): void {
		this.#releaseUnrecoverableThreadRoot(messageId, failure);
	}

	/**
	 * True when a later recovery pass will re-visit this conversation. A target
	 * quarantined after its unreadable retry budget is only probed on reconnect,
	 * so no scheduled pass will accept its root while it stays quarantined.
	 */
	#recoveryWillVisit(conversationId: string): boolean {
		if (this.#quarantinedRecoveryTargets.has(conversationId)) return false;
		if (Object.hasOwn(this.config.channels ?? {}, conversationId)) return true;
		return Object.hasOwn(this.#cursors?.knownDms ?? {}, conversationId);
	}

	/**
	 * Per-root form of #recoveryWillVisit: outside configured/known targets, only
	 * the gateway-reported root itself keeps its barrier (not unrelated roots in
	 * the same channel), and only while the current link still reports it.
	 */
	#recoveryWillVisitRoot(messageId: string, conversationId: string): boolean {
		if (this.#quarantinedRecoveryTargets.has(conversationId)) return false;
		if (this.#recoveryWillVisit(conversationId)) return true;
		const discovered = this.#gatewayPendingLegacyRoots.get(messageId);
		return discovered !== undefined && discovered.client === this.#client && discovered.channelId === conversationId;
	}

	/**
	 * A failed root trigger stays held only while a recovery pass can still retry
	 * it. Outside configured recovery targets, in quarantined targets, or on a
	 * terminal-message failure no later pass can resolve the barrier, so release
	 * it rather than stalling the thread's children forever.
	 */
	#releaseUnrecoverableThreadRoot(messageId: string, failure?: RecoveryFailureClass): void {
		const barrier = this.#threadRootBarriers.get(messageId);
		if (!barrier || barrier.settled) return;
		if (
			failure !== "terminal-message" &&
			barrier.channelId !== undefined &&
			this.#recoveryWillVisitRoot(barrier.ownerMessageId, barrier.channelId)
		) {
			// Retaining the barrier promises a later recovery pass will reach the root.
			// Preparation failures have no reconnect trigger, so arm one here; the
			// scheduler dedupes timers and backs off repeated failures.
			this.scheduleRecoveryRetry();
			return;
		}
		barrier.resolve();
	}

	/** True while an unresolved barrier still waits on a target recovery can retry. */
	#hasRetainedRecoverableThreadRoot(): boolean {
		for (const barrier of this.#threadRootBarriers.values()) {
			if (barrier.settled) continue;
			const owner = barrier.ownerMessageId;
			if (this.#pendingPrepared.has(owner) || this.#inbound.pending(owner) !== undefined) continue;
			if (barrier.channelId !== undefined && this.#recoveryWillVisitRoot(owner, barrier.channelId)) return true;
		}
		return false;
	}

	/** Distinct unresolved barriers owned by messages in `channelId`. */
	#threadRootBarriersForChannel(channelId: string): ThreadRootBarrier[] {
		const barriers = new Set<ThreadRootBarrier>();
		for (const barrier of this.#threadRootBarriers.values()) {
			if (barrier.channelId === channelId) barriers.add(barrier);
		}
		return [...barriers];
	}

	/**
	 * Releases barriers that a completed recovery scan proved it will never
	 * retry: the root message was deleted, skipped, or otherwise absent from the
	 * scanned history. A send still in flight is left to its own completion or
	 * failure path so the normal root-before-child ordering is preserved.
	 */
	#releasePassedThreadRoots(barriers: Iterable<ThreadRootBarrier>, client?: GajaewayClient): void {
		if (client && this.#client !== client) return;
		for (const barrier of barriers) {
			if (barrier.settled) continue;
			const owner = barrier.ownerMessageId;
			if (this.#gatewayPendingLegacyRoots.has(owner)) continue;
			if (this.#pendingPrepared.has(owner) || this.#inbound.pending(owner) !== undefined) continue;
			barrier.resolve();
		}
	}

	/**
	 * Releases unresolved root barriers owned by a target that just exhausted
	 * its unreadable retry budget. Quarantine is the terminal result of this
	 * recovery window: the scheduled retry loop stops, so keeping the barrier
	 * would stall live thread replies and everything behind them in
	 * OrderedIngress until a reconnect. A send already in flight keeps its
	 * barrier until it settles; success accepts the root and failure releases it
	 * immediately because #recoveryWillVisit now sees the target quarantined.
	 *
	 * Releasing forfeits root-before-child ordering only for replies that
	 * proceed during quarantine. If a later reconnect makes the target readable
	 * and recovery delivers the root late, the root registers a fresh barrier
	 * for subsequent replies, while replies already acknowledged are skipped by
	 * recovery and chat.send still dedupes every id exactly once.
	 */
	#releaseQuarantinedThreadRoots(channelId: string): void {
		for (const barrier of this.#threadRootBarriersForChannel(channelId)) {
			if (barrier.settled) continue;
			const owner = barrier.ownerMessageId;
			if (this.#pendingPrepared.has(owner) || this.#inbound.pending(owner) !== undefined) continue;
			barrier.resolve();
		}
	}

	/** Diagnostic view of retained joined-thread history snapshots. */
	joinedThreadHistoryUsage(): { readonly entries: number; readonly bytes: number } {
		return { entries: this.#joinedThreadHistory.size, bytes: this.#joinedThreadHistory.bytes };
	}

	#acceptThreadRoot(messageId: string): void {
		const barrier = this.#threadRootBarriers.get(messageId);
		if (barrier && barrier.ownerMessageId === messageId) this.#gatewayPendingLegacyRoots.delete(messageId);
		barrier?.resolve();
	}

	#ownsThreadRootBarrier(messageId: string): boolean {
		const barrier = this.#threadRootBarriers.get(messageId);
		return barrier !== undefined && barrier.ownerMessageId === messageId;
	}

	#isThreadOriginKey(key: string | undefined): boolean {
		if (key === undefined) return false;
		try {
			return parseOriginKey(key).kind === "thread";
		} catch {
			return false;
		}
	}

	/** An accepted legacy root ACK without a confirmed thread origin still needs reconciliation. */
	#imageRootRequiresReconciliation(messageId: string, savedAck: RecoveryAcknowledgedEntry | undefined): boolean {
		if (savedAck === undefined || savedAck.declined === true || savedAck.legacyUnresolved === true) return false;
		if (!this.#ownsThreadRootBarrier(messageId)) return false;
		return savedAck.originKey === undefined || !this.#isThreadOriginKey(savedAck.originKey);
	}

	/**
	 * True when an active parent-root barrier still has to submit this image under a
	 * resolved thread origin instead of completing it at the parent channel. Resolves
	 * the destination through the shared thread lifecycle so a root with no thread
	 * (for example an unengaged or thread-disabled channel) keeps its ACK origin.
	 */
	private async imageRootReconciliationRequired(
		message: DiscordInboundMessage,
		engagement: EngagementContext,
		sourceOrigin: OriginRef,
		unnamed: UnnamedThreads,
		savedAck: RecoveryAcknowledgedEntry | undefined,
	): Promise<boolean> {
		if (!this.#ownsThreadRootBarrier(message.id)) return false;
		if (savedAck !== undefined && !this.#imageRootRequiresReconciliation(message.id, savedAck)) return false;
		let destination: OriginRef;
		try {
			// The result is cached for the send, so it must also adopt a thread whose
			// creation timed out; otherwise the parent channel would be cached instead.
			destination = await this.prepareImageOrigin(
				message,
				engagement,
				sourceOrigin,
				unnamed,
				sourceOrigin.conversationId,
			);
		} catch {
			// Resolution failure leaves reconciliation pending; the normal send path retries it.
			return true;
		}
		if (destination.kind !== "thread") return false;
		return savedAck?.originKey === undefined || savedAck.originKey !== originKey(destination);
	}

	/**
	 * Older gateways dedupe a thread-origin retry globally against a pending parent
	 * row and ACK it without moving the row. A root-barrier send may only rely on
	 * thread reconciliation when the negotiated gateway advertises the capability.
	 * Unit fakes without negotiation metadata are treated as capable.
	 */
	#gatewaySupportsThreadRootReconciliation(client: GajaewayClient | undefined = this.#client): boolean {
		const capabilities = (client as { readonly negotiatedCapabilities?: readonly string[] } | undefined)
			?.negotiatedCapabilities;
		return capabilities === undefined || capabilities.includes(THREAD_ROOT_RECONCILE_CAPABILITY);
	}

	#addThreadRootAlias(threadId: string, ownerMessageId: string): void {
		const barrier = this.#threadRootBarriers.get(ownerMessageId);
		if (!barrier || barrier.settled) return;
		barrier.aliases.add(threadId);
		this.#threadRootBarriers.set(threadId, barrier);
	}

	#rootBarrierFor(origin: OriginRef, messageId: string): ThreadRootBarrier | undefined {
		if (origin.kind !== "thread") return undefined;
		const barrier = this.#threadRootBarriers.get(origin.conversationId);
		return barrier && barrier.ownerMessageId !== messageId ? barrier : undefined;
	}

	/**
	 * The application-owner ids the adapter resolved at Discord login (#862).
	 * Reported on every hello as `adapter.ownerIds`; undefined means the lookup
	 * failed or resolved nobody, which the gateway reads as "no adapter owners".
	 * Refreshed periodically and on every reconnect so a removed Team member is
	 * revoked within one refresh interval, not at adapter restart (#862, finding 3).
	 */
	setAppOwnerIds(ids: readonly string[] | undefined): void {
		this.#appOwnerIds = ids;
	}

	/** True when the application lookup resolved at least one owner (#862). */
	get ownerResolved(): boolean {
		return (this.#appOwnerIds?.length ?? 0) > 0;
	}

	/**
	 * True while a gateway client is connected, so a slash command can be told
	 * "retry shortly" instead of a bogus authorization refusal (#862, finding 2).
	 */
	gatewayAvailable(): boolean {
		return this.#client !== undefined;
	}

	/**
	 * Re-resolve the application's owners and push any change onto the LIVE
	 * gateway connection (#862, finding 3). Resolution failure fails CLOSED:
	 * the owner set clears to undefined, because acting on stale owner evidence
	 * after Discord stopped answering is exactly the grant revocation was meant
	 * to remove. The push is a two-phase commit: apply locally first, then
	 * `gateway.adapterOwners`; a failed push rolls the local set back to
	 * undefined so the gates never run on half-updated authority.
	 */
	async refreshAppOwnerIds(): Promise<void> {
		const resolved = await resolveApplicationOwnerIds(this.discord.application);
		const changed = resolved?.join(",") !== this.#appOwnerIds?.join(",");
		this.#appOwnerIds = resolved;
		if (!changed) return;
		console.log(
			resolved
				? `Discord application owners refreshed: ${resolved.join(", ")}`
				: "Discord application owner refresh resolved nobody; owner gates stay closed (#862).",
		);
		const client = this.#client;
		if (!client) return;
		client.setAppOwnerIds(resolved, "discord");
		try {
			await client.request("gateway.adapterOwners", {
				platform: "discord",
				...(resolved ? { ownerIds: resolved } : {}),
			});
		} catch (error) {
			console.error(
				`Discord adapter-owner push failed: ${error instanceof Error ? error.message : String(error)}; owner set stays cleared until the next refresh or hello.`,
			);
			this.#appOwnerIds = undefined;
			client.setAppOwnerIds(undefined, "discord");
		}
	}

	/** Test seam: the link came back with this client (what connect() does after a successful socket open). */
	adoptClient(client: GajaewayClient): void {
		if (this.#client !== undefined && this.#client !== client) this.#notifyLinkLoss();
		else if (this.#client !== client) this.#resetGatewayPendingLegacyRoots();
		this.#client = client;
		this.#clientEpoch++;
		this.#attempt = 0;
		void this.downAlarm?.up();
		void this.#flushEdits();
		this.scheduleClientReconciliation();
	}

	/** True while a live/recovered image event already owns or awaits this message. */
	imageInFlight(messageId: string): boolean {
		return (
			this.#imageOwners.has(messageId) ||
			this.#imageDone.has(messageId) ||
			this.#imageTurnOpen.has(messageId) ||
			this.#imageSettled.has(messageId)
		);
	}

	/** Owns an image from durable intent through acknowledgement, across live and history. */
	processImage(
		message: DiscordInboundMessage,
		engagement: EngagementContext,
		unnamed: UnnamedThreads = this.unnamedThreads,
		turn: Promise<void> = RESOLVED_TURN,
		recovered = false,
		ordered = false,
		retry = false,
		livePresence = !recovered && !ordered,
	): Promise<ImageOutcome> {
		if (this.#disposed) return Promise.resolve("unavailable");
		const existing = this.#imageOwners.get(message.id)?.promise;
		if (existing) {
			if (!recovered && !ordered) return existing;
			return existing.then((outcome) =>
				outcome === "skip" && this.#imageUnsent.has(message.id) ? "unavailable" : outcome,
			);
		}
		if (this.#imageUnsent.has(message.id) && !recovered && !ordered) return Promise.resolve("skip");
		if (!this.#imageUnsent.has(message.id) && this.#imageDone.has(message.id)) return Promise.resolve("skip");
		if (turn !== RESOLVED_TURN) {
			// A live image may prepare while an earlier message in its conversation
			// still holds the ingress slot; only delivery waits for the turn.
			this.#imageTurnOpen.add(message.id);
			void turn.then(() => this.#imageTurnOpen.delete(message.id));
		}
		// The timer is independent of the batch pass, so it drops `ordered`; it must not
		// rewrite provenance. A history-discovered intent stays recovered (and silent),
		// while only a live owner's retry runs as a live retry.
		const liveRetry = !recovered && !ordered && livePresence;
		return this.ownImage(
			message.id,
			discordMessageOrigin(message).conversationId,
			() => this.processOwnedImage(message, engagement, unnamed, turn, recovered, ordered, retry, livePresence),
			async () => {
				try {
					const pending = await this.#imageOutbox.get(message.id);
					// A scheduled retry inherits the owner's live/recovery context; a recovered
					// intent must not gain presence just because the retry runs in-process.
					if (pending) {
						if (isDeclinedContextPendingImage(pending))
							return this.processImage(message, engagement, unnamed, turn, recovered, false, liveRetry, livePresence);
						return this.retryPendingImage(pending, undefined, false, liveRetry, livePresence);
					}
				} catch {
					// Retry the original intent when the outbox itself is unavailable.
				}
				return this.processImage(message, engagement, unnamed, turn, recovered, false, liveRetry, livePresence);
			},
		);
	}

	/**
	 * Keep later live messages behind an unresolved image while retries run independently.
	 * The owner releases this waiter on acknowledgement, duplicate, terminal rejection or a
	 * dead-lettered retry budget, so a permanently unsendable intent cannot wedge the chain.
	 */
	async waitForImage(message: DiscordInboundMessage, initial: Promise<ImageOutcome>): Promise<void> {
		const wait = this.imageSettlement(message.id);
		try {
			if ((await initial) === "unavailable" && !this.#imageDone.has(message.id)) {
				const current = await this.#imageOutbox.get(message.id).catch(() => undefined);
				// A durably parked intent holds no bytes and has no authorization to wait for,
				// so it must not hold the conversation chain. The outbox row is the authority:
				// it survives a restart, unlike a process-local marker.
				const parked = current?.deferred === true;
				// A pending declined disposition already owns a completed row, but its
				// context repair has not settled yet, so keep the waiter held until the
				// fence is finalized or the retry budget dead-letters it.
				const resolved =
					current?.completed === true && current.declinedPending !== true && current.restoredContextPending !== true;
				if (!parked && !resolved && !(current?.terminal && current.audited)) await wait.promise;
			}
		} finally {
			wait.cancel();
		}
	}

	/**
	 * Hold a live message behind older durable image intents in the same conversation.
	 *
	 * Durable images are replayed by their own consumer, outside the live `OrderedIngress`
	 * chain, so after a restart an older image can still be retrying while a newer text
	 * arrives and reach the gateway first. Wait for every older unresolved image to settle:
	 * acknowledged, parked on its own budget quota, terminally rejected, or past the existing
	 * 24h intent deadline — the same releases a live image's ingress slot observes. A
	 * restored image whose reply destination (`request.origin`) is the conversation this
	 * message belongs to counts even when the image itself landed in a parent channel.
	 * Only older message ids are considered, so a newer image never holds this message, and
	 * the match is scoped to one source channel/conversation, so unrelated conversations
	 * keep flowing.
	 *
	 * This resolves only when the journal proves no older unresolved image remains. An
	 * unreadable journal is NOT proof: the live message is held (never dispatched) and the
	 * read is retried with backoff while recovery is nudged, so a restored image cannot be
	 * overtaken just because the outbox is temporarily unreadable.
	 */
	async awaitImagePredecessors(
		messageId: string,
		channelId: string,
		conversationId: string = channelId,
		origin?: OriginRef,
	): Promise<void> {
		let readAttempt = 0;
		let registered = false;
		for (;;) {
			await this.awaitRestoreReconciliation();
			const generation = this.#imageGeneration;
			const blockers = await this.unresolvedImagePredecessors(messageId, channelId, conversationId);
			// A rewind detected while the journal was read makes that read stale:
			// completed rows it treated as resolved may still become replay intents.
			if (
				this.#restorePending ||
				this.#restoreCheck ||
				generation !== this.#imageGeneration ||
				this.clientReconciliationPending()
			)
				continue;
			if (blockers === undefined) {
				if (!registered && origin) {
					registered = true;
					// If the process dies while the journal is unreadable, recovery must still
					// be able to find this live message. A first-seen DM exists only once the
					// adapter registers it; a configured channel is discovered from config.
					await this.rememberInboundDm(origin);
					await this.cursorsFlushed;
				}
				this.scheduleRecoveryRetry();
				const backoff = Math.min(RECOVERY_RETRY_MAX_MS, RECOVERY_ATTEMPT_BACKOFF_MS * 2 ** Math.min(readAttempt++, 6));
				console.error(
					`Discord ordering could not read the image outbox for channel=${channelId}; holding live message=${messageId} for ${backoff}ms before retrying the read.`,
				);
				await this.sleep(backoff);
				continue;
			}
			if (blockers.length === 0) return;
			// Register before advancing anything: a settlement can land during the retry
			// below, and only a listener installed first observes it.
			const waits = blockers.map((blocker) => this.imageSettlement(blocker.messageId));
			for (const blocker of blockers) {
				if (this.#imageOwners.has(blocker.messageId) || this.#imageRetries.has(blocker.messageId)) continue;
				if (isDeclinedContextPendingImage(blocker)) {
					// A declined fence whose context-only repair did not finalize before a
					// restart, or was queued by a gateway restore, still owns the conversation's
					// ordering: join or start that repair before letting newer ingress open a turn.
					void this.replayDeclinedPendingImage(blocker)
						.then((repaired) => {
							if (!repaired) this.scheduleRecoveryRetry();
						})
						.catch((error: unknown) => {
							console.error(
								`Discord declined image repair failed message=${blocker.messageId}: ${error instanceof Error ? error.message : String(error)}`,
							);
							this.scheduleRecoveryRetry();
						});
					continue;
				}
				// A restored row above the recovery horizon can have no owner and no armed
				// retry. Advancing it here gives the barrier the same retry and 24h clock a
				// live image would already have, instead of waiting on nothing.
				void this.retryPendingImage(blocker).catch((error: unknown) => {
					console.error(
						`Discord image predecessor retry failed message=${blocker.messageId}: ${error instanceof Error ? error.message : String(error)}`,
					);
				});
			}
			// Re-read after registering: a predecessor that settled between the snapshot and
			// this registration is resolved evidence, not a reason to wait.
			const remainingGeneration = this.#imageGeneration;
			const remaining = await this.unresolvedImagePredecessors(messageId, channelId, conversationId);
			if (
				this.#restorePending ||
				this.#restoreCheck ||
				remainingGeneration !== this.#imageGeneration ||
				this.clientReconciliationPending()
			) {
				for (const wait of waits) wait.cancel();
				continue;
			}
			if (remaining === undefined) {
				for (const wait of waits) wait.cancel();
				const backoff = Math.min(RECOVERY_RETRY_MAX_MS, RECOVERY_ATTEMPT_BACKOFF_MS * 2 ** Math.min(readAttempt++, 6));
				console.error(
					`Discord ordering could not re-read the image outbox for channel=${channelId}; holding live message=${messageId} for ${backoff}ms before retrying the read.`,
				);
				await this.sleep(backoff);
				continue;
			}
			const stillBlocking = new Set(remaining.map((entry) => entry.messageId));
			const outstanding = waits.filter((wait) => stillBlocking.has(wait.messageId));
			for (const wait of waits) if (!stillBlocking.has(wait.messageId)) wait.cancel();
			if (outstanding.length === 0) continue;
			await Promise.all(outstanding.map((wait) => wait.promise));
		}
	}

	/** Register a one-shot settlement listener for one image intent. */
	private imageSettlement(messageId: string): {
		readonly messageId: string;
		readonly promise: Promise<void>;
		cancel(): void;
	} {
		let release!: () => void;
		const promise = new Promise<void>((resolve) => {
			release = resolve;
		});
		const listeners = this.#imageSettled.get(messageId) ?? new Set<() => void>();
		listeners.add(release);
		this.#imageSettled.set(messageId, listeners);
		const cancel = () => {
			listeners.delete(release);
			if (listeners.size === 0 && this.#imageSettled.get(messageId) === listeners) this.#imageSettled.delete(messageId);
		};
		return { messageId, promise, cancel };
	}

	/**
	 * Engagement authorization before admitting an image or preparing bytes. A
	 * malformed or unavailable probe never authorizes work; `chat.send` remains the
	 * authoritative final check when an intent is dispatched. A negative probe with
	 * a message id leaves a durable gateway decline receipt before its response.
	 */
	private async preflightImageEngagement(
		origin: OriginRef,
		engagement: EngagementContext,
		messageId?: string,
	): Promise<"engaged" | "declined" | "duplicate" | "unavailable"> {
		const client = this.#client;
		if (!client) return "unavailable";
		try {
			const result = await client.request<{ readonly engaged?: unknown; readonly duplicate?: unknown }>(
				"chat.preflight",
				{
					origin,
					engagement,
					...(messageId ? { messageId } : {}),
				},
			);
			// Accepted inbound or swept evidence outranks the current policy: this id
			// already opened its turn, so it must never be fenced as a declined image.
			if (result?.duplicate === true) return "duplicate";
			if (result?.engaged === true) return "engaged";
			if (result?.engaged === false) return "declined";
			return "unavailable";
		} catch {
			return "unavailable";
		}
	}

	/**
	 * Records a preflight-declined image message in the gateway conversation-context
	 * ledger without preparing or uploading any image bytes. Declined messages are
	 * still context for the next engaged turn, and the context-only chat.send path
	 * can never open a turn, so a policy change during the race cannot produce an
	 * image-less turn. Returns false when the record must be retried.
	 */
	private async recordDeclinedImageContext(
		message: DiscordInboundMessage,
		origin: OriginRef,
		engagement: EngagementContext,
	): Promise<"recorded" | "accepted" | "unavailable"> {
		if (this.#disposed) return "unavailable";
		const body = describeInboundBody(message);
		if (body === "") return "recorded";
		const client = this.#client;
		if (!client) {
			this.scheduleReconnect();
			console.error(
				`Discord image context chat.send deferred message=${message.id} channel=${origin.conversationId}: gateway link unavailable.`,
			);
			return "unavailable";
		}
		const receivedAt =
			typeof message.createdTimestamp === "number" ? new Date(message.createdTimestamp).toISOString() : undefined;
		try {
			const response = await client.request<{ engaged?: boolean; turnId?: string | null; duplicate?: boolean }>(
				"chat.send",
				{
					origin,
					text: body,
					engagement: { ...engagement, contextOnly: true },
					messageId: message.id,
					...(receivedAt ? { receivedAt } : {}),
				},
			);
			return response?.duplicate === true ? "accepted" : "recorded";
		} catch (error) {
			const failure = classifyRecoveryFailure(error);
			const summary = summarizeRecoveryFailure(error);
			console.error(
				`Discord image context chat.send failed message=${message.id} channel=${origin.conversationId}: ${summary}; left for recovery.`,
			);
			this.noteAttempt(message.id, origin.conversationId, failure, summary);
			this.flushCursors();
			// Same link-vs-application distinction as a live text chat.send: a gateway
			// refusal proves the link is up, while transport failures reconnect.
			if (failure !== "terminal-message" && !isGatewayApplicationRejection(error)) this.scheduleReconnect();
			return "unavailable";
		}
	}

	/** Build the durable replay fence for a declined image, optionally before context finalization. */
	private declinedImageFence(
		entry: PendingImage | undefined,
		message: DiscordInboundMessage,
		fallbackOrigin: OriginRef,
		fallbackChannelId: string,
		pending: boolean,
	): PendingImage {
		const declinedOrigin = entry?.origin ?? fallbackOrigin;
		const channelId = entry?.channelId ?? fallbackChannelId;
		const dm = entry?.dm === true || fallbackOrigin.kind === "dm";
		const evidence = entry ?? {
			messageId: message.id,
			channelId,
			sourceIdentity: imageSourceIdentity(message),
			sourceText: typeof message.content === "string" ? message.content : "",
		};
		return {
			messageId: message.id,
			channelId,
			completed: true,
			// Keep an existing fence's completion time: a restored fence repaired
			// after a gateway restore must retain its original replay-horizon age.
			completedAt: entry?.completedAt ?? Date.now(),
			declined: true,
			...(pending ? { declinedPending: true } : {}),
			...(entry?.contextOnly === true ? { contextOnly: true } : {}),
			...(dm ? { ...imageReplayEvidence({ ...evidence, origin: undefined }), dm: true } : { origin: declinedOrigin }),
		};
	}

	#rememberPreflightDeclined(messageId: string): void {
		this.#preflightDeclinedIds.add(messageId);
		if (this.#preflightDeclinedIds.size > 10_000)
			this.#preflightDeclinedIds.delete(this.#preflightDeclinedIds.values().next().value as string);
	}

	/**
	 * Persist the preflight-declined disposition on an admitted unresolved intent
	 * before awaiting or deferring it. Without this, recovery could re-run preflight
	 * after a policy change and promote a previously declined image. If the outbox
	 * write itself fails, the gateway's durable context-only decline receipt is the
	 * equivalent fence and recovery re-evaluates chat.preflight as declined.
	 */
	private async persistDeclinedIntent(
		entry: PendingImage,
		message: DiscordInboundMessage,
		origin: OriginRef,
		engagement: EngagementContext,
	): Promise<PendingImage | "accepted" | undefined> {
		if (entry.completed === true || entry.terminal === true) return undefined;
		if (entry.preflight === "declined") return entry;
		const marked: PendingImage = { ...entry, preflight: "declined" };
		try {
			await this.#imageOutbox.put(marked);
			this.#imageAdmissionFailures.delete(entry.messageId);
			return marked;
		} catch (error) {
			if (error instanceof ImageOutboxClosedError) return undefined;
			// Load the cursor store before recording the context failure so its firstAt
			// attempt clock is durable even while outbox marker writes keep failing.
			await this.ensureCursors();
			const source = await this.resolveDeclinedContextSource(message, entry.channelId ?? origin.conversationId);
			// The marker is not durable, so a deleted source still goes through the caller's
			// bounded retry: only that path starts the 24h clock while writes keep failing.
			if (source.status !== "current") return undefined;
			const recorded = await this.recordDeclinedImageContext(source.message, origin, engagement);
			if (recorded === "accepted") return "accepted";
			if (recorded === "recorded") {
				await this.ensureCursors();
				this.markDeclined(message.id, origin);
				await this.cursorsFlushed;
			}
			return undefined;
		}
	}

	/**
	 * Persist an authoritative declined disposition before publishing context-only
	 * ingestion, then finalize the fence only after the context record succeeds.
	 * Retries and recovery observing the disposition stay context-repair-only, so a
	 * policy change cannot promote a previously context-only image into a turn.
	 */
	private async finishDeclinedImage(
		entry: PendingImage | undefined,
		message: DiscordInboundMessage,
		sourceOrigin: OriginRef,
		engagement: EngagementContext,
		turn: Promise<void>,
		dispositionPersisted: boolean,
	): Promise<ImageOutcome> {
		if (this.#disposed) return "unavailable";
		const channelId = entry?.channelId ?? sourceOrigin.conversationId;
		const admission = await this.awaitThreadRootAdmission(sourceOrigin, message.id, true);
		if (admission === "link-lost") return "unavailable";
		if (admission === "deferred") {
			if (entry && entry.completed !== true && entry.terminal !== true) return await this.deferImageFailure(entry);
			return "unavailable";
		}
		let disposition = entry;
		let persisted = dispositionPersisted && entry?.completed === true;
		try {
			// Persist the minimal declined fence before waiting on ordering turns or
			// cursor flushes. A crash after preflight must still leave a durable
			// context-only recovery target, including for first-seen DMs that Discord
			// cannot enumerate at startup.
			if (!persisted) {
				const pendingFence = this.declinedImageFence(entry, message, sourceOrigin, channelId, true);
				try {
					await this.#imageOutbox.put(pendingFence);
					disposition = pendingFence;
					persisted = true;
				} catch (error) {
					if (!(error instanceof ImageOutboxCapacityError)) throw error;
					// The declined-fence budget is full and existing live fences must not be
					// evicted. Persist the same disposition in the separate completion-evidence
					// budget so recovery still keeps this message context-only across policy changes.
					try {
						const fallback = { ...pendingFence, contextOnly: true };
						await this.#imageOutbox.put(fallback);
						disposition = fallback;
						persisted = true;
						console.warn(
							`Discord declined image fence budget full message=${message.id} channel=${channelId}; persisted context-only disposition instead.`,
						);
					} catch (fallbackError) {
						if (!(fallbackError instanceof ImageOutboxCapacityError)) throw fallbackError;
						// Both local budgets are full. Context-only ingestion still records the
						// gateway's durable decline receipt; if that fails, hold the message retryable.
						console.warn(
							`Discord declined image disposition storage full message=${message.id} channel=${channelId}; retrying context-only ingestion.`,
						);
					}
				}
			}
			await turn;
			if (
				await this.hasUnresolvedImagePredecessor(
					{
						messageId: message.id,
						channelId,
						origin: disposition?.origin ?? sourceOrigin,
					},
					false,
				)
			)
				return "unavailable";
			await this.ensureCursors();
			await this.rememberInboundDm(sourceOrigin);
			await this.cursorsFlushed;
			if (!persisted) {
				const fallbackOrigin = disposition?.origin ?? sourceOrigin;
				const marked = this.markDeclined(message.id, sourceOrigin);
				const durableDecline =
					marked === "expired" || (marked === "recorded" && (await this.hasDurableDeclinedAcknowledgement(message.id)));
				if (!durableDecline) {
					// Both outbox pools are full and the cursor could not durably confirm the
					// declined fence. Keep the retryable intent in storage and backpressure
					// context-only ingestion instead of acknowledging without a durable fence.
					console.warn(
						marked === "bounded"
							? `Discord declined image overflow bound reached message=${message.id} channel=${channelId}; keeping retryable intent for later ingestion.`
							: `Discord declined image durable fence unavailable message=${message.id} channel=${channelId} (${marked}); keeping retryable intent for later ingestion.`,
					);
					const retryEntry = entry ?? disposition;
					if (retryEntry && retryEntry.completed !== true && retryEntry.terminal !== true) {
						const persistedDecline = await this.persistDeclinedIntent(retryEntry, message, sourceOrigin, engagement);
						if (persistedDecline === "accepted")
							return await this.completeAcceptedImage(retryEntry, message, sourceOrigin, channelId);
						return await this.deferImageFailure(persistedDecline ?? retryEntry);
					}
					return "unavailable";
				}
				if (marked === "expired") await this.cursorsFlushed;
				const source = await this.resolveDeclinedContextSource(message, channelId);
				if (source.status === "unavailable" && !(await this.declinedRevalidationExpired(message.id, channelId)))
					return "unavailable";
				if (source.status !== "current") {
					// The source was deleted or could not be revalidated before its deadline;
					// never persist the captured snapshot. Settle local evidence so ingress can move on.
					if (disposition?.completed === true) {
						await this.#imageOutbox.put(this.declinedImageFence(disposition, message, sourceOrigin, channelId, false));
					}
					this.forgetAttempts(message.id);
					this.#preflightDeclinedIds.delete(message.id);
					this.#imageSourceFences.delete(message.id);
					this.#acceptThreadRoot(message.id);
					this.#joinedThreadHistory.delete(message.id);
					this.releaseImageWaiters(message.id);
					if (
						entry !== undefined &&
						entry.completed !== true &&
						entry.terminal !== true &&
						entry.preflight !== undefined
					) {
						try {
							await this.#imageOutbox.remove(message.id);
						} catch {
							console.error(
								`Discord declined image placeholder cleanup failed message=${message.id}; keeping it for retry.`,
							);
						}
					}
					return "skip";
				}
				const recorded = await this.recordDeclinedImageContext(source.message, fallbackOrigin, engagement);
				if (recorded === "accepted") {
					return await this.completeAcceptedImage(entry ?? disposition, source.message, sourceOrigin, channelId);
				}
				if (recorded === "unavailable") {
					const ledger = this.#cursors?.attempts[message.id];
					const failingForMs = ledger?.firstAt === undefined ? 0 : Date.now() - ledger.firstAt;
					if ((ledger?.terminalAttempts ?? 0) >= RECOVERY_MAX_ATTEMPTS || failingForMs >= IMAGE_INTENT_MAX_AGE_MS) {
						const summary = `declined image context refused: ${ledger?.summary ?? "terminal rejection"}`;
						await this.rejectImageAdmission(message.id, channelId, summary);
						return "skip";
					}
					return "unavailable";
				}
				this.forgetAttempts(message.id);
				this.#preflightDeclinedIds.delete(message.id);
				this.#imageSourceFences.delete(message.id);
				this.#acceptThreadRoot(message.id);
				this.#joinedThreadHistory.delete(message.id);
				// The gateway context-only receipt is the durable fence when both local
				// budgets are full. Drop the preflight-only placeholder row so it does not
				// outlive its acknowledged message as an unresolved intent.
				if (
					entry !== undefined &&
					entry.completed !== true &&
					entry.terminal !== true &&
					entry.preflight !== undefined
				) {
					try {
						await this.#imageOutbox.remove(message.id);
					} catch {
						console.error(
							`Discord declined image placeholder cleanup failed message=${message.id}; keeping it for retry.`,
						);
					}
				}
				return "acked";
			}
			if (!disposition) return "unavailable";
			const declinedOrigin = disposition.origin ?? sourceOrigin;
			const source = await this.resolveDeclinedContextSource(message, channelId);
			if (source.status === "unavailable" && !(await this.declinedRevalidationExpired(message.id, channelId)))
				return "unavailable";
			if (source.status !== "current") {
				// Keep the completed declined fence so recovery still dedupes the id, but drop
				// the pending marker without persisting context for the deleted or unrevalidated source.
				await this.#imageOutbox.put(this.declinedImageFence(disposition, message, sourceOrigin, channelId, false));
				this.forgetAttempts(message.id);
				this.#preflightDeclinedIds.delete(message.id);
				this.#imageSourceFences.delete(message.id);
				this.#acceptThreadRoot(message.id);
				this.#joinedThreadHistory.delete(message.id);
				this.releaseImageWaiters(message.id);
				return "skip";
			}
			const recorded = await this.recordDeclinedImageContext(source.message, declinedOrigin, engagement);
			if (recorded === "accepted") {
				return await this.completeAcceptedImage(disposition, source.message, sourceOrigin, channelId);
			}
			if (recorded === "unavailable") {
				// Bounded like any other image send (definitive refusals, then 24 hours);
				// otherwise it would hold later messages and the recovery cursor forever.
				const ledger = this.#cursors?.attempts[message.id];
				const failingForMs = ledger?.firstAt === undefined ? 0 : Date.now() - ledger.firstAt;
				if ((ledger?.terminalAttempts ?? 0) >= RECOVERY_MAX_ATTEMPTS || failingForMs >= IMAGE_INTENT_MAX_AGE_MS) {
					const summary = `declined image context refused: ${ledger?.summary ?? "terminal rejection"}`;
					if (!(await this.abandonDeclinedImageContext(disposition, source.message, sourceOrigin, channelId, summary)))
						return "unavailable";
					return "skip";
				}
				return "unavailable";
			}
			await this.#imageOutbox.put(this.declinedImageFence(disposition, source.message, sourceOrigin, channelId, false));
		} catch (error) {
			if (error instanceof ImageOutboxClosedError) return "unavailable";
			console.error(
				`Discord image preflight-declined handling failed message=${message.id}: ${error instanceof Error ? error.message : String(error)}; retrying without preparing.`,
			);
			if (disposition && !disposition.completed && !disposition.terminal) {
				const marked = await this.persistDeclinedIntent(disposition, message, sourceOrigin, engagement);
				if (marked === "accepted")
					return await this.completeAcceptedImage(disposition, message, sourceOrigin, channelId);
				return this.deferImageFailure(marked ?? disposition);
			}
			return "unavailable";
		}
		this.forgetAttempts(message.id);
		this.#preflightDeclinedIds.delete(message.id);
		this.#imageSourceFences.delete(message.id);
		this.#acceptThreadRoot(message.id);
		this.#joinedThreadHistory.delete(message.id);
		return "acked";
	}

	/**
	 * Revalidate a pending declined-context source immediately before persisting its
	 * body. A delete/edit delivered while ordering or cursor work waited is preserved
	 * in the source fence: a deleted source must not persist the captured snapshot, and
	 * an edited source contributes its current body rather than the stale capture.
	 */
	private async resolveDeclinedContextSource(
		message: DiscordInboundMessage,
		channelId: string,
	): Promise<
		| { readonly status: "current"; readonly message: DiscordInboundMessage }
		| { readonly status: "deleted" }
		| { readonly status: "unavailable" }
	> {
		if (this.#imageSourceFences.get(message.id) === DELETED_IMAGE_SOURCE_SUMMARY) return { status: "deleted" };
		const fetched = await this.fetchImageSource(channelId, message.id, true);
		if (!("message" in fetched)) return fetched.outcome === "gone" ? { status: "deleted" } : { status: "unavailable" };
		if (this.#imageSourceFences.get(message.id) === DELETED_IMAGE_SOURCE_SUMMARY) return { status: "deleted" };
		return { status: "current", message: fetched.message };
	}

	/** Bound repeated source-revalidation failures on a pending declined-context repair. */
	private async declinedRevalidationExpired(messageId: string, channelId: string): Promise<boolean> {
		this.noteAttempt(messageId, channelId, "retryable", "declined image source revalidation unavailable");
		this.flushCursors();
		const ledger = this.#cursors?.attempts[messageId];
		const failingForMs = ledger?.firstAt === undefined ? 0 : Date.now() - ledger.firstAt;
		return (ledger?.terminalAttempts ?? 0) >= RECOVERY_MAX_ATTEMPTS || failingForMs >= IMAGE_INTENT_MAX_AGE_MS;
	}

	/**
	 * Rebuild a declined context row for a non-image message through context-only
	 * ingestion. The gateway receipt written atomically with that row is its durable
	 * never-turn fence, so no bounded image-outbox fence is needed.
	 */
	private async repairDeclinedMessageContext(
		message: DiscordInboundMessage,
		origin: OriginRef,
		engagement: EngagementContext,
	): Promise<RecoveryDelivery> {
		const recorded = await this.recordDeclinedImageContext(message, origin, engagement);
		if (recorded === "recorded") {
			this.forgetAttempts(message.id);
			this.#acceptThreadRoot(message.id);
			this.#joinedThreadHistory.delete(message.id);
			return "acked";
		}
		if (recorded === "accepted") {
			this.markAccepted(message.id, origin);
			await this.cursorsFlushed;
			this.forgetAttempts(message.id);
			this.#acceptThreadRoot(message.id);
			this.#joinedThreadHistory.delete(message.id);
			return "skip";
		}
		const ledger = this.#cursors?.attempts[message.id];
		const failingForMs = ledger?.firstAt === undefined ? 0 : Date.now() - ledger.firstAt;
		if ((ledger?.terminalAttempts ?? 0) >= RECOVERY_MAX_ATTEMPTS || failingForMs >= IMAGE_INTENT_MAX_AGE_MS) {
			const current = this.#cursors;
			const acknowledged = current?.acknowledged[message.id];
			if (current && acknowledged?.declined === true && acknowledged.contextRepair === true) {
				const { contextRepair: _repair, ...declined } = acknowledged;
				console.error(
					`Discord declined context repair refused message=${message.id} channel=${origin.conversationId}: ${ledger?.summary ?? "terminal rejection"}; keeping the declined fence without retrying.`,
				);
				this.persist({ ...current, acknowledged: { ...current.acknowledged, [message.id]: declined } });
			}
			this.forgetAttempts(message.id);
			this.#acceptThreadRoot(message.id);
			this.#joinedThreadHistory.delete(message.id);
			return "skip";
		}
		return "unavailable";
	}

	/**
	 * A context-only send discovered the id was already accepted in the gateway.
	 * Replace any pending declined fence with accepted restore evidence so a later
	 * database restore replays this image instead of keeping it context-only forever.
	 */
	private async completeAcceptedImage(
		entry: PendingImage | undefined,
		message: DiscordInboundMessage,
		sourceOrigin: OriginRef,
		channelId: string,
	): Promise<ImageOutcome> {
		const sourceIdentity = imageSourceIdentity(message);
		const sourceText = typeof message.content === "string" ? message.content : "";
		const base: PendingImage = entry ?? {
			messageId: message.id,
			channelId,
			sourceIdentity,
			sourceText,
		};
		const dm = base.dm === true || sourceOrigin.kind === "dm";
		await this.ensureCursors();
		const durableMatch = await this.hasDurableAcceptedImageSource(message.id, sourceIdentity, sourceText);
		const { sourceIdentity: _baseSourceIdentity, sourceText: _baseSourceText, ...baseWithoutSource } = base;
		const acceptedEntry: PendingImage = {
			...(durableMatch ? { ...base, sourceIdentity, sourceText } : baseWithoutSource),
			origin: base.origin ?? sourceOrigin,
			...(dm ? { dm: true } : {}),
		};
		this.markAccepted(message.id, sourceOrigin, durableMatch ? { sourceIdentity, sourceText } : undefined);
		await this.cursorsFlushed;
		// Accepted evidence wins over any delete/edit fence that raced the preflight;
		// clear owner-scoped admission state so a restored replay starts clean.
		this.#imageSourceFences.delete(message.id);
		this.#preflightDeclinedIds.delete(message.id);
		this.#imageAdmissionFailures.delete(message.id);
		this.#imageUnsent.delete(message.id);
		return await this.completeAcknowledgedImage(acceptedEntry);
	}

	/** Finalize a recovery-repaired declined fence whose context-only repair is now durable. */
	private async finalizeDeclinedImageFence(
		entry: PendingImage,
		message: DiscordInboundMessage,
		fallbackOrigin: OriginRef,
		fallbackChannelId: string,
	): Promise<boolean> {
		if (entry.declinedPending !== true && entry.restoredContextPending !== true) return true;
		try {
			await this.#imageOutbox.put(this.declinedImageFence(entry, message, fallbackOrigin, fallbackChannelId, false));
			this.#imageSourceFences.delete(entry.messageId);
			this.releaseImageWaiters(entry.messageId);
			return true;
		} catch (error) {
			if (error instanceof ImageOutboxClosedError) return false;
			console.error(
				`Discord declined image fence finalization failed message=${entry.messageId}: ${error instanceof Error ? error.message : String(error)}; retrying context repair.`,
			);
			return false;
		}
	}

	/**
	 * Give up context-only repair after its bounded attempts are exhausted, making the
	 * terminal refusal durable so recovery skips the id instead of wedging its cursor.
	 */
	private async abandonDeclinedImageContext(
		entry: PendingImage,
		message: DiscordInboundMessage,
		fallbackOrigin: OriginRef,
		fallbackChannelId: string,
		summary: string,
	): Promise<boolean> {
		try {
			await this.#imageOutbox.put({
				...this.declinedImageFence(entry, message, fallbackOrigin, fallbackChannelId, false),
				adapterDeclined: true,
			});
		} catch (error) {
			console.error(
				`Discord declined image refusal persistence failed message=${entry.messageId}: ${error instanceof Error ? error.message : String(error)}; keeping recovery retryable.`,
			);
			return false;
		}
		await this.rejectImageAdmission(entry.messageId, entry.channelId, summary, true);
		return true;
	}

	private async prepareImageOrigin(
		message: DiscordInboundMessage,
		engagement: EngagementContext,
		origin: OriginRef,
		unnamed: UnnamedThreads,
		channelId: string,
	): Promise<OriginRef> {
		return await this.prepareThreadOrigin(message, engagement, origin, {
			unnamed,
			recoverAmbiguous: async (messageId) => {
				const attached = (message as { thread?: unknown }).thread;
				const existing = isRecoveryThread(attached, channelId)
					? attached
					: await this.discord.channels.fetch(messageId).catch(() => undefined);
				if (!isRecoveryThread(existing, channelId) || existing.id !== messageId) return undefined;
				return {
					platform: "discord",
					kind: "thread",
					conversationId: existing.id,
					parentId: channelId,
					threadVisibility: "public",
				};
			},
		});
	}

	private async processOwnedImage(
		message: DiscordInboundMessage,
		engagement: EngagementContext,
		unnamed: UnnamedThreads,
		turn: Promise<void> = RESOLVED_TURN,
		recovered = false,
		ordered = false,
		retry = false,
		livePresence = !recovered && !ordered,
	): Promise<ImageOutcome> {
		const sourceOrigin = discordMessageOrigin(message);
		const channelId = sourceOrigin.conversationId;
		let entry: PendingImage | undefined;
		let preflight: "engaged" | "declined" | "duplicate" | "unavailable" | undefined;
		let createdEntry = false;
		try {
			entry = await this.#imageOutbox.get(message.id);
			if (!entry) {
				await this.ensureCursors();
				const savedAck = this.#cursors?.acknowledged[message.id];
				if (savedAck?.declined === true) {
					if (savedAck.contextRepair === true)
						return await this.finishDeclinedImage(undefined, message, sourceOrigin, engagement, turn, false);
					this.#acceptThreadRoot(message.id);
					this.#joinedThreadHistory.delete(message.id);
					return "acked";
				}
				// An unresolved legacy ACK is neither accepted nor declined: never
				// promote or complete it as context-only before the disposition resolves.
				if (savedAck?.legacyUnresolved === true) return this.skipUnresolvedLegacyAck(message.id);
				if (savedAck !== undefined) {
					const sourceIdentity = imageSourceIdentity(message);
					const sourceText = typeof message.content === "string" ? message.content : "";
					const durableMatch = await this.hasDurableAcceptedImageSource(message.id, sourceIdentity, sourceText);
					const rootRequiresReconciliation = await this.imageRootReconciliationRequired(
						message,
						engagement,
						sourceOrigin,
						unnamed,
						savedAck,
					);
					if (!durableMatch) {
						// A source-less legacy ACK cannot complete a parent-origin root before its
						// thread move is reconciled: send under the resolved thread origin so the
						// gateway's atomic move and image-equality checks decide the outcome. Outside
						// an active root barrier an ID-only or mismatched ACK cannot prove the currently
						// observed image was accepted, so fence an unknown-payload tombstone instead.
						if (!rootRequiresReconciliation)
							return await this.completeAcceptedImage(undefined, message, sourceOrigin, channelId);
					} else if (savedAck.restoredUnverified !== true && !rootRequiresReconciliation) {
						// A verified accepted ACK with no durable intent is already covered by the
						// gateway's inbound ledger; replaying it would only duplicate the turn.
						this.#acceptThreadRoot(message.id);
						this.#joinedThreadHistory.delete(message.id);
						return "skip";
					}
					// The restored database lost the accepted row, or the root still needs its
					// thread reconciliation; fall through while the ACK remains durable so a
					// matching source sends once and a failure keeps evidence.
				}
				// Register first-seen DMs before awaiting preflight: Discord cannot
				// enumerate an unknown DM on restart, so an interrupted probe must
				// still leave a recovery target.
				await this.rememberInboundDm(sourceOrigin);
				await this.cursorsFlushed;
				entry = {
					messageId: message.id,
					channelId,
					createdAt: Date.now(),
					sourceIdentity: imageSourceIdentity(message),
					sourceText: typeof message.content === "string" ? message.content : "",
					preflight: "pending",
					...(livePresence ? { live: true } : {}),
					...(sourceOrigin.kind === "dm" ? { dm: true } : {}),
				};
				// Persist the minimal retryable intent before awaiting preflight. The
				// durable row keeps the image and its context recoverable if the
				// adapter stops while the engagement probe is pending.
				await this.#imageOutbox.put(entry);
				createdEntry = true;
				// Presence eligibility is captured live-ingress provenance, not whichever
				// `recovered` value a retry path chose to re-enter with.
				if (livePresence) this.rememberLiveImage(entry.messageId);
				this.#imageAdmissionFailures.delete(message.id);
				this.#imageUnsent.delete(message.id);
			}
			if (
				!entry.request &&
				entry.completed !== true &&
				entry.terminal !== true &&
				entry.preflight !== "authorized" &&
				entry.preflight !== "declined"
			) {
				if (this.#preflightDeclinedIds.has(message.id)) {
					preflight = "declined";
				} else {
					// A fresh-thread image reply may arrive while its mention-open root is
					// still awaiting durable acceptance. Preflight before that barrier settles
					// observes no durable root engagement and would permanently decline the
					// image, so wait for the root and re-evaluate against durable engagement.
					const admission = await this.awaitThreadRootAdmission(sourceOrigin, message.id, true);
					if (admission === "link-lost") return "unavailable";
					if (admission === "deferred") return await this.deferImageFailure(entry);
					preflight = await this.preflightImageEngagement(sourceOrigin, engagement, message.id);
				}
				if (preflight === "engaged") {
					entry = { ...entry, preflight: "authorized" };
					await this.#imageOutbox.put(entry, { authorized: true });
				} else if (preflight === "declined") {
					this.#rememberPreflightDeclined(message.id);
					// Persist the authoritative declined marker immediately after preflight
					// returns declined, before any further await or exit, so interruption or
					// restart recovery can never re-evaluate preflight and promote the image.
					const marked = await this.persistDeclinedIntent(entry, message, sourceOrigin, engagement);
					if (marked === "accepted") return await this.completeAcceptedImage(entry, message, sourceOrigin, channelId);
					if (!marked) return await this.deferPreflightDeclineFailure(entry);
					entry = marked;
				} else if (preflight === "unavailable" && entry.preflight !== "retryable") {
					entry = { ...entry, preflight: "retryable" };
					await this.#imageOutbox.put(entry);
				}
			} else if (entry.preflight === "declined" && preflight === undefined) {
				await this.ensureCursors();
				// A durable declined acknowledgement already fences this intent; keep the
				// existing completion path for it instead of publishing context again.
				if (!(await this.hasDurableDeclinedAcknowledgement(entry.messageId))) preflight = "declined";
			}
		} catch (error) {
			if (error instanceof ImageOutboxClosedError) return "unavailable";
			// The outbox is the authoritative intent once admitted, but a first-seen DM
			// must stay discoverable even when admission never succeeds. Register the
			// recovery target independently before the bounded admission refusal.
			if (sourceOrigin.kind === "dm") {
				await this.rememberInboundDm(sourceOrigin);
				await this.cursorsFlushed;
			}
			// Capacity is retried like I/O: scheduleImageRetry runs a recovery pass
			// before the next attempt, giving watermark-safe compaction a chance to
			// reclaim completed evidence. Only a real live waiter is eventually
			// released by the bounded dead letter.
			const attempts = (this.#imageAdmissionFailures.get(message.id) ?? 0) + 1;
			const refusal =
				error instanceof ImageOutboxCapacityError || /admission bound/i.test(String(error))
					? "image outbox admission bound reached"
					: "image outbox unavailable";
			this.#imageAdmissionFailures.set(message.id, attempts);
			if (this.#imageAdmissionFailures.size > 10_000)
				this.#imageAdmissionFailures.delete(this.#imageAdmissionFailures.keys().next().value as string);
			if (attempts < MAX_IMAGE_ADMISSION_FAILURES || recovered || ordered || !this.#imageSettled.has(message.id)) {
				console.error(
					`Discord image outbox admission failed message=${message.id} attempt=${attempts} (${refusal}); retrying without sending.`,
				);
				throw error;
			}
			this.#imageAdmissionFailures.delete(message.id);
			await this.rejectImageAdmission(
				message.id,
				channelId,
				`image outbox unavailable after ${attempts} admission attempts`,
			);
			return "skip";
		}
		if (this.#disposed) return "unavailable";
		if (preflight === "duplicate") {
			// Durable accepted inbound/swept evidence outranks the current decline policy,
			// but ID-only evidence never proves this observed image payload was accepted.
			// completeAcceptedImage keeps replay evidence only when a durable source match exists.
			if (!entry) return "unavailable";
			const ack = this.#cursors?.acknowledged[entry.messageId];
			// An accepted duplicate must not settle an active parent-root barrier before
			// its thread-origin reconciliation reaches the gateway.
			const rootRequiresReconciliation = await this.imageRootReconciliationRequired(
				message,
				engagement,
				sourceOrigin,
				unnamed,
				ack,
			);
			if (!rootRequiresReconciliation) return await this.completeAcceptedImage(entry, message, sourceOrigin, channelId);
		}
		if (preflight === "declined") {
			// Unengaged images are still conversation context, never downloaded bytes or a turn.
			// Persist the authoritative declined disposition before publishing context-only
			// ingestion, and finalize its fence only after the context record succeeds.
			return await this.finishDeclinedImage(entry, message, sourceOrigin, engagement, turn, false);
		}
		if (!entry) return "unavailable";
		this.#imageAdmissionFailures.delete(message.id);
		this.#imageUnsent.delete(message.id);
		// The delete/edit handler may have fenced this owner while its first journal
		// read was still in flight. Apply the fence now that the intent is durable: the
		// terminal row stops every later replay and no bytes have been downloaded yet.
		const admissionFence = this.#imageSourceFences.get(message.id);
		if (admissionFence) {
			// A pending declined fence is already completed evidence whose context repair
			// still owes revalidation; keep its invalidation through to that repair.
			if (!isDeclinedContextPendingImage(entry)) {
				// Final evidence already means no send is possible; never rewrite it into a
				// terminal row merely because the fence's own lookup failed transiently.
				if (entry.completed || entry.terminal) this.#imageSourceFences.delete(message.id);
				else return this.terminateImage(entry, admissionFence);
			}
		}
		// A pending declined disposition is authoritative even if policy now engages or
		// the source was edited: finish its context repair before any image work.
		if (isDeclinedContextPendingImage(entry)) {
			return await this.finishDeclinedImage(entry, message, sourceOrigin, engagement, turn, true);
		}
		const admittedIdentity = entry.sourceIdentity ?? imageSourceIdentity(message);
		const admittedText = entry.sourceText ?? (typeof message.content === "string" ? message.content : "");
		if (
			entry.sourceIdentity !== undefined &&
			(admittedIdentity !== imageSourceIdentity(message) ||
				admittedText !== (typeof message.content === "string" ? message.content : ""))
		)
			return this.terminateImage(entry, "image source changed after the message was edited");
		// Best-effort: the durable outbox already makes this channel discoverable.
		// A failing cursor store must not silence the DM's image while text flows.
		//
		// A restored intent is already a durable replay target and may belong to a DM
		// beyond the bounded known-DM set; registering it here would give it the newest
		// retention slot and evict a genuinely live DM. The row itself keeps the channel
		// discoverable until the replay completes.
		if (!entry?.restored && !createdEntry) {
			await this.rememberInboundDm(sourceOrigin);
			// Give the registration its write before the first send, so an unknown DM is
			// in knownDms when a later restart has to find it. A broken store resolves
			// this chain without throwing; the outbox remains the authoritative intent.
			await this.cursorsFlushed;
		}
		if (entry.completed) {
			this.#acceptThreadRoot(entry.messageId);
			this.#joinedThreadHistory.delete(entry.messageId);
			return "skip";
		}
		if (entry.terminal) {
			if (!entry.audited) await this.recordTerminalImage(entry, "image intent was previously rejected");
			this.#releaseUnrecoverableThreadRoot(entry.messageId, "terminal-message");
			return "skip";
		}
		await this.ensureCursors();
		// The outbox-only deadline here lets an acknowledged-declined completion below send its
		// declined tombstone before expiring via the cursor attempt ledger it owns.
		if (isImageIntentExpired(entry)) return this.terminateImage(entry, "image intent unresolved for 24 hours");
		const savedAck = this.#cursors?.acknowledged[entry.messageId];
		const rootRequiresReconciliation =
			savedAck !== undefined && this.#imageRootRequiresReconciliation(entry.messageId, savedAck);
		if (savedAck !== undefined) {
			if (savedAck.declined === true && savedAck.contextRepair === true)
				return await this.finishDeclinedImage(entry, message, sourceOrigin, engagement, turn, false);
			// An unresolved legacy ACK has no proven disposition: never create an
			// engaged turn or complete its outbox until evidence resolves it.
			if (savedAck.legacyUnresolved === true) return this.skipUnresolvedLegacyAck(entry.messageId);
			if (savedAck.restoredUnverified !== true && !rootRequiresReconciliation)
				return this.completeAcknowledgedImage(entry);
		}
		if (isImageControlCommandBody(admittedText))
			return this.terminateImage(entry, "image input cannot be combined with a control command", true);
		// Live ingress and every independent recovery dispatch are separate owners: none of
		// them carries the batch pass's per-channel cursor, so each asks the journal before
		// preparing bytes or sending. The batch loops keep their own hold to avoid this work.
		if (await this.hasUnresolvedImagePredecessor(entry)) return this.deferImageFailure(entry);
		await turn;
		if (entry.request) {
			if (rootRequiresReconciliation) {
				const requestOrigin =
					(entry.request.origin as OriginRef | undefined) ?? entry.origin ?? discordMessageOrigin(message);
				if (requestOrigin.kind !== "thread") {
					const origin = await this.prepareImageOrigin(message, engagement, requestOrigin, unnamed, channelId);
					if (origin !== entry.origin || origin !== requestOrigin) {
						entry = { ...entry, origin, request: { ...entry.request, origin } };
						await this.#imageOutbox.put(entry);
					}
				}
			}
			return this.sendPendingImage(entry, livePresence);
		}
		if (preflight === "unavailable") return this.deferImageFailure(entry);
		let prepared: { readonly images: PromptImage[] } | undefined;
		let imageSource = message;
		let refreshed = false;
		const sourceIdentity = admittedIdentity;
		for (let attempt = 1; attempt <= RECOVERY_MAX_ATTEMPTS; attempt++) {
			try {
				prepared = await this.prepareImages(imageSource);
				break;
			} catch (error) {
				if (error instanceof DiscordImagePreparationError && error.refreshSource && !refreshed) {
					try {
						const channel = await this.discord.channels.fetch(channelId);
						if (!isRecoverableChannel(channel)) return this.deferImageFailure(entry);
						// The refresh exists to replace expired signed urls; a cache hit would
						// return the same expired urls, so the fetch is forced.
						const fresh: unknown = await (
							channel.messages as unknown as { fetch(options: { message: string; force: boolean }): Promise<unknown> }
						).fetch({ message: message.id, force: true });
						if (!fresh || typeof fresh !== "object" || !("author" in fresh)) return this.deferImageFailure(entry);
						const refreshedMessage = fresh as DiscordInboundMessage;
						// The message was refetched because its signed urls expired. If the author
						// edited it in the meantime, the new attachment is different bytes than the
						// intent was recorded for; replaying it would answer an image the user
						// replaced, and re-preparing forever would wedge the conversation.
						if (imageSourceIdentity(refreshedMessage) !== sourceIdentity || refreshedMessage.content !== admittedText)
							return this.terminateImage(entry, "image source changed after the message was edited");
						imageSource = refreshedMessage;
						refreshed = true;
						attempt--;
						continue;
					} catch {
						return this.deferImageFailure(entry);
					}
				}
				if (error instanceof ImagePreparationBudgetError) {
					// Move backpressure off the work quota when a parked slot is available.
					const parked = { ...entry, deferred: true };
					try {
						await this.#imageOutbox.put(parked);
					} catch (error) {
						// Keep the original admitted slot and ordering until budget recovers.
						if (!(error instanceof ImageOutboxCapacityError)) throw error;
						return this.deferImageFailure(entry);
					}
					// A parked row is a durable retry target, not pending delivery, so the ordered
					// ingress must not stay behind it. Release the waiters here as well: a first
					// park that failed on the journal only becomes visible a retry later.
					this.releaseImageWaiters(entry.messageId);
					return this.deferImageFailure(parked);
				}
				if (error instanceof DiscordImagePreparationError && error.disposition === "terminal") {
					return this.terminateImage(entry, "image input rejected");
				}
				if (attempt < RECOVERY_MAX_ATTEMPTS) await this.sleep(RECOVERY_ATTEMPT_BACKOFF_MS * 2 ** (attempt - 1));
			}
		}
		if (!prepared) return this.deferImageFailure(entry);
		// A refetched message can have been edited since the intent was recorded.
		// Never downgrade a pending image to a text-only message; a source that can
		// never carry the image again is a terminal intent, not a silent wedge.
		if (prepared.images.length === 0) return this.terminateImage(entry, "image attachment no longer present");
		// A delete or edit can invalidate the row while images were preparing. Re-read
		// the authoritative row before persisting a request or creating a destination;
		// the stale local entry must not resurrect a terminally invalidated intent.
		// An unreadable store is never evidence that the intent is still live, so a
		// failed read defers instead of preparing and sending blind.
		let latest: PendingImage | undefined;
		try {
			latest = await this.#imageOutbox.get(message.id);
		} catch {
			return this.deferImageFailure(entry);
		}
		if (latest?.completed) {
			this.#imageSourceFences.delete(message.id);
			return "skip";
		}
		if (latest?.terminal) {
			if (!latest.audited) await this.recordTerminalImage(latest, "image intent was previously rejected");
			else this.#imageSourceFences.delete(message.id);
			return "skip";
		}
		// The invalidation fence must survive a transient terminal-write failure: the
		// row can still be non-terminal here after that failed attempt, and sending it
		// would answer the deleted or edited source.
		const preparedFence = this.#imageSourceFences.get(message.id);
		if (preparedFence) return this.terminateImage(latest ?? entry, preparedFence);
		// Identity from the Discord message id is stable across a restart; every live
		// intent's destination (channel or thread) is persisted with it, so a retry
		// answers where the first attempt already did. The thread lifecycle is shared
		// with live/recovery preparation so one message id creates at most one thread.
		let origin = entry.origin ?? discordMessageOrigin(message);
		if (entry.origin === undefined || (rootRequiresReconciliation && origin.kind !== "thread")) {
			origin = await this.prepareImageOrigin(message, engagement, origin, unnamed, channelId);
			if (origin !== entry.origin) {
				entry = { ...entry, origin };
				await this.#imageOutbox.put(entry);
			}
		}
		const body = withTranscript(
			describeInboundBody(imageSource),
			await transcribeIfVoice(imageSource, this.config.voice),
		);
		const receivedAt =
			typeof message.createdTimestamp === "number" ? new Date(message.createdTimestamp).toISOString() : undefined;
		const baseRequest = {
			origin,
			text: body,
			engagement,
			messageId: message.id,
			...(receivedAt ? { receivedAt } : {}),
			...(firstVoiceMessage(message) ? { voice: true } : {}),
			images: prepared.images,
		};
		// Persist the bounded joined-thread snapshot with the durable request so a
		// restart replay sends the same contextual history the first send carried.
		const joinedHistory = this.#joinedThreadHistory.get(message.id);
		const fittedHistory = boundedJoinedThreadHistory(
			baseRequest as unknown as Omit<ChatSendParams, "history">,
			joinedHistory,
			`Discord chat.send message=${message.id} channel=${origin.conversationId}`,
		);
		const request = fittedHistory?.length ? { ...baseRequest, history: fittedHistory } : baseRequest;
		// Prepared bytes mean the intent left the parked pool: drop the marker so it is
		// charged against the work quota from here on.
		const { deferred: _parked, ...progressed } = entry;
		entry = {
			...progressed,
			request,
			sourceIdentity: admittedIdentity,
			sourceText: admittedText,
			...(origin.kind === "dm" ? { dm: true } : {}),
		};
		await this.#imageOutbox.put(entry);
		// Source diagnosis and preparation may proceed, but an independently
		// recovered intent must not cross the history horizon at send time.
		if ((recovered || retry) && !ordered && this.aheadOfImageHorizon(entry)) {
			// A live retry may proceed only when no blocked history pass is known;
			// recovered/offline intents always wait for the sorted history pass.
			if (!retry || this.#blockedRecoveryChannels.has(entry.channelId)) return this.deferImageFailure(entry);
		}
		const result = await this.sendPendingImage(entry, livePresence);
		return result;
	}

	/** The recovery horizon an independently retried image must not cross. */
	private aheadOfImageHorizon(entry: PendingImage): boolean {
		const cursors = this.#cursors;
		if (!cursors) return false;
		const watermark = cursors.recoveredThrough[entry.channelId] ?? cursors.quarantined[entry.channelId]?.watermark;
		const horizon = watermark ?? snowflakeFromTimestamp(Date.now() - RECOVERY_BOOTSTRAP_LOOKBACK_MS);
		return snowflakeIsAfter(entry.messageId, horizon);
	}

	/** Record that this process admitted the intent from live ingress. */
	private rememberLiveImage(messageId: string): void {
		this.#liveImageIds.add(messageId);
		if (this.#liveImageIds.size > 10_000) this.#liveImageIds.delete(this.#liveImageIds.values().next().value as string);
	}

	/**
	 * True when an older, still deliverable intent in the same conversation has not settled.
	 * The batch pass holds its rows with a per-channel cursor, but a live dispatch, a
	 * scheduled retry, and a direct journal replay are independent owners with no such
	 * cursor, so each asks this before preparing or sending. "Conversation" is the intent's
	 * own resolved destination when it has one: a live image can land in a parent channel
	 * while its turn targets a thread, and a cross-source predecessor targeting that same
	 * thread must still hold every retry and deferral. Parked (budget-backoff) rows are not
	 * deliverable work and keep the documented exception; completed and terminal rows are
	 * resolved evidence and never block unless their context-only continuation is pending.
	 * An unreadable journal cannot prove ordering, so it holds the intent retryable instead
	 * of sending out of order. Recovery-driven context repair passes
	 * `includeRestoredContextRepair = false` so it does not wait on other restored fences.
	 */
	private async hasUnresolvedImagePredecessor(
		entry: PendingImage,
		includeRestoredContextRepair = true,
	): Promise<boolean> {
		for (;;) {
			// A pending restore can still turn an older completed row into a replay
			// intent. Do not let this owner prepare or send past it.
			await this.awaitRestoreReconciliation();
			const generation = this.#imageGeneration;
			const predecessors = await this.unresolvedImagePredecessors(
				entry.messageId,
				entry.channelId,
				this.imageDestinationConversation(entry) ?? entry.channelId,
				includeRestoredContextRepair,
			);
			// A rewind detected while the journal was read makes that read stale:
			// completed rows it treated as resolved may still become replay intents.
			if (
				this.#restorePending ||
				this.#restoreCheck ||
				generation !== this.#imageGeneration ||
				this.clientReconciliationPending()
			)
				continue;
			// An unreadable journal cannot prove ordering, so it holds the intent retryable.
			return predecessors === undefined || predecessors.length > 0;
		}
	}

	/**
	 * Older durable intents in one conversation that still owe delivery, or undefined when
	 * the journal cannot be read. Terminal rows are resolved evidence and a parked row is not
	 * deliverable work: both keep the documented release exceptions. A completed declined
	 * fence whose context-only continuation is still pending (`declinedPending`) or whose
	 * restored context repair is queued (`restoredContextPending`) remains a blocker across
	 * restart until its repair finalizes or reaches a terminal refusal. Any unresolved row
	 * past the 24h intent deadline is expired evidence and stops blocking even if its terminal
	 * fence could not be persisted, so failures cannot hold later ingress indefinitely.
	 *
	 * `conversationId` widens the match to a restored image whose reply destination is that
	 * conversation: a live image can live in a parent channel while its gateway turn targets
	 * a thread, and text posted in that thread must still be held behind it. Every current
	 * caller passes the intent's own resolved destination (falling back to its source
	 * channel), so deferrals and retries cannot bypass a cross-source predecessor.
	 */
	private async unresolvedImagePredecessors(
		messageId: string,
		channelId: string,
		conversationId?: string,
		includeRestoredContextRepair = true,
	): Promise<PendingImage[] | undefined> {
		await this.ensureCursors();
		let pending: readonly PendingImage[];
		try {
			pending = await this.#imageOutbox.load();
		} catch {
			return undefined;
		}
		return pending.filter(
			(candidate) =>
				candidate.messageId !== messageId &&
				candidate.terminal !== true &&
				!this.imageIntentExpired(candidate) &&
				(!candidate.completed ||
					isDeclinedPendingImage(candidate) ||
					(includeRestoredContextRepair && isRestoredDeclinedContextPendingImage(candidate))) &&
				// An unresolved legacy ACK is not deliverable work: it must never hold newer
				// messages in the conversation behind it while its disposition is unknown.
				this.#cursors?.acknowledged[candidate.messageId]?.legacyUnresolved !== true &&
				candidate.deferred !== true &&
				// A live owner whose ingress turn is still held has its turn-opening
				// callback queued in OrderedIngress. Waiting on it from another ingress
				// task can cycle (H waits for L while L's callback is queued behind H);
				// live messages are serialized by ingress arrival order instead.
				!this.#imageTurnOpen.has(candidate.messageId) &&
				(candidate.channelId === channelId ||
					(conversationId !== undefined && this.imageMayTarget(candidate, conversationId))) &&
				snowflakeIsAfter(messageId, candidate.messageId),
		);
	}

	private imageMayTarget(entry: PendingImage, conversationId: string): boolean {
		const destination = this.imageDestinationConversation(entry);
		if (destination !== undefined) return destination === conversationId;
		// Discord threads created from a message share its snowflake. A crash
		// between creation and persisting the origin leaves that thread a possible
		// destination until adoption or a durable fallback to the parent. History-owned
		// intents carry no `live` flag, so the requestless message id is the durable
		// possible-destination evidence for both live and recovered starters.
		return !entry.dm && !entry.request && entry.messageId === conversationId;
	}

	/** The conversation a durable image intent's acknowledged turn belongs to. */
	private imageDestinationConversation(entry: PendingImage): string | undefined {
		const origin = entry.origin;
		if (origin && typeof origin.conversationId === "string" && origin.conversationId !== "")
			return origin.conversationId;
		const requestOrigin = entry.request?.origin as { conversationId?: unknown } | undefined;
		return typeof requestOrigin?.conversationId === "string" && requestOrigin.conversationId !== ""
			? requestOrigin.conversationId
			: undefined;
	}

	/**
	 * True when an unresolved intent passed its 24h deadline. Either clock (outbox
	 * failureAt or the durable cursor attempt firstAt) can expire it; the earliest
	 * observed failure bounds how long retries can hold later ingress.
	 */
	private imageIntentExpired(entry: PendingImage, now = Date.now()): boolean {
		if (isImageIntentExpired(entry, now)) return true;
		const firstAt = this.#cursors?.attempts[entry.messageId]?.firstAt;
		return firstAt !== undefined && now - firstAt >= IMAGE_INTENT_MAX_AGE_MS;
	}

	/** Record a transient failure and enforce the 24h intent deadline on every retry. */
	private async deferImageFailure(entry: PendingImage): Promise<ImageOutcome> {
		await this.ensureCursors();
		const failed = await this.noteImageFailure(entry);
		if (this.imageIntentExpired(failed)) return this.terminateImage(failed, "image intent unresolved for 24 hours");
		return "unavailable";
	}

	/**
	 * A preflight-declined intent whose marker write and context-only fallback both
	 * failed still owes a bounded retry. Persist the failure deadline when the outbox
	 * accepts it, but always consult the durable cursor attempt clock so retries cannot
	 * hold later ingress past the 24h deadline while those writes keep failing.
	 */
	private async deferPreflightDeclineFailure(entry: PendingImage): Promise<ImageOutcome> {
		await this.ensureCursors();
		let failed = entry;
		try {
			failed = await this.noteImageFailure(entry);
		} catch {
			// Outbox writes keep failing; the durable cursor attempt clock still bounds retries.
		}
		if (failed.failureAt === undefined && this.#cursors?.attempts[entry.messageId]?.firstAt === undefined) {
			this.noteAttempt(entry.messageId, entry.channelId, "write-path-unknown", "declined image fallback failed");
			this.flushCursors();
			await this.cursorsFlushed;
		}
		if (!this.imageIntentExpired(failed)) return "unavailable";
		try {
			await this.terminateImage(failed, "image intent unresolved for 24 hours");
		} catch (error) {
			if (error instanceof ImageOutboxClosedError) return "unavailable";
			console.error(
				`Discord image intent expiry persistence failed message=${entry.messageId} channel=${entry.channelId}: ${error instanceof Error ? error.message : String(error)}; releasing ingress past the 24-hour deadline.`,
			);
			this.#imageDone.add(entry.messageId);
			if (this.#imageDone.size > 10_000) this.#imageDone.delete(this.#imageDone.values().next().value as string);
			this.#imageSourceFences.delete(entry.messageId);
			this.cleanupImageState(entry.messageId);
			this.#releaseUnrecoverableThreadRoot(entry.messageId, "terminal-message");
		}
		return "skip";
	}

	/** Persist the first unresolved failure so a restart cannot reset the 24h clock. */
	private async noteImageFailure(entry: PendingImage): Promise<PendingImage> {
		if (entry.failureAt !== undefined) return entry;
		const next = { ...entry, failureAt: Date.now() };
		await this.#imageOutbox.put(next);
		return next;
	}

	private async terminateImage(entry: PendingImage, summary: string, beforeAuthorization = false): Promise<"skip"> {
		await this.recordTerminalImage(entry, summary, beforeAuthorization);
		this.#imageDone.add(entry.messageId);
		if (this.#imageDone.size > 10_000) this.#imageDone.delete(this.#imageDone.values().next().value as string);
		this.cleanupImageState(entry.messageId);
		return "skip";
	}

	/**
	 * Releases a message refused by admission before any intent existed. There is
	 * no row to make terminal, so the dead letter is the durable diagnosis and the
	 * waiter must be released here; otherwise the ordered ingress chain holds every
	 * later message in the conversation forever.
	 */
	private async rejectImageAdmission(
		messageId: string,
		channelId: string,
		summary: string,
		fencePersisted = false,
	): Promise<void> {
		await this.ensureCursors();
		if (this.#cursors) {
			this.deadLetter({
				messageId,
				conversationId: channelId,
				classification: "terminal-message",
				attempts: this.#cursors.attempts[messageId]?.attempts ?? 1,
				at: new Date().toISOString(),
				summary: `${summary}; ${fencePersisted ? "declined fence persisted" : "no intent was persisted"}`,
			});
			this.forgetAttempts(messageId);
			await this.cursorsFlushed;
		}
		this.#imageDone.add(messageId);
		if (this.#imageDone.size > 10_000) this.#imageDone.delete(this.#imageDone.values().next().value as string);
		this.#imageUnsent.add(messageId);
		if (this.#imageUnsent.size > 10_000) this.#imageUnsent.delete(this.#imageUnsent.values().next().value as string);
		this.cleanupImageState(messageId);
		this.#releaseUnrecoverableThreadRoot(messageId, "terminal-message");
		console.error(
			`Discord image rejected message=${messageId} channel=${channelId}: ${summary}; dead-lettered ${fencePersisted ? "with a durable declined fence" : "without persistence"} so ingress is released.`,
		);
	}

	/**
	 * Durably records a rejected image intent, then releases its waiters. The
	 * dead-letter write is best-effort: the terminal outbox state is what stops the
	 * resend, so an unusable cursor store must not pin the conversation forever.
	 *
	 * A refusal decided before any chat.send is different evidence: the gateway
	 * never authorized the message and never charged a turn, so it is kept as a
	 * reclaimable declined fence instead of terminal quota. Otherwise a member who
	 * can post but not engage the bot could exhaust a channel's terminal budget
	 * with command captions and keep authorized images out.
	 */
	private async recordTerminalImage(entry: PendingImage, summary: string, beforeAuthorization = false): Promise<void> {
		await this.ensureCursors();
		const attempts = this.#cursors?.attempts[entry.messageId]?.attempts ?? 1;
		if (this.#cursors) {
			this.deadLetter({
				messageId: entry.messageId,
				conversationId: entry.channelId,
				classification: "terminal-message",
				attempts,
				at: new Date().toISOString(),
				summary,
			});
			await this.cursorsFlushed;
			if (this.#cursorSaveFault)
				console.error(
					`Discord image dead-letter for message ${entry.messageId} could not be persisted; keeping the terminal outbox state.`,
				);
		}
		await this.putImageCompletion(entry, {
			messageId: entry.messageId,
			channelId: entry.channelId,
			...(beforeAuthorization
				? { completed: true, completedAt: Date.now(), declined: true, adapterDeclined: true }
				: { terminal: true, audited: this.#cursors !== undefined && !this.#cursorSaveFault }),
			...(entry.dm ? { dm: true } : {}),
		});
		// Keep the cursor attempt clock until the terminal row is durable: a failed
		// tombstone write must not reset the 24h deadline on the next retry.
		if (this.#cursors) {
			this.forgetAttempts(entry.messageId);
			await this.cursorsFlushed;
		}
		// The durable row is now the fence, so the in-memory one has done its job.
		// A failed write above leaves it set for the next owner/retry attempt.
		this.#imageSourceFences.delete(entry.messageId);
		this.#releaseUnrecoverableThreadRoot(entry.messageId, "terminal-message");
		console.error(
			beforeAuthorization
				? `Discord image intent rejected before authorization message=${entry.messageId} channel=${entry.channelId} (${summary}); dead-lettered without chat.send or terminal quota.`
				: `Discord image intent rejected message=${entry.messageId} channel=${entry.channelId} (${summary}); dead-lettered without chat.send.`,
		);
	}

	/** Replay durable intents in per-conversation order before any history gate. */
	private async replayDurableImages(pending: readonly PendingImage[] | undefined): Promise<void> {
		const cursors = this.#cursors;
		const conversations = new Map<string, PendingImage[]>();
		for (const entry of pending ?? []) {
			if (entry.completed) continue;
			const rows = conversations.get(entry.channelId);
			if (rows) rows.push(entry);
			else conversations.set(entry.channelId, [entry]);
		}
		for (const rows of conversations.values()) {
			// Journal insertion order records admission, not Discord order. Sort by the
			// message snowflake so an older requestless intent is replayed before a newer
			// request, matching the sorted history drain that follows.
			rows.sort((a, b) => compareSnowflakeIds(a.messageId, b.messageId));
			for (const entry of rows) {
				if (entry.completed) continue;
				if (entry.terminal) {
					if (!entry.audited) await this.retryPendingImage(entry);
					continue;
				}
				// With a known horizon, an intent above it belongs to the upcoming history
				// window. Sending it here would place it before older missed text; the
				// sorted history pass delivers both. Without a horizon there is nothing to
				// merge against, so replay directly. Requestless rows take the same path:
				// a restart between admission and request persistence must not be skipped
				// while a newer intent overtakes it.
				const watermark =
					cursors?.recoveredThrough[entry.channelId] ?? cursors?.quarantined[entry.channelId]?.watermark;
				const horizon = watermark ?? snowflakeFromTimestamp(Date.now() - RECOVERY_BOOTSTRAP_LOOKBACK_MS);
				if (snowflakeIsAfter(entry.messageId, horizon)) continue;
				const outcome = await this.retryPendingImage(entry);
				if (outcome !== "unavailable") continue;
				// The first unavailable predecessor holds newer sends in THIS conversation;
				// other conversations still replay independently. A budget-parked row is not
				// deliverable work, so it keeps the documented exception and does not hold the
				// chain; completed and audited-terminal rows are already resolved evidence.
				const latest = await this.#imageOutbox.get(entry.messageId).catch(() => undefined);
				if (latest?.deferred === true) continue;
				if (latest?.completed || (latest?.terminal && latest.audited)) continue;
				break;
			}
		}
	}

	/**
	 * Re-reads the source for persisted pending declined dispositions (including
	 * unconfigured guild channels) and retries context-only ingestion before
	 * settling the fence. Runs after history recovery so a configured channel's
	 * history pass is not duplicated with an immediate context send.
	 */
	private async replayDeclinedPendingImages(passClient?: GajaewayClient): Promise<boolean> {
		let pending: readonly PendingImage[];
		try {
			pending = await this.#imageOutbox.load();
		} catch {
			return true;
		}
		let incomplete = false;
		const rows = pending
			.filter((entry) => isDeclinedContextPendingImage(entry))
			.sort((a, b) => compareSnowflakeIds(a.messageId, b.messageId));
		const finalizedRestored = new Set<string>();
		for (const entry of rows) {
			if (passClient !== undefined && this.#client !== passClient) {
				incomplete = true;
				break;
			}
			if (
				this.#imageOwners.has(entry.messageId) ||
				this.#imageTurnOpen.has(entry.messageId) ||
				this.#imageRetries.has(entry.messageId)
			) {
				incomplete = true;
				continue;
			}
			let latest: PendingImage | undefined;
			try {
				latest = await this.#imageOutbox.get(entry.messageId);
			} catch {
				incomplete = true;
				continue;
			}
			if (latest === undefined || !isDeclinedContextPendingImage(latest)) continue;
			if (!(await this.replayDeclinedPendingImage(latest, passClient, finalizedRestored))) incomplete = true;
		}
		if (finalizedRestored.size > 0) {
			try {
				await this.#imageOutbox.finalizeDeclinedPending(finalizedRestored);
				for (const messageId of finalizedRestored) this.resolveDeclinedPendingFence(messageId);
			} catch {
				incomplete = true;
			}
		}
		return incomplete;
	}

	private async replayDeclinedPendingImage(
		entry: PendingImage,
		passClient?: GajaewayClient,
		finalizedRestored?: Set<string>,
	): Promise<boolean> {
		const current = () => !this.#disposed && (passClient === undefined || this.#client === passClient);
		let fetched: unknown;
		try {
			fetched = await this.discord.channels.fetch(entry.channelId);
		} catch (error) {
			if (isPermanentDiscordUnreadable(error)) {
				return await this.settleUnreadableDeclinedPending(
					entry,
					error instanceof Error ? error.message : String(error),
					finalizedRestored,
				);
			}
			console.error(
				`Discord declined context recovery could not fetch channel ${entry.channelId} for message=${entry.messageId}: ${error instanceof Error ? error.message : String(error)}; retrying.`,
			);
			return false;
		}
		if (!current()) return false;
		if (!isRecoverableChannel(fetched)) {
			return await this.settleUnreadableDeclinedPending(
				entry,
				"deleted, no access, or not a text channel",
				finalizedRestored,
			);
		}
		let message: DiscordInboundMessage | undefined;
		try {
			message = await fetchRecoveryMessageById(fetched, entry.messageId);
		} catch (error) {
			if (isPermanentDiscordUnreadable(error)) {
				return await this.settleUnreadableDeclinedPending(
					entry,
					error instanceof Error ? error.message : String(error),
					finalizedRestored,
				);
			}
			console.error(
				`Discord declined context recovery could not fetch message=${entry.messageId} channel=${entry.channelId}: ${error instanceof Error ? error.message : String(error)}; retrying.`,
			);
			return false;
		}
		if (!current()) return false;
		// A source that no longer exists can never rebuild context; settle the fence so
		// it does not wedge recovery. The final declined row still dedupes a replay.
		if (!message) {
			return await this.finalizeDeclinedPendingFence(entry, finalizedRestored);
		}
		const engagement = decideInbound(message, this.getBotUser(), this.config.channels);
		if (!engagement) return await this.finalizeDeclinedPendingFence(entry, finalizedRestored);
		const outcome = await this.processImage(
			message,
			engagement,
			this.unnamedThreads,
			RESOLVED_TURN,
			true,
			false,
			false,
			false,
		);
		return outcome !== "unavailable";
	}

	/** Settle a pending fence whose channel became permanently unreadable after quarantine. */
	private async settleUnreadableDeclinedPending(
		entry: PendingImage,
		reason: string,
		finalizedRestored?: Set<string>,
	): Promise<boolean> {
		if (this.noteUnreadableRecoveryTarget(entry.channelId, reason)) return false;
		return await this.finalizeDeclinedPendingFence(entry, finalizedRestored);
	}

	private resolveDeclinedPendingFence(messageId: string): void {
		this.forgetAttempts(messageId);
		this.#imageSourceFences.delete(messageId);
		this.#acceptThreadRoot(messageId);
		this.#joinedThreadHistory.delete(messageId);
		this.releaseImageWaiters(messageId);
	}

	private async finalizeDeclinedPendingFence(entry: PendingImage, finalizedRestored?: Set<string>): Promise<boolean> {
		if (entry.declinedPending !== true && entry.restoredContextPending !== true) return true;
		if (finalizedRestored !== undefined && entry.restoredContextPending === true) {
			finalizedRestored.add(entry.messageId);
			return true;
		}
		try {
			const { declinedPending: _pending, restoredContextPending: _restoredPending, ...finalized } = entry;
			await this.#imageOutbox.put(finalized);
			this.resolveDeclinedPendingFence(entry.messageId);
			return true;
		} catch (error) {
			console.error(
				`Discord declined context fence finalization failed message=${entry.messageId}: ${error instanceof Error ? error.message : String(error)}; retrying.`,
			);
			return false;
		}
	}

	/** Drop terminal rows only after the recovery watermark has passed them. */
	private async compactTerminalImages(): Promise<void> {
		const cursors = this.#cursors;
		if (!cursors || this.#disposed) return;
		try {
			await this.#imageOutbox.compact((entry) => {
				if (!entry.completed && !entry.terminal) return true;
				// Read the live cursors per entry: a database-identity rewind may land while
				// compaction is running, and comparing against the pre-rewind watermark would
				// drop evidence the lowered floor still needs.
				const live = this.#cursors ?? cursors;
				const watermark = live.recoveredThrough[entry.channelId] ?? live.quarantined[entry.channelId]?.watermark;
				if (watermark === undefined || snowflakeIsAfter(entry.messageId, watermark)) return true;
				// Keep a short post-watermark grace so an in-flight settlement still
				// observes the evidence before it is compacted below the watermark.
				const age = Date.now() - (entry.completedAt ?? 0);
				if (entry.completed) return age < IMAGE_REPLAY_RETENTION_MS;
				// Restore reconciliation rewinds history by the full replay horizon. A terminal
				// row compacted inside that window would be rediscovered as a fresh send — an
				// edited message still carries its new image — so hold the evidence just as long
				// as a completion tombstone.
				const timestamp = Number((BigInt(entry.messageId) >> 22n) + 1_420_070_400_000n);
				return Date.now() - timestamp < IMAGE_REPLAY_RETENTION_MS;
			});
		} catch (error) {
			if (error instanceof ImageOutboxClosedError) return;
			console.error("Discord image outbox terminal compaction failed; retaining rejected-image rows.");
		}
	}

	/**
	 * Completed rows whose source message is past the replay horizon protect
	 * nothing: a restore rewinds every watermark only to that floor and history
	 * never reads older, so the row can never suppress a replayed send. Keeping
	 * it only spends the global completion quota. This is the routine reclamation
	 * for rows watermark compaction cannot reach, and it deliberately covers DMs:
	 * a DM ages out of the bounded known-DM set with no watermark at all, so
	 * excluding it would let completed DMs fill the quota until an operator
	 * intervened. Message age alone proves unreachability, so this does not wait
	 * for a pass that read every target; a short outage elsewhere must not pin
	 * aged evidence forever.
	 */
	private async reclaimAgedCompletedImages(): Promise<void> {
		if (this.#disposed) return;
		try {
			const drop = new Set(
				(await this.#imageOutbox.load())
					.filter((entry) => entry.completed === true && isImageReplayBeyondDedupe(entry))
					.map((entry) => entry.messageId),
			);
			if (drop.size > 0) await this.#imageOutbox.compact((entry) => !drop.has(entry.messageId));
		} catch (error) {
			if (error instanceof ImageOutboxClosedError) return;
			console.error(
				`Discord aged completion reclamation failed: ${error instanceof Error ? error.message : String(error)}`,
			);
		}
	}

	/**
	 * Completed rows in channels history never revisits cannot be compacted by a
	 * watermark. Remove them after compaction so live-only traffic in an
	 * unconfigured channel cannot occupy the completion quota indefinitely.
	 * Every row must also be past the replay horizon: a declined guild tombstone
	 * is the only fence that keeps a later-reconfigured channel's recovery from
	 * replaying the message as fresh work, because a gateway decline leaves no
	 * accepted-turn dedupe record. DMs stay excluded here: within the replay
	 * horizon a restore still needs their completion evidence, and
	 * `reclaimAgedCompletedImages` reclaims them once no rewind can reach the
	 * message.
	 */
	private async reclaimUnreachableCompletedImages(): Promise<void> {
		// Durable scope only: per-pass discovery is incomplete by definition (a thread
		// fetch can fail or fall outside the discovery window), and reclaiming a target
		// a later pass will read loses evidence the gateway's dedupe window no longer
		// covers.
		const cursors = this.#cursors;
		const reachable = new Set([
			...Object.keys(this.config.channels ?? {}),
			...Object.keys(cursors?.knownDms ?? {}),
			...Object.keys(cursors?.recoveredThrough ?? {}),
			...Object.keys(cursors?.quarantined ?? {}),
			// Rendered unreadable on this or an earlier pass: keep its evidence until the
			// channel is readable again. Retain-only, so it cannot hide a live target.
			...this.#unreadableRecoveryTargets.keys(),
		]);
		try {
			const drop = new Set(
				(await this.#imageOutbox.load())
					.filter(
						(entry) =>
							entry.completed && !entry.dm && !reachable.has(entry.channelId) && isImageReplayBeyondDedupe(entry),
					)
					.map((entry) => entry.messageId),
			);
			if (drop.size > 0) await this.#imageOutbox.compact((entry) => !drop.has(entry.messageId));
		} catch (error) {
			console.error(
				`Discord unreachable completion reclamation failed: ${error instanceof Error ? error.message : String(error)}`,
			);
		}
	}

	/**
	 * Reconcile a messageUpdate against a pending image intent. The update's
	 * cached `before` can be a partial without attachments, so the caller's
	 * before/after image predicate cannot recognize an image removal; compare the
	 * fetched current source against the admitted source identity instead. Returns
	 * true when a pending image intent was invalidated or fenced.
	 */
	async reconcileImageSourceUpdate(message: DiscordInboundMessage): Promise<boolean> {
		const summary = "image source changed after the message was edited";
		const active = this.#imageOwners.has(message.id);
		if (active && selectNativeImageAttachments(message).length === 0) this.#imageSourceFences.set(message.id, summary);
		let entry: PendingImage | undefined;
		try {
			entry = await this.#imageOutbox.get(message.id);
		} catch {
			return active || this.#imageSourceFences.has(message.id);
		}
		if (!entry) {
			if (!active && !this.#imageSourceFences.has(message.id)) return false;
			await this.invalidateImageSource(message.id, summary);
			return true;
		}
		if (entry.completed || entry.terminal) {
			if (isDeclinedContextPendingImage(entry)) {
				this.#imageSourceFences.set(message.id, summary);
				return true;
			}
			this.#imageSourceFences.delete(message.id);
			return false;
		}
		const currentIdentity = imageSourceIdentity(message);
		const currentText = typeof message.content === "string" ? message.content : "";
		const changed =
			(entry.sourceIdentity !== undefined && entry.sourceIdentity !== currentIdentity) ||
			(entry.sourceText !== undefined && entry.sourceText !== currentText) ||
			selectNativeImageAttachments(message).length === 0;
		if (!changed) return false;
		await this.invalidateImageSource(message.id, summary);
		return true;
	}

	/** A deleted or edited Discord source invalidates a pending exact-request replay. */
	async invalidateImageSource(messageId: string, summary: string): Promise<void> {
		// Fence an ACTIVE owner synchronously, before any journal await. The owner may
		// already have observed "no row" and still hold its first admission write; a
		// lookup that lands in that gap would find nothing and let stale bytes through.
		// Only an active owner can create that intent, so an unrelated deleted text
		// message leaves no fence and no tombstone behind.
		if (this.#imageOwners.has(messageId)) this.#imageSourceFences.set(messageId, summary);
		try {
			const entry = await this.#imageOutbox.get(messageId);
			if (entry && !entry.completed && !entry.terminal) await this.terminateImage(entry, summary);
			else if (entry && isDeclinedContextPendingImage(entry)) this.#imageSourceFences.set(messageId, summary);
			else if (entry?.completed || entry?.terminal) this.#imageSourceFences.delete(messageId);
		} catch {
			// A store failure is retried by recovery; the synchronous fence stays so an
			// owner that admits during this window still refuses to send.
		}
	}

	/** Drop every per-id structure after the intent can never need another attempt. */
	private cleanupImageState(id: string): void {
		this.#imageAdmissionFailures.delete(id);
		this.#preflightDeclinedIds.delete(id);
		this.#imageSourceFences.delete(id);
		this.#liveImageIds.delete(id);
		const timer = this.#imageRetries.get(id);
		if (timer) clearTimeout(timer);
		this.#imageRetries.delete(id);
		this.#imageRetryAttempts.delete(id);
		this.#imageTurnOpen.delete(id);
		this.releaseImageWaiters(id);
	}

	/** Release the ordered-ingress waiters of one image intent. */
	private releaseImageWaiters(id: string): void {
		for (const release of this.#imageSettled.get(id) ?? []) release();
		this.#imageSettled.delete(id);
	}

	private ownImage(
		id: string,
		channelId: string,
		work: () => Promise<ImageOutcome>,
		retry: () => Promise<ImageOutcome>,
	): Promise<ImageOutcome> {
		const existing = this.#imageOwners.get(id);
		if (existing) return existing.promise;
		const generation = this.#imageGeneration;
		const promise: Promise<ImageOutcome> = work()
			.catch((error: unknown) => {
				if (error instanceof RecoveryPassUnwind) {
					if (this.#imageOwners.get(id) === owner) this.#imageOwners.delete(id);
					throw error;
				}
				if (error instanceof ImageOutboxClosedError) return "unavailable" as const;
				console.error(
					`Discord image owner failed message=${id}: ${summarizeRecoveryFailure(error)}; retrying with backoff.`,
				);
				return "unavailable" as const;
			})
			.then((result) => {
				this.#imageOwners.delete(id);
				// An ACK can already have left the inbound gate when the database
				// changes. Neither joined history nor the done cache may trust it.
				if (owner.generation !== this.#imageGeneration) result = "unavailable";
				if (result === "unavailable") this.#releaseUnrecoverableThreadRoot(id, "retryable");
				if (result === "unavailable" && !this.#imageRetries.has(id)) {
					this.scheduleImageRetry(id, channelId, retry);
				} else if (result !== "unavailable") {
					this.#imageDone.add(id);
					if (this.#imageDone.size > 10_000) this.#imageDone.delete(this.#imageDone.values().next().value as string);
					this.cleanupImageState(id);
					if (!this.#disposed) void this.compactTerminalImages();
				}
				return result;
			});
		const owner = { generation, promise };
		this.#imageOwners.set(id, owner);
		return promise;
	}

	private scheduleImageRetry(id: string, channelId: string, retry: () => Promise<ImageOutcome>): void {
		if (this.#disposed || this.#imageRetries.has(id)) return;
		const attempt = this.#imageRetryAttempts.get(id) ?? 0;
		this.#imageRetryAttempts.set(id, attempt + 1);
		const delay = Math.min(RECOVERY_RETRY_MAX_MS, RECOVERY_RETRY_BASE_MS * 2 ** Math.min(attempt, 6));
		const timer = setTimeout(() => {
			this.#imageRetries.delete(id);
			if (this.#disposed) return;
			void (async () => {
				await this.recoverMissedMessages();
				if (this.#disposed) return;
				// Defer only while another recovery pass owns the adapter. A blocked
				// channel is not a reason to skip the direct message fetch: that fetch is
				// what reaches a permanent diagnosis and releases the waiter.
				if (this.#recovering) {
					// No owner ran, so this is the only re-arm; the timer map is empty here.
					if (!this.#imageRetries.has(id)) this.scheduleImageRetry(id, channelId, retry);
				} else await retry();
			})();
		}, delay);
		timer.unref?.();
		this.#imageRetries.set(id, timer);
	}

	private async deferMissingImageClient(entry: PendingImage): Promise<"unavailable"> {
		entry = await this.noteImageFailure(entry);
		if (this.imageIntentExpired(entry)) {
			await this.terminateImage(entry, "image intent unresolved for 24 hours");
			return "unavailable";
		}
		this.scheduleReconnect();
		console.error(
			`Discord image chat.send deferred message=${entry.messageId} channel=${entry.channelId}: gateway link unavailable.`,
		);
		return "unavailable";
	}

	private async sendPendingImage(entry: PendingImage, livePresence = false): Promise<ImageOutcome> {
		const request = entry.request;
		if (!request || !isReplayableImageRequest(request, entry.messageId))
			return this.terminateImage(entry, "persisted image request is invalid");
		if (isImageReplayBeyondDedupe(entry)) {
			return this.terminateImage(entry, "image replay exceeds gateway dedupe retention");
		}
		await this.ensureCursors();
		if (this.imageIntentExpired(entry)) return this.terminateImage(entry, "image intent unresolved for 24 hours");
		const savedAck = this.#cursors?.acknowledged[entry.messageId];
		if (savedAck?.legacyUnresolved === true) return this.skipUnresolvedLegacyAck(entry.messageId);
		if (
			savedAck !== undefined &&
			savedAck.restoredUnverified !== true &&
			!this.#imageRootRequiresReconciliation(entry.messageId, savedAck)
		)
			return this.completeAcknowledgedImage(entry);
		const requestOrigin = request.origin as OriginRef;
		const admission = await this.awaitThreadRootAdmission(requestOrigin, entry.messageId);
		if (admission === "link-lost") return "unavailable";
		if (admission === "deferred") return await this.deferImageFailure(entry);
		if (
			requestOrigin.kind === "thread" &&
			this.#ownsThreadRootBarrier(entry.messageId) &&
			this.#client &&
			!this.#gatewaySupportsThreadRootReconciliation(this.#client)
		) {
			this.#releaseUnrecoverableThreadRoot(entry.messageId, "retryable");
			return "unavailable";
		}
		if (
			isImageControlCommandBody(entry.sourceText ?? "") ||
			isRenderedImageControlCommandBody(typeof request.text === "string" ? request.text : "")
		)
			return this.terminateImage(entry, "image input cannot be combined with a control command", true);
		const generation = this.#imageGeneration;
		// Preparation can span a restore. An actual send belongs to the
		// generation it joins, not the one that started downloading bytes.
		const owner = this.#imageOwners.get(entry.messageId);
		if (owner) owner.generation = generation;
		let barrierFailure: RecoveryFailureClass = "retryable";
		let declinedFenced = false;
		const verdict = await this.#inbound.join(entry.messageId, async () => {
			// A delete/edit can invalidate the row while preparation, thread creation, or
			// this gate's wait is pending. Re-read the authoritative row before dispatch so
			// a stale owner never sends content whose source was removed or replaced.
			// A failed read is not proof of a live intent: refuse rather than fail open.
			let latest: PendingImage | undefined;
			try {
				latest = await this.#imageOutbox.get(entry.messageId);
			} catch {
				return "unavailable";
			}
			if (latest?.terminal || latest?.completed) {
				this.#imageSourceFences.delete(entry.messageId);
				return "unavailable";
			}
			// A failed terminal write leaves a non-terminal row behind; the fence, not
			// the row, is the authority that the source is gone.
			const sendFence = this.#imageSourceFences.get(entry.messageId);
			if (sendFence) {
				await this.terminateImage(latest ?? entry, sendFence);
				return "unavailable";
			}
			if (!this.#client) return this.deferMissingImageClient(entry);
			// The prepared bytes are not authority: the live source can be edited or
			// cleared while preparation, the ingress wait, or a cache-missed update is
			// in flight. Fail closed against the current Discord message immediately
			// before chat.send, and re-read the durable row/fence so an invalidation
			// that landed during that forced fetch cannot slip through.
			const revalidated = await this.revalidateImageReplay(latest ?? entry);
			if (!revalidated.ok) {
				if (revalidated.terminal) {
					await this.terminateImage(latest ?? entry, revalidated.summary);
				} else {
					entry = await this.noteImageFailure(latest ?? entry);
					if (this.imageIntentExpired(entry)) await this.terminateImage(entry, "image intent unresolved for 24 hours");
				}
				return "unavailable";
			}
			// Final dispatch guard: a restore can start after the earlier predecessor
			// check and during preparation or source validation. Re-check the restore
			// state, the authoritative row/fence, and the predecessor set immediately
			// before chat.send, and use the client only after its identity reconciliation
			// has settled. The check and send share this synchronous handoff (no await
			// between the last guard and client.request), so the decision cannot go stale.
			for (;;) {
				await this.awaitRestoreReconciliation();
				const generationBeforeCheck = this.#imageGeneration;
				let confirmed: PendingImage | undefined;
				try {
					confirmed = await this.#imageOutbox.get(entry.messageId);
				} catch {
					return "unavailable";
				}
				if (
					this.#restorePending ||
					this.#restoreCheck ||
					generationBeforeCheck !== this.#imageGeneration ||
					this.clientReconciliationPending()
				)
					continue;
				if (!confirmed || confirmed.completed || confirmed.terminal) {
					if (confirmed?.completed || confirmed?.terminal) this.#imageSourceFences.delete(entry.messageId);
					return "unavailable";
				}
				const lateFence = this.#imageSourceFences.get(entry.messageId);
				if (lateFence) {
					await this.terminateImage(confirmed, lateFence);
					return "unavailable";
				}
				const predecessors = await this.unresolvedImagePredecessors(
					entry.messageId,
					confirmed.channelId,
					this.imageDestinationConversation(confirmed) ?? confirmed.channelId,
				);
				if (
					this.#restorePending ||
					this.#restoreCheck ||
					generationBeforeCheck !== this.#imageGeneration ||
					this.clientReconciliationPending()
				)
					continue;
				if (predecessors === undefined || predecessors.length > 0) {
					entry = await this.noteImageFailure(confirmed);
					if (this.imageIntentExpired(entry)) await this.terminateImage(entry, "image intent unresolved for 24 hours");
					return "unavailable";
				}
				const finalFence = this.#imageSourceFences.get(entry.messageId);
				if (finalFence) {
					await this.terminateImage(confirmed, finalFence);
					return "unavailable";
				}
				if (this.#disposed) return "unavailable";
				const client = this.#client;
				if (!client) return this.deferMissingImageClient(confirmed);
				const requestGeneration = this.#imageGeneration;
				const requestClientEpoch = this.#clientEpoch;
				try {
					const { history: persistedHistory, ...replayBase } = request as unknown as ChatSendParams;
					const history =
						persistedHistory && persistedHistory.length > 0
							? persistedHistory
							: this.#joinedThreadHistory.get(entry.messageId);
					const response = await client.request<{ engaged?: boolean; turnId?: string | null }>(
						"chat.send",
						boundedChatHistory(
							replayBase,
							history,
							`Discord chat.send message=${entry.messageId} channel=${requestOrigin.conversationId}`,
						),
					);
					// A restore or newly installed client can reconcile while this request is in
					// flight and clear/replace the cursor this response was authorized against.
					// A late old-generation ACK must not repopulate the reconciled cursor or arm
					// presence; leave the image retryable so the restored gateway receives it.
					if (
						this.#disposed ||
						this.#imageGeneration !== requestGeneration ||
						this.#client !== client ||
						this.#clientEpoch !== requestClientEpoch ||
						this.#restorePending
					)
						return "unavailable";
					// Presence belongs to a message this process admitted as live and whose
					// acknowledgement opened a fresh turn. The persisted `live:true` marker is not
					// eligibility (a restart or restore replay must stay silent), and a duplicate
					// delivery reports engaged:true with turnId:null because the gateway already owns
					// that turn; decorating it again would double the typing/status cycle.
					const liveEligible = livePresence || this.#liveImageIds.has(entry.messageId);
					if (liveEligible && response?.engaged && typeof response.turnId === "string" && response.turnId !== "") {
						const origin = request.origin as OriginRef;
						this.status?.arm(
							origin.conversationId,
							entry.messageId,
							request.engagement as EngagementContext,
							entry.channelId,
						);
						this.typing?.begin(origin.conversationId);
					}
					if (response?.engaged === false) {
						const marked = this.markDeclined(entry.messageId, requestOrigin);
						await this.cursorsFlushed;
						if (marked === "bounded") {
							// The cursor declined overflow is full. Establish the durable
							// outbox fence before reporting the decline; local fence storage
							// failure is backpressure, not a gateway send failure.
							try {
								await this.putImageCompletion(entry, this.declinedImageCompletion(entry, request.origin as OriginRef));
								declinedFenced = true;
							} catch (error) {
								console.error(
									`Discord image declined fence persistence failed message=${entry.messageId} channel=${entry.channelId}: ${error instanceof Error ? error.message : String(error)}; leaving request retryable.`,
								);
								try {
									entry = await this.noteImageFailure(entry);
								} catch {}
								return "unavailable";
							}
						}
						return "declined";
					}
					this.markAcknowledged(entry.messageId, requestOrigin, {
						...(entry.sourceIdentity !== undefined ? { sourceIdentity: entry.sourceIdentity } : {}),
						...(entry.sourceText !== undefined ? { sourceText: entry.sourceText } : {}),
					});
					await this.cursorsFlushed;
					return "acked";
				} catch (error) {
					// A legacy rewind can rediscover an edited image whose original
					// turn already exists. Retrying cannot replace that turn.
					if (
						(error as { code?: unknown } | null)?.code === "invalid_params" &&
						error instanceof Error &&
						(error.message === "messageId was already accepted with different image content" ||
							error.message === "chat.send cannot combine prompt images with control commands")
					) {
						await this.terminateImage(entry, error.message);
						return "unavailable";
					}
					const failure = classifyRecoveryFailure(error);
					barrierFailure = failure;
					const summary = summarizeRecoveryFailure(error);
					// Never silent (#176): without this line an operator cannot tell that a
					// channel's image intent is stuck.
					console.error(
						`Discord image chat.send failed message=${entry.messageId} channel=${entry.channelId}: ${summary}; left for image recovery.`,
					);
					this.noteAttempt(entry.messageId, entry.channelId, failure, summary);
					this.flushCursors();
					if (failure !== "terminal-message") this.scheduleReconnect();
					entry = await this.noteImageFailure(entry);
					if (this.imageIntentExpired(entry)) {
						await this.terminateImage(entry, "image intent unresolved for 24 hours");
						return "unavailable";
					}
					const terminalAttempts = this.#cursors?.attempts[entry.messageId]?.terminalAttempts ?? 0;
					if (failure === "terminal-message" && terminalAttempts >= RECOVERY_MAX_ATTEMPTS) {
						await this.terminateImage(entry, summary);
						return "unavailable";
					}
					return "unavailable";
				}
			}
		});
		if (generation !== this.#imageGeneration) return "unavailable";
		if (verdict === "unavailable") {
			// The gate cannot carry "skip"; report it from the durable outcome so the
			// owner does not arm a retry for an already dead-lettered intent.
			const latest = await this.#imageOutbox.get(entry.messageId).catch(() => undefined);
			if (latest?.completed) {
				this.#acceptThreadRoot(entry.messageId);
				this.#joinedThreadHistory.delete(entry.messageId);
				return "skip";
			}
			if (latest?.terminal && latest.audited) {
				this.#releaseUnrecoverableThreadRoot(entry.messageId, "terminal-message");
				return "skip";
			}
			this.#releaseUnrecoverableThreadRoot(entry.messageId, barrierFailure);
			return "unavailable";
		}
		// Keep only a completion tombstone. Before this durable write, a crash
		// replays the exact request; afterwards history skips the acknowledged id.
		// An explicit decline still leaves a tombstone (so a later pass does not
		// redownload the bytes) but marks it reclaimable: it must never count
		// against the global completion quota.
		this.forgetAttempts(entry.messageId);
		if (!(verdict === "declined" && declinedFenced)) {
			const replayEntry = entry.origin !== undefined ? entry : { ...entry, origin: request.origin as OriginRef };
			const evidenceEntry = verdict === "declined" ? { ...entry, origin: undefined } : replayEntry;
			const hasSourceEvidence = entry.sourceIdentity !== undefined && entry.sourceText !== undefined;
			const unknownPayload = verdict !== "declined" && !hasSourceEvidence;
			await this.putImageCompletion(entry, {
				messageId: entry.messageId,
				channelId: entry.channelId,
				completed: true,
				completedAt: Date.now(),
				...(verdict === "declined" ? { declined: true } : unknownPayload ? { payloadUnknown: true } : {}),
				// Restored sources are fetched again. Keep admission evidence, not request bytes.
				// Declined guild tombstones retain the resolved origin so context-only repair
				// after a gateway DB replacement lands in the original thread, not its parent.
				...(unknownPayload
					? entry.dm
						? { dm: true }
						: replayEntry.origin !== undefined
							? { origin: replayEntry.origin }
							: {}
					: entry.dm || verdict !== "declined"
						? imageReplayEvidence(evidenceEntry)
						: replayEntry.origin !== undefined
							? { origin: replayEntry.origin }
							: {}),
				...(entry.dm ? { dm: true } : {}),
			});
		}
		this.#imageSourceFences.delete(entry.messageId);
		this.#imageAdmissionFailures.delete(entry.messageId);
		this.#imageUnsent.delete(entry.messageId);
		this.#acceptThreadRoot(entry.messageId);
		this.#joinedThreadHistory.delete(entry.messageId);
		return "acked";
	}

	private declinedImageCompletion(entry: PendingImage, requestOrigin: OriginRef): PendingImage {
		const replayEntry = entry.origin !== undefined ? entry : { ...entry, origin: requestOrigin };
		const evidenceEntry = { ...entry, origin: undefined };
		return {
			messageId: entry.messageId,
			channelId: entry.channelId,
			completed: true,
			completedAt: Date.now(),
			declined: true,
			...(entry.dm
				? imageReplayEvidence(evidenceEntry)
				: replayEntry.origin !== undefined
					? { origin: replayEntry.origin }
					: {}),
			...(entry.dm ? { dm: true } : {}),
		};
	}

	/**
	 * Declined completions that overflow the ordinary fence budget settle through the separate
	 * context-only budget instead of retrying a refused tombstone until the 24h deadline.
	 * Terminal completions keep their existing evidence handling.
	 */
	private async putImageCompletion(entry: PendingImage, tombstone: PendingImage): Promise<void> {
		try {
			await this.#imageOutbox.put(tombstone);
		} catch (error) {
			if (!(error instanceof ImageOutboxCapacityError) || tombstone.declined !== true || tombstone.contextOnly === true)
				throw error;
			await this.#imageOutbox.put({ ...tombstone, contextOnly: true });
		}
	}

	/** Finish a durable intent whose id the gateway already acknowledged before a crash. */
	private async completeAcknowledgedImage(entry: PendingImage): Promise<ImageOutcome> {
		const acknowledged = this.#cursors?.acknowledged[entry.messageId];
		// An unresolved legacy ACK has no disposition yet; completing the outbox as
		// accepted or context-only would lock in the wrong state before it resolves.
		if (acknowledged?.legacyUnresolved === true) return this.skipUnresolvedLegacyAck(entry.messageId);
		const declined = acknowledged?.declined === true;
		const sourceMatched =
			!declined && this.acknowledgedImageSourceMatches(acknowledged, entry.sourceIdentity, entry.sourceText);
		const replayEntry = entry.origin !== undefined ? entry : { ...entry, origin: entry.request?.origin as OriginRef };
		const evidenceEntry = declined ? { ...entry, origin: undefined } : replayEntry;
		const tombstone: PendingImage = declined
			? {
					messageId: entry.messageId,
					channelId: entry.channelId,
					completed: true,
					completedAt: Date.now(),
					declined: true,
					...(entry.dm || !declined
						? imageReplayEvidence(evidenceEntry)
						: replayEntry.origin !== undefined
							? { origin: replayEntry.origin }
							: {}),
					...(entry.dm ? { dm: true } : {}),
				}
			: !sourceMatched
				? {
						messageId: entry.messageId,
						channelId: entry.channelId,
						completed: true,
						completedAt: Date.now(),
						payloadUnknown: true,
						...(entry.dm ? { dm: true } : replayEntry.origin !== undefined ? { origin: replayEntry.origin } : {}),
					}
				: {
						messageId: entry.messageId,
						channelId: entry.channelId,
						completed: true,
						completedAt: Date.now(),
						...imageReplayEvidence(evidenceEntry),
						...(entry.dm ? { dm: true } : {}),
					};
		try {
			await this.putImageCompletion(entry, tombstone);
		} catch (error) {
			if (error instanceof ImageOutboxClosedError) return "unavailable";
			if (error instanceof ImageOutboxCapacityError && !declined) {
				// The completed-row budget is full, but the accepted ACK already fences this
				// id in the cursor. A source-matched ACK carries its own evidence; a
				// source-less one is marked so a restore cannot replay an unproven payload.
				// Retrying instead would hold this conversation's recovery until the deadline.
				const current = this.#cursors;
				if (current !== undefined && tombstone.payloadUnknown === true) {
					const next = recordPayloadUnknownAcknowledged(current, entry.messageId);
					if (next !== current) this.persist(next);
				}
				await this.cursorsFlushed;
				if (this.#cursorSaveFault || this.#cursors?.acknowledged[entry.messageId] === undefined) return "unavailable";
				// A declined pending fence stays in the journal even though its accepted
				// conversion was refused at the completion cap. Finalize the fence so it
				// remains declined evidence without blocking newer ingress behind a pending
				// context repair that can never be promoted.
				const pending = await this.#imageOutbox.get(entry.messageId).catch(() => undefined);
				if (
					pending?.completed === true &&
					pending.declined === true &&
					(pending.declinedPending === true || pending.restoredContextPending === true)
				) {
					if (!(await this.finalizeDeclinedPendingFence(pending))) return "unavailable";
				}
				console.error(
					`Discord image completion tombstone refused message=${entry.messageId} channel=${entry.channelId}: completed budget full; the durable acknowledgement remains the replay fence.`,
				);
				this.#imageSourceFences.delete(entry.messageId);
				this.#imageAdmissionFailures.delete(entry.messageId);
				this.#imageUnsent.delete(entry.messageId);
				this.#acceptThreadRoot(entry.messageId);
				this.#joinedThreadHistory.delete(entry.messageId);
				this.forgetAttempts(entry.messageId);
				return "skip";
			}
			const failure = classifyRecoveryFailure(error);
			const summary = summarizeRecoveryFailure(error);
			console.error(
				`Discord image acknowledged completion failed message=${entry.messageId} channel=${entry.channelId}: ${summary}; leaving it retryable.`,
			);
			this.noteAttempt(entry.messageId, entry.channelId, failure, summary);
			this.flushCursors();
			let failed: PendingImage | undefined;
			try {
				failed = await this.noteImageFailure(entry);
			} catch {
				// The journal is unreadable; the cursor attempt clock still bounds the retry.
			}
			const ledger = this.#cursors?.attempts[entry.messageId];
			const failingForMs = ledger?.firstAt === undefined ? 0 : Date.now() - ledger.firstAt;
			if ((failed !== undefined && isImageIntentExpired(failed)) || failingForMs >= IMAGE_INTENT_MAX_AGE_MS) {
				await this.terminateImage(entry, "image intent unresolved for 24 hours");
				return "skip";
			}
			return "unavailable";
		}
		this.#imageSourceFences.delete(entry.messageId);
		this.#imageAdmissionFailures.delete(entry.messageId);
		this.#imageUnsent.delete(entry.messageId);
		this.#acceptThreadRoot(entry.messageId);
		this.#joinedThreadHistory.delete(entry.messageId);
		this.forgetAttempts(entry.messageId);
		return declined ? "acked" : "skip";
	}

	private async retryPendingImage(
		entry: PendingImage,
		source?: DiscordInboundMessage,
		ordered = false,
		liveRetry = false,
		livePresence = false,
	): Promise<ImageOutcome> {
		if (this.#disposed) return "unavailable";
		const savedAck = this.#cursors?.acknowledged[entry.messageId];
		if (savedAck?.legacyUnresolved === true) return this.skipUnresolvedLegacyAck(entry.messageId);
		if (
			savedAck?.declined === true &&
			savedAck.contextRepair === true &&
			source &&
			entry.completed !== true &&
			entry.terminal !== true
		) {
			const engagement = decideInbound(source, this.getBotUser(), this.config.channels);
			if (engagement)
				return await this.finishDeclinedImage(
					entry,
					source,
					entry.origin ?? discordMessageOrigin(source),
					engagement,
					RESOLVED_TURN,
					false,
				);
		}
		// A live owner already owns delivery and waits for its ingress turn. Awaiting it
		// from recovery would deadlock the recovery pass behind an earlier stuck image.
		if (this.#imageTurnOpen.has(entry.messageId) || this.#imageOwners.has(entry.messageId)) return "unavailable";
		return this.ownImage(
			entry.messageId,
			entry.channelId,
			async () => {
				const current = await this.#imageOutbox.get(entry.messageId);
				if (!current || current.completed) return "skip";
				if (current.terminal) {
					if (!current.audited) await this.recordTerminalImage(current, "image intent was previously rejected");
					return "skip";
				}
				// A scheduled retry and any direct journal replay are independent owners: they
				// have no batch cursor to hold them, so they must ask the journal before
				// preparing or sending. This is the hold a timer used to bypass.
				if (await this.hasUnresolvedImagePredecessor(current)) return this.deferImageFailure(current);
				if (current.request) {
					if (
						!ordered &&
						this.aheadOfImageHorizon(current) &&
						(!liveRetry || this.#blockedRecoveryChannels.has(current.channelId))
					)
						return this.deferImageFailure(current);
					if (!isReplayableImageRequest(current.request, current.messageId))
						return this.terminateImage(current, "persisted image request is invalid");
					// A request can outlive its source: the adapter may persist it, crash before
					// the first send, and stay offline while the message is deleted or edited.
					// The live delete/edit handlers cannot see that event, so re-read the source
					// before the first replay. Only definitive not-found or changed bytes are
					// terminal; transient reads keep retrying.
					const revalidated = await this.revalidateImageReplay(current, source);
					if (!revalidated.ok)
						return revalidated.terminal
							? this.terminateImage(current, revalidated.summary)
							: this.deferImageFailure(current);
					// A restored row is already a durable target: registering it here would
					// give it the newest retention slot and evict a live DM at the cap.
					if (!current.restored) await this.rememberInboundDm(current.request.origin as OriginRef);
					return this.sendPendingImage(current, livePresence);
				}
				// Recovery usually holds the message that produced the intent, so use it
				// instead of spending another API call on a fetch that may not be allowed.
				// Keep permission failures retryable until the intent deadline, treating only
				// definitive not-found as terminal, to maintain parity with request-bearing replay.
				let inbound = source?.id === current.messageId ? source : undefined;
				if (!inbound) {
					// A crash between intent admission and request persistence leaves a
					// requestless row. A permission failure here is operator-fixable, exactly as
					// on the request-bearing path, so it must stay retryable instead of being
					// dead-lettered by a broad permanent-unreadable classification.
					const fetched = await this.fetchImageSource(current.channelId, current.messageId, true);
					if (!("message" in fetched))
						return fetched.outcome === "gone"
							? this.terminateImage(current, fetched.summary)
							: this.deferImageFailure(current);
					inbound = fetched.message;
				}
				const engagement = decideInbound(inbound, this.getBotUser(), this.config.channels);
				if (!engagement) return this.terminateImage(current, "no engagement policy for recovered image");
				return this.processOwnedImage(
					inbound,
					engagement,
					this.unnamedThreads,
					RESOLVED_TURN,
					!liveRetry,
					ordered,
					liveRetry,
					livePresence,
				);
			},
			// A scheduled retry runs later than the walk that produced `source`, so that
			// snapshot must not become evidence a replay verification trusts. Dropping it
			// makes the retry re-read the source through the forced fetch. The armed retry
			// also outlives the pass's ordering context: retaining `ordered` would let it skip
			// every later horizon and predecessor hold for the rest of the process, so the
			// retry re-evaluates ordering against the state where it actually runs.
			() => this.retryPendingImage(entry, undefined, false, liveRetry, livePresence),
		);
	}

	/** Fetch the Discord message a persisted image intent was built from. */
	private async fetchImageSource(
		channelId: string,
		messageId: string,
		definitivelyGoneOnly = false,
	): Promise<
		{ readonly message: DiscordInboundMessage } | { readonly outcome: "gone" | "unavailable"; readonly summary: string }
	> {
		// Replay verification must not treat an operator-fixable permission failure as
		// a deleted source: those keep retrying until the intent deadline.
		const isGone = definitivelyGoneOnly ? isDefinitiveDiscordNotFound : isPermanentDiscordUnreadable;
		let channel: unknown;
		try {
			channel = await this.discord.channels.fetch(channelId);
		} catch (error) {
			if (isGone(error)) return { outcome: "gone", summary: `channel unavailable: ${summarizeRecoveryFailure(error)}` };
			return { outcome: "unavailable", summary: "channel fetch failed" };
		}
		if (!isRecoverableChannel(channel))
			return { outcome: "gone", summary: "destination is no longer a recoverable channel" };
		let message: unknown;
		try {
			// discord.js serves a cached non-partial message for a bare id, which would
			// replay bytes from before a same-process delete or edit. Verification must
			// read the API's current state, so the fetch is forced.
			message = await (
				channel.messages as unknown as {
					fetch(options: { message: string; force: boolean }): Promise<unknown>;
				}
			).fetch({ message: messageId, force: true });
		} catch (error) {
			if (isGone(error)) return { outcome: "gone", summary: `message unavailable: ${summarizeRecoveryFailure(error)}` };
			return { outcome: "unavailable", summary: "message fetch failed" };
		}
		if (!message || typeof message !== "object" || !("author" in message))
			return { outcome: "unavailable", summary: "message fetch returned no message" };
		return { message: message as DiscordInboundMessage };
	}

	/**
	 * Revalidate a persisted exact request against its Discord source. A request can
	 * outlive its message (deleted while offline) or point at replaced attachment
	 * bytes (edited while offline); neither event can invalidate the row while the
	 * adapter is disconnected.
	 */
	private async revalidateImageReplay(
		current: PendingImage,
		source?: DiscordInboundMessage,
	): Promise<{ readonly ok: true } | { readonly ok: false; readonly terminal: boolean; readonly summary: string }> {
		let inbound = source?.id === current.messageId ? source : undefined;
		if (!inbound) {
			const fetched = await this.fetchImageSource(current.channelId, current.messageId, true);
			if (!("message" in fetched)) return { ok: false, terminal: fetched.outcome === "gone", summary: fetched.summary };
			inbound = fetched.message;
		}
		if (current.sourceIdentity !== undefined && imageSourceIdentity(inbound) !== current.sourceIdentity)
			return { ok: false, terminal: true, summary: "image source changed after the message was edited" };
		if (current.sourceText !== undefined && (inbound.content ?? "") !== current.sourceText)
			return { ok: false, terminal: true, summary: "image source changed after the message was edited" };
		if (selectNativeImageAttachments(inbound).length === 0)
			return { ok: false, terminal: true, summary: "image attachment no longer present" };
		return { ok: true };
	}

	async connect(): Promise<void> {
		await this.#connect(false);
	}

	async connectInitial(): Promise<void> {
		await this.#connect(true);
	}

	async #connect(initial: boolean): Promise<void> {
		if (this.#disposed) return;
		try {
			// Refresh app-owner membership on every RE-connect (#862, finding 3):
			// the first connection reports the set resolved at login; later
			// connections re-pull fresh evidence first, so a removed Team member
			// does not ride a stale hello. resolveApplicationOwnerIds fails
			// closed: a Discord error or an empty result resolves undefined,
			// which clears the set instead of preserving stale grants.
			if (!initial && this.#everConnected) {
				const refreshed = await resolveApplicationOwnerIds(this.discord.application);
				if (refreshed?.join(",") !== this.#appOwnerIds?.join(","))
					console.log(
						refreshed
							? `Discord application owners refreshed on reconnect: ${refreshed.join(", ")}`
							: "Discord application owner refresh resolved nobody on reconnect; owner gates stay closed (#862).",
					);
				this.#appOwnerIds = refreshed;
			}
			const options = {
				clientName: "adapter-discord",
				adapterPlatform: "discord",
				requiredCapabilities: ["chat.images", "gateway.status.databaseIdentity", THREAD_ROOT_RECONCILE_CAPABILITY],
				// The gateway holds eligible legacy parent-origin thread roots until a
				// Discord adapter completes a recovery pass that can reconcile them.
				adapterThreadRootReconciliation: true,
				...(this.#appOwnerIds ? { adapterOwnerIds: this.#appOwnerIds } : {}),
				// The adapter uploads MEDIA: files itself (#731); the gateway cannot see
				// mediaDirectories, so report them on every hello to enable the hint.
				...(this.config.mediaDirectories?.length ? { adapterMediaDirectories: this.config.mediaDirectories } : {}),
				onRetry: (attempt: number, delayMs: number, error: unknown) =>
					console.warn(
						`gateway_socket_waiting client=adapter-discord path=${this.socketPath} attempt=${attempt} retry_in_ms=${delayMs} detail=${error instanceof Error ? error.message : String(error)}`,
					),
			};
			const client = initial
				? await GajaewayClient.connectSocketWithBackoff(this.socketPath, options)
				: await GajaewayClient.connectSocket(this.socketPath, options);
			if (this.#disposed) return;
			if (this.#client !== client) this.#resetGatewayPendingLegacyRoots();
			this.#client = client;
			this.#clientEpoch++;
			this.#everConnected = true;
			this.#attempt = 0;
			// A pass still running for the previous link releases only its own hold, so
			// this one lasts until a pass has queried the new link.
			if (this.#clientSupportsPendingLegacyRootDiscovery(client)) this.#beginThreadDiscoveryHold();
			void this.downAlarm?.up();
			this.#deliveryOff?.();
			this.#deliveryOff = subscribeDiscordDeliveries(
				client,
				this.discord,
				this.typing,
				this.status,
				console,
				this.speech,
				this.config.mediaDirectories,
			);
			this.#progressOff?.();
			this.#progressOff = this.status ? subscribeDiscordProgress(client, this.status, console, this.typing) : undefined;
			console.log("Discord adapter connected to gateway.");
			this.monitor(client);
			// Queued edits first: a backfilled message must not overtake an edit
			// the user made before the link came back.
			await this.#flushEdits();
			void this.recoverMissedMessages();
		} catch {
			this.scheduleReconnect();
		}
	}

	/**
	 * Bounded catch-up for messages missed while the adapter or its gateway link was
	 * offline (issue #33). Runs after Discord ready and after every gateway reconnect;
	 * safe alongside live traffic because the gateway durably dedupes on message id.
	 */
	async recoverMissedMessages(): Promise<void> {
		if (this.#disposed) return;
		if (this.#recovering) {
			// A pass is already running and owns the follow-up decision for its own outcome;
			// this caller still gets a retry so its trigger is not silently dropped.
			this.scheduleRecoveryRetry();
			return;
		}
		// A database-identity reconciliation must finish before this pass captures a
		// watermark; otherwise its rewind would land mid-pass and the pass would
		// re-advance the channel, losing the [floor, watermark) interval.
		if (this.#restoreCheck) await this.#restoreCheck;
		// The wait above yields, so another trigger may have started a pass in the
		// meantime. Re-test the latch before claiming ownership; otherwise both would
		// run, and the first finisher would clear #recovering under the survivor.
		if (this.#recovering) {
			this.scheduleRecoveryRetry();
			return;
		}
		const botUser = this.getBotUser();
		if (!this.#client || !botUser) {
			// A fired retry that cannot proceed (no gateway link yet, Discord not ready) must
			// reschedule itself, otherwise the gap waits for a reconnect that may never come.
			// The discovery hold stays: link loss releases it, and the retry queries the roots.
			this.scheduleRecoveryRetry();
			return;
		}
		// Pending-root discovery, reconciliation and completion all belong to this connection.
		// A reconnect/restart replaces #client mid-pass, and the old pass must not speak for
		// (or release the startup admission hold of) the replacement connection.
		const passClient = this.#client;
		this.#recovering = true;
		this.#retryRequestedDuringPass = false;
		const recoveryPass = {};
		this.#activeRecoveryPass = recoveryPass;
		this.#recoveryDone = new Promise<void>((resolve) => {
			this.#recoveryDoneRelease = resolve;
		});
		const discoveryHold = this.#clientSupportsPendingLegacyRootDiscovery(passClient)
			? this.#beginThreadDiscoveryHold()
			: undefined;
		await this.#recoveryContext.run(recoveryPass, async () => {
			this.#recoveryScannedChannels.clear();
			// A pass counts as complete only when every non-quarantined target finished cleanly.
			// Permission-dead targets are still probed on reconnect, but stop driving a 60s error loop.
			let completed = false;
			let interrupted = false;
			// Reclamation needs a pass that read every target; retry scheduling only needs
			// the history read to finish, so a persistently undiscoverable parent cannot
			// drive a full pass every 60s forever.
			let reclaimSafe = true;
			// Held legacy roots depend only on their own channels: an unrelated channel
			// that keeps failing must not hold them (and their conversation) forever.
			let rootsSettled = false;
			// The discovery hold survives early aborts and failed queries until every page
			// was received and its barriers registered on this connection.
			let discoveryUnanswered = true;
			const blocked = new Set<string>();
			try {
				let pendingImages: readonly PendingImage[] | undefined;
				try {
					pendingImages = await this.#imageOutbox.load();
				} catch {
					console.error(
						"Discord image outbox unavailable; image recovery is paused. History probing continues, but dispatch waits for readable ordering evidence so recovered text cannot overtake a restored image.",
					);
				}
				// Load the cursor state before replay so an above-horizon intent can wait
				// for the sorted history pass instead of overtaking older missed text. A
				// failed load leaves it undefined and still replays every durable intent.
				await this.ensureCursors();
				let pendingRootQuery: Map<string, string[]> | undefined;
				if (this.#cursors) {
					pendingRootQuery = await this.#pendingLegacyRoots(passClient);
					if (this.#client !== passClient) {
						discoveryUnanswered = true;
						return;
					}
					if (pendingRootQuery !== undefined) {
						this.#registerPendingLegacyRoots(pendingRootQuery, passClient);
						discoveryUnanswered = false;
						if (discoveryHold) this.#releaseThreadDiscoveryHold(discoveryHold);
					} else {
						// Any thread child may belong to a root this link has not named yet, so
						// the hold outlives the pass until a retry is answered or the link drops.
						discoveryUnanswered = true;
					}
				}
				if (this.#cursors && pendingRootQuery === undefined) {
					// A capable gateway whose pending-root query failed cannot prove the
					// history watermark is safe to rewind past held legacy roots. Replay
					// independent durable images, then retry the pass (including restore
					// reconciliation) after backoff.
					if (pendingImages) pendingImages = await this.#imageOutbox.load();
					await this.replayDurableImages(pendingImages);
					await this.replayDeclinedPendingImages(passClient);
					return;
				}
				// Resolve previously persisted unresolved ACKs before restore reconciliation
				// so fresh legacy classifications are not queried twice in one pass.
				await this.resolveUnresolvedLegacyAcknowledgements(passClient);
				if (this.#client !== passClient) {
					discoveryUnanswered = true;
					return;
				}
				if (!(await this.reconcileGatewayRestore(true))) return;
				// Restore reconciliation may replace completed DMs with durable replay
				// intents, including DMs exceeding the bounded known-DM cursor set.
				if (pendingImages) pendingImages = await this.#imageOutbox.load();
				// The durable image consumer is independent of history recovery: an exact
				// persisted request needs neither the cursor nor a history read, and a live
				// image was admitted ahead of history in the first place.
				await this.replayDurableImages(pendingImages);
				if (!this.#cursors) {
					console.error(
						`Discord recovery refused: cursor store ${this.recoveryCursorPath} is unusable (${this.#cursorFault ?? "unknown error"}); durable image intents were replayed, retrying history with backoff.`,
					);
					return;
				}
				if (this.#client !== passClient) {
					discoveryUnanswered = true;
					return;
				}
				const now = Date.now();
				const pruned = pruneKnownDms(this.#cursors, now);
				if (pruned !== this.#cursors) this.persist(pruned);
				// Outbox rows repair a cursor store that was broken when the image landed.
				// Only rows that still need delivery qualify: a completed or terminal row
				// is historical evidence, and stamping it with `now` would promote an old,
				// never-configured DM into the bounded retention set and evict a genuinely
				// recent DM that still needs history recovery. Record each remaining row's
				// own observation time, oldest first, so retention order matches recency.
				const observed = new Map<string, number>();
				for (const entry of pendingImages ?? []) {
					// A restore already queued this DM as an exact replay target; remembering it
					// here would assign it the newest retention slot and evict a live DM.
					if (
						entry.restored ||
						!entry.dm ||
						entry.completed ||
						entry.terminal ||
						this.#cursors.knownDms[entry.channelId]
					)
						continue;
					const at = entry.createdAt ?? entry.failureAt ?? snowflakeTimestamp(entry.messageId);
					if (at <= 0 || now - at >= RECOVERY_KNOWN_DM_TTL_MS) continue;
					observed.set(entry.channelId, Math.max(observed.get(entry.channelId) ?? 0, at));
				}
				let withDms: RecoveryCursorState = this.#cursors;
				for (const [channelId, at] of [...observed].sort((a, b) => a[1] - b[1]))
					withDms = rememberKnownDm(withDms, channelId, at);
				withDms = pruneKnownDms(withDms, now);
				if (withDms !== this.#cursors) {
					this.#cursors = withDms;
					this.persist(withDms);
				}
				let incomplete = pendingImages === undefined;
				let rootsIncomplete = false;
				const pendingRootsByChannel = pendingRootQuery ?? new Map<string, string[]>();
				const configuredIds = Object.keys(this.config.channels ?? {});
				const queue = [
					...configuredIds,
					...Object.keys(this.#cursors.knownDms),
					...(this.#cursors.restoredContextDms ?? []),
					...(this.#cursors.restoredContextGuildChannels ?? []),
					...(pendingImages ?? []).filter((entry) => !entry.completed).map((entry) => entry.channelId),
				];
				for (const channelId of pendingRootsByChannel.keys()) {
					if (!queue.includes(channelId)) queue.push(channelId);
				}
				const seen = new Set<string>();
				this.#recoverableIds = new Set(queue);
				for (let index = 0; index < queue.length; index++) {
					const conversationId = queue[index] as string;
					if (seen.has(conversationId)) continue;
					seen.add(conversationId);
					try {
						const result = await this.recoverChannel(
							conversationId,
							botUser,
							configuredIds.includes(conversationId),
							pendingRootsByChannel.get(conversationId) ?? [],
							passClient,
						);
						if (this.#client !== passClient) {
							incomplete = true;
							if (pendingRootsByChannel.has(conversationId)) rootsIncomplete = true;
							break;
						}
						if (result.incomplete) {
							incomplete = true;
							blocked.add(conversationId);
							if (pendingRootsByChannel.has(conversationId)) rootsIncomplete = true;
						}
						if (result.discoveryComplete) this.#partialDiscovery.delete(conversationId);
						else {
							reclaimSafe = false;
							if (this.notePartialDiscovery(conversationId)) incomplete = true;
						}
						if (this.#unreadableRecoveryTargets.has(conversationId)) blocked.add(conversationId);
						// Discovery can lag the restore by multiple passes or a restart. Seed only
						// missing cursors, before pending images and history choose their horizon.
						if (result.threadIds.length && this.#cursors.restoredThreadParents?.includes(conversationId)) {
							const recoveredThrough = { ...this.#cursors.recoveredThrough };
							const floor = snowflakeFromTimestamp(now - IMAGE_REPLAY_RETENTION_MS);
							let changed = false;
							for (const id of result.threadIds) {
								if (recoveredThrough[id] || this.#cursors.quarantined[id]) continue;
								recoveredThrough[id] = floor;
								changed = true;
							}
							if (changed) this.persist({ ...this.#cursors, recoveredThrough });
						}
						for (const threadId of result.threadIds) {
							if (seen.has(threadId)) continue;
							this.#recoverableIds.add(threadId);
							queue.push(threadId);
						}
					} catch (error) {
						if (error instanceof RecoveryPassUnwind) throw error;
						console.error(
							`Discord recovery aborted for conversation ${conversationId}: ${error instanceof Error ? error.message : String(error)}`,
						);
						incomplete = true;
						blocked.add(conversationId);
						if (pendingRootsByChannel.has(conversationId)) rootsIncomplete = true;
					}
				}
				const remaining = new Map<string, PendingImage[]>();
				for (const entry of pendingImages ?? []) {
					if (entry.completed) continue;
					const rows = remaining.get(entry.channelId);
					if (rows) rows.push(entry);
					else remaining.set(entry.channelId, [entry]);
				}
				for (const rows of remaining.values()) {
					rows.sort((a, b) => compareSnowflakeIds(a.messageId, b.messageId));
					// This direct retry after the history walk is another independent replay;
					// it must honor the same predecessor hold so a newer send cannot overtake
					// an older unavailable intent that the walk just failed to resolve.
					let held = false;
					for (const entry of rows) {
						if (entry.completed) continue;
						if (entry.terminal && entry.request) {
							this.cleanupImageState(entry.messageId);
							const hasSourceEvidence = entry.sourceIdentity !== undefined && entry.sourceText !== undefined;
							await this.#imageOutbox.put({
								messageId: entry.messageId,
								channelId: entry.channelId,
								completed: true,
								completedAt: Date.now(),
								...(hasSourceEvidence
									? { sourceIdentity: entry.sourceIdentity, sourceText: entry.sourceText }
									: { payloadUnknown: true }),
								...(entry.dm ? { dm: true } : {}),
							});
							continue;
						}
						if (entry.terminal) {
							if (!entry.audited) await this.recordTerminalImage(entry, "image intent was previously rejected");
							continue;
						}
						if (held) {
							incomplete = true;
							continue;
						}
						// A request above the horizon waits for a later history pass when its
						// channel was truncated or held; sending here would overtake older text.
						if (entry.request && blocked.has(entry.channelId)) {
							const watermark =
								this.#cursors.recoveredThrough[entry.channelId] ??
								this.#cursors.quarantined[entry.channelId]?.watermark;
							if (watermark !== undefined && snowflakeIsAfter(entry.messageId, watermark)) {
								// Defer behind history, but keep the same 24h clock: a channel that
								// never converges must dead-letter instead of re-walking forever.
								const failed = await this.noteImageFailure(entry);
								if (this.imageIntentExpired(failed))
									await this.terminateImage(failed, "image intent unresolved for 24 hours");
								else incomplete = true;
								continue;
							}
						}
						// Attempt directly even when the conversation's history is unreadable:
						// a permanent message/channel error must reach its terminal diagnosis, and a
						// persisted request re-reads only its own source each attempt so a deleted or
						// replaced attachment is detected without a full history walk.
						if ((await this.retryPendingImage(entry)) !== "unavailable") continue;
						incomplete = true;
						const latest = await this.#imageOutbox.get(entry.messageId).catch(() => undefined);
						if (latest?.deferred === true) continue;
						if (latest?.completed || (latest?.terminal && latest.audited)) continue;
						held = true;
					}
				}
				if (await this.replayDeclinedPendingImages(passClient)) incomplete = true;
				const remainingContextDms = this.#cursors.restoredContextDms?.filter((id) => blocked.has(id));
				const remainingContextGuildChannels = this.#cursors.restoredContextGuildChannels?.filter((id) =>
					blocked.has(id),
				);
				const {
					restoredContextDms: _settledContextDms,
					restoredContextGuildChannels: _settledContextGuildChannels,
					...cursorBase
				} = this.#cursors;
				const nextCursors = {
					...cursorBase,
					...(remainingContextDms?.length ? { restoredContextDms: remainingContextDms } : {}),
					...(remainingContextGuildChannels?.length
						? { restoredContextGuildChannels: remainingContextGuildChannels }
						: {}),
				};
				if (this.#client !== passClient) return;
				this.persist(retainRecoveryCursors(nextCursors, this.#recoverableIds));
				completed = !incomplete;
				rootsSettled = !rootsIncomplete;
			} catch (error) {
				if (error instanceof RecoveryPassUnwind) {
					interrupted = true;
				} else {
					console.error(
						`Discord recovery pass failed: ${error instanceof Error ? error.message : String(error)}; retrying with backoff.`,
					);
				}
			} finally {
				const passClientCurrent = this.#client === passClient;
				if (discoveryHold && !discoveryUnanswered && passClientCurrent) this.#releaseThreadDiscoveryHold(discoveryHold);
				this.#recovering = false;
				this.#activeRecoveryPass = undefined;
				if (this.clientReconciliationPending()) {
					const reconciliation = (async () => {
						// A status check started while the pass held the latch returned without
						// reconciling the new epoch. Let it settle, then run the real check now
						// that the pass has unwound and a rewind can no longer land mid-pass.
						if (this.#restoreCheck) await this.#restoreCheck.catch(() => {});
						if (!this.clientReconciliationPending()) return true;
						return this.reconcileGatewayRestore();
					})();
					if (interrupted) {
						void reconciliation
							.then((reconciled) => {
								if (reconciled && !this.#recovering) void this.recoverMissedMessages();
							})
							.catch(() => {});
					} else {
						void reconciliation.catch(() => {});
					}
				}
				const releaseRecoveryDone = this.#recoveryDoneRelease;
				this.#recoveryDone = undefined;
				this.#recoveryDoneRelease = undefined;
				releaseRecoveryDone?.();
				// Image retries defer only for their own conversation: an unrelated
				// unreadable channel must not starve a healthy repaired intent.
				this.#blockedRecoveryChannels.clear();
				for (const channelId of blocked) this.#blockedRecoveryChannels.add(channelId);
				const retryRequestedDuringPass = this.#retryRequestedDuringPass;
				this.#retryRequestedDuringPass = false;
				// A completed pass must not cancel a retry armed while the pass was running
				// (a retained root barrier or a live non-root send failure), and a pass whose
				// connection was replaced must never cancel the replacement connection's retry.
				const supersededByConnection = this.#client !== undefined && !passClientCurrent;
				if (
					completed &&
					!interrupted &&
					!supersededByConnection &&
					!retryRequestedDuringPass &&
					!this.#hasRetainedRecoverableThreadRoot()
				)
					this.cancelRecoveryRetry();
				else this.scheduleRecoveryRetry();
				// A resolved pass means its progress is on disk. Persists stay fire-and-forget
				// during the pass, then the pass joins the chain before reporting completion.
				await this.cursorsFlushed;
				const passClientStillCurrent = this.#client === passClient;
				if ((completed || rootsSettled) && !interrupted && passClientStillCurrent)
					await this.#reportRecoveryComplete(passClient);
				// Compact only below the watermark that is now durable. Otherwise a crash
				// could restore an older watermark after the terminal evidence is gone,
				// resurrecting a rejected intent on the next rewalk.
				if (!this.#cursorSaveFault) {
					await this.compactTerminalImages();
					// Age, not reachability, is what licenses this reclamation, so it runs on
					// every resolved pass even when another target kept the pass incomplete.
					await this.reclaimAgedCompletedImages();
					// Only a pass that read every target can decide a channel is unreachable:
					// a failed thread discovery would otherwise hide live targets for good.
					// `completed` also excludes a thrown or incomplete pass; durable reachability
					// is the safety property and these gates are extra caution.
					if (completed && reclaimSafe) await this.reclaimUnreachableCompletedImages();
				}
				// The connection changed while the pass waited on cursor persistence: make sure
				// the replacement connection still gets its own recovery pass.
				if (!passClientStillCurrent && this.#client && !this.#recovering) this.scheduleRecoveryRetry();
			}
		});
	}

	/** Announces that every held legacy root was reconciled or classified, so the gateway can admit the rest. */
	async #reportRecoveryComplete(client: GajaewayClient | undefined): Promise<void> {
		if (!client || this.#client !== client) return;
		const capabilities = (client as { readonly negotiatedCapabilities?: readonly string[] }).negotiatedCapabilities;
		if (!capabilities?.includes(THREAD_ROOT_RECONCILE_CAPABILITY)) return;
		try {
			await client.request("gateway.adapterRecovery", { platform: "discord", complete: true });
		} catch (error) {
			console.error(
				`Discord adapter recovery completion report failed: ${error instanceof Error ? error.message : String(error)}`,
			);
		}
	}

	/**
	 * Asks the gateway for startup-held legacy Discord roots that are still
	 * pending under their parent-channel origin. This is a read-only progress
	 * report (`complete: false`) and does not release the gateway's admission hold.
	 * Every frame-bounded page must arrive on this connection before the result
	 * is usable; a failed or replaced page leaves the whole query unknown.
	 */
	async #pendingLegacyRoots(
		client: GajaewayClient | undefined = this.#client,
	): Promise<Map<string, string[]> | undefined> {
		const byChannel = new Map<string, string[]>();
		if (!client) return byChannel;
		// The negotiated gateway capability proves this connection supports the
		// pending-root query; lightweight unit fakes without negotiation metadata
		// keep their historical request sequences.
		const capabilities = (client as { readonly negotiatedCapabilities?: readonly string[] }).negotiatedCapabilities;
		if (!capabilities?.includes(THREAD_ROOT_RECONCILE_CAPABILITY)) return byChannel;
		let cursor: string | undefined;
		for (;;) {
			if (this.#client !== client) {
				console.error(
					"Discord pending legacy root query aborted: gateway connection replaced; keeping admission held for retry.",
				);
				return undefined;
			}
			let result: { readonly pendingThreadRoots?: unknown; readonly nextCursor?: unknown } | undefined;
			try {
				result = await client.request<{ readonly pendingThreadRoots?: unknown; readonly nextCursor?: unknown }>(
					"gateway.adapterRecovery",
					{
						platform: "discord",
						complete: false,
						...(cursor === undefined ? {} : { cursor }),
					},
				);
			} catch (error) {
				console.error(
					`Discord pending legacy root query failed: ${error instanceof Error ? error.message : String(error)}; keeping admission held for retry.`,
				);
				return undefined;
			}
			if (this.#client !== client) {
				console.error(
					"Discord pending legacy root query aborted: gateway connection replaced; keeping admission held for retry.",
				);
				return undefined;
			}
			const raw = result?.pendingThreadRoots;
			if (raw !== undefined && !Array.isArray(raw)) {
				console.error("Discord pending legacy root query returned an invalid page; keeping admission held for retry.");
				return undefined;
			}
			for (const entry of raw ?? []) {
				if (typeof entry !== "object" || entry === null) continue;
				const messageId = (entry as { readonly messageId?: unknown }).messageId;
				const channelId = (entry as { readonly channelId?: unknown }).channelId;
				if (typeof messageId !== "string" || typeof channelId !== "string") continue;
				if (!/^\d+$/.test(messageId) || channelId.length === 0) continue;
				const roots = byChannel.get(channelId) ?? [];
				if (!roots.includes(messageId)) roots.push(messageId);
				byChannel.set(channelId, roots);
			}
			const nextCursor = result?.nextCursor;
			if (nextCursor === undefined) return byChannel;
			if (typeof nextCursor !== "string" || !/^\d+$/.test(nextCursor) || nextCursor === cursor) {
				console.error(
					"Discord pending legacy root query returned an invalid nextCursor; keeping admission held for retry.",
				);
				return undefined;
			}
			cursor = nextCursor;
		}
	}

	/** Resolves once every cursor write queued so far has hit the cursor store. */
	get cursorsFlushed(): Promise<void> {
		return this.#cursorSaves;
	}

	/** Last recovery cursor load error, or undefined while persistence is healthy. */
	get cursorFault(): string | undefined {
		return this.#cursorFault;
	}

	/** Durable discard log, newest last; bounded by RECOVERY_DEAD_LETTER_CAP. */
	get deadLetters(): readonly RecoveryDeadLetter[] {
		return this.#cursors?.deadLetters ?? [];
	}

	/** Per-conversation discard aggregates; survive dead-letter eviction. */
	get deadLetterDigest(): Readonly<Record<string, RecoveryDeadLetterDigest>> {
		return this.#cursors?.deadLetterDigest ?? {};
	}

	/** True while a backoff retry of the recovery pass is armed. */
	get recoveryRetryPending(): boolean {
		return this.#retryTimer !== undefined;
	}

	/**
	 * Test seam: how many reconnects THIS adapter instance armed. The reconnect log line
	 * is process-global, so a leaked timer from another test's adapter cannot be told
	 * apart from this one's; an instance counter can.
	 */
	get reconnectCount(): number {
		return this.#reconnectCount;
	}

	/** Delay of the armed recovery retry timer, if there is one. */
	get recoveryRetryDelayMs(): number | undefined {
		return this.#retryDelayMs;
	}

	cancelRecoveryRetry(): void {
		this.#retryAttempt = 0;
		if (this.#retryTimer) clearTimeout(this.#retryTimer);
		this.#retryTimer = undefined;
		this.#retryDelayMs = undefined;
	}

	/** Adopt the single-owner lease acquired by supported in-process startup. */
	adoptOwnedLease(lease: Lease): void {
		this.#ownedLease = lease;
	}

	/** Close the outbox to new writes and wait for journal operations already in flight. */
	private drainOutbox(): Promise<void> {
		if (!this.#outboxDrain) this.#outboxDrain = this.#imageOutbox.close();
		return this.#outboxDrain;
	}

	/** Drain active journal operations, then release this adapter's owned lease. */
	private releaseAfterDrain(): Promise<void> {
		if (this.#closing) return this.#closing;
		const lease = this.#ownedLease;
		this.#ownedLease = undefined;
		const closing = (async () => {
			await Promise.all([this.drainOutbox(), this.#cursorSaves.catch(() => {})]);
			if (lease) await lease.release();
		})();
		this.#closing = closing;
		return closing;
	}

	/**
	 * Test seam: stop every timer this adapter armed so teardown cannot leak a
	 * reconnect or retry into a later test's mocked transport. An owned lease is
	 * released only after the outbox has drained, so a successor cannot overlap
	 * journal writes with this owner.
	 */
	dispose(): void {
		if (!this.#disposed) {
			this.#disposed = true;
			if (this.#reconnectTimer) clearTimeout(this.#reconnectTimer);
			this.#reconnectTimer = undefined;
			this.#reconnecting = false;
			if (this.#monitorTimer) clearTimeout(this.#monitorTimer);
			this.#monitorTimer = undefined;
			this.cancelRecoveryRetry();
			for (const timer of this.#imageRetries.values()) clearTimeout(timer);
			this.#imageRetries.clear();
			this.#imageRetryAttempts.clear();
			this.#deliveryOff?.();
			this.#deliveryOff = undefined;
			this.#progressOff?.();
			this.#progressOff = undefined;
			// Close synchronously before any suspended image or recovery owner can resume
			// and persist a stale journal snapshot over a successor's state.
			void this.drainOutbox();
		}
		if (this.#ownedLease !== undefined) {
			void this.releaseAfterDrain().catch((error: unknown) => {
				console.error(
					`Discord adapter lease release failed: ${error instanceof Error ? error.message : String(error)}`,
				);
			});
		}
	}

	/** Stop timers and wait for active outbox writes (and any owned lease release). */
	async close(): Promise<void> {
		this.dispose();
		if (this.#ownedLease !== undefined || this.#closing !== undefined) await this.releaseAfterDrain();
		else await Promise.all([this.drainOutbox(), this.#cursorSaves.catch(() => {})]);
	}

	/** One recovery delivery shared by the watermark scan and skipped legacy roots. */
	async #deliverRecoveryMessage(
		message: DiscordInboundMessage,
		channelId: string,
		botUser: unknown,
		passClient?: GajaewayClient,
	): Promise<RecoveryDelivery> {
		const passCurrent = () => !this.#disposed && (passClient === undefined || this.#client === passClient);
		if (!passCurrent()) return "unavailable";
		// Same normalization as live messageCreate: one decision, one origin shape,
		// one gateway verb — recovery never forks engagement semantics.
		const engagement = decideInbound(message, botUser, this.config.channels);
		const origin = discordMessageOrigin(message);
		// Register before the first await so a live reply in the thread cannot
		// overtake a root that recovery is retrying.
		if (origin.kind === "channel" && engagement?.mentioned) this.registerThreadRoot(message.id, origin.conversationId);
		let pendingImage: PendingImage | undefined;
		try {
			pendingImage = await this.#imageOutbox.get(message.id);
		} catch {
			// An edited message may have had an image removed. Its original
			// identity cannot be checked until the outbox is readable again.
			if (selectNativeImageAttachments(message).length > 0 || message.editedTimestamp != null) return "unavailable";
		}
		if (!passCurrent()) return "unavailable";
		await this.ensureCursors();
		const savedAck = this.#cursors?.acknowledged[message.id];
		if (savedAck?.legacyUnresolved === true) return this.holdUnresolvedLegacyAck(message.id, origin);
		if (pendingImage?.completed) {
			if (!pendingImage.declined || pendingImage.adapterDeclined === true) {
				this.#acceptThreadRoot(message.id);
				this.#joinedThreadHistory.delete(message.id);
				return "skip";
			}
			if (!engagement) {
				if (!(await this.finalizeDeclinedImageFence(pendingImage, message, pendingImage.origin ?? origin, channelId)))
					return "unavailable";
				this.#acceptThreadRoot(message.id);
				this.#joinedThreadHistory.delete(message.id);
				return "skip";
			}
			const source = await this.resolveDeclinedContextSource(message, channelId);
			if (
				source.status === "unavailable" &&
				!(await this.declinedRevalidationExpired(message.id, pendingImage.channelId))
			)
				return "unavailable";
			if (source.status !== "current") {
				if (!(await this.finalizeDeclinedImageFence(pendingImage, message, pendingImage.origin ?? origin, channelId)))
					return "unavailable";
				this.forgetAttempts(message.id);
				this.#acceptThreadRoot(message.id);
				this.#joinedThreadHistory.delete(message.id);
				return "skip";
			}
			const currentMessage = source.message;
			const declinedText = describeInboundBody(currentMessage);
			if (declinedText === "") {
				if (
					!(await this.finalizeDeclinedImageFence(
						pendingImage,
						currentMessage,
						pendingImage.origin ?? origin,
						channelId,
					))
				)
					return "unavailable";
				this.forgetAttempts(message.id);
				this.#acceptThreadRoot(message.id);
				this.#joinedThreadHistory.delete(message.id);
				return "skip";
			}
			const existing = this.#cursors?.attempts[message.id];
			const failingForMs = existing?.firstAt === undefined ? 0 : Date.now() - existing.firstAt;
			if ((existing?.terminalAttempts ?? 0) >= RECOVERY_MAX_ATTEMPTS || failingForMs >= IMAGE_INTENT_MAX_AGE_MS) {
				const summary = `declined image context refused: ${existing?.summary ?? "terminal rejection"}`;
				if (
					!(await this.abandonDeclinedImageContext(
						pendingImage,
						currentMessage,
						pendingImage.origin ?? origin,
						channelId,
						summary,
					))
				)
					return "unavailable";
				return "skip";
			}
			// A restored gateway database can predate the context ledger row that the
			// gateway wrote before returning engaged=false. Rebuild that ledger through
			// the idempotent context-only ingestion path, never as an engaged turn.
			const result = await this.requestRecovered(
				currentMessage.id,
				pendingImage.origin ?? origin,
				declinedText,
				{
					...engagement,
					contextOnly: true,
				},
				undefined,
				passClient,
			);
			if (result.verdict === "unavailable") {
				this.noteAttempt(message.id, pendingImage.channelId, result.failure, result.summary);
				this.flushCursors();
				const ledger = this.#cursors?.attempts[message.id];
				const failedForMs = ledger?.firstAt === undefined ? 0 : Date.now() - ledger.firstAt;
				if ((ledger?.terminalAttempts ?? 0) >= RECOVERY_MAX_ATTEMPTS || failedForMs >= IMAGE_INTENT_MAX_AGE_MS) {
					const summary = `declined image context refused: ${ledger?.summary ?? result.summary}`;
					if (
						await this.abandonDeclinedImageContext(
							pendingImage,
							currentMessage,
							pendingImage.origin ?? origin,
							channelId,
							summary,
						)
					)
						return "skip";
				}
				this.#releaseUnrecoverableThreadRoot(message.id, result.failure);
				return "unavailable";
			}
			if (result.verdict === "acked" && result.duplicate === true) {
				const accepted = await this.completeAcceptedImage(
					pendingImage,
					currentMessage,
					pendingImage.origin ?? origin,
					channelId,
				);
				if (accepted === "unavailable") {
					this.#releaseUnrecoverableThreadRoot(message.id, "retryable");
					return "unavailable";
				}
				this.forgetAttempts(message.id);
				this.#acceptThreadRoot(message.id);
				this.#joinedThreadHistory.delete(message.id);
				return "skip";
			}
			if (
				!(await this.finalizeDeclinedImageFence(pendingImage, currentMessage, pendingImage.origin ?? origin, channelId))
			) {
				this.#releaseUnrecoverableThreadRoot(message.id, "retryable");
				return "unavailable";
			}
			this.forgetAttempts(message.id);
			this.#acceptThreadRoot(message.id);
			this.#joinedThreadHistory.delete(message.id);
			return "skip";
		}
		if (engagement && savedAck?.declined === true) {
			if (!pendingImage) {
				if (selectNativeImageAttachments(message).length > 0)
					return await this.finishDeclinedImage(undefined, message, origin, engagement, RESOLVED_TURN, false);
				if (savedAck.contextRepair === true)
					return await this.repairDeclinedMessageContext(message, origin, engagement);
			}
			if (
				pendingImage &&
				pendingImage.completed !== true &&
				pendingImage.terminal !== true &&
				savedAck.contextRepair === true
			)
				return await this.finishDeclinedImage(pendingImage, message, origin, engagement, RESOLVED_TURN, false);
		}
		if (pendingImage) {
			const pendingOrigin = (pendingImage.origin ?? pendingImage.request?.origin) as OriginRef | undefined;
			if (
				pendingOrigin &&
				(this.#awaitsThreadDiscovery(pendingOrigin, message.id) ||
					this.#rootBarrierFor(pendingOrigin, message.id) !== undefined)
			)
				return "unavailable";
			return await this.retryPendingImage(pendingImage, message, true);
		}
		if (!engagement) return "skip";
		if (selectNativeImageAttachments(message).length > 0) {
			const prepared = await this.requestPrepared(
				message.id,
				async () => {
					if (!passCurrent())
						return {
							verdict: "unavailable",
							failure: "retryable",
							summary: "gateway connection replaced during recovery",
						};
					const outcome = await this.processImage(message, engagement, this.unnamedThreads, RESOLVED_TURN, true, true);
					return outcome === "unavailable"
						? { verdict: "unavailable", failure: "retryable", summary: "image recovery pending" }
						: { verdict: outcome === "acked" ? "acked" : "duplicate" };
				},
				true,
				origin,
				() => this.prepareImageOrigin(message, engagement, origin, this.unnamedThreads, origin.conversationId),
				{
					sourceIdentity: imageSourceIdentity(message),
					sourceText: typeof message.content === "string" ? message.content : "",
				},
			);
			return prepared.verdict;
		}
		const text = describeInboundBody(message);
		if (text === "") return "skip";
		// History recovery is partitioned by source channel, but an older image may target
		// this conversation from a DIFFERENT source: an image admitted in the parent
		// channel prepares to answer in this thread. Source cursors cannot order that
		// pair, so consult the same source-or-destination predicate live text uses before
		// dispatching recovered text. Parked and terminal rows are excluded by that
		// predicate, so both documented release exceptions still apply. A blocker — or an
		// unreadable journal, which cannot prove ordering — keeps this conversation's cursor
		// behind the message. This pass never awaits settlement: unrelated conversations
		// keep recovering and the image's own replay/retry path resolves the predecessor.
		const predecessors = await this.unresolvedImagePredecessors(message.id, channelId, origin.conversationId);
		if (predecessors === undefined) {
			console.error(
				`Discord recovery could not read the image outbox for channel=${channelId}; holding message=${message.id} instead of dispatching without ordering evidence.`,
			);
			return "unavailable";
		}
		const oldest = predecessors[0];
		if (oldest !== undefined) {
			console.error(
				`Discord recovery holding message=${message.id} in channel=${channelId} behind unresolved image=${oldest.messageId}; cursor stays behind it.`,
			);
			return "unavailable";
		}
		let preparedImages: { readonly images: PromptImage[] } | undefined;
		let failure: RecoveryFailureClass = "write-path-unknown";
		let summary = "unclassified chat.send failure";
		for (let attempt = 1; attempt <= RECOVERY_MAX_ATTEMPTS; attempt++) {
			if (!passCurrent()) return "unavailable";
			const result = await this.requestPrepared(
				message.id,
				async () => {
					if (!passCurrent())
						return {
							verdict: "unavailable",
							failure: "retryable",
							summary: "gateway connection replaced during recovery",
						};
					if (origin.kind === "channel" && engagement.mentioned) {
						try {
							preparedImages ??= await this.prepareImages(message);
						} catch (error) {
							const terminal = error instanceof DiscordImagePreparationError && error.disposition === "terminal";
							return {
								verdict: "unavailable",
								failure: terminal ? "terminal-message" : "retryable",
								summary: terminal ? "image input rejected" : "image download failed",
							};
						}
					}
					const replyOrigin = await this.prepareThreadOrigin(message, engagement, origin);
					if (!passCurrent())
						return {
							verdict: "unavailable",
							failure: "retryable",
							summary: "gateway connection replaced during recovery",
						};
					return this.requestRecovered(
						message.id,
						replyOrigin,
						text,
						engagement,
						preparedImages?.images.length ? preparedImages.images : undefined,
						passClient,
					);
				},
				true,
				origin,
				() => this.prepareThreadOrigin(message, engagement, origin),
			);
			if (result.verdict !== "unavailable") {
				this.forgetAttempts(message.id);
				return result.verdict;
			}
			if (!passCurrent()) return "unavailable";
			failure = result.failure;
			summary = result.summary;
			// Cross-pass accounting: a message alternating terminal and transient
			// failures still converges on its budget instead of blocking its channel.
			this.noteAttempt(message.id, channelId, failure, summary);
			if (attempt < RECOVERY_MAX_ATTEMPTS) await this.sleep(RECOVERY_ATTEMPT_BACKOFF_MS * 2 ** (attempt - 1));
		}
		this.flushCursors();
		const terminalAttempts = this.#cursors?.attempts[message.id]?.terminalAttempts ?? 0;
		// Out of per-pass budget. A discard is only *proposed* here, and only with
		// per-payload evidence (terminal classification) sustained across passes.
		// recoverConversation still refuses to commit it until a later message lands,
		// so a contract regression that fails every message discards nothing.
		if (failure === "terminal-message" && terminalAttempts >= RECOVERY_MAX_ATTEMPTS) {
			this.abandonThreadRoot(message.id);
			console.error(
				`Discord recovery proposes discarding message ${message.id} in channel ${channelId} after ${terminalAttempts} terminal message failures (${summary}); held until a later message proves the write path works.`,
			);
			return "discard-candidate";
		}
		console.error(
			`Discord recovery holding message ${message.id} in channel ${channelId} after ${RECOVERY_MAX_ATTEMPTS} failed chat.send attempts (${failure}: ${summary}); cursor stays behind it and the pass retries with backoff.`,
		);
		return "unavailable";
	}

	/**
	 * Reconciles one startup legacy parent-channel thread root that the persisted
	 * watermark would skip. Success (including an explicit skip/duplicate) returns
	 * true; retryable failure keeps the gateway's admission hold by leaving the
	 * recovery pass incomplete. A root that burned its terminal-failure budget can
	 * never move, so it is classified too: nothing is discarded, the gateway
	 * answers its stored row under the parent channel instead of blocking it.
	 */
	async #reconcileLegacyRoot(
		channel: RecoverableChannel,
		channelId: string,
		messageId: string,
		botUser: unknown,
		passClient: GajaewayClient,
	): Promise<RecoveryDelivery> {
		const passCurrent = () => !this.#disposed && this.#client === passClient;
		if (!passCurrent()) return "unavailable";
		let message: DiscordInboundMessage | undefined;
		try {
			message = await fetchRecoveryMessageById(channel, messageId);
		} catch (error) {
			if (!passCurrent()) return "unavailable";
			if (isPermanentDiscordUnreadable(error)) {
				console.warn(
					`Discord legacy thread root ${messageId} in channel ${channelId} is permanently unreadable: ${error instanceof Error ? error.message : String(error)}; classifying it as skipped.`,
				);
				this.#settleLegacyRoot(messageId, passClient);
				return "skip";
			}
			console.error(
				`Discord legacy thread root ${messageId} in channel ${channelId} could not be fetched: ${error instanceof Error ? error.message : String(error)}; keeping admission held for retry.`,
			);
			return "unavailable";
		}
		if (!passCurrent()) return "unavailable";
		if (!message) {
			console.warn(
				`Discord legacy thread root ${messageId} in channel ${channelId} is absent from channel history; classifying it as skipped.`,
			);
			this.#settleLegacyRoot(messageId, passClient);
			return "skip";
		}
		const verdict = await this.#deliverRecoveryMessage(message, channelId, botUser, passClient);
		if (verdict === "unavailable") return "unavailable";
		if (!passCurrent()) return "unavailable";
		this.#settleLegacyRoot(messageId, passClient);
		return verdict;
	}

	/** Recovers one conversation and discovers child threads when this is a configured parent. */
	private async recoverChannel(
		channelId: string,
		botUser: unknown,
		discoverThreads: boolean,
		pendingRoots: readonly string[] = [],
		passClient: GajaewayClient,
	): Promise<{
		readonly incomplete: boolean;
		readonly threadIds: readonly string[];
		readonly discoveryComplete: boolean;
	}> {
		const passCurrent = () => !this.#disposed && this.#client === passClient;
		const channelRootBarriers = this.#threadRootBarriersForChannel(channelId);
		let fetched: unknown;
		try {
			fetched = await this.discord.channels.fetch(channelId);
		} catch (error) {
			if (!isPermanentDiscordUnreadable(error)) {
				console.error(
					`Discord recovery could not fetch conversation ${channelId}: ${error instanceof Error ? error.message : String(error)}; cursor unchanged, retrying with backoff.`,
				);
				return { incomplete: true, threadIds: [], discoveryComplete: true };
			}
			return {
				incomplete: this.noteUnreadableRecoveryTarget(
					channelId,
					error instanceof Error ? error.message : String(error),
				),
				threadIds: [],
				discoveryComplete: true,
			};
		}
		if (!isRecoverableChannel(fetched)) {
			return {
				incomplete: this.noteUnreadableRecoveryTarget(channelId, "deleted, no access, or not a text channel"),
				threadIds: [],
				discoveryComplete: true,
			};
		}
		if (!passCurrent()) return { incomplete: true, threadIds: [], discoveryComplete: true };
		// A readable target re-opens barrier retention for this pass: retryable
		// root failures must stay held while recovery retries them, and a later
		// permanent read failure re-quarantines the target and releases them.
		this.#quarantinedRecoveryTargets.delete(channelId);
		const discovery = discoverThreads
			? await discoverRecoveryThreadIds(fetched, channelId, Date.now())
			: { threadIds: [] as readonly string[], complete: true };
		if (!passCurrent()) return { incomplete: true, threadIds: [], discoveryComplete: discovery.complete };
		const threadIds = discovery.threadIds;

		const cursors = this.#cursors;
		// A quarantined watermark (channel previously dropped from config) counts: resuming
		// from it beats replaying the whole bootstrap window on re-add.
		const persistedBefore = cursors?.recoveredThrough[channelId] ?? cursors?.quarantined[channelId]?.watermark;
		const nowMs = Date.now();
		// With no saved watermark the scan starts at the bootstrap lookback cursor,
		// so a pending legacy root older than that window is skipped exactly like
		// one behind a persisted watermark and still needs explicit reconciliation.
		const before = persistedBefore ?? snowflakeFromTimestamp(nowMs - RECOVERY_BOOTSTRAP_LOOKBACK_MS);
		// Pending intents can predate the cursor, and therefore will not occur in
		// the history page. Resolve them before delivering any newer history. On a
		// first-time DM there is no watermark yet; use the same bootstrap floor that
		// recovery itself applies so pre-window intents are not overtaken either.
		const pending = await this.#imageOutbox.load().catch(() => undefined);
		if (pending) {
			const horizon = before;
			const older = pending
				.filter(
					(entry) =>
						entry.channelId === channelId &&
						!entry.completed &&
						(!entry.terminal || !entry.audited) &&
						!snowflakeIsAfter(entry.messageId, horizon),
				)
				.sort((a, b) => (snowflakeIsAfter(a.messageId, b.messageId) ? 1 : a.messageId === b.messageId ? 0 : -1));
			for (const entry of older) {
				if ((await this.retryPendingImage(entry)) !== "unavailable") continue;
				// A budget-parked predecessor is not deliverable work and keeps the
				// documented exception: it releases the ingress chain and must not hold the
				// sorted history drain either.
				const latest = await this.#imageOutbox.get(entry.messageId).catch(() => undefined);
				if (latest?.deferred === true) continue;
				if (latest?.completed || (latest?.terminal && latest.audited)) continue;
				return { incomplete: true, threadIds, discoveryComplete: discovery.complete };
			}
		}
		// A persisted watermark can sit at or past a legacy root that is still
		// pending under the parent-channel origin (for example after an earlier
		// adapter/gateway crash), and a legacy-cursor rewind can make one visible
		// to the history scan. Reconcile every pending root explicitly before the
		// scan so each is delivered from its fetched message exactly once.
		const pendingRootIds = new Set(pendingRoots);
		const reconciledPendingRoots = new Map<string, "skip" | "hold">();
		let pendingRootsIncomplete = false;
		for (const messageId of pendingRoots) {
			if (!passCurrent()) return { incomplete: true, threadIds, discoveryComplete: discovery.complete };
			const verdict = await this.#reconcileLegacyRoot(fetched, channelId, messageId, botUser, passClient);
			if (verdict === "unavailable") pendingRootsIncomplete = true;
			else reconciledPendingRoots.set(messageId, verdict === "hold" ? "hold" : "skip");
			if (!passCurrent()) return { incomplete: true, threadIds, discoveryComplete: discovery.complete };
		}
		if (!passCurrent()) return { incomplete: true, threadIds, discoveryComplete: discovery.complete };
		const heldScan = this.#heldRecoveryScans.get(channelId);
		const outcome = await recoverConversation(fetched, {
			cursor: before,
			resumeFrom: heldScan?.cursor === before ? heldScan.resumeFrom : undefined,
			nowMs,
			// Attachment-only image messages have empty content but still need to
			// reach deliver so their native bytes are recovered with the turn.
			skipEmptyContent: false,
			deliver: (message) => {
				if (!passCurrent()) return Promise.resolve("unavailable");
				if (pendingRootIds.has(message.id)) {
					return Promise.resolve(reconciledPendingRoots.get(message.id) ?? "unavailable");
				}
				return this.#deliverRecoveryMessage(message, channelId, botUser, passClient);
			},
			onDiscard: (message) => {
				const ledger = this.#cursors?.attempts[message.id];
				console.error(
					`Discord recovery is DISCARDING message ${message.id} in channel ${channelId} after ${ledger?.terminalAttempts ?? RECOVERY_MAX_ATTEMPTS} terminal message failures (${ledger?.summary ?? "terminal rejection"}). Dead-lettered; the rest of the backfill continues.`,
				);
				this.deadLetter({
					messageId: message.id,
					conversationId: channelId,
					classification: "terminal-message",
					attempts: ledger?.terminalAttempts ?? RECOVERY_MAX_ATTEMPTS,
					at: new Date().toISOString(),
					summary: ledger?.summary ?? "terminal rejection",
				});
				this.abandonThreadRoot(message.id);
				this.forgetAttempts(message.id);
			},
		});
		if (!passCurrent()) return { incomplete: true, threadIds, discoveryComplete: discovery.complete };
		// Durable progress is everything the run walked past — acked sends, known duplicates
		// and committed discards alike. Anything narrower strands the gap behind a page bound
		// full of skipped messages.
		//
		// NIT (accepted): this runs once per pass, so a crash mid-pass loses the in-pass
		// window and the next pass re-sends it. Exactly-once there rests on the gateway's
		// durable message-id dedupe (inbound_messages/conversation_context), not on this
		// watermark; per-message persistence would cost one fsync per replayed message. The
		// dead-letter record is written before the cursor moves and is idempotent per message
		// id, so the replay cannot double-count a discard.
		this.advanceRecovered(channelId, outcome.advancedTo);
		if (outcome.resumeFrom !== undefined && (outcome.truncated || outcome.failed))
			this.#heldRecoveryScans.set(channelId, { cursor: outcome.advancedTo, resumeFrom: outcome.resumeFrom });
		else this.#heldRecoveryScans.delete(channelId);
		if (outcome.fetchError) {
			// A conversation the bot cannot read must not drive the 60s pass loop forever:
			// quarantine it under the same bound the channel-fetch path uses, so healthy
			// conversations can complete and the dead one is probed again on reconnect.
			if (outcome.fetchErrorPermanent)
				return {
					incomplete: this.noteUnreadableRecoveryTarget(channelId, outcome.fetchError) || pendingRootsIncomplete,
					threadIds,
					discoveryComplete: discovery.complete,
				};
			console.error(
				`Discord recovery could not read history for channel ${channelId}: ${outcome.fetchError}; other channels continue, retrying with backoff.`,
			);
			return { incomplete: true, threadIds, discoveryComplete: discovery.complete };
		}
		if (outcome.failed) {
			const reason =
				outcome.held > 0
					? `${outcome.held} message(s) failed the same way with nothing succeeding in between — treating it as a gateway write-path problem, discarding nothing`
					: "gateway unavailable";
			console.error(
				`Discord recovery paused for channel ${channelId} at message ${outcome.advancedTo}; ${reason}, retrying with backoff.`,
			);
			return { incomplete: true, threadIds, discoveryComplete: discovery.complete };
		}
		if (outcome.truncated) {
			const progress =
				before !== undefined && outcome.advancedTo === before
					? `cursor unchanged at ${before}`
					: `cursor advanced to ${outcome.advancedTo}`;
			console.error(
				`Discord recovery hit the ${RECOVERY_MAX_PAGES}-page bound for channel ${channelId} after ${outcome.delivered} fresh message(s), ${outcome.duplicates} duplicate(s), and ${outcome.skipped} skip(s); ${progress}.`,
			);
			return { incomplete: true, threadIds, discoveryComplete: discovery.complete };
		}
		if (outcome.delivered > 0 || outcome.duplicates > 0 || outcome.skipped > 0 || outcome.discarded > 0) {
			console.log(
				`Discord recovery backfilled ${outcome.delivered} fresh message(s), found ${outcome.duplicates} duplicate(s), skipped ${outcome.skipped}, and discarded ${outcome.discarded} for channel ${channelId}.`,
			);
		}
		// A conversation is re-admitted only once a pass read it end to end: the counter that
		// quarantines an unreadable conversation has to survive a pass whose fetch or history
		// read failed, or the bound would never be reached.
		this.clearUnreadableRecoveryTarget(channelId);
		// This pass read the channel end to end and will not revisit any root message it
		// did not see (deleted, skipped, or outside the fetched history). Unresolved
		// barriers from before the pass can no longer be accepted by recovery, so release them.
		this.#releasePassedThreadRoots(channelRootBarriers, passClient);
		this.#recoveryScannedChannels.add(channelId);
		return { incomplete: pendingRootsIncomplete, threadIds, discoveryComplete: discovery.complete };
	}

	private noteUnreadableRecoveryTarget(conversationId: string, reason: string): boolean {
		const attempts = (this.#unreadableRecoveryTargets.get(conversationId) ?? 0) + 1;
		this.#unreadableRecoveryTargets.set(conversationId, attempts);
		if (attempts < RECOVERY_UNREADABLE_QUARANTINE_ATTEMPTS) {
			console.error(
				`Discord recovery could not read conversation ${conversationId}: ${reason}; cursor unchanged, retrying with backoff (${attempts}/${RECOVERY_UNREADABLE_QUARANTINE_ATTEMPTS}).`,
			);
			return true;
		}
		this.#quarantinedRecoveryTargets.add(conversationId);
		if (attempts === RECOVERY_UNREADABLE_QUARANTINE_ATTEMPTS) {
			console.warn(
				`Discord recovery quarantined unreadable conversation ${conversationId} after ${attempts} attempts (${reason}); its watermark is retained and other conversations may complete. It will be probed again on reconnect.`,
			);
		}
		// No scheduled pass retries a quarantined target until reconnect, so even a
		// barrier registered by a fresh pending-root report on an already-quarantined
		// channel must not strand live children.
		this.#releaseQuarantinedThreadRoots(conversationId);
		return false;
	}

	/**
	 * Bounds partial thread discovery the same way an unreadable channel is bounded: it
	 * stays an incomplete pass (and so keeps reclamation off) while attempts are below the
	 * bound, then stops driving the 60s retry loop. Re-enumeration resumes on reconnect.
	 */
	private notePartialDiscovery(conversationId: string): boolean {
		const attempts = (this.#partialDiscovery.get(conversationId) ?? 0) + 1;
		this.#partialDiscovery.set(conversationId, attempts);
		if (attempts < RECOVERY_UNREADABLE_QUARANTINE_ATTEMPTS) return true;
		if (attempts === RECOVERY_UNREADABLE_QUARANTINE_ATTEMPTS)
			console.warn(
				`Discord recovery quarantined partial thread discovery for ${conversationId} after ${attempts} attempts; history recovery continues and completed image reclamation stays disabled for this process until discovery succeeds.`,
			);
		return false;
	}

	private clearUnreadableRecoveryTarget(conversationId: string): void {
		this.#quarantinedRecoveryTargets.delete(conversationId);
		const attempts = this.#unreadableRecoveryTargets.get(conversationId);
		if (attempts === undefined) return;
		this.#unreadableRecoveryTargets.delete(conversationId);
		if (attempts >= RECOVERY_UNREADABLE_QUARANTINE_ATTEMPTS)
			console.log(`Discord recovery re-admitted conversation ${conversationId} after history became readable.`);
	}

	/** Re-runs recovery after a backoff so a paused or truncated gap keeps draining. */
	private scheduleRecoveryRetry(): void {
		if (this.#disposed) return;
		if (this.#recovering) this.#retryRequestedDuringPass = true;
		if (this.#retryTimer) return;
		const delay = Math.min(RECOVERY_RETRY_MAX_MS, RECOVERY_RETRY_BASE_MS * 2 ** Math.min(this.#retryAttempt++, 6));
		console.log(`Discord recovery retrying in ${delay}ms.`);
		this.#retryDelayMs = delay;
		const timer = setTimeout(() => {
			this.#retryTimer = undefined;
			this.#retryDelayMs = undefined;
			void this.recoverMissedMessages();
		}, delay);
		timer.unref?.();
		this.#retryTimer = timer;
	}

	/**
	 * Durably records a discarded message before the cursor moves past it. Console lines are
	 * lost on restart; this record is what makes a discard auditable and replayable by hand.
	 */
	private deadLetter(entry: RecoveryDeadLetter): void {
		const current = this.#cursors;
		if (!current) return;
		this.persist(recordDeadLetter(current, entry));
	}

	/**
	 * Stages one failed attempt in the cross-pass ledger. Staged, not persisted: the retry
	 * loop calls this up to RECOVERY_MAX_ATTEMPTS times per message and `flushCursors` writes
	 * the accumulated result once, so a blocked message costs one save instead of three.
	 */
	private noteAttempt(
		messageId: string,
		conversationId: string,
		classification: RecoveryFailureClass,
		summary: string,
	): void {
		const current = this.#cursors;
		if (!current) return;
		this.#cursors = recordAttempt(current, messageId, conversationId, classification, summary);
	}

	/** Drops the ledger entry for a message that landed or was discarded. */
	private forgetAttempts(messageId: string): void {
		const current = this.#cursors;
		if (!current) return;
		const next = clearAttempt(current, messageId);
		if (next !== current) this.persist(next);
	}

	/** Persists whatever is currently staged in memory. */
	private flushCursors(): void {
		const current = this.#cursors;
		if (current) this.persist(current);
	}

	private ensureCursors(): Promise<void> {
		this.#cursorLoads ??= loadRecoveryCursors(this.recoveryCursorPath)
			.then((state) => {
				this.#cursors = state;
				this.#loadedKnownDms = Object.keys(pruneKnownDms(state, Date.now()).knownDms).length > 0;
				this.#loadedAcknowledged = Object.keys(state.acknowledged).length > 0;
				this.#cursorFault = undefined;
			})
			.catch((error: unknown) => {
				// Observable and retryable: drop the memoized load so the next recovery pass
				// tries again instead of silently running without persistence forever.
				this.#cursorFault = error instanceof Error ? error.message : String(error);
				this.#cursorLoads = undefined;
				console.error(`Discord recovery cursor load failed: ${this.#cursorFault}`);
			});
		return this.#cursorLoads;
	}

	/**
	 * Records recovery progress for a conversation and persists it (serialized,
	 * fire-and-forget). Only completed recovery progress lands here — live sends must never
	 * push this watermark past a gap they did not backfill (issue #33). Watermarks for
	 * conversations recovery does not iterate (threads/DMs, channels dropped from config)
	 * are moved to the bounded `quarantined` section rather than deleted.
	 */
	private advanceRecovered(conversationId: string, messageId: string): void {
		const current = this.#cursors;
		if (!current) return;
		const existing = current.recoveredThrough[conversationId] ?? current.quarantined[conversationId]?.watermark;
		if (existing !== undefined && !snowflakeIsAfter(messageId, existing)) return;
		this.persist(
			retainRecoveryCursors(
				{ ...current, recoveredThrough: { ...current.recoveredThrough, [conversationId]: messageId } },
				this.#recoverableIds,
			),
		);
	}

	private scheduleClientReconciliation(): void {
		const run = () =>
			this.ensureCursors()
				.then(() => this.reconcileGatewayRestore())
				.catch(() => {});
		const active = this.#restoreCheck;
		if (active) void active.catch(() => {}).then(run);
		else void run();
	}

	private clientReconciliationPending(): boolean {
		if (this.#client === undefined) return false;
		// Unavailable cursor state is not proof that a database restore has already
		// been reconciled. The active recovery pass still replays persisted exact
		// requests before its cursor fail-fast; every ordering-sensitive live path waits.
		if (this.#cursors === undefined) return !this.inActiveRecoveryPass();
		return this.#reconciledClientEpoch < this.#clientEpoch;
	}

	private wakeClientReconcileWaiters(): void {
		const waiters = this.#clientReconcileWaiters.splice(0);
		for (const wake of waiters) wake();
	}

	private markClientReconciled(epoch: number, client: GajaewayClient): void {
		if (this.#client !== client || this.#clientEpoch !== epoch) return;
		if (epoch <= this.#reconciledClientEpoch) return;
		this.#reconciledClientEpoch = epoch;
		this.wakeClientReconcileWaiters();
	}

	private awaitClientReconciled(): Promise<void> {
		if (!this.#client || !this.clientReconciliationPending()) return Promise.resolve();
		return new Promise<void>((resolve) => {
			this.#clientReconcileWaiters.push(resolve);
		});
	}

	/** Single-flight guard: concurrent monitor ticks and recovery passes adopt one identity once. */
	#restoreCheck: Promise<boolean> | undefined;
	/**
	 * Resolves only after a detected database-identity change has been adopted. A
	 * failed attempt keeps it pending so live dispatch cannot pass a completed
	 * image predecessor while its replay intent is still unwritten.
	 */
	#restorePending: Promise<void> | undefined;
	#restorePendingRelease: (() => void) | undefined;

	private reconcileGatewayRestore(fromRecovery = false): Promise<boolean> {
		this.#restoreCheck ??= this.checkGatewayRestore(fromRecovery).finally(() => {
			this.#restoreCheck = undefined;
		});
		return this.#restoreCheck;
	}

	private markRestorePending(): void {
		this.#checkedDeclinedEvidence.clear();
		if (this.#restorePending) return;
		this.#restorePending = new Promise<void>((resolve) => {
			this.#restorePendingRelease = resolve;
		});
	}

	private settleRestorePending(): void {
		const release = this.#restorePendingRelease;
		this.#restorePending = undefined;
		this.#restorePendingRelease = undefined;
		release?.();
	}

	/**
	 * Hold a live ordering decision until a database-identity reconciliation has
	 * settled. Until then a completed image row may still be converted into a
	 * replay intent; treating it as resolved evidence would let newer work reach
	 * the gateway first and invert restored/live order.
	 */
	private inActiveRecoveryPass(): boolean {
		return (
			this.#recovering &&
			this.#activeRecoveryPass !== undefined &&
			this.#recoveryContext.getStore() === this.#activeRecoveryPass
		);
	}

	private async awaitRestoreReconciliation(): Promise<void> {
		let cursorLoadAttempt = 0;
		for (;;) {
			if (this.#restorePending) {
				await this.#restorePending;
				continue;
			}
			if (this.#restoreCheck) {
				await this.#restoreCheck.catch(() => {});
				continue;
			}
			if (this.#client !== undefined && this.#cursors === undefined && !this.inActiveRecoveryPass()) {
				await this.ensureCursors();
				if (this.#cursors === undefined) {
					this.scheduleRecoveryRetry();
					const backoff = Math.min(
						RECOVERY_RETRY_MAX_MS,
						RECOVERY_ATTEMPT_BACKOFF_MS * 2 ** Math.min(cursorLoadAttempt++, 6),
					);
					console.error(
						`Discord ordering could not load recovery cursors${this.#cursorFault ? ` (${this.#cursorFault})` : ""}; holding live dispatch for ${backoff}ms before retrying the load.`,
					);
					await this.sleep(backoff);
					continue;
				}
			}
			if (this.clientReconciliationPending()) {
				if (this.#recovering) {
					// The guarded status check returns without marking a new client epoch
					// reconciled while a pass owns the latch. The pass must unwind first so
					// the epoch can reconcile without rewinding mid-pass; other callers wait
					// for that unwind instead of waiting on a reconciliation that cannot run.
					if (this.inActiveRecoveryPass()) throw new RecoveryPassUnwind();
					if (this.#recoveryDone) {
						await this.#recoveryDone;
						continue;
					}
				}
				// A newly installed client must reconcile its database identity before an
				// existing owner (or a fresh image) may dispatch through it.
				const reconciled = this.awaitClientReconciled();
				void this.reconcileGatewayRestore().catch(() => {});
				await reconciled;
				continue;
			}
			return;
		}
	}

	/**
	 * Adopts the gateway database identity the socket reports and reconciles the
	 * cursors written under a different one.
	 *
	 * Cursor files predating identity tracking have watermarks but no baseline. If
	 * an operator restored the database before that first baseline was recorded,
	 * recovery would resume after messages the restored backup lacks. The first
	 * identity is therefore only adopted as-is when the state carries no recovery
	 * evidence; a populated legacy state is rewound to the replay floor and its
	 * image completion tombstones are invalidated once, exactly like a detected
	 * database replacement.
	 */
	private async checkGatewayRestore(fromRecovery = false): Promise<boolean> {
		if (this.#disposed) return false;
		// A rewind must never land inside a running recovery pass: the pass captured the
		// old watermark, so it would re-advance that channel after the rewind and the
		// [floor, old watermark) interval would never be replayed. The pass reconciles
		// itself before it reads cursors; every other caller waits for the next poll.
		if (this.#recovering && !fromRecovery) return true;
		const state = this.#cursors;
		const client = this.#client;
		if (!state || !client) return true;
		const clientEpoch = this.#clientEpoch;
		let result: GatewayStatusResult | undefined;
		try {
			result = await client.request<GatewayStatusResult>("gateway.status");
		} catch {
			console.error(
				fromRecovery
					? "Discord gateway database identity probe failed; holding recovery."
					: "Discord gateway database identity probe failed; keeping client unreconciled and reconnecting.",
			);
			// Never mark an unknown client epoch reconciled: a completed image row may still
			// need rewind/invalidation against a restored database. Reconnect to obtain an
			// authoritative identity; live ordering waits on the pending epoch until then.
			if (!fromRecovery) this.scheduleReconnect();
			return false;
		}
		if (this.#disposed) return false;
		const identity = result?.database?.identity;
		if (identity === undefined) {
			// Lightweight fake clients predating capability negotiation answer with an
			// empty status object; a status that explicitly carries `database` without
			// an identity is a negotiated gateway that failed to prove its baseline.
			const negotiated = (client as { readonly negotiatedCapabilities?: readonly string[] }).negotiatedCapabilities;
			const answeredWithoutDatabase = typeof result === "object" && result !== null && "database" in result;
			if (negotiated === undefined && !answeredWithoutDatabase) {
				this.markClientReconciled(clientEpoch, client);
				this.settleRestorePending();
				return true;
			}
			console.error(
				fromRecovery
					? "Discord gateway database identity unavailable; holding recovery."
					: "Discord gateway database identity unavailable; keeping client unreconciled and reconnecting.",
			);
			if (!fromRecovery) this.scheduleReconnect();
			return false;
		}
		if (identity === state.gatewayDbIdentity) {
			this.markClientReconciled(clientEpoch, client);
			this.settleRestorePending();
			return true;
		}
		// Mark the rewind before any await: live dispatch that observes the old
		// completed rows must wait for their invalidation, not just for the cursor
		// flush in progress.
		this.markRestorePending();
		const legacy = state.gatewayDbIdentity === undefined;
		let next: RecoveryCursorState = this.#cursors ?? state;
		// Legacy live guild sends never advanced cursors, even before the first history pass.
		const configured = new Set(Object.keys(this.config.channels ?? {}));
		if (!legacy || (await this.hasRecoveryEvidence(next))) {
			// Completed guild images keep their resolved destination across the rewind:
			// history rediscovery alone would default a thread-bound image back to
			// its source channel for recovered non-live replay.
			const retainGuild = (entry: PendingImage) =>
				!entry.declined && entry.payloadUnknown !== true && !isImageReplayBeyondDedupe(entry);
			const replayChannels = new Set<string>();
			let completedDms: Array<{ channelId: string; at: number }> = [];
			const contextRepairDms = new Set<string>();
			const contextRepairGuildChannels = new Set<string>();
			const restoredDeclinedIds = new Set<string>();
			const now = Date.now();
			const cutoff = now - RECOVERY_KNOWN_DM_TTL_MS;
			const restoredFloor = snowflakeFromTimestamp(now - IMAGE_REPLAY_RETENTION_MS);
			let latest = this.#cursors ?? state;
			let preservedAcknowledged: Record<string, RecoveryAcknowledgedEntry> = {};
			try {
				const observed = new Map<string, number>();
				// Local durable image evidence can resolve a legacy ACK whose gateway
				// disposition did not survive the restore: a declined fence proves
				// context-only, while a live/completed non-declined intent proves an
				// accepted image that must replay against the restored database.
				const localDeclined = new Set<string>();
				const localAccepted = new Set<string>();
				for (const entry of await this.#imageOutbox.load()) {
					if (entry.declined === true) localDeclined.add(entry.messageId);
					else if (entry.terminal !== true && entry.payloadUnknown !== true) localAccepted.add(entry.messageId);
					if (!entry.completed) continue;
					if (entry.declined) {
						if (entry.adapterDeclined === true) continue;
						const at = entry.completedAt ?? snowflakeTimestamp(entry.messageId);
						if (at <= 0 || at < cutoff) continue;
						restoredDeclinedIds.add(entry.messageId);
						if (entry.dm) {
							observed.set(entry.channelId, Math.max(observed.get(entry.channelId) ?? 0, at));
							contextRepairDms.add(entry.channelId);
						} else {
							contextRepairGuildChannels.add(entry.channelId);
						}
						continue;
					}
					if (entry.payloadUnknown === true) continue;
					if (!entry.dm) {
						if (retainGuild(entry)) replayChannels.add(entry.channelId);
						continue;
					}
					const at = entry.completedAt ?? snowflakeTimestamp(entry.messageId);
					if (at <= 0) continue;
					observed.set(entry.channelId, Math.max(observed.get(entry.channelId) ?? 0, at));
				}
				// Legacy ACK-only ids never recorded whether the gateway accepted a turn
				// or only context. Reconcile them with durable inbound evidence in the
				// current gateway database. Accepted rows and swept markers resolve to an
				// accepted acknowledgement; decline receipts, pre-receipt context-only rows,
				// and local declined fences resolve to context-repair-only. Absent evidence
				// stays explicitly unresolved instead of fabricating a decline, so it is
				// neither replayed as a turn nor completed as context-only until later
				// recovery finds evidence.
				latest = this.#cursors ?? state;
				const legacySnapshotAcknowledged = latest.acknowledged;
				const evidenceEntries = Object.fromEntries(
					Object.entries(legacySnapshotAcknowledged).filter(([, entry]) =>
						legacy ? true : entry.legacyUnresolved === true || entry.declined === true,
					),
				);
				const legacyEvidence =
					legacy || Object.keys(evidenceEntries).length > 0
						? await this.legacyAcknowledgementEvidence(client, evidenceEntries)
						: undefined;
				// Live cursor mutations may land while the evidence query awaits; never
				// overwrite them with the pre-query snapshot, and retry on a replaced client.
				if (this.#disposed || this.#client !== client || this.#clientEpoch !== clientEpoch) return false;
				latest = this.#cursors ?? state;
				const snapshotIds = new Set(Object.keys(legacySnapshotAcknowledged));
				preservedAcknowledged = Object.fromEntries(
					Object.entries(latest.acknowledged).flatMap(([id, entry]) => {
						if (!snapshotIds.has(id)) {
							return [[id, entry.declined === true ? { ...entry, contextRepair: true } : { ...entry }] as const];
						}
						const original = legacySnapshotAcknowledged[id];
						if (legacyEvidence?.accepted.has(id)) {
							// Accepted entries verified against durable inbound or swept evidence stay
							// acknowledged; a conflicting decline receipt or stale declined fence never
							// supersedes the accepted turn.
							const { legacyUnresolved: _unresolved, contextRepair: _repair, declined: _declined, ...accepted } = entry;
							return [[id, accepted] as const];
						}
						if (entry.declined === true || original?.declined === true) {
							const { legacyUnresolved: _unresolved, ...continued } = entry;
							return [[id, { ...continued, declined: true, contextRepair: true }] as const];
						}
						if (original?.legacyUnresolved === true && entry.legacyUnresolved !== true) {
							// A live ACK resolved the retained unresolved id while the evidence
							// query awaited; keep that fresh acknowledgement.
							return [[id, { ...entry }] as const];
						}
						if (legacyEvidence?.declined.has(id)) {
							const { legacyUnresolved: _unresolved, ...declined } = entry;
							return [[id, { ...declined, declined: true, contextRepair: true }] as const];
						}
						if (localDeclined.has(id)) {
							// A local declined fence resolves the ACK as context-only (never promoted).
							const { legacyUnresolved: _unresolved, ...declined } = entry;
							return [[id, { ...declined, declined: true, contextRepair: true }] as const];
						}
						if (localAccepted.has(id)) {
							// A local non-declined image intent is accepted-image evidence: drop the
							// stale ACK so recovery replays the accepted image instead of holding it
							// as unresolved or resolving it to context-only.
							return [];
						}
						if (legacyEvidence?.legacyContext.has(id)) {
							// Accepted/swept evidence was excluded above, so a pre-receipt context row
							// shows the base gateway handled this id as context-only. Persist that as a
							// context-repair fence so a later restore can rebuild the row without ever
							// promoting it into an engaged turn.
							const { legacyUnresolved: _unresolved, ...declined } = entry;
							return [[id, { ...declined, declined: true, contextRepair: true }] as const];
						}
						if (!legacy && entry.legacyUnresolved !== true) {
							// The restored database may lack an accepted row (or its payload), so
							// revalidate this ACK against the recovered source instead of dropping it
							// and letting an edited image replay blind as a fresh turn.
							if (snowflakeIsAfter(id, restoredFloor)) return [[id, { ...entry, restoredUnverified: true }] as const];
							return [];
						}
						// No evidence proves the old disposition: keep it unresolved, never a
						// fabricated decline, and never an engaged turn on its own.
						const { legacyUnresolved: _unresolved, contextRepair: _repair, ...unresolved } = entry;
						return [[id, { ...unresolved, legacyUnresolved: true }] as const];
					}),
				);
				for (const [id, entry] of Object.entries(preservedAcknowledged)) {
					if (entry.legacyUnresolved === true) this.skipUnresolvedLegacyAck(id);
				}
				// Acknowledged fallback dispositions have no outbox row when both decline
				// budgets were full, but the surviving cursor record still identifies the
				// channel whose context-only receipt rebuilds after the restore.
				for (const [id, entry] of Object.entries(preservedAcknowledged)) {
					if (entry.declined !== true || entry.originKey === undefined) continue;
					let origin: OriginRef;
					try {
						origin = parseOriginKey(entry.originKey);
					} catch {
						continue;
					}
					if (origin.platform !== "discord") continue;
					let at = now;
					try {
						at = snowflakeTimestamp(id);
					} catch {
						// Invalid legacy id: keep the latest observation instead of dropping evidence.
					}
					if (at <= 0 || at < cutoff) continue;
					if (origin.kind === "dm") {
						observed.set(origin.conversationId, Math.max(observed.get(origin.conversationId) ?? 0, at));
						contextRepairDms.add(origin.conversationId);
					} else {
						contextRepairGuildChannels.add(origin.conversationId);
						if (origin.parentId) contextRepairGuildChannels.add(origin.parentId);
					}
				}
				completedDms = [...observed].map(([channelId, at]) => ({ channelId, at }));
			} catch {
				// Rewinding watermarks without clearing completion evidence could leave an
				// acknowledged image suppressed forever. Keep the old state and retry the
				// adoption on the next status poll.
				return false;
			}
			// The rewind invalidates completed tombstones; without this the post-rewind
			// walk would still skip every image this process already delivered, and a
			// completed DM whose tombstone was just cleared would drop out of history.
			this.#imageGeneration++;
			this.#imageDone.clear();
			this.#inbound.resetAcknowledged();
			this.#heldRecoveryScans.clear();
			const floor = snowflakeFromTimestamp(Date.now() - IMAGE_REPLAY_RETENTION_MS);
			next = {
				...latest,
				// The gateway database was replaced, so durable successful acknowledgements from
				// the old database must not suppress replay of messages it no longer holds.
				// Legacy ids verified against this database's accepted-inbound evidence keep
				// their accepted acknowledgement; unverified legacy ids were fenced as
				// declined instead. Declined dispositions survive as context-only fences and
				// must still rebuild their context in the restored ledger without becoming turns.
				acknowledged: preservedAcknowledged,
				recoveredThrough: Object.fromEntries(
					Object.entries(latest.recoveredThrough).map(([id, watermark]) => [
						id,
						snowflakeIsAfter(watermark, floor) ? floor : watermark,
					]),
				),
				quarantined: Object.fromEntries(
					Object.entries(latest.quarantined).map(([id, entry]) => [
						id,
						{
							...entry,
							watermark: snowflakeIsAfter(entry.watermark, floor) ? floor : entry.watermark,
						},
					]),
				),
			};
			// Rebind below every existing live slot: a completed DM that only needs a history
			// target must never displace a genuinely recent live DM when the bounded set is
			// full. `pruneKnownDms` keeps the highest seq, so newest-first ordering is what
			// preserves the newest completions; lastSeenAt keeps their real observation time
			// so TTL expires from the DM's own recency, not from the restore.
			const known = { ...next.knownDms };
			let seq = Math.min(...Object.values(known).map((entry) => entry.seq), next.sequence + 1);
			for (const { channelId, at } of completedDms
				.filter((entry) => entry.at >= cutoff && known[entry.channelId] === undefined)
				.sort((a, b) => b.at - a.at)) {
				known[channelId] = { lastSeenAt: new Date(Math.min(at, now)).toISOString(), seq: --seq };
			}
			const knownDms = pruneKnownDms({ ...next, knownDms: known }, now).knownDms;
			// Live DM discovery need not have advanced a watermark. On restore,
			// scan the full horizon instead of the 24h bootstrap window.
			const recoveredThrough = { ...next.recoveredThrough };
			for (const id of [...configured, ...replayChannels, ...contextRepairGuildChannels]) {
				if (!next.quarantined[id]) recoveredThrough[id] ??= floor;
			}
			// Completed DMs remain recovery targets even when the live set is full.
			for (const id of [...Object.keys(knownDms), ...completedDms.map((dm) => dm.channelId)])
				recoveredThrough[id] ??= next.quarantined[id]?.watermark ?? floor;
			const {
				restoredContextDms: _replacedContextDms,
				restoredContextGuildChannels: _replacedContextGuildChannels,
				...nextBase
			} = next;
			next = {
				...nextBase,
				knownDms,
				recoveredThrough,
				restoredThreadParents: [...configured],
				...(contextRepairDms.size ? { restoredContextDms: [...contextRepairDms] } : {}),
				...(contextRepairGuildChannels.size ? { restoredContextGuildChannels: [...contextRepairGuildChannels] } : {}),
			};
			// Persist the rewind and DM discovery while completion tombstones still
			// exist. A crash or cursor write failure must not lose the only durable
			// reference to a non-enumerable DM before the restore can replay it.
			this.persist(next);
			await this.cursorsFlushed;
			if (this.#cursorSaveFault) return false;
			try {
				await this.#imageOutbox.invalidateCompleted(
					retainGuild,
					(entry) =>
						restoredDeclinedIds.has(entry.messageId) && entry.declined === true && entry.adapterDeclined !== true,
				);
				// Owners started during cursor persistence could still have read
				// a pre-restore tombstone. Fence those observations as well.
				this.#imageGeneration++;
				this.#imageDone.clear();
			} catch {
				// Keep the identity unadopted so the next status poll retries the replay.
				return false;
			}
			console.error(
				legacy
					? "Discord recovery cursors predate gateway database identity tracking; rewound their watermarks to the replay floor and invalidated image completion tombstones, so a database restore during the upgrade cannot hide messages."
					: "Discord gateway database was replaced; rewound recovery watermarks and invalidated image completion tombstones after the gateway socket identity changed.",
			);
		} else if (configured.size) {
			// Seed the legacy gap without resetting acknowledgements made in this process.
			const floor = snowflakeFromTimestamp(Date.now() - IMAGE_REPLAY_RETENTION_MS);
			const latest = this.#cursors ?? next;
			const recoveredThrough = { ...latest.recoveredThrough };
			for (const id of configured) recoveredThrough[id] ??= floor;
			this.persist({
				...latest,
				recoveredThrough,
				restoredThreadParents: [...configured],
				gatewayDbIdentity: identity,
			});
			this.markClientReconciled(clientEpoch, client);
			this.settleRestorePending();
			return true;
		}
		this.persist({ ...(this.#cursors ?? next), gatewayDbIdentity: identity });
		this.markClientReconciled(clientEpoch, client);
		this.settleRestorePending();
		return true;
	}

	/** True when a cursor state recorded progress that a database restore could invalidate. */
	private async hasRecoveryEvidence(state: RecoveryCursorState): Promise<boolean> {
		// Legacy adapters recorded live DMs even without a watermark. Distinguish
		// those from traffic seen on a fresh install before its first status poll.
		if (this.#loadedKnownDms) return true;
		if (this.#loadedAcknowledged) return true;
		if (Object.keys(state.recoveredThrough).length > 0 || Object.keys(state.quarantined).length > 0) return true;
		const pending = await this.#imageOutbox.load().catch(() => undefined);
		return pending === undefined ? true : pending.some((entry) => entry.completed === true);
	}

	/**
	 * Classifies legacy ACK-only ids against durable inbound evidence in the connected
	 * gateway database. Returns undefined when the gateway lacks the negotiation capability;
	 * the caller then keeps every legacy ACK conservatively unresolved. Transient query
	 * failures and malformed responses throw so the restore retries instead of committing
	 * a partial classification.
	 */
	private async legacyAcknowledgementEvidence(
		client: GajaewayClient,
		acknowledged: Readonly<Record<string, RecoveryAcknowledgedEntry>>,
	): Promise<
		| {
				readonly accepted: ReadonlySet<string>;
				readonly declined: ReadonlySet<string>;
				readonly legacyContext: ReadonlySet<string>;
		  }
		| undefined
	> {
		const candidates = Object.entries(acknowledged).flatMap(([id]) => (!isPlatformMessageId(id) ? [] : [id]));
		if (candidates.length === 0)
			return { accepted: new Set<string>(), declined: new Set<string>(), legacyContext: new Set<string>() };
		const capabilities = (client as { readonly negotiatedCapabilities?: readonly string[] }).negotiatedCapabilities;
		if (!capabilities?.includes(LEGACY_ACK_EVIDENCE_CAPABILITY)) return undefined;
		const accepted = new Set<string>();
		const declined = new Set<string>();
		const legacyContext = new Set<string>();
		for (let offset = 0; offset < candidates.length; offset += ADAPTER_RECOVERY_EVIDENCE_MAX_IDS) {
			const batch = candidates.slice(offset, offset + ADAPTER_RECOVERY_EVIDENCE_MAX_IDS);
			let result:
				| {
						readonly acceptedMessageIds?: unknown;
						readonly declinedMessageIds?: unknown;
						readonly legacyContextMessageIds?: unknown;
				  }
				| undefined;
			try {
				result = await client.request<{
					readonly acceptedMessageIds?: unknown;
					readonly declinedMessageIds?: unknown;
					readonly legacyContextMessageIds?: unknown;
				}>("gateway.adapterRecovery", {
					platform: "discord",
					complete: false,
					messageIds: batch,
				});
			} catch (error) {
				console.error(
					`Discord legacy acknowledgement evidence query failed: ${error instanceof Error ? error.message : String(error)}; holding rewind for retry.`,
				);
				throw error;
			}
			if (
				!Array.isArray(result?.acceptedMessageIds) ||
				(result?.declinedMessageIds !== undefined && !Array.isArray(result.declinedMessageIds)) ||
				(result?.legacyContextMessageIds !== undefined && !Array.isArray(result.legacyContextMessageIds))
			) {
				const error = new Error("Discord legacy acknowledgement evidence query returned an invalid result");
				console.error(`${error.message}; holding rewind for retry.`);
				throw error;
			}
			const batchIds = new Set(batch);
			for (const id of result.acceptedMessageIds) {
				if (typeof id === "string" && batchIds.has(id)) accepted.add(id);
			}
			for (const id of result.declinedMessageIds ?? []) {
				if (typeof id !== "string" || !batchIds.has(id) || accepted.has(id)) continue;
				// Accepted inbound or swept identity outranks an overlapping decline receipt.
				declined.add(id);
			}
			for (const id of result.legacyContextMessageIds ?? []) {
				if (typeof id !== "string" || !batchIds.has(id) || accepted.has(id) || declined.has(id)) continue;
				// Legacy context-only evidence must not supersede accepted/swept identity.
				legacyContext.add(id);
			}
		}
		return { accepted, declined, legacyContext };
	}

	/**
	 * Local outbox evidence: declined fences prove context-only, non-terminal intents
	 * prove an accepted image. An unknown-payload tombstone is neither: it must not
	 * authorize a replayable turn after a restore.
	 */
	private async localImageAcknowledgementEvidence(): Promise<
		{ readonly accepted: ReadonlySet<string>; readonly declined: ReadonlySet<string> } | undefined
	> {
		try {
			const accepted = new Set<string>();
			const declined = new Set<string>();
			for (const entry of await this.#imageOutbox.load()) {
				if (entry.declined === true) declined.add(entry.messageId);
				else if (entry.terminal !== true && entry.payloadUnknown !== true) accepted.add(entry.messageId);
			}
			return { accepted, declined };
		} catch {
			return undefined;
		}
	}

	/**
	 * Expires unresolved legacy ACKs while preserving their recovery boundary. Removing one
	 * without advancing the held cursor could replay an ambiguous message as a fresh turn.
	 */
	private expireLegacyAcknowledgements(state: RecoveryCursorState, nowMs = Date.now()): RecoveryCursorState {
		const next = expireUnresolvedLegacyAcknowledgements(state, nowMs);
		if (next !== state) this.#heldRecoveryScans.clear();
		return next;
	}

	/**
	 * Resolves persisted unresolved legacy ACKs against durable gateway evidence on a
	 * later recovery pass. Missing capability or a failed query leaves them unresolved
	 * without retrying a send or wedging the pass.
	 */
	private async resolveUnresolvedLegacyAcknowledgements(client: GajaewayClient): Promise<void> {
		if (this.#disposed) return;
		const initial = this.#cursors;
		if (!initial) return;
		const expired = this.expireLegacyAcknowledgements(initial);
		if (expired !== initial) this.persist(expired);
		const current = this.#cursors;
		if (!current) return;
		const relevant = Object.fromEntries(
			Object.entries(current.acknowledged).filter(
				([id, entry]) =>
					isPlatformMessageId(id) &&
					(entry.legacyUnresolved === true || (entry.declined === true && !this.#checkedDeclinedEvidence.has(id))),
			),
		);
		if (Object.keys(relevant).length === 0) return;
		let evidence:
			| {
					readonly accepted: ReadonlySet<string>;
					readonly declined: ReadonlySet<string>;
					readonly legacyContext: ReadonlySet<string>;
			  }
			| undefined;
		try {
			evidence = await this.legacyAcknowledgementEvidence(client, relevant);
		} catch {
			return;
		}
		const local = await this.localImageAcknowledgementEvidence();
		if (this.#disposed || this.#client !== client) return;
		const latest = this.#cursors;
		if (!latest) return;
		const acknowledged: Record<string, RecoveryAcknowledgedEntry> = { ...latest.acknowledged };
		let changed = false;
		let unresolvedRemains = false;
		for (const [id, entry] of Object.entries(acknowledged)) {
			if (entry.legacyUnresolved !== true && entry.declined !== true) continue;
			if (entry.legacyUnresolved !== true) {
				if (evidence?.accepted.has(id)) {
					const { declined: _declined, contextRepair: _repair, ...resolved } = entry;
					acknowledged[id] = resolved;
					changed = true;
				} else if (evidence !== undefined) {
					this.#checkedDeclinedEvidence.add(id);
				}
				continue;
			}
			if (evidence?.accepted.has(id)) {
				const { legacyUnresolved: _unresolved, declined: _declined, contextRepair: _repair, ...resolved } = entry;
				acknowledged[id] = resolved;
				changed = true;
			} else if (evidence?.declined.has(id)) {
				const { legacyUnresolved: _unresolved, ...resolved } = entry;
				acknowledged[id] = { ...resolved, declined: true, contextRepair: true };
				changed = true;
			} else if (local?.accepted.has(id)) {
				// Accepted-image evidence resolves the ambiguous ACK only by dropping the
				// stale ack: retain the replay intent so recovery re-sends the image.
				delete acknowledged[id];
				changed = true;
			} else if (local?.declined.has(id) || evidence?.legacyContext.has(id)) {
				const { legacyUnresolved: _unresolved, ...resolved } = entry;
				acknowledged[id] = { ...resolved, declined: true, contextRepair: true };
				changed = true;
			} else {
				unresolvedRemains = true;
			}
		}
		if (changed) {
			// A resolved hold may now be replayable, so walk from the durable cursor again.
			this.#heldRecoveryScans.clear();
			this.persist({ ...latest, acknowledged });
		}
		if (unresolvedRemains) {
			for (const [id, entry] of Object.entries(acknowledged)) {
				if (entry.legacyUnresolved === true) this.skipUnresolvedLegacyAck(id);
			}
		}
	}

	/**
	 * Records a gateway-acknowledged message id durably so restart recovery can skip its
	 * preparation. This is separate from the recovery watermark: a live ack is not evidence
	 * that the older messages behind it were backfilled. The accepted origin is stored so
	 * upgrade recovery can tell a legacy origin-less ACK from a confirmed thread-origin one.
	 */
	private markAcknowledged(
		messageId: string,
		origin: OriginRef,
		source?: { readonly sourceIdentity?: string; readonly sourceText?: string },
	): void {
		const current = this.#cursors;
		if (!current) return;
		let acceptedOrigin: string | undefined;
		try {
			acceptedOrigin = originKey(origin);
		} catch {
			// A malformed origin cannot name the accepted gateway key; leave it legacy.
		}
		const next = recordAcknowledged(
			this.expireLegacyAcknowledgements(current),
			messageId,
			acceptedOrigin,
			undefined,
			source,
		);
		if (next !== current) this.persist(next);
	}

	/**
	 * Records explicit accepted evidence for an id, overriding any conflicting declined
	 * fence. Used when the gateway proves the id was already accepted inbound or swept.
	 */
	private markAccepted(
		messageId: string,
		origin: OriginRef,
		source?: { readonly sourceIdentity?: string; readonly sourceText?: string },
	): void {
		const current = this.#cursors;
		if (!current) return;
		let acceptedOrigin: string | undefined;
		try {
			acceptedOrigin = originKey(origin);
		} catch {
			// A malformed origin cannot name the accepted gateway key; leave it legacy.
		}
		const next = recordAcceptedAcknowledged(
			this.expireLegacyAcknowledgements(current),
			messageId,
			acceptedOrigin,
			undefined,
			source,
		);
		if (next !== current) this.persist(next);
	}

	/**
	 * True only when the durable acknowledgement recorded the same image source
	 * identity and text observed now. ID/origin-only legacy ACKs carry no image
	 * payload evidence and must never authorize a replayable completion.
	 */
	private acknowledgedImageSourceMatches(
		entry: RecoveryAcknowledgedEntry | undefined,
		sourceIdentity: string | undefined,
		sourceText: string | undefined,
	): boolean {
		return (
			entry !== undefined &&
			entry.declined !== true &&
			entry.legacyUnresolved !== true &&
			entry.payloadUnknown !== true &&
			sourceIdentity !== undefined &&
			sourceText !== undefined &&
			entry.sourceIdentity === sourceIdentity &&
			entry.sourceText === sourceText
		);
	}

	private async hasDurableAcceptedImageSource(
		messageId: string,
		sourceIdentity: string,
		sourceText: string,
	): Promise<boolean> {
		if (!this.acknowledgedImageSourceMatches(this.#cursors?.acknowledged[messageId], sourceIdentity, sourceText))
			return false;
		await this.cursorsFlushed;
		return (
			!this.#cursorSaveFault &&
			this.acknowledgedImageSourceMatches(this.#cursors?.acknowledged[messageId], sourceIdentity, sourceText)
		);
	}

	/**
	 * Records a gateway-declined image id before the fallible outbox completion rewrite.
	 * Recovery keeps the decline disposition even if that rewrite fails and policy changes.
	 */
	private markDeclined(messageId: string, origin: OriginRef): "recorded" | "expired" | "bounded" | "unavailable" {
		const current = this.#cursors;
		if (!current) return "unavailable";
		let acceptedOrigin: string | undefined;
		try {
			acceptedOrigin = originKey(origin);
		} catch {
			// A malformed origin cannot name the accepted gateway key; leave it legacy.
		}
		const base = this.expireLegacyAcknowledgements(current);
		const next = recordDeclinedAcknowledged(base, messageId, acceptedOrigin);
		if (next === base) {
			if (base !== current) this.persist(base);
			else if (base.acknowledged[messageId]?.declined === true && this.#cursorSaveFault) this.persist(base);
			return base.acknowledged[messageId]?.declined === true ? "recorded" : "bounded";
		}
		if (next !== current) this.persist(next);
		if (next.acknowledged[messageId]?.declined === true) return "recorded";
		// The id aged out of the replay horizon before persistence; no durable fence is needed.
		return "expired";
	}

	/**
	 * True only when the declined acknowledgement is present and its cursor save succeeded.
	 * Awaiting the save chain alone is not enough: a save failure is caught and swallowed.
	 */
	private async hasDurableDeclinedAcknowledgement(messageId: string): Promise<boolean> {
		if (this.#cursors?.acknowledged[messageId]?.declined !== true) return false;
		await this.cursorsFlushed;
		return !this.#cursorSaveFault && this.#cursors?.acknowledged[messageId]?.declined === true;
	}

	/**
	 * Leaves an unresolved legacy acknowledgement alone while making sure it cannot open a
	 * turn, block newer messages, or complete its image outbox before evidence resolves it.
	 * Logged once per id without any message content so the operator can see it was skipped.
	 */
	private noteUnresolvedLegacyAck(messageId: string): void {
		if (!this.#loggedUnresolvedLegacyAcks.has(messageId)) {
			this.#loggedUnresolvedLegacyAcks.add(messageId);
			console.error(
				`Discord legacy acknowledgement remains unresolved message=${messageId}; holding recovery before it until gateway evidence resolves its disposition.`,
			);
		}
		this.#acceptThreadRoot(messageId);
		this.#joinedThreadHistory.delete(messageId);
		this.releaseImageWaiters(messageId);
	}

	/**
	 * Skips an unresolved legacy acknowledgement on non-history paths (image retries,
	 * live ingress) so it cannot open a turn or complete its outbox.
	 */
	private skipUnresolvedLegacyAck(messageId: string): "skip" {
		this.noteUnresolvedLegacyAck(messageId);
		return "skip";
	}

	/**
	 * Holds the durable recovery cursor before an unresolved legacy acknowledgement so
	 * later evidence can still replay an accepted image the restored database lacks.
	 * Observing the message in a conversation also records the origin provenance an
	 * origin-less legacy ACK needs for safe, scoped expiry later.
	 */
	private holdUnresolvedLegacyAck(messageId: string, origin?: OriginRef): "hold" {
		this.noteUnresolvedLegacyAck(messageId);
		this.recordUnresolvedLegacyAckOrigin(messageId, origin);
		return "hold";
	}

	private recordUnresolvedLegacyAckOrigin(messageId: string, origin: OriginRef | undefined): void {
		if (origin === undefined) return;
		const current = this.#cursors;
		const entry = current?.acknowledged[messageId];
		if (!current || entry?.legacyUnresolved !== true || entry.originKey !== undefined) return;
		let key: string;
		try {
			key = originKey(origin);
		} catch {
			return;
		}
		this.persist({
			...current,
			acknowledged: { ...current.acknowledged, [messageId]: { ...entry, originKey: key } },
		});
	}

	#cursorSaveDirty = false;
	#cursorSaveInFlight = false;

	/** Coalesced, serialized cursor-store write; concurrent updates flush only the latest snapshot instead of queuing one fsync per message. */
	private persist(next: RecoveryCursorState): void {
		if (this.#disposed) return;
		this.#cursors = next;
		this.#cursorSaveDirty = true;
		if (this.#cursorSaveInFlight) return;
		this.#cursorSaveInFlight = true;
		this.#cursorSaves = this.#cursorSaves
			.then(async () => {
				try {
					while (this.#cursorSaveDirty) {
						this.#cursorSaveDirty = false;
						const snapshot = this.#cursors;
						if (snapshot) {
							await this.saveCursors(this.recoveryCursorPath, snapshot);
							this.#cursorSaveFault = false;
						}
					}
				} finally {
					this.#cursorSaveInFlight = false;
				}
			})
			.catch((error: unknown) => {
				this.#cursorSaveFault = true;
				this.#cursorSaveInFlight = false;
				console.error(
					`Discord recovery cursor persist failed: ${error instanceof Error ? error.message : String(error)}`,
				);
			});
	}

	sendInbound(
		messageId: string,
		origin: OriginRef,
		text: string,
		engagement: EngagementContext,
		receivedAt?: string,
		voice?: boolean,
		messageChannelId?: string,
		images?: readonly PromptImage[],
	): void {
		void this.requestInbound(messageId, origin, text, engagement, receivedAt, voice, messageChannelId, images);
	}

	/**
	 * Edits that could not reach the gateway (link down, request failed). Unlike
	 * a missed message, history recovery cannot reconstruct an edit - the
	 * original id is already known - so the edit itself is kept and replayed on
	 * the next connect. Bounded and keyed by message: a later edit of the same
	 * message supersedes an older queued one, and the gateway dedupes a replay
	 * by content.
	 */
	readonly #editOutbox = new Map<string, PendingEdit>();
	#editFlush: Promise<void> | undefined;

	/**
	 * Edited message -> chat.edit. Not routed through requestInbound: its dedupe
	 * key is the platform message id, which the ORIGINAL already consumed, and
	 * the gateway owns edit idempotency (one row per message + content).
	 */
	sendEdit(
		messageId: string,
		origin: OriginRef,
		text: string,
		engagement: EngagementContext,
		receivedAt?: string,
	): void {
		this.#editOutbox.set(messageId, { messageId, origin, text, engagement, ...(receivedAt ? { receivedAt } : {}) });
		if (this.#editOutbox.size > EDIT_OUTBOX_LIMIT) {
			const oldest = this.#editOutbox.keys().next().value as string;
			this.#editOutbox.delete(oldest);
			console.error(`Discord edit outbox full; dropped the oldest queued edit (message ${oldest}).`);
		}
		void this.#flushEdits();
	}

	/** Test seam: queued edits not yet acknowledged by the gateway. */
	get pendingEdits(): readonly PendingEdit[] {
		return [...this.#editOutbox.values()];
	}

	async #flushEdits(): Promise<void> {
		if (this.#editFlush) return await this.#editFlush;
		this.#editFlush = (async () => {
			// Drain the LIVE map, oldest first, until it is empty: an edit queued
			// while an earlier request is in flight (a superseding edit of the
			// same message, or another message in the same tick) must go out in
			// this pass, not wait for the next unrelated trigger.
			for (;;) {
				const edit = this.#editOutbox.values().next().value as PendingEdit | undefined;
				if (!edit) return;
				const client = this.#client;
				if (!client) {
					this.scheduleReconnect();
					return;
				}
				try {
					const result = await client.request<{ engaged?: boolean }>("chat.edit", {
						origin: edit.origin,
						messageId: edit.messageId,
						text: edit.text,
						engagement: edit.engagement,
						...(edit.receivedAt ? { receivedAt: edit.receivedAt } : {}),
					});
					// Acknowledged: drop it unless a newer edit of the same message
					// was queued behind this one meanwhile.
					if (this.#editOutbox.get(edit.messageId) === edit) this.#editOutbox.delete(edit.messageId);
					if (result?.engaged) {
						this.status?.arm(edit.origin.conversationId, edit.messageId, edit.engagement);
						this.typing?.begin(edit.origin.conversationId);
					}
				} catch (error) {
					console.error(
						`Discord chat.edit failed; edit of ${edit.messageId} kept for replay: ${error instanceof Error ? error.message : String(error)}`,
					);
					this.scheduleReconnect();
					return;
				}
			}
		})().finally(() => {
			this.#editFlush = undefined;
		});
		return await this.#editFlush;
	}

	/**
	 * Inbound reaction -> engagement.reaction, fire and forget.
	 *
	 * Deliberately NOT routed through requestInbound: that path dedupes on the
	 * platform message id (a reaction carries its *target's* id, so the second
	 * reaction on a message would be swallowed as a duplicate) and it starts the
	 * typing indicator, which promises a reply that metadata never produces.
	 */
	async sendReaction(
		reaction: DiscordInboundReaction,
		user: DiscordReactingUser,
		action: ReactionAction,
		botUser: unknown,
	): Promise<void> {
		// Our own presence markers are never engagement, even when the identity
		// check that filters our reactions is not yet available on a cold start.
		if (isPresenceReaction(String(reaction.emoji?.name ?? ""))) {
			const botId = typeof botUser === "object" && botUser !== null && "id" in botUser ? String(botUser.id) : "";
			if (!botId || String(user.id) === botId) return;
		}
		let reactor = user;
		if (reactor.partial === true || reactor.bot === null) {
			if (typeof reactor.fetch !== "function") {
				console.error(`Discord reaction from unresolved partial user ${reactor.id} ignored: no fetch available`);
				return;
			}
			let hydrated: DiscordReactingUser | undefined;
			for (let attempt = 0; attempt < 5; attempt++) {
				try {
					hydrated = await reactor.fetch();
				} catch (error) {
					const detail = error instanceof Error ? error.message : String(error);
					if (attempt === 4) {
						console.error(`Discord reaction from partial user ${reactor.id} ignored: user fetch failed: ${detail}`);
						return;
					}
					console.error(`Discord reaction from partial user ${reactor.id} deferred: user fetch failed: ${detail}`);
					await this.sleep(100 * 2 ** attempt);
					continue;
				}
				if (hydrated.partial === true || typeof hydrated.bot !== "boolean") {
					if (attempt === 4) {
						console.error(`Discord reaction from unresolved partial user ${reactor.id} ignored`);
						return;
					}
					await this.sleep(100 * 2 ** attempt);
					continue;
				}
				break;
			}
			if (!hydrated || hydrated.partial === true || typeof hydrated.bot !== "boolean") return;
			reactor = hydrated;
		}
		const described = describeInboundReaction(reaction, reactor, botUser, action);
		if (!described) return;
		const client = this.#client;
		if (!client) return;
		// A rejected engagement note is metadata, not a link failure: reconnecting
		// here replays every undelivered ledger row and re-arms typing/status for
		// nothing. The monitor owns reconnect decisions.
		void client.request("engagement.reaction", described).catch((error) => {
			console.error(`Discord engagement.reaction failed: ${error instanceof Error ? error.message : String(error)}`);
		});
	}

	/** `/model set` autocomplete source for `authorId` (empty unless the owner); throws when the gateway link is down. */
	async modelChoices(authorId: string): Promise<readonly string[]> {
		const client = this.#client;
		if (!client) throw new Error("gateway link not connected");
		const result = await client.request<SessionModelChoicesResult>("session.modelChoices", {
			authorId,
			// Adapter owners are authority for this adapter's platform only (#862).
			originPlatform: "discord",
		});
		return result.choices;
	}

	/**
	 * Runs the channel-mention thread lifecycle once per message id, shared by live and
	 * recovery paths. A retry or duplicate reuses the first result instead of creating or
	 * renaming a second thread.
	 */
	async prepareThreadOrigin(
		message: DiscordInboundMessage,
		engagement: EngagementContext,
		origin: OriginRef,
		options: {
			readonly recoverAmbiguous?: (messageId: string) => Promise<OriginRef | undefined>;
			readonly unnamed?: UnnamedThreads;
		} = {},
	): Promise<OriginRef> {
		if (origin.kind === "channel") this.registerThreadRoot(message.id, origin.conversationId);
		const existing = this.#threadOrigins.get(message.id);
		const unnamed = options.unnamed ?? this.unnamedThreads;
		if (existing) {
			const threadOrigin = await existing;
			// A barrier released by quarantine is gone from the map; a late
			// recovery of the same trigger reuses this cached origin, so restore
			// the alias for any live reply in an already-existing thread.
			if (threadOrigin.kind === "thread" && threadOrigin.conversationId !== message.id)
				this.#addThreadRootAlias(threadOrigin.conversationId, message.id);
			return threadOrigin;
		}
		const preparation = (async () => {
			void nameThreadFromMessage(message, origin, unnamed);
			const threadOrigin = await maybeCreateThreadOnMention(
				message,
				engagement,
				origin,
				this.config.channels?.[origin.conversationId],
				unnamed,
				this.config.threadOnMention,
				{
					...(options.recoverAmbiguous ? { recoverAmbiguous: options.recoverAmbiguous } : {}),
					onJoinedThread: (joinedOrigin) => this.captureJoinedThreadHistory(joinedOrigin, message),
				},
			);
			if (threadOrigin.kind === "thread" && threadOrigin.conversationId !== message.id)
				this.#addThreadRootAlias(threadOrigin.conversationId, message.id);
			return threadOrigin;
		})();
		this.#threadOrigins.set(message.id, preparation);
		if (this.#threadOrigins.size > THREAD_ORIGIN_CACHE_LIMIT) {
			this.#threadOrigins.delete(this.#threadOrigins.keys().next().value as string);
		}
		try {
			return await preparation;
		} catch (error) {
			if (this.#threadOrigins.get(message.id) === preparation) this.#threadOrigins.delete(message.id);
			if (origin.kind === "channel") this.#releaseUnrecoverableThreadRoot(message.id);
			throw error;
		}
	}

	/**
	 * Reads the replies already in a thread this adapter joined after losing a
	 * thread-creation race and stores a bounded, read-only history snapshot for the
	 * trigger's own chat.send. Reply ids stay untouched so normal live or recovery
	 * delivery still handles engagement, follow-ups and images. A read failure never
	 * blocks the trigger: transient errors retry in-call a bounded number of times,
	 * then log explicitly and send the trigger without the snapshot.
	 */
	private async captureJoinedThreadHistory(threadOrigin: OriginRef, trigger: DiscordInboundMessage): Promise<void> {
		try {
			const entries = await this.readJoinedThreadHistory(threadOrigin, trigger);
			if (entries.length === 0) return;
			this.#joinedThreadHistory.set(trigger.id, entries);
		} catch (error) {
			console.error(
				`Discord joined thread ${threadOrigin.conversationId} history snapshot unavailable: ${error instanceof Error ? error.message : String(error)}; sending trigger without thread history.`,
			);
		}
	}

	private async readJoinedThreadHistory(
		threadOrigin: OriginRef,
		trigger: DiscordInboundMessage,
	): Promise<readonly ChatHistoryEntry[]> {
		const fallback = (detail: string): readonly ChatHistoryEntry[] => {
			console.error(
				`Discord joined thread ${threadOrigin.conversationId} history snapshot unavailable: ${detail}; sending trigger without thread history.`,
			);
			return [];
		};
		for (let attempt = 1; attempt <= RECOVERY_MAX_ATTEMPTS; attempt++) {
			let fetched: unknown;
			let page: unknown;
			try {
				fetched = await this.discord.channels.fetch(threadOrigin.conversationId);
				if (!isRecoverableChannel(fetched)) return fallback("deleted, no access, or not a text channel");
				// One bounded page of the newest messages, like Discord's REST default direction.
				page = await fetched.messages.fetch({ limit: RECOVERY_PAGE_LIMIT });
			} catch (error) {
				const detail = error instanceof Error ? error.message : String(error);
				if (isPermanentDiscordUnreadable(error) || attempt === RECOVERY_MAX_ATTEMPTS) return fallback(detail);
				await this.sleep(RECOVERY_ATTEMPT_BACKOFF_MS * 2 ** (attempt - 1));
				continue;
			}
			const botUser = this.getBotUser();
			const entries: ChatHistoryEntry[] = [];
			const replies = collectionValues(page)
				.filter((value): value is { readonly id: string } => {
					const id = (value as { readonly id?: unknown } | null)?.id;
					return typeof id === "string" && /^\d+$/.test(id);
				})
				.sort((left, right) => {
					const leftId = BigInt(left.id);
					const rightId = BigInt(right.id);
					return leftId < rightId ? -1 : leftId > rightId ? 1 : 0;
				})
				.slice(-RECOVERY_PAGE_LIMIT);
			for (const value of replies) {
				const existing = value as DiscordInboundMessage;
				if (typeof existing?.id !== "string") continue;
				// The thread id is the parent trigger message id; the gateway already shows
				// it as the thread root. Only replies are history for the first turn.
				if (existing.id === threadOrigin.conversationId || existing.id === trigger.id) continue;
				const engagement = decideInbound(existing, botUser, this.config.channels);
				if (!engagement) continue;
				const text = describeInboundBody(existing);
				if (text === "") continue;
				const receivedAt =
					typeof existing.createdTimestamp === "number"
						? new Date(existing.createdTimestamp).toISOString()
						: new Date().toISOString();
				entries.push({
					messageId: existing.id,
					...(engagement.authorId ? { authorId: engagement.authorId } : {}),
					...(engagement.authorName ? { authorName: engagement.authorName } : {}),
					...(engagement.authorIsBot ? { authorIsBot: true } : {}),
					body: text,
					receivedAt,
				});
			}
			return entries;
		}
		return [];
	}

	/**
	 * Inbound send whose image preparation is covered by the duplicate check.
	 * Preparation shares the adapter's per-minute image budget, so paying for it
	 * for an id that is already acknowledged (or in flight) starves genuinely new
	 * images behind work whose only outcome can be "duplicate". The dedupe must
	 * therefore happen before `send` runs, never inside it.
	 */
	async requestPrepared(
		messageId: string,
		send: () => Promise<RecoveredSendResult>,
		retryFailedPreparation = false,
		recoveryOrigin?: OriginRef,
		resolveDestination?: () => Promise<OriginRef>,
		imageSource?: { readonly sourceIdentity: string; readonly sourceText: string },
	): Promise<RecoveredSendResult> {
		await this.ensureCursors();
		if (recoveryOrigin) {
			// Recovery processes the parent channel before discovered threads; never join a
			// live child whose preparation is blocked on the root barrier, or the pass would
			// wait for a root acceptance that can only happen on a later pass.
			// The same applies to a live child held for discovery: joining it would block
			// the pass whose retry has to answer the query.
			if (this.#awaitsThreadDiscovery(recoveryOrigin, messageId))
				return { verdict: "unavailable", failure: "retryable", summary: "waiting for pending legacy root discovery" };
			const rootBarrier = this.#rootBarrierFor(recoveryOrigin, messageId);
			if (rootBarrier) {
				if (this.#cursors?.acknowledged[rootBarrier.ownerMessageId]?.legacyUnresolved === true) {
					this.skipUnresolvedLegacyAck(rootBarrier.ownerMessageId);
				} else {
					return { verdict: "unavailable", failure: "retryable", summary: "waiting for thread root acceptance" };
				}
			}
		}
		const pendingPrepared = this.#pendingPrepared.get(messageId);
		if (pendingPrepared) {
			try {
				const shared = await pendingPrepared;
				if (shared.verdict === "unavailable") return shared;
				this.#acceptThreadRoot(messageId);
				this.#joinedThreadHistory.delete(messageId);
				return { verdict: "duplicate" };
			} catch (error) {
				if (this.#pendingPrepared.get(messageId) === pendingPrepared) this.#pendingPrepared.delete(messageId);
				if (error instanceof RecoveryPassUnwind || !retryFailedPreparation) throw error;
				return this.requestPrepared(messageId, send, false, recoveryOrigin, resolveDestination, imageSource);
			}
		}
		const pendingSend = this.#inbound.pending(messageId);
		if (pendingSend) {
			try {
				const shared = await pendingSend;
				if (shared === "unavailable")
					return { verdict: "unavailable", failure: "write-path-unknown", summary: "joined an in-flight send" };
				this.#acceptThreadRoot(messageId);
				this.#joinedThreadHistory.delete(messageId);
				return { verdict: "duplicate" };
			} catch (error) {
				if (!retryFailedPreparation) throw error;
				return this.requestPrepared(messageId, send, false, recoveryOrigin, resolveDestination, imageSource);
			}
		}
		if (this.#imageDone.has(messageId)) {
			this.#acceptThreadRoot(messageId);
			this.#joinedThreadHistory.delete(messageId);
			return { verdict: "duplicate" };
		}
		if (this.imageInFlight(messageId))
			return { verdict: "unavailable", failure: "retryable", summary: "image delivery is still in progress" };
		const savedAck = this.#cursors?.acknowledged[messageId];
		if (savedAck?.legacyUnresolved === true) {
			// An unresolved legacy ACK has no proven disposition: it must neither open a
			// turn nor hold a thread-root barrier for newer messages.
			this.skipUnresolvedLegacyAck(messageId);
			return { verdict: "duplicate" };
		}
		if (savedAck?.declined === true) {
			// A declined legacy or restored acknowledgement must never be promoted by a
			// root-barrier reconciliation under a policy that now admits the message.
			this.#acceptThreadRoot(messageId);
			this.#joinedThreadHistory.delete(messageId);
			return { verdict: "duplicate" };
		}
		// A restored-unverified ACK must be revalidated against the recovered source,
		// never trusted as an ordinary duplicate shortcut.
		const trustedAck = savedAck?.restoredUnverified === true ? undefined : savedAck;
		const rootOwner = this.#ownsThreadRootBarrier(messageId);
		// Legacy cursor files recorded only the message id; an origin-bearing ACK under
		// the parent channel does not prove the root was ever reconciled to its thread.
		// Resolve the current destination before trusting any root-barrier ACK shortcut:
		// only an ACK for the destination (or a confirmed thread-origin ACK) may skip.
		let resolvedDestinationKey: string | undefined;
		let resolvedDestinationIsThread = false;
		if (rootOwner && trustedAck !== undefined && resolveDestination) {
			try {
				const destination = await resolveDestination();
				resolvedDestinationKey = originKey(destination);
				resolvedDestinationIsThread = destination.kind === "thread";
			} catch {
				// The send path retries preparation and reports the failure with its
				// proper image/preparation classification.
			}
		}
		const savedAckIsThreadOrigin = this.#isThreadOriginKey(trustedAck?.originKey);
		const rootAckSkip =
			rootOwner &&
			trustedAck !== undefined &&
			trustedAck.originKey !== undefined &&
			(savedAckIsThreadOrigin ||
				(trustedAck.originKey !== undefined &&
					resolvedDestinationKey !== undefined &&
					trustedAck.originKey === resolvedDestinationKey));
		const rootRequiresReconciliation =
			rootOwner && (trustedAck === undefined || trustedAck.originKey === undefined || rootAckSkip === false);
		if (
			rootRequiresReconciliation &&
			resolvedDestinationIsThread &&
			this.#client &&
			!this.#gatewaySupportsThreadRootReconciliation(this.#client)
		) {
			const unavailable: RecoveredSendResult = {
				verdict: "unavailable",
				failure: "retryable",
				summary: "gateway does not support Discord thread-root reconciliation",
			};
			this.#releaseUnrecoverableThreadRoot(messageId, unavailable.failure);
			return unavailable;
		}
		const acceptedImageEvidence =
			imageSource === undefined ||
			(trustedAck !== undefined &&
				(await this.hasDurableAcceptedImageSource(messageId, imageSource.sourceIdentity, imageSource.sourceText)));
		if (
			((!rootOwner && (this.#inbound.acked(messageId) || trustedAck !== undefined)) || rootAckSkip) &&
			acceptedImageEvidence
		) {
			this.#acceptThreadRoot(messageId);
			this.#joinedThreadHistory.delete(messageId);
			return { verdict: "duplicate" };
		}
		const attempt = send();
		this.#pendingPrepared.set(messageId, attempt);
		try {
			const result = await attempt;
			if (result.verdict !== "unavailable") {
				this.#acceptThreadRoot(messageId);
				this.#joinedThreadHistory.delete(messageId);
			} else {
				this.#releaseUnrecoverableThreadRoot(messageId, result.failure);
			}
			return result;
		} finally {
			if (this.#pendingPrepared.get(messageId) === attempt) this.#pendingPrepared.delete(messageId);
		}
	}

	/** Persist a DM conversation as a known recovery target before sending. */
	private async rememberInboundDm(origin: OriginRef): Promise<void> {
		if (origin.platform !== "discord" || origin.kind !== "dm") return;
		await this.ensureCursors();
		if (this.#cursors) this.persist(rememberKnownDm(this.#cursors, origin.conversationId, Date.now()));
	}

	/** Gateway decision, null if never sent, undefined if the outcome is unknown. */
	async requestInbound(
		messageId: string,
		origin: OriginRef,
		text: string,
		engagement: EngagementContext,
		receivedAt?: string,
		/** The message was spoken, so the reply is owed in both modalities. */
		voice?: boolean,
		/**
		 * Channel the message itself lives in, when it differs from the reply
		 * conversation: a channel mention that opened a thread is answered in the
		 * thread, but its presence markers belong on the message in the parent.
		 */
		messageChannelId?: string,
		images?: readonly PromptImage[],
	): Promise<{ engaged?: boolean; turnId?: string | null } | null | undefined> {
		const sent = await this.requestInboundResult(
			messageId,
			origin,
			text,
			engagement,
			receivedAt,
			voice,
			messageChannelId,
			images,
		);
		if (sent.verdict === "unavailable" && sent.notSent) return null;
		if (sent.verdict !== "acked") return undefined;
		return {
			...(sent.engaged !== undefined ? { engaged: sent.engaged } : {}),
			...(sent.turnId !== undefined ? { turnId: sent.turnId } : {}),
		};
	}

	/** Live chat.send with the recovery-facing verdict, used inside requestPrepared. */
	async requestInboundResult(
		messageId: string,
		origin: OriginRef,
		text: string,
		engagement: EngagementContext,
		receivedAt?: string,
		/** The message was spoken, so the reply is owed in both modalities. */
		voice?: boolean,
		/**
		 * Channel the message itself lives in, when it differs from the reply
		 * conversation: a channel mention that opened a thread is answered in the
		 * thread, but its presence markers belong on the message in the parent.
		 */
		messageChannelId?: string,
		images?: readonly PromptImage[],
	): Promise<RecoveredSendResult> {
		if (this.#disposed) return { verdict: "unavailable", failure: "retryable", summary: "adapter shutting down" };
		await this.ensureCursors();
		if (this.#cursors?.acknowledged[messageId]?.legacyUnresolved === true) {
			this.skipUnresolvedLegacyAck(messageId);
			return { verdict: "duplicate" };
		}
		const admission = await this.#awaitThreadDiscoveryAdmission(origin, messageId);
		if (admission === "link-lost") {
			return {
				verdict: "unavailable",
				failure: "retryable",
				summary: "gateway link lost while waiting for pending legacy root discovery",
			};
		}
		const rootBarrier = this.#rootBarrierFor(origin, messageId);
		if (rootBarrier && !rootBarrier.settled) {
			if (this.#cursors?.acknowledged[rootBarrier.ownerMessageId]?.legacyUnresolved === true) {
				// The unresolved root is skipped, not accepted; never let it hold a child.
				this.skipUnresolvedLegacyAck(rootBarrier.ownerMessageId);
			} else {
				const waited = await this.#awaitGate(rootBarrier.promise, this.#client);
				if (waited === "link-lost") {
					return {
						verdict: "unavailable",
						failure: "retryable",
						summary: "gateway link lost while waiting for thread root acceptance",
					};
				}
			}
		}
		if (
			origin.kind === "thread" &&
			this.#ownsThreadRootBarrier(messageId) &&
			this.#client &&
			!this.#gatewaySupportsThreadRootReconciliation(this.#client)
		) {
			const unavailable: RecoveredSendResult = {
				verdict: "unavailable",
				failure: "retryable",
				summary: "gateway does not support Discord thread-root reconciliation",
			};
			this.#releaseUnrecoverableThreadRoot(messageId, unavailable.failure);
			return unavailable;
		}
		if (origin.platform === "discord" && origin.kind === "dm") {
			if (this.#cursors) this.persist(rememberKnownDm(this.#cursors, origin.conversationId, Date.now()));
		}
		let result: { engaged?: boolean; turnId?: string | null; duplicate?: boolean } | undefined;
		let own = false;
		let notSent = false;
		let failure: RecoveryFailureClass = "write-path-unknown";
		let summary = "unclassified chat.send failure";
		let retryableFailure = true;
		const history = this.#joinedThreadHistory.get(messageId);
		const verdict = await this.#inbound.join(messageId, async () => {
			own = true;
			const client = this.#client;
			if (this.#disposed || !client) {
				// The link can drop after gatewayAvailable(), while Discord defers.
				notSent = true;
				this.scheduleReconnect();
				failure = "retryable";
				summary = "gateway link not connected";
				return "unavailable";
			}
			try {
				// The gateway acknowledges engagement before running the turn, so typing starts only for
				// turns that will actually produce a reply and never outlives the delivery that clears it.
				result = await client.request<{ engaged?: boolean; turnId?: string | null; duplicate?: boolean }>(
					"chat.send",
					boundedChatHistory(
						{
							origin,
							text,
							engagement,
							messageId,
							...(receivedAt ? { receivedAt } : {}),
							...(voice ? { voice: true } : {}),
							...(images?.length ? { images } : {}),
						},
						history,
						`Discord chat.send message=${messageId} channel=${origin.conversationId}`,
					),
				);
				if (this.#disposed) return "unavailable";
				// No recovery-watermark write here on purpose: a live message is no evidence that
				// the older messages behind it were ever backfilled (issue #33).
				// The gateway's engagement decision is authoritative: every turn it admits
				// shows presence, mentioned or not (an un-mentioned thread follow-up used
				// to show nothing). Only statusReactions "off" disables the reactions.
				if (result?.engaged) {
					this.status?.arm(origin.conversationId, messageId, engagement, messageChannelId);
					this.typing?.begin(origin.conversationId);
				}
				return "acked";
			} catch (error) {
				// Never silent (#176): a live message the gateway did not accept is only
				// recovered by the next backfill pass, so the drop must be traceable to
				// the message and conversation it belongs to.
				console.error(
					`Discord chat.send failed message=${messageId} channel=${origin.conversationId}: ${summarizeRecoveryFailure(error)}; left for recovery.`,
				);
				failure = classifyRecoveryFailure(error);
				summary = summarizeRecoveryFailure(error);
				retryableFailure = failure !== "terminal-message" && !isNonRetryableGatewayRejection(error);
				// A typed gateway rejection proves the link answered; reconnecting would
				// drop this live client and queue every retry behind a needless backoff.
				// A local request timeout is different: the link may be wedged, so reconnect.
				if (isGatewayRequestTimeout(error) || !isGatewayApplicationRejection(error)) {
					this.scheduleReconnect();
				} else if (retryableFailure) {
					// Keep the live link but arm the bounded recovery loop, so a transient
					// non-root DM or thread reply failure is retried without an unrelated reconnect.
					this.scheduleRecoveryRetry();
				}
				return "unavailable";
			}
		});
		if (verdict !== "unavailable") {
			this.#acceptThreadRoot(messageId);
			this.#joinedThreadHistory.delete(messageId);
		} else if (retryableFailure) {
			this.#releaseUnrecoverableThreadRoot(messageId, failure);
		} else {
			this.abandonThreadRoot(messageId);
		}
		if (verdict === "duplicate" || verdict === "declined" || (verdict === "acked" && !own))
			return { verdict: "duplicate" };
		if (verdict === "acked") {
			this.markAcknowledged(messageId, origin);
			return {
				verdict,
				...(result?.engaged !== undefined ? { engaged: result.engaged } : {}),
				...(result?.turnId !== undefined ? { turnId: result.turnId } : {}),
				...(result?.duplicate === true ? { duplicate: true } : {}),
			};
		}
		return { verdict, failure, summary, ...(notSent ? { notSent: true } : {}) };
	}

	/**
	 * Recovery send for messages missed while offline (issue #33): same LRU dedupe, same
	 * chat.send verb, same durable gateway exactly-once as live sends. Returns whether the
	 * gateway acknowledged ("acked"), the message was already known ("duplicate"), or the
	 * send must be retried later ("unavailable" — the recovery watermark does not advance).
	 *
	 * Every failure carries a classification, because that is the only thing allowed to
	 * decide whether a message may ever be discarded. An attempt that merely joined another
	 * in-flight send reports `write-path-unknown`, the safe default.
	 */
	async requestRecovered(
		messageId: string,
		origin: OriginRef,
		text: string,
		engagement: EngagementContext,
		images?: readonly PromptImage[],
		expectedClient?: GajaewayClient,
	): Promise<RecoveredSendResult> {
		if (this.#disposed) return { verdict: "unavailable", failure: "retryable", summary: "adapter shutting down" };
		await this.ensureCursors();
		if (this.#cursors?.acknowledged[messageId]?.legacyUnresolved === true) {
			this.skipUnresolvedLegacyAck(messageId);
			return { verdict: "duplicate" };
		}
		if (expectedClient && this.#client !== expectedClient)
			return {
				verdict: "unavailable",
				failure: "retryable",
				summary: "gateway connection replaced during recovery",
			};
		if (this.#awaitsThreadDiscovery(origin, messageId))
			return { verdict: "unavailable", failure: "retryable", summary: "waiting for pending legacy root discovery" };
		const rootBarrier = this.#rootBarrierFor(origin, messageId);
		if (rootBarrier) {
			if (this.#cursors?.acknowledged[rootBarrier.ownerMessageId]?.legacyUnresolved === true) {
				// The unresolved root is skipped, not accepted; never let it hold a child.
				this.skipUnresolvedLegacyAck(rootBarrier.ownerMessageId);
			} else {
				// Recovery processes the parent channel before discovered threads; if
				// the root is still unaccepted, hold this child for a later pass.
				return { verdict: "unavailable", failure: "retryable", summary: "waiting for thread root acceptance" };
			}
		}
		if (
			origin.kind === "thread" &&
			this.#ownsThreadRootBarrier(messageId) &&
			this.#client &&
			!this.#gatewaySupportsThreadRootReconciliation(this.#client)
		) {
			const unavailable: RecoveredSendResult = {
				verdict: "unavailable",
				failure: "retryable",
				summary: "gateway does not support Discord thread-root reconciliation",
			};
			this.#releaseUnrecoverableThreadRoot(messageId, unavailable.failure);
			return unavailable;
		}
		let failure: RecoveryFailureClass | undefined;
		let summary: string | undefined;
		let response: { engaged?: boolean; turnId?: string | null; duplicate?: boolean } | undefined;
		const history = this.#joinedThreadHistory.get(messageId);
		const verdict = await this.#inbound.join(messageId, async () => {
			const client = this.#client;
			if (this.#disposed || !client) {
				failure = "retryable";
				summary = "gateway link not connected";
				return "unavailable";
			}
			if (expectedClient && client !== expectedClient) {
				failure = "retryable";
				summary = "gateway connection replaced during recovery";
				return "unavailable";
			}
			try {
				response = await client.request<{ engaged?: boolean; turnId?: string | null; duplicate?: boolean }>(
					"chat.send",
					boundedChatHistory(
						{
							origin,
							text,
							engagement,
							messageId,
							recovery: true,
							...(images?.length ? { images } : {}),
						},
						history,
						`Discord chat.send message=${messageId} channel=${origin.conversationId}`,
					),
				);
				return this.#disposed ? "unavailable" : "acked";
			} catch (error) {
				failure = classifyRecoveryFailure(error);
				summary = summarizeRecoveryFailure(error);
				return "unavailable";
			}
		});
		if (verdict === "acked") {
			this.markAcknowledged(messageId, origin);
			this.#acceptThreadRoot(messageId);
			this.#joinedThreadHistory.delete(messageId);
			return {
				verdict,
				...(response?.engaged ? { engaged: true } : {}),
				...(response?.turnId !== undefined ? { turnId: response.turnId } : {}),
				...(response?.duplicate === true ? { duplicate: true } : {}),
			};
		}
		if (verdict === "duplicate") {
			this.#acceptThreadRoot(messageId);
			this.#joinedThreadHistory.delete(messageId);
			return { verdict };
		}
		if (verdict === "declined") {
			this.#acceptThreadRoot(messageId);
			this.#joinedThreadHistory.delete(messageId);
			return { verdict: "duplicate" };
		}
		this.#releaseUnrecoverableThreadRoot(messageId, failure);
		return {
			verdict,
			failure: failure ?? "write-path-unknown",
			summary: summary ?? "unclassified chat.send failure",
		};
	}

	private monitor(client: GajaewayClient, strikes = 0): void {
		if (this.#disposed) return;
		this.#monitorTimer = setTimeout(
			() => {
				this.#monitorTimer = undefined;
				if (this.#disposed || this.#client !== client) return;
				void client.request<GatewayStatusResult>("gateway.status").then(
					(result) => {
						const identity = result?.database?.identity;
						// Includes the first observed identity: a populated legacy state must be
						// reconciled before it is adopted as the baseline. An absent identity or
						// still-unreconciled client also retries rather than accepting dispatch.
						if (
							identity === undefined ||
							identity !== this.#cursors?.gatewayDbIdentity ||
							this.clientReconciliationPending()
						)
							void this.reconcileGatewayRestore().catch(() => {});
						this.monitor(client, 0);
					},
					() => {
						const next = monitorFailureDecision(strikes);
						if (next.action === "reconnect") this.scheduleReconnect();
						else this.monitor(client, next.strikes);
					},
				);
			},
			strikes === 0 ? MONITOR_INTERVAL_MS : MONITOR_RETRY_MS,
		);
	}

	private scheduleReconnect(): void {
		if (this.#disposed || this.#reconnecting) return;
		this.#reconnecting = true;
		this.#reconnectCount++;
		this.#client = undefined;
		this.wakeClientReconcileWaiters();
		this.#notifyLinkLoss();
		this.#deliveryOff?.();
		void this.downAlarm?.down();
		const delay = Math.min(30_000, 500 * 2 ** Math.min(this.#attempt++, 6));
		const jitter = Math.floor(Math.random() * Math.max(1, delay / 4));
		console.log(`Discord adapter gateway reconnecting in ${delay + jitter}ms.`);
		this.#reconnectTimer = setTimeout(() => {
			this.#reconnectTimer = undefined;
			this.#reconnecting = false;
			if (this.#disposed) return;
			void this.connect();
		}, delay + jitter);
	}
}

function defaultGatewaySocket(): string {
	return `${process.env.GAJAEWAY_HOME ?? `${process.env.HOME ?? "~"}/.gajaeway`}/gateway.sock`;
}

function escapeRegExp(value: string): string {
	return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function isDiscordTextChannel(value: unknown): value is DiscordTextChannelLike {
	return typeof value === "object" && value !== null && "send" in value && typeof value.send === "function";
}

function isDiscordTypingChannel(value: unknown): value is DiscordTypingChannelLike {
	return typeof value === "object" && value !== null && "sendTyping" in value && typeof value.sendTyping === "function";
}

function isRecoverableChannel(value: unknown): value is RecoverableChannel {
	return (
		typeof value === "object" &&
		value !== null &&
		"messages" in value &&
		typeof (value as { messages?: { fetch?: unknown } }).messages?.fetch === "function"
	);
}

interface RecoveryThreadLike extends RecoverableChannel {
	readonly id: string;
	readonly parentId?: string | null;
	readonly lastMessageId?: string | null;
	readonly archiveTimestamp?: number | null;
}

interface RecoveryThreadManagerLike {
	fetchActive(cache?: boolean): Promise<{ readonly threads: unknown }>;
	fetchArchived(options: {
		readonly type: "public" | "private";
		readonly limit: number;
		readonly before?: Date | string;
	}): Promise<{ readonly threads: unknown; readonly hasMore?: boolean }>;
}

const CHAT_SEND_PROBE_ID = "0000000000";

/**
 * Fetches one specific recovery message. discord.js accepts a bare id (returning
 * a single Message); lightweight test channels only implement {after, limit}, so
 * fall back to the page immediately after the id to keep that message eligible
 * even when the persisted watermark already passed it.
 */
async function fetchRecoveryMessageById(
	channel: RecoverableChannel,
	messageId: string,
): Promise<DiscordInboundMessage | undefined> {
	const fetcher = channel.messages.fetch.bind(channel.messages) as (options: unknown) => Promise<unknown>;
	let singleError: unknown;
	try {
		const single = await fetcher(messageId);
		if (typeof single === "object" && single !== null) {
			const direct = single as { readonly id?: unknown };
			if (direct.id === messageId) return single as DiscordInboundMessage;
		}
		const matched = collectionValues(single).find(
			(entry) => (entry as { readonly id?: unknown } | null)?.id === messageId,
		);
		if (matched) return matched as DiscordInboundMessage;
	} catch (error) {
		singleError = error;
	}
	try {
		const after = BigInt(messageId) > 0n ? (BigInt(messageId) - 1n).toString() : "0";
		const page = await fetcher({ after, limit: RECOVERY_PAGE_LIMIT });
		const matched = collectionValues(page).find(
			(entry) => (entry as { readonly id?: unknown } | null)?.id === messageId,
		);
		if (matched) return matched as DiscordInboundMessage;
		return undefined;
	} catch (error) {
		throw singleError ?? error;
	}
}

/**
 * Chooses the newest suffix of joined-thread history that fits one protocol frame.
 * Oldest entries are dropped until the suffix fits; when none fits it returns
 * undefined and logs the omission once.
 */
function boundedJoinedThreadHistory(
	base: Omit<ChatSendParams, "history">,
	history: readonly ChatHistoryEntry[] | undefined,
	label: string,
): readonly ChatHistoryEntry[] | undefined {
	if (!history?.length) return undefined;
	const withHistory = (entries: readonly ChatHistoryEntry[]): ChatSendParams =>
		entries.length > 0 ? { ...base, history: entries } : { ...base };
	const fits = (entries: readonly ChatHistoryEntry[]): boolean => {
		try {
			encodeFrame({
				v: PROFILE_VERSION,
				type: "request",
				id: CHAT_SEND_PROBE_ID,
				verb: "chat.send",
				params: withHistory(entries),
			});
			return true;
		} catch (error) {
			if (error instanceof ProtocolError && error.code === "payload_too_large") return false;
			throw error;
		}
	};
	if (fits(history)) return history;
	let low = 0;
	let high = history.length - 1;
	while (low < high) {
		const mid = Math.ceil((low + high) / 2);
		if (fits(history.slice(-mid))) low = mid;
		else high = mid - 1;
	}
	if (low === 0) {
		console.error(
			`${label}: joined-thread history does not fit one ${MAX_FRAME_BYTES}-byte frame; sending trigger without history.`,
		);
		return undefined;
	}
	return history.slice(-low);
}

/**
 * Attaches joined-thread history only when the complete encoded chat.send request
 * fits in one protocol frame.
 */
function boundedChatHistory(
	base: Omit<ChatSendParams, "history">,
	history: readonly ChatHistoryEntry[] | undefined,
	label: string,
): ChatSendParams {
	const entries = boundedJoinedThreadHistory(base, history, label);
	return entries?.length ? { ...base, history: entries } : { ...base };
}

function collectionValues(value: unknown): unknown[] {
	if (typeof value !== "object" || value === null || !(Symbol.iterator in value)) return [];
	return [...(value as Iterable<unknown>)].map((entry) => (Array.isArray(entry) ? entry[1] : entry));
}

async function discoverRecoveryThreadIds(
	parent: RecoverableChannel,
	parentId: string,
	nowMs: number,
): Promise<{ readonly threadIds: readonly string[]; readonly complete: boolean }> {
	const manager = (parent as { readonly threads?: Partial<RecoveryThreadManagerLike> }).threads;
	if (!manager || typeof manager.fetchActive !== "function" || typeof manager.fetchArchived !== "function")
		return { threadIds: [], complete: true };
	const cutoff = nowMs - RECOVERY_THREAD_RETENTION_MS;
	const ids = new Set<string>();
	let failed = false;
	const addThread = (thread: RecoveryThreadLike): void => {
		if (ids.has(thread.id)) return;
		if (ids.size >= RECOVERY_THREAD_TARGET_CAP) failed = true;
		else ids.add(thread.id);
	};
	try {
		const active = await manager.fetchActive(false);
		for (const value of collectionValues(active.threads)) if (isRecoveryThread(value, parentId)) addThread(value);
	} catch (error) {
		failed = true;
		console.error(
			`Discord recovery could not enumerate active threads for channel ${parentId}: ${error instanceof Error ? error.message : String(error)}`,
		);
	}
	for (const type of ["public", "private"] as const) {
		try {
			let before: Date | string | undefined;
			while (true) {
				const archived = await manager.fetchArchived({ type, limit: 100, before });
				const threads = collectionValues(archived.threads).filter((value): value is RecoveryThreadLike =>
					isRecoveryThread(value, parentId),
				);
				for (const thread of threads) if (threadActivityTimestamp(thread) >= cutoff) addThread(thread);
				if (!archived.hasMore) break;
				const last = threads.at(-1);
				// discord.js 14.27 uses archive dates for public threads, but snowflake
				// IDs for joined private threads (the default fetchAll: false endpoint).
				if (type === "public" && last?.archiveTimestamp != null && last.archiveTimestamp < cutoff) break;
				if (ids.size >= RECOVERY_THREAD_TARGET_CAP || !last) {
					failed = true;
					break;
				}
				if (type === "public") {
					const timestamp = last.archiveTimestamp;
					if (
						timestamp == null ||
						!Number.isFinite(timestamp) ||
						(before instanceof Date && timestamp >= before.getTime())
					) {
						failed = true;
						break;
					}
					before = new Date(timestamp);
				} else {
					if (!/^\d{17,19}$/.test(last.id) || (typeof before === "string" && BigInt(last.id) >= BigInt(before))) {
						failed = true;
						break;
					}
					before = last.id;
				}
			}
		} catch (error) {
			failed = true;
			console.error(
				`Discord recovery could not enumerate archived ${type} threads for channel ${parentId}: ${error instanceof Error ? error.message : String(error)}`,
			);
		}
	}
	if (failed)
		console.warn(
			`Discord recovery thread discovery for channel ${parentId} was partial; ${ids.size} readable thread(s) remain eligible and other conversations continue.`,
		);
	return { threadIds: [...ids], complete: !failed };
}

function isRecoveryThread(value: unknown, parentId: string): value is RecoveryThreadLike {
	return (
		isRecoverableChannel(value) &&
		"id" in value &&
		typeof value.id === "string" &&
		"parentId" in value &&
		value.parentId === parentId
	);
}

function threadActivityTimestamp(thread: RecoveryThreadLike): number {
	if (typeof thread.archiveTimestamp === "number") return thread.archiveTimestamp;
	if (thread.lastMessageId && /^\d+$/.test(thread.lastMessageId))
		return Number((BigInt(thread.lastMessageId) >> 22n) + 1_420_070_400_000n);
	return 0;
}
export async function runDiscordAdapterWithLease<T>(home: string, start: (lease: Lease) => Promise<T>): Promise<T> {
	const lease = await acquireDiscordAdapterLease(home);
	try {
		return await start(lease);
	} finally {
		await lease.release();
	}
}

export const DISCORD_USAGE = [
	"usage: gajaeway-discord [--help] [--version]",
	"",
	"Runs the Discord adapter in the foreground. Configuration is read from",
	"$GAJAEWAY_HOME/adapter-discord.json; one instance at a time per home.",
].join("\n");

/** Usage errors exit 2, as `gajaeway-gateway` does; 1 stays a runtime failure. */
export const USAGE_EXIT_CODE = 2;

export type DiscordArgv =
	| { readonly kind: "run" }
	| { readonly kind: "help" }
	| { readonly kind: "version" }
	| { readonly kind: "usage"; readonly message: string };

/**
 * Resolved before any connection work. `--help` used to boot a real adapter,
 * which meant that merely asking what the binary does opened a second Discord
 * session alongside the resident one.
 */
export function parseDiscordArgs(args: readonly string[]): DiscordArgv {
	if (args.length === 0) return { kind: "run" };
	if (args.length === 1 && (args[0] === "--help" || args[0] === "-h")) return { kind: "help" };
	if (args.length === 1 && (args[0] === "--version" || args[0] === "-v")) return { kind: "version" };
	return { kind: "usage", message: `gajaeway-discord: unexpected argument ${args[0]}\n${DISCORD_USAGE}` };
}

if (import.meta.main) {
	const argv = parseDiscordArgs(process.argv.slice(2));
	if (argv.kind === "help") {
		console.log(DISCORD_USAGE);
	} else if (argv.kind === "version") {
		console.log(pkg.version);
	} else if (argv.kind === "usage") {
		console.error(argv.message);
		process.exit(USAGE_EXIT_CODE);
	} else {
		const disposeLogging = installStructuredLogging({
			path: join(adapterHome(), "adapter-discord.log"),
		});
		void runDiscordAdapterWithLease(adapterHome(), async (lease) => {
			let adapter: ReconnectingGateway | undefined;
			let shutdownRequested = false;
			let resolveStopped!: () => void;
			const stopped = new Promise<void>((resolve) => {
				resolveStopped = resolve;
			});
			const shutdown = (): void => {
				if (shutdownRequested) return;
				shutdownRequested = true;
				if (adapter === undefined) {
					resolveStopped();
					return;
				}
				// Drain active outbox writes before resolving: the lease wrapper
				// releases the single-owner lease only after this callback returns.
				void adapter.close().then(resolveStopped, (error: unknown) => {
					console.error(`Discord adapter shutdown failed: ${error instanceof Error ? error.message : String(error)}`);
					resolveStopped();
				});
			};
			process.once("SIGINT", shutdown);
			process.once("SIGTERM", shutdown);
			const startPromise = loadDiscordAdapterConfig().then((config) => startDiscordAdapter(config, { lease }));
			void startPromise.then(
				(late) => {
					if (shutdownRequested) void late.close().catch(() => {});
				},
				() => {},
			);
			const started = await Promise.race([startPromise, stopped.then(() => undefined)]);
			if (started === undefined || shutdownRequested) {
				if (started !== undefined) await started.close();
				return;
			}
			adapter = started;
			await stopped;
		}).then(
			() => {
				disposeLogging();
				process.exit(0);
			},
			(error: unknown) => {
				if (error instanceof LeaseHeldError) exitOnLeaseHeld(error);
				console.error(error instanceof Error ? error.message : String(error));
				disposeLogging();
				// Startup may already own recovery/monitor timers. Exit now so the service
				// manager can retry login rather than keeping a permanently offline process.
				process.exit(1);
			},
		);
	}
}
