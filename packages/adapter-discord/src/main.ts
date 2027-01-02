import { createHash } from "node:crypto";
import { basename, join } from "node:path";
import { acquireLease, exitOnLeaseHeld, type Lease, LeaseHeldError } from "@gajae-gateway/home";
import { ImagePreparationBudget } from "@gajae-gateway/images";
import { installStructuredLogging } from "@gajae-gateway/log";
import {
	type ChannelEngagementPolicy,
	type ChatHistoryEntry,
	type ChatMessagePayload,
	type ChatProgressPayload,
	type ChatSendParams,
	type EngagementContext,
	encodeFrame,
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
	prepareDiscordImages,
	selectNativeImageAttachments,
} from "./attachments";
import { type AuthorLike, resolveDisplayName, resolveServerTag } from "./author";
import {
	adapterHome,
	type DiscordChannelPolicy,
	type DiscordStatusMessageConfig,
	type GatewayDownAlertConfig,
	type LoadedDiscordAdapterConfig,
	type LoadedDiscordVoiceConfig,
	loadDiscordAdapterConfig,
	type StatusReactionsMode,
} from "./config";
import { GatewayDownAlarm, lastLogLine } from "./down-alert";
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
	isPermanentDiscordUnreadable,
	loadRecoveryCursors,
	pruneKnownDms,
	RECOVERY_ATTEMPT_BACKOFF_MS,
	RECOVERY_BOOTSTRAP_LOOKBACK_MS,
	RECOVERY_MAX_ATTEMPTS,
	RECOVERY_MAX_PAGES,
	RECOVERY_PAGE_LIMIT,
	RECOVERY_RETRY_BASE_MS,
	RECOVERY_RETRY_MAX_MS,
	type RecoverableChannel,
	type RecoveryCursorState,
	type RecoveryDeadLetter,
	type RecoveryDeadLetterDigest,
	type RecoveryDelivery,
	type RecoveryFailureClass,
	RecoveryGate,
	recordAcknowledged,
	recordAttempt,
	recordDeadLetter,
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
import { ActivityStatusMessage, type ActivityStatusMessageOptions, statusMessageStorePath } from "./status-message";

export {
	ActivityStatusMessage,
	formatStatusElapsed,
	formatStatusMessage,
	renderStatusActivity,
	statusMessageAllowedForChannel,
	statusMessageStorePath,
} from "./status-message";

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
 */
export async function maybeCreateThreadOnMention(
	message: DiscordInboundMessage,
	engagement: EngagementContext,
	origin: OriginRef,
	policy: DiscordChannelPolicy | undefined,
	unnamed: UnnamedThreads,
	defaultThreadOnMention = true,
	onJoinedThread?: (threadOrigin: OriginRef) => Promise<void> | void,
): Promise<OriginRef> {
	// Only thread channel mentions: not DMs, not already in a thread, and bot must be mentioned.
	if (origin.kind !== "channel" || !engagement.mentioned) return origin;
	if (!(policy?.threadOnMention ?? defaultThreadOnMention)) return origin;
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
			if (onJoinedThread) {
				try {
					await onJoinedThread(threadOrigin);
				} catch (error) {
					console.error(
						`Discord joined thread ${threadOrigin.conversationId} history capture failed: ${error instanceof Error ? error.message : String(error)}; sending trigger without thread history.`,
					);
				}
			}
			return threadOrigin;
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
	readonly #channels: Readonly<Record<string, DiscordChannelPolicy>>;
	readonly #staleMs: number;
	readonly #entries = new Map<string, PresenceEntry>();
	readonly #staleTimers = new Map<string, ReturnType<typeof setTimeout>>();
	readonly #statusMessages: ActivityStatusMessage;

	constructor(
		discord: DiscordClientLike,
		log: Pick<Console, "error"> = console,
		getBotUser: () => unknown = () => undefined,
		now: () => number = Date.now,
		statusReactionsMode: StatusReactionsMode | undefined = undefined,
		channels: Readonly<Record<string, DiscordChannelPolicy>> = {},
		statusMessage: DiscordStatusMessageConfig | undefined = undefined,
		statusMessageStore: string = statusMessageStorePath(),
		staleMs: number = WORKING_STATUS_STALE_MS,
		statusMessageOptions?: ActivityStatusMessageOptions,
	) {
		this.#discord = discord;
		this.#log = log;
		this.#getBotUser = getBotUser;
		this.#now = now;
		this.#statusReactionsMode = statusReactionsMode ?? undefined;
		this.#channels = channels;
		this.#staleMs = staleMs;
		this.#statusMessages = new ActivityStatusMessage(discord, log, now, statusMessage, channels, statusMessageStore, {
			...statusMessageOptions,
			botUserId: () => {
				const user = getBotUser() as { id?: unknown } | undefined;
				return typeof user?.id === "string" && user.id.length > 0 ? user.id : undefined;
			},
		});
	}

	#shouldShowReactions(
		conversationId: string,
		engagement?: Pick<EngagementContext, "group" | "mentioned">,
		parentId?: string,
	): boolean {
		if (this.#statusReactionsMode === "off") return false;
		if (!engagement) return false;
		const channel = this.#channels[conversationId] ?? (parentId ? this.#channels[parentId] : undefined);
		if (channel?.audience === "bot-only") return false;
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
		parentId?: string,
		turnId?: string | null,
	): void {
		this.#statusMessages.arm(conversationId, parentId, turnId);
		const prior = this.#entries.get(conversationId);
		if (prior && prior.messageId === messageId) {
			// Same message re-armed (an accepted edit): the markers on it are still
			// ours; restart the gradient from queued without losing ownership.
			prior.wanted = this.#shouldShowReactions(conversationId, engagement, parentId);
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
			wanted: this.#shouldShowReactions(conversationId, engagement, parentId),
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
		}, this.#staleMs);
		timer.unref?.();
		this.#staleTimers.set(conversationId, timer);
	}

	async update(progress: ChatProgressPayload): Promise<void> {
		if (progress.origin.platform !== "discord") return;
		const conversationId = progress.origin.conversationId;
		const entry = this.#entries.get(conversationId);
		// Keep both presence and status-message stale cleanup alive across progress
		// ticks, including a restarted adapter's status that a progress frame will
		// adopt or schedule without installing a reaction entry (and when reactions
		// are disabled, `wanted` false). Arm synchronously so slow status I/O cannot
		// leave a recovered message without a stale timer.
		const statusExpected =
			!progress.final &&
			progress.statusMessageAllowed === true &&
			this.#statusMessages.enabledFor(conversationId, progress.origin.parentId);
		if (entry || statusExpected) this.#armStale(conversationId);
		// Start the independent status-message path alongside reaction reconciliation
		// so a slow Discord edit cannot stall presence markers.
		const statusUpdate = this.#statusMessages.update(progress);
		if (entry?.wanted) {
			const swap = presenceTransition(entry.state, progress, this.#now());
			if (swap) {
				entry.state = swap.state;
				await this.#reconcile(entry);
			}
		}
		await statusUpdate;
	}

	async clear(conversationId: string): Promise<void> {
		const timer = this.#staleTimers.get(conversationId);
		if (timer) clearTimeout(timer);
		this.#staleTimers.delete(conversationId);
		const entry = this.#entries.get(conversationId);
		const reactionClear = (async () => {
			if (!entry) return;
			this.#entries.delete(conversationId);
			await this.#retire(entry);
		})();
		await Promise.all([reactionClear, this.#statusMessages.clear(conversationId)]);
	}

	/** Deletes persisted status messages left by a previous process. */
	async cleanupOrphans(options?: {
		readonly liveConversations?: ReadonlySet<string>;
	}): Promise<{ readonly deleted: number; readonly failed: number }> {
		return await this.#statusMessages.cleanupOrphans(options);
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
		const messageChannelId = initialOrigin.conversationId;
		const messageId = message.id as string;
		// A channel mention can open or join a thread whose id is this message id.
		// Register the barrier before any await so a concurrent reply in that thread
		// cannot overtake this root trigger while image prep or history fetch runs.
		const threadRoot = initialOrigin.kind === "channel" && engagement.mentioned;
		if (threadRoot) gateway.registerThreadRoot(messageId, initialOrigin.conversationId);
		const receivedAt =
			typeof message.createdTimestamp === "number" ? new Date(message.createdTimestamp).toISOString() : undefined;
		ingress.run(initialOrigin.conversationId, async () => {
			try {
				await gateway.requestPrepared(
					messageId,
					async () => {
						const preparedImages = await options.prepareImages(message);
						// Do not create a thread for an image that cannot be sent.
						// Auto-create thread on mention in channel (Hermes-like contract).
						const origin = await gateway.prepareThreadOrigin(message, engagement, initialOrigin);
						// A voice message carries no text at all, so without a transcript the
						// history shows a url and nothing about what was said. Doing this in the
						// runtime rather than the persona is a standing owner instruction.
						const body = withTranscript(rendered, await transcribeIfVoice(message, options.voice));
						// The modality of the question decides the modality of the answer: a
						// spoken message is answered in voice and text both, without the
						// persona having to ask for it.
						const spoken = firstVoiceMessage(message) !== undefined;
						return gateway.requestInboundResult(
							messageId,
							origin,
							body,
							engagement,
							receivedAt,
							spoken,
							messageChannelId,
							preparedImages.images,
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
				console.error(`Discord image preparation failed message=${message.id}; no chat.send was issued.`);
			}
		});
	};
}

export async function startDiscordAdapter(config: LoadedDiscordAdapterConfig): Promise<void> {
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
		config.statusMessage,
		statusMessageStorePath(adapterHome()),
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
	discord.on("messageUpdate", (before, after) => {
		void (async () => {
			const message = after.partial ? await after.fetch().catch(() => undefined) : after;
			if (!message) return;
			const imageEdit =
				selectNativeImageAttachments(message).length > 0 || selectNativeImageAttachments(before).length > 0;
			if (imageEdit) {
				if (typeof message.editedTimestamp === "number" && decideInbound(message, discord.user, config.channels))
					console.error(`Discord image edit rejected message=${message.id}; native image edits are unsupported.`);
				return;
			}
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
	| { readonly verdict: "acked"; readonly engaged?: boolean; readonly turnId?: string | null }
	| { readonly verdict: "duplicate" }
	| {
			readonly verdict: "unavailable";
			readonly failure: RecoveryFailureClass;
			readonly summary: string;
			/** True when the gateway link was down before this send was attempted. */
			readonly notSent?: boolean;
	  };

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
	#attempt = 0;
	#deliveryOff: (() => void) | undefined;
	#progressOff: (() => void) | undefined;
	readonly #inbound = new RecoveryGate();
	/** Includes image preparation, which must not be repeated for the same inbound id. */
	readonly #pendingPrepared = new Map<string, Promise<RecoveredSendResult>>();
	/** Exactly-once thread create/rename result per inbound id across live and recovery. */
	readonly #threadOrigins = new Map<string, Promise<OriginRef>>();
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
	readonly #unnamedThreads = new UnnamedThreads();
	#cursors: RecoveryCursorState | undefined;
	#cursorLoads: Promise<void> | undefined;
	#cursorFault: string | undefined;
	#cursorSaves: Promise<void> = Promise.resolve();
	#recovering = false;
	#retryTimer: ReturnType<typeof setTimeout> | undefined;
	#retryDelayMs: number | undefined;
	#retryAttempt = 0;
	#retryRequestedDuringPass = false;
	readonly #unreadableRecoveryTargets = new Map<string, number>();
	/**
	 * Targets that exhausted their unreadable retry budget. They are only probed
	 * again on reconnect, so no scheduled recovery pass will resolve their root
	 * barriers; a readable probe lifts this before any retryable send can fail.
	 */
	readonly #quarantinedRecoveryTargets = new Set<string>();
	#recoverableIds = new Set<string>();
	#appOwnerIds: readonly string[] | undefined;
	/** Set once a gateway connection has been established at least once. */
	#everConnected = false;
	/** Startup status reconciliation runs once on the first confirmed live connection. */
	#statusOrphansReconciled = false;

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
		joinedThreadHistoryMaxBytes: number = JOINED_THREAD_HISTORY_CACHE_MAX_BYTES,
		/** Injectable only so tests can hold a cursor write open across a connection replacement. */
		readonly saveCursors: (path: string, state: RecoveryCursorState) => Promise<void> = saveRecoveryCursors,
		/** Injectable only so tests can supply a fake gateway client across connect/reconnect. */
		readonly connectClient?: (initial: boolean) => Promise<GajaewayClient>,
	) {
		this.#client = initialClient;
		this.#joinedThreadHistory = new JoinedThreadHistoryCache(THREAD_ORIGIN_CACHE_LIMIT, joinedThreadHistoryMaxBytes);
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
		this.#attempt = 0;
		void this.downAlarm?.up();
		void this.#flushEdits();
	}

	async connect(): Promise<void> {
		await this.#connect(false);
	}

	async connectInitial(): Promise<void> {
		await this.#connect(true);
	}

	async #connect(initial: boolean): Promise<void> {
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
				requiredCapabilities: ["chat.images", THREAD_ROOT_RECONCILE_CAPABILITY],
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
			const client = this.connectClient
				? await this.connectClient(initial)
				: initial
					? await GajaewayClient.connectSocketWithBackoff(this.socketPath, options)
					: await GajaewayClient.connectSocket(this.socketPath, options);
			if (this.#client !== client) this.#resetGatewayPendingLegacyRoots();
			this.#client = client;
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
			if (this.status && !this.#statusOrphansReconciled) {
				// Reconcile only after an actual handshake succeeded and progress is
				// subscribed; a failed initial connect retries and lands here later.
				void this.#reconcileStatusOrphans(client);
			}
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

	async #reconcileStatusOrphans(client: GajaewayClient): Promise<void> {
		const status = this.status;
		if (!status || this.#statusOrphansReconciled) return;
		try {
			const result = await client.request<{
				activeTurns?: readonly { origin?: { platform?: string; conversationId?: string } }[];
			}>("gateway.status");
			// A reconnect replaced this connection while the query was in flight; the
			// replacement connection owns reconciliation.
			if (this.#client !== client) return;
			let outcome: { readonly deleted: number; readonly failed: number };
			if (Array.isArray(result?.activeTurns)) {
				const liveConversations = new Set<string>();
				for (const turn of result.activeTurns) {
					if (turn.origin?.platform === "discord" && typeof turn.origin.conversationId === "string") {
						liveConversations.add(turn.origin.conversationId);
					}
				}
				outcome = await status.cleanupOrphans({ liveConversations });
			} else {
				// Older gateway without activeTurns: retain the deferred orphan window.
				outcome = await status.cleanupOrphans();
			}
			if (this.#client !== client) return;
			this.#statusOrphansReconciled = outcome.failed === 0;
		} catch (error) {
			if (this.#client === client) {
				console.error(
					`Discord status message orphan cleanup failed: ${error instanceof Error ? error.message : String(error)}`,
				);
			}
		}
	}

	/**
	 * Bounded catch-up for messages missed while the adapter or its gateway link was
	 * offline (issue #33). Runs after Discord ready and after every gateway reconnect;
	 * safe alongside live traffic because the gateway durably dedupes on message id.
	 */
	async recoverMissedMessages(): Promise<void> {
		if (this.#recovering) {
			// A pass is already running and owns the follow-up decision for its own outcome;
			// this caller still gets a retry so its trigger is not silently dropped.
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
		const discoveryHold = this.#clientSupportsPendingLegacyRootDiscovery(passClient)
			? this.#beginThreadDiscoveryHold()
			: undefined;
		// A pass counts as complete only when every non-quarantined target finished cleanly.
		// Permission-dead targets are still probed on reconnect, but stop driving a 60s error loop.
		let completed = false;
		// Held legacy roots depend only on their own channels: an unrelated channel
		// that keeps failing must not hold them (and their conversation) forever.
		let rootsSettled = false;
		// The discovery hold survives early aborts and failed queries until every page
		// was received and its barriers registered on this connection.
		let discoveryUnanswered = true;
		try {
			await this.ensureCursors();
			if (this.#client !== passClient) {
				discoveryUnanswered = true;
				return;
			}
			if (!this.#cursors) {
				console.error(
					`Discord recovery refused: cursor store ${this.recoveryCursorPath} is unusable (${this.#cursorFault ?? "unknown error"}); retrying with backoff.`,
				);
				return;
			}
			const pruned = pruneKnownDms(this.#cursors, Date.now());
			if (pruned !== this.#cursors) this.persist(pruned);
			const pendingRootQuery = await this.#pendingLegacyRoots(passClient);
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
			// An unanswered query proves nothing about held roots: the pass still
			// recovers every channel but must not report completion, which would
			// release the gateway's hold without reconciling them.
			let incomplete = pendingRootQuery === undefined;
			let rootsIncomplete = incomplete;
			const pendingRootsByChannel = pendingRootQuery ?? new Map<string, string[]>();
			const configuredIds = Object.keys(this.config.channels ?? {});
			const queue = [...configuredIds, ...Object.keys(this.#cursors.knownDms)];
			for (const channelId of pendingRootsByChannel.keys()) {
				if (!queue.includes(channelId)) queue.push(channelId);
			}
			if (queue.length === 0) {
				completed = !incomplete;
				return;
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
						if (pendingRootsByChannel.has(conversationId)) rootsIncomplete = true;
					}
					for (const threadId of result.threadIds) {
						if (seen.has(threadId)) continue;
						this.#recoverableIds.add(threadId);
						queue.push(threadId);
					}
				} catch (error) {
					console.error(
						`Discord recovery aborted for conversation ${conversationId}: ${error instanceof Error ? error.message : String(error)}`,
					);
					incomplete = true;
					if (pendingRootsByChannel.has(conversationId)) rootsIncomplete = true;
				}
			}
			if (this.#client !== passClient) return;
			this.persist(retainRecoveryCursors(this.#cursors, this.#recoverableIds));
			completed = !incomplete;
			rootsSettled = !rootsIncomplete;
		} catch (error) {
			console.error(
				`Discord recovery pass failed: ${error instanceof Error ? error.message : String(error)}; retrying with backoff.`,
			);
		} finally {
			const passClientCurrent = this.#client === passClient;
			if (discoveryHold && !discoveryUnanswered && passClientCurrent) this.#releaseThreadDiscoveryHold(discoveryHold);
			this.#recovering = false;
			const retryRequestedDuringPass = this.#retryRequestedDuringPass;
			this.#retryRequestedDuringPass = false;
			// A completed pass must not cancel a retry armed while the pass was running
			// (a retained root barrier or a live non-root send failure), and a pass whose
			// connection was replaced must never cancel the replacement connection's retry.
			const supersededByConnection = this.#client !== undefined && !passClientCurrent;
			if (
				completed &&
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
			if ((completed || rootsSettled) && passClientStillCurrent) await this.#reportRecoveryComplete(passClient);
			// The connection changed while the pass waited on cursor persistence: make sure
			// the replacement connection still gets its own recovery pass.
			if (!passClientStillCurrent && this.#client && !this.#recovering) this.scheduleRecoveryRetry();
		}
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
	 * Every frame-bounded page must arrive on this connection before the result is
	 * usable; a failed or replaced page leaves the whole query unknown.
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

	/** One recovery delivery shared by the watermark scan and skipped legacy roots. */
	async #deliverRecoveryMessage(
		message: DiscordInboundMessage,
		channelId: string,
		botUser: unknown,
		passClient?: GajaewayClient,
	): Promise<RecoveryDelivery> {
		const passCurrent = () => passClient === undefined || this.#client === passClient;
		if (!passCurrent()) return "unavailable";
		// Same normalization as live messageCreate: one decision, one origin shape,
		// one gateway verb — recovery never forks engagement semantics.
		const engagement = decideInbound(message, botUser, this.config.channels);
		if (!engagement) return "skip";
		const text = describeInboundBody(message);
		if (text === "") return "skip";
		let preparedImages: { readonly images: PromptImage[] } | undefined;
		let imageFailure: DiscordImagePreparationError | undefined;
		let preparationDone = false;
		const origin = discordMessageOrigin(message);
		// Register before the first preparation await so a live reply in the
		// thread cannot overtake a root that recovery is retrying.
		if (origin.kind === "channel" && engagement.mentioned) this.registerThreadRoot(message.id, origin.conversationId);
		let failure: RecoveryFailureClass = "write-path-unknown";
		let summary = "unclassified chat.send failure";
		for (let attempt = 1; attempt <= RECOVERY_MAX_ATTEMPTS; attempt++) {
			if (!passCurrent()) return "unavailable";
			let result: RecoveredSendResult;
			try {
				result = await this.requestPrepared(
					message.id,
					async () => {
						if (!passCurrent())
							return {
								verdict: "unavailable",
								failure: "retryable",
								summary: "gateway connection replaced during recovery",
							};
						if (!preparationDone && imageFailure?.disposition !== "terminal") {
							preparedImages = await this.prepareImages(message);
							imageFailure = undefined;
							preparationDone = true;
						}
						if (!passCurrent())
							return {
								verdict: "unavailable",
								failure: "retryable",
								summary: "gateway connection replaced during recovery",
							};
						if (imageFailure)
							return {
								verdict: "unavailable",
								failure: imageFailure.disposition === "terminal" ? "terminal-message" : "retryable",
								summary: imageFailure.disposition === "terminal" ? "image input rejected" : "image download failed",
							};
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
							preparedImages?.images,
							passClient,
							origin.conversationId,
						);
					},
					false,
					origin,
					() => this.prepareThreadOrigin(message, engagement, origin),
				);
			} catch (error) {
				imageFailure =
					error instanceof DiscordImagePreparationError ? error : new DiscordImagePreparationError("retryable");
				console.error(
					`Discord recovery image preparation ${imageFailure.disposition} failure message=${message.id}; no text-only send will be attempted.`,
				);
				result = {
					verdict: "unavailable",
					failure: imageFailure.disposition === "terminal" ? "terminal-message" : "retryable",
					summary: imageFailure.disposition === "terminal" ? "image input rejected" : "image download failed",
				};
			}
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
		if (
			imageFailure?.disposition === "terminal" &&
			(this.#cursors?.attempts[message.id]?.terminalAttempts ?? 0) >= RECOVERY_MAX_ATTEMPTS
		) {
			this.flushCursors();
			const attempts = this.#cursors?.attempts[message.id]?.terminalAttempts ?? RECOVERY_MAX_ATTEMPTS;
			this.deadLetter({
				messageId: message.id,
				conversationId: channelId,
				classification: "terminal-message",
				attempts,
				at: new Date().toISOString(),
				summary: "image input rejected",
			});
			this.abandonThreadRoot(message.id);
			this.forgetAttempts(message.id);
			console.error(
				`Discord recovery rejected image message ${message.id} in channel ${channelId} after ${attempts} terminal preparation failures; dead-lettered without chat.send.`,
			);
			// Unlike a gateway terminal rejection, no later successful send is
			// needed to prove the write path: local image validation is decisive.
			return "skip";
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
	): Promise<boolean> {
		const passCurrent = () => this.#client === passClient;
		if (!passCurrent()) return false;
		let message: DiscordInboundMessage | undefined;
		try {
			message = await fetchRecoveryMessageById(channel, messageId);
		} catch (error) {
			if (!passCurrent()) return false;
			if (isPermanentDiscordUnreadable(error)) {
				console.warn(
					`Discord legacy thread root ${messageId} in channel ${channelId} is permanently unreadable: ${error instanceof Error ? error.message : String(error)}; classifying it as skipped.`,
				);
				this.#settleLegacyRoot(messageId, passClient);
				return true;
			}
			console.error(
				`Discord legacy thread root ${messageId} in channel ${channelId} could not be fetched: ${error instanceof Error ? error.message : String(error)}; keeping admission held for retry.`,
			);
			return false;
		}
		if (!passCurrent()) return false;
		if (!message) {
			console.warn(
				`Discord legacy thread root ${messageId} in channel ${channelId} is absent from channel history; classifying it as skipped.`,
			);
			this.#settleLegacyRoot(messageId, passClient);
			return true;
		}
		const verdict = await this.#deliverRecoveryMessage(message, channelId, botUser, passClient);
		if (verdict === "unavailable") return false;
		if (!passCurrent()) return false;
		this.#settleLegacyRoot(messageId, passClient);
		return true;
	}

	/** Recovers one conversation and discovers child threads when this is a configured parent. */
	private async recoverChannel(
		channelId: string,
		botUser: unknown,
		discoverThreads: boolean,
		pendingRoots: readonly string[] = [],
		passClient: GajaewayClient,
	): Promise<{ readonly incomplete: boolean; readonly threadIds: readonly string[] }> {
		const passCurrent = () => this.#client === passClient;
		const channelRootBarriers = this.#threadRootBarriersForChannel(channelId);
		let fetched: unknown;
		try {
			fetched = await this.discord.channels.fetch(channelId);
		} catch (error) {
			if (!isPermanentDiscordUnreadable(error)) {
				console.error(
					`Discord recovery could not fetch conversation ${channelId}: ${error instanceof Error ? error.message : String(error)}; cursor unchanged, retrying with backoff.`,
				);
				return { incomplete: true, threadIds: [] };
			}
			return {
				incomplete: this.noteUnreadableRecoveryTarget(
					channelId,
					error instanceof Error ? error.message : String(error),
				),
				threadIds: [],
			};
		}
		if (!isRecoverableChannel(fetched)) {
			return {
				incomplete: this.noteUnreadableRecoveryTarget(channelId, "deleted, no access, or not a text channel"),
				threadIds: [],
			};
		}
		if (!passCurrent()) return { incomplete: true, threadIds: [] };
		// A readable target re-opens barrier retention for this pass: retryable
		// root failures must stay held while recovery retries them, and a later
		// permanent read failure re-quarantines the target and releases them.
		this.#quarantinedRecoveryTargets.delete(channelId);
		const threadIds = discoverThreads ? await discoverRecoveryThreadIds(fetched, channelId, Date.now()) : [];
		if (!passCurrent()) return { incomplete: true, threadIds };

		const cursors = this.#cursors;
		// A quarantined watermark (channel previously dropped from config) counts: resuming
		// from it beats replaying the whole bootstrap window on re-add.
		const persistedBefore = cursors?.recoveredThrough[channelId] ?? cursors?.quarantined[channelId]?.watermark;
		const nowMs = Date.now();
		// With no saved watermark the scan starts at the bootstrap lookback cursor,
		// so a pending legacy root older than that window is skipped exactly like
		// one behind a persisted watermark and still needs explicit reconciliation.
		const before = persistedBefore ?? snowflakeFromTimestamp(nowMs - RECOVERY_BOOTSTRAP_LOOKBACK_MS);
		// A persisted watermark can sit at or past a legacy root that is still
		// pending under the parent-channel origin (for example after an earlier
		// adapter/gateway crash). The after-watermark scan will never replay it,
		// so reconcile those roots explicitly before reporting recovery complete.
		const skippedPendingRoots = pendingRoots.filter((messageId) => !snowflakeIsAfter(messageId, before));
		let pendingRootsIncomplete = false;
		for (const messageId of skippedPendingRoots) {
			if (!passCurrent()) return { incomplete: true, threadIds };
			if (!(await this.#reconcileLegacyRoot(fetched, channelId, messageId, botUser, passClient)))
				pendingRootsIncomplete = true;
			if (!passCurrent()) return { incomplete: true, threadIds };
		}
		if (!passCurrent()) return { incomplete: true, threadIds };
		const outcome = await recoverConversation(fetched, {
			cursor: before,
			nowMs,
			// Attachment-only image messages have empty content but still need to
			// reach deliver so their native bytes are recovered with the turn.
			skipEmptyContent: false,
			deliver: (message) =>
				passCurrent()
					? this.#deliverRecoveryMessage(message, channelId, botUser, passClient)
					: Promise.resolve("unavailable"),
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
		if (!passCurrent()) return { incomplete: true, threadIds };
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
		if (outcome.fetchError) {
			// A conversation the bot cannot read must not drive the 60s pass loop forever:
			// quarantine it under the same bound the channel-fetch path uses, so healthy
			// conversations can complete and the dead one is probed again on reconnect.
			if (outcome.fetchErrorPermanent)
				return {
					incomplete: this.noteUnreadableRecoveryTarget(channelId, outcome.fetchError) || pendingRootsIncomplete,
					threadIds,
				};
			console.error(
				`Discord recovery could not read history for channel ${channelId}: ${outcome.fetchError}; other channels continue, retrying with backoff.`,
			);
			return { incomplete: true, threadIds };
		}
		if (outcome.failed) {
			const reason =
				outcome.held > 0
					? `${outcome.held} message(s) failed the same way with nothing succeeding in between — treating it as a gateway write-path problem, discarding nothing`
					: "gateway unavailable";
			console.error(
				`Discord recovery paused for channel ${channelId} at message ${outcome.advancedTo}; ${reason}, retrying with backoff.`,
			);
			return { incomplete: true, threadIds };
		}
		if (outcome.truncated) {
			const progress =
				before !== undefined && outcome.advancedTo === before
					? `cursor unchanged at ${before}`
					: `cursor advanced to ${outcome.advancedTo}`;
			console.error(
				`Discord recovery hit the ${RECOVERY_MAX_PAGES}-page bound for channel ${channelId} after ${outcome.delivered} fresh message(s), ${outcome.duplicates} duplicate(s), and ${outcome.skipped} skip(s); ${progress}.`,
			);
			return { incomplete: true, threadIds };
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
		// A complete scan covered every pending root after the watermark: any that
		// did not produce an accepted root are absent or skipped and thus classified.
		if (!passCurrent()) return { incomplete: true, threadIds };
		for (const rootMessageId of pendingRoots) {
			if (skippedPendingRoots.includes(rootMessageId)) continue;
			this.#settleLegacyRoot(rootMessageId, passClient);
		}
		// This pass read the channel end to end and will not revisit any root message it
		// did not see (deleted, skipped, or outside the fetched history). Unresolved
		// barriers from before the pass can no longer be accepted by recovery, so release them.
		this.#releasePassedThreadRoots(channelRootBarriers, passClient);
		return { incomplete: pendingRootsIncomplete, threadIds };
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

	/**
	 * Records a gateway-acknowledged message id durably so restart recovery can skip its
	 * preparation. This is separate from the recovery watermark: a live ack is not evidence
	 * that the older messages behind it were backfilled. The accepted origin is stored so
	 * upgrade recovery can tell a legacy origin-less ACK from a confirmed thread-origin one.
	 */
	private markAcknowledged(messageId: string, origin: OriginRef): void {
		const current = this.#cursors;
		if (!current) return;
		let acceptedOrigin: string | undefined;
		try {
			acceptedOrigin = originKey(origin);
		} catch {
			// A malformed origin cannot name the accepted gateway key; leave it legacy.
		}
		const next = recordAcknowledged(current, messageId, acceptedOrigin);
		if (next !== current) this.persist(next);
	}

	#cursorSaveDirty = false;
	#cursorSaveInFlight = false;

	/** Coalesced, serialized cursor-store write; concurrent updates flush only the latest snapshot instead of queuing one fsync per message. */
	private persist(next: RecoveryCursorState): void {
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
						if (snapshot) await this.saveCursors(this.recoveryCursorPath, snapshot);
					}
				} finally {
					this.#cursorSaveInFlight = false;
				}
			})
			.catch((error: unknown) => {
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
					const result = await client.request<{ engaged?: boolean; turnId?: string | null }>("chat.edit", {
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
						this.status?.arm(
							edit.origin.conversationId,
							edit.messageId,
							edit.engagement,
							undefined,
							edit.origin.parentId,
							result.turnId,
						);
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
	): Promise<OriginRef> {
		if (origin.kind === "channel") this.registerThreadRoot(message.id, origin.conversationId);
		const existing = this.#threadOrigins.get(message.id);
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
			void nameThreadFromMessage(message, origin, this.#unnamedThreads);
			const threadOrigin = await maybeCreateThreadOnMention(
				message,
				engagement,
				origin,
				this.config.channels?.[origin.conversationId],
				this.#unnamedThreads,
				this.config.threadOnMention,
				(joinedOrigin) => this.captureJoinedThreadHistory(joinedOrigin, message),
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
			if (rootBarrier)
				return { verdict: "unavailable", failure: "retryable", summary: "waiting for thread root acceptance" };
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
				if (!retryFailedPreparation) throw error;
				return this.requestPrepared(messageId, send, false, recoveryOrigin, resolveDestination);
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
				return this.requestPrepared(messageId, send, false, recoveryOrigin, resolveDestination);
			}
		}
		const savedAck = this.#cursors?.acknowledged[messageId];
		const rootOwner = this.#ownsThreadRootBarrier(messageId);
		// Legacy cursor files recorded only the message id; an origin-bearing ACK under
		// the parent channel does not prove the root was ever reconciled to its thread.
		// Resolve the current destination before trusting any root-barrier ACK shortcut:
		// only an ACK for the destination (or a confirmed thread-origin ACK) may skip.
		let resolvedDestinationKey: string | undefined;
		let resolvedDestinationIsThread = false;
		if (rootOwner && savedAck !== undefined && resolveDestination) {
			try {
				const destination = await resolveDestination();
				resolvedDestinationKey = originKey(destination);
				resolvedDestinationIsThread = destination.kind === "thread";
			} catch {
				// The send path retries preparation and reports the failure with its
				// proper image/preparation classification.
			}
		}
		const savedAckIsThreadOrigin = this.#isThreadOriginKey(savedAck?.originKey);
		const rootAckSkip =
			rootOwner &&
			savedAck !== undefined &&
			savedAck.originKey !== undefined &&
			(savedAckIsThreadOrigin ||
				(savedAck.originKey !== undefined &&
					resolvedDestinationKey !== undefined &&
					savedAck.originKey === resolvedDestinationKey));
		const rootRequiresReconciliation =
			rootOwner && (savedAck === undefined || savedAck.originKey === undefined || rootAckSkip === false);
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
		if ((!rootOwner && (this.#inbound.acked(messageId) || savedAck !== undefined)) || rootAckSkip) {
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
		await this.ensureCursors();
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
			const waited = await this.#awaitGate(rootBarrier.promise, this.#client);
			if (waited === "link-lost") {
				return {
					verdict: "unavailable",
					failure: "retryable",
					summary: "gateway link lost while waiting for thread root acceptance",
				};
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
		let result: { engaged?: boolean; turnId?: string | null } | undefined;
		let own = false;
		let notSent = false;
		let failure: RecoveryFailureClass = "write-path-unknown";
		let summary = "unclassified chat.send failure";
		let retryableFailure = true;
		const history = this.#joinedThreadHistory.get(messageId);
		const verdict = await this.#inbound.join(messageId, async () => {
			own = true;
			const client = this.#client;
			if (!client) {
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
				result = await client.request<{ engaged?: boolean; turnId?: string | null }>(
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
				// No recovery-watermark write here on purpose: a live message is no evidence that
				// the older messages behind it were ever backfilled (issue #33).
				// The gateway's engagement decision is authoritative: every turn it admits
				// shows presence, mentioned or not (an un-mentioned thread follow-up used
				// to show nothing). Only statusReactions "off" disables the reactions.
				if (result?.engaged) {
					this.status?.arm(
						origin.conversationId,
						messageId,
						engagement,
						messageChannelId,
						origin.parentId,
						result.turnId,
					);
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
		if (verdict === "duplicate" || (verdict === "acked" && !own)) return { verdict: "duplicate" };
		if (verdict === "acked") {
			this.markAcknowledged(messageId, origin);
			return {
				verdict,
				...(result?.engaged !== undefined ? { engaged: result.engaged } : {}),
				...(result?.turnId !== undefined ? { turnId: result.turnId } : {}),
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
		messageChannelId?: string,
	): Promise<RecoveredSendResult> {
		await this.ensureCursors();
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
			// Recovery processes the parent channel before discovered threads; if
			// the root is still unaccepted, hold this child for a later pass.
			return { verdict: "unavailable", failure: "retryable", summary: "waiting for thread root acceptance" };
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
		let response: { engaged?: boolean; turnId?: string | null } | undefined;
		const history = this.#joinedThreadHistory.get(messageId);
		const verdict = await this.#inbound.join(messageId, async () => {
			const client = this.#client;
			if (!client) {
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
				response = await client.request<{ engaged?: boolean; turnId?: string | null }>(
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
				if (response?.engaged) {
					this.status?.arm(
						origin.conversationId,
						messageId,
						engagement,
						messageChannelId ?? origin.conversationId,
						origin.parentId,
						response.turnId,
					);
				}
				return "acked";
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
			};
		}
		if (verdict === "duplicate") {
			this.#acceptThreadRoot(messageId);
			this.#joinedThreadHistory.delete(messageId);
			return { verdict };
		}
		this.#releaseUnrecoverableThreadRoot(messageId, failure);
		return {
			verdict,
			failure: failure ?? "write-path-unknown",
			summary: summary ?? "unclassified chat.send failure",
		};
	}

	private monitor(client: GajaewayClient, strikes = 0): void {
		setTimeout(
			() => {
				if (this.#client !== client) return;
				void client.request("gateway.status").then(
					() => this.monitor(client, 0),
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
		if (this.#reconnecting) return;
		this.#reconnecting = true;
		this.#client = undefined;
		this.#notifyLinkLoss();
		this.#deliveryOff?.();
		void this.downAlarm?.down();
		const delay = Math.min(30_000, 500 * 2 ** Math.min(this.#attempt++, 6));
		const jitter = Math.floor(Math.random() * Math.max(1, delay / 4));
		console.log(`Discord adapter gateway reconnecting in ${delay + jitter}ms.`);
		setTimeout(() => {
			this.#reconnecting = false;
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
 * Attaches joined-thread history only when the complete encoded chat.send request
 * fits in one protocol frame. Oldest entries are dropped until the newest suffix
 * fits; when none fits the trigger is sent without history and the omission is logged.
 */
function boundedChatHistory(
	base: Omit<ChatSendParams, "history">,
	history: readonly ChatHistoryEntry[] | undefined,
	label: string,
): ChatSendParams {
	if (!history?.length) return { ...base };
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
	if (fits(history)) return withHistory(history);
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
		return withHistory([]);
	}
	return withHistory(history.slice(-low));
}

function collectionValues(value: unknown): unknown[] {
	if (typeof value !== "object" || value === null || !(Symbol.iterator in value)) return [];
	return [...(value as Iterable<unknown>)].map((entry) => (Array.isArray(entry) ? entry[1] : entry));
}

async function discoverRecoveryThreadIds(
	parent: RecoverableChannel,
	parentId: string,
	nowMs: number,
): Promise<readonly string[]> {
	const manager = (parent as { readonly threads?: Partial<RecoveryThreadManagerLike> }).threads;
	if (!manager || typeof manager.fetchActive !== "function" || typeof manager.fetchArchived !== "function") return [];
	const candidates: Array<{ readonly thread: RecoveryThreadLike; readonly archived: boolean }> = [];
	let failed = false;
	try {
		const active = await manager.fetchActive(false);
		for (const value of collectionValues(active.threads))
			if (isRecoveryThread(value, parentId)) candidates.push({ thread: value, archived: false });
	} catch (error) {
		failed = true;
		console.error(
			`Discord recovery could not enumerate active threads for channel ${parentId}: ${error instanceof Error ? error.message : String(error)}`,
		);
	}
	for (const type of ["public", "private"] as const) {
		try {
			const archived = await manager.fetchArchived({ type, limit: 100 });
			for (const value of collectionValues(archived.threads))
				if (isRecoveryThread(value, parentId)) candidates.push({ thread: value, archived: true });
		} catch (error) {
			failed = true;
			console.error(
				`Discord recovery could not enumerate archived ${type} threads for channel ${parentId}: ${error instanceof Error ? error.message : String(error)}`,
			);
		}
	}
	const cutoff = nowMs - RECOVERY_THREAD_RETENTION_MS;
	const ids = new Set<string>();
	for (const { thread, archived } of candidates) {
		if (archived && threadActivityTimestamp(thread) < cutoff) continue;
		ids.add(thread.id);
		if (ids.size >= RECOVERY_THREAD_TARGET_CAP) break;
	}
	if (failed)
		console.warn(
			`Discord recovery thread discovery for channel ${parentId} was partial; ${ids.size} readable thread(s) remain eligible and other conversations continue.`,
		);
	return [...ids];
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
	let lease: Lease;
	try {
		lease = await acquireLease(home, "adapter-discord");
		console.info(`lease_acquired name=adapter-discord pid=${process.pid}`);
	} catch (error) {
		if (!(error instanceof LeaseHeldError))
			console.error(
				`lease_failed name=adapter-discord detail=${error instanceof Error ? error.message : String(error)}`,
			);
		throw error;
	}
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
			const shutdown = (): void => {
				void lease.release().then(
					() => {
						disposeLogging();
						process.exit(0);
					},
					(error) => {
						console.error(
							`Discord adapter lease release failed: ${error instanceof Error ? error.message : String(error)}`,
						);
						disposeLogging();
						process.exit(1);
					},
				);
			};
			process.once("SIGINT", shutdown);
			process.once("SIGTERM", shutdown);
			await startDiscordAdapter(await loadDiscordAdapterConfig());
			await new Promise<void>(() => {});
		}).catch((error) => {
			if (error instanceof LeaseHeldError) exitOnLeaseHeld(error);
			console.error(error instanceof Error ? error.message : String(error));
			disposeLogging();
			// Startup may already own recovery/monitor timers. Exit now so the service
			// manager can retry login rather than keeping a permanently offline process.
			process.exit(1);
		});
	}
}
