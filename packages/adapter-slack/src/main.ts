import { constants } from "node:fs";
import { open, realpath } from "node:fs/promises";
import { join } from "node:path";
import { acquireLease, exitOnLeaseHeld, type Lease, LeaseHeldError } from "@gajae-gateway/home";
import {
	type ImageFetch,
	ImagePreparationBudget,
	ImagePreparationBudgetError,
	PromptImageDownloadError,
} from "@gajae-gateway/images";
import { installStructuredLogging } from "@gajae-gateway/log";
import {
	type ChannelEngagementPolicy,
	type ChatMessagePayload,
	type ChatProgressPayload,
	type EngagementContext,
	type EngagementPanelResponseParams,
	type FileRef,
	type OriginRef,
	OUTBOUND_FILE_MAX_BYTES,
	type PromptImage,
	ProtocolError,
} from "@gajae-gateway/protocol";
import { GajaewayClient } from "@gajae-gateway/sdk";
import { withTranscript } from "@gajae-gateway/voice";
import pkg from "../package.json";
import { deliveryFailureIsAmbiguous, OutboundLimiter, SlackApiError, SlackWebApi } from "./api";
import {
	describeInboundBody,
	type InboundBodyOptions,
	isSlackNativeImage,
	prepareSlackImages,
	type SlackFileCarrier,
} from "./attachments";
import { SlackDirectory, slackAuthorTrust } from "./author";
import { adapterHome, type LoadedSlackAdapterConfig, loadSlackAdapterConfig } from "./config";
import { SlackFileShares } from "./file-shares";
import { INBOUND_FILE_SWEEP_INTERVAL_MS, SlackInboundFiles, slackInboundFilesDir } from "./inbound-files";
import { describePanelResponse, type SlackBlockAction } from "./interactions";
import { type LiveMessage, LiveReplyTracker } from "./live-reply";

import { type MentionDirectory, repairMentions } from "./mentions";
import { chunkSlackMessage, markdownToMrkdwn } from "./mrkdwn";
import {
	isSlackDmChannel,
	parseSlackMessageId,
	resolveSlackMessageOrigin,
	type SlackMessageOriginShape,
	slackMessageId,
	slackMessageOrigin,
} from "./origin";
import { approvalPanelBlocks, approvalPanelFallback, askUserPanelBlocks, askUserPanelFallback } from "./panels";
import {
	describeSlackReaction,
	type SlackReactionDescription,
	type SlackReactionEvent,
	slackReactionFor,
} from "./reactions";
import {
	classifyRecoveryFailure,
	clearAttempt,
	forgetPendingDeliveryConfirm,
	loadRecoveryCursors,
	pruneKnownDms,
	pruneParticipatedThreads,
	RECOVERY_MAX_ATTEMPTS,
	RECOVERY_UNREADABLE_QUARANTINE_ATTEMPTS,
	type RecoveryCursorState,
	type RecoveryDelivery,
	RecoveryScheduler,
	recordAttempt,
	recordDeadLetter,
	recoverConversation,
	recoverThread,
	recoveryCursorPath,
	rememberKnownDm,
	rememberParticipatedThread,
	rememberPendingDeliveryConfirm,
	saveRecoveryCursors,
} from "./recovery";
import { SlackRootTexts } from "./root-text";
import { type SlackSlashCommand, SlackSocketMode, type SocketModeOptions } from "./socket";
import { WorkingStatus } from "./status";
import { mentionedUserIds, normalizeSlackText } from "./text";
import { firstSlackVoiceClip, SlackVoiceReplies, transcribeSlackVoiceClip } from "./voice";

export interface GatewayClientLike {
	request<T = unknown>(verb: string, params?: unknown): Promise<T>;
	onChatMessage(handler: (message: ChatMessagePayload) => void): () => void;
	onChatProgress?(handler: (progress: ChatProgressPayload) => void): () => void;
	close?(): Promise<void>;
}

export interface SlackInboundMessage extends SlackMessageOriginShape, SlackFileCarrier {
	readonly type?: string;
	readonly subtype?: string;
	readonly ts: string;
	readonly text?: string | null;
	readonly user?: string;
	readonly bot_id?: string;
	readonly username?: string;
	readonly thread_ts?: string;
	readonly parent_user_id?: string;
	readonly edited?: { readonly user?: string; readonly ts?: string };
	readonly message?: SlackInboundMessage;
	readonly previous_message?: SlackInboundMessage;
	readonly hidden?: boolean;
}

export interface SlackIdentity {
	readonly botUserId: string;
	readonly botId?: string;
	readonly teamName?: string;
}

export interface SlackNames {
	userName(id: string): string | undefined;
	userHandle(id: string): string | undefined;
	channelName(id: string): string | undefined;
}

export const SKIPPED_SUBTYPES: ReadonlySet<string> = new Set([
	"channel_join",
	"channel_leave",
	"channel_topic",
	"channel_purpose",
	"channel_name",
	"channel_archive",
	"channel_unarchive",
	"group_join",
	"group_leave",
	"group_topic",
	"group_purpose",
	"group_name",
	"message_deleted",
	"message_replied",
	"tombstone",
	"ekm_access_denied",
	"pinned_item",
	"unpinned_item",
]);

type Channels = Readonly<Record<string, ChannelEngagementPolicy>> | undefined;

export function engagementForMessage(
	message: SlackInboundMessage,
	origin: OriginRef,
	identity: SlackIdentity,
	names: SlackNames,
	channels: Channels,
): EngagementContext {
	const replyTo =
		message.thread_ts && message.thread_ts !== message.ts
			? {
					messageId: slackMessageId(message.channel, message.thread_ts),
					...(message.parent_user_id
						? { authorId: message.parent_user_id, fromSelf: message.parent_user_id === identity.botUserId }
						: {}),
				}
			: undefined;
	// A reply to our own message addresses us just like an explicit mention.
	const explicitMention = [...(message.text ?? "").matchAll(/<@([^>|]+)(?:\|[^>]*)?>/g)].some(
		(match) => match[1] === identity.botUserId,
	);
	const mentioned =
		explicitMention ||
		replyTo?.fromSelf === true ||
		(origin.kind !== "dm" && channels?.[origin.parentId ?? origin.conversationId]?.engagement === "open");
	const authorName = (message.user ? names.userName(message.user) : undefined) ?? message.username;
	const authorHandle = message.user ? names.userHandle(message.user) : undefined;
	const channelName = origin.kind !== "dm" ? names.channelName(message.channel) : undefined;
	return {
		mentioned,
		explicitMention,
		group: origin.kind !== "dm",
		authorId: message.user ?? message.bot_id ?? "",
		...(message.bot_id || message.subtype === "bot_message" ? { authorIsBot: true } : {}),
		...(authorName ? { authorName } : {}),
		...(authorHandle ? { authorHandle } : {}),
		...(channelName ? { channelLabel: `#${channelName}` } : {}),
		...(identity.teamName ? { serverLabel: identity.teamName } : {}),
		...(replyTo ? { replyTo } : {}),
	};
}

/** Only transport admission belongs here; authorization remains the gateway's decision. */
export function decideInbound(
	message: SlackInboundMessage,
	identity: SlackIdentity,
	names: SlackNames,
	channels: Channels,
): { readonly origin: OriginRef; readonly engagement: EngagementContext } | undefined {
	if (
		!message.ts ||
		!message.channel ||
		!parseSlackMessageId(`${message.channel}:${message.ts}`) ||
		(message.thread_ts !== undefined && !parseSlackMessageId(`${message.channel}:${message.thread_ts}`)) ||
		message.user === identity.botUserId ||
		(identity.botId && message.bot_id === identity.botId) ||
		message.hidden === true ||
		message.subtype === "message_changed" ||
		SKIPPED_SUBTYPES.has(message.subtype ?? "") ||
		!(message.user ?? message.bot_id)
	)
		return undefined;
	const engagement = engagementForMessage(message, slackMessageOrigin(message), identity, names, channels);
	const origin = resolveSlackMessageOrigin(
		message,
		engagement.mentioned && !extractBotCommand(message, identity.botUserId),
	);
	return { origin, engagement };
}

export function renderInboundText(
	message: SlackInboundMessage,
	names: SlackNames,
	options: InboundBodyOptions = {},
): string {
	return describeInboundBody({ text: normalizeSlackText(message.text ?? "", names), files: message.files }, options);
}

/** Only a standalone raw command explicitly addressed to this bot is executable. */
export function extractBotCommand(message: SlackInboundMessage, botUserId: string): string | undefined {
	if (!message.user || message.bot_id || message.files?.length) return undefined;
	const text = (message.text ?? "").trim();
	const address = `<@${botUserId}>`;
	if (!text.startsWith(address)) return undefined;
	const rest = text.slice(address.length);
	if (!/^[ \t]+/.test(rest)) return undefined;
	const command = rest.trim();
	if (/[\r\n`]/.test(command) || command.includes("<@")) return undefined;
	return /^\/(?:new|reset|stop|model|monitor|restart)(?:[ \t]+[^\r\n]*)?$/.test(command)
		? command.replace(/^(\S+)[ \t]+/, "$1 ")
		: undefined;
}

export interface PendingEdit {
	readonly messageId: string;
	readonly origin: OriginRef;
	readonly text: string;
	readonly engagement: EngagementContext;
	readonly receivedAt?: string;
}
export interface DescribedMessageEdit extends PendingEdit {
	readonly receivedAt: string;
}

export function describeMessageEdit(
	event: SlackInboundMessage,
	identity: SlackIdentity,
	names: SlackNames,
	channels: Channels,
	knownOrigin?: OriginRef,
	options: InboundBodyOptions = {},
): DescribedMessageEdit | undefined {
	if (event.subtype !== "message_changed" || !event.message) return undefined;
	if (hasNativeImageEdit(event)) return undefined;
	const message = { ...event.message, channel: event.channel };
	const admitted = decideInbound(message, identity, names, channels);
	if (!admitted) return undefined;
	// Without the previous snapshot, the original conversation cannot safely be inferred.
	if (!event.previous_message) return undefined;
	const previous = decideInbound(
		{ ...message, ...event.previous_message, channel: event.channel },
		identity,
		names,
		channels,
	);
	if (!previous) return undefined;
	const text = renderInboundText(message, names, options);
	// Link previews and other metadata changes are not edits of what the user said.
	if (text === "" || (event.previous_message && renderInboundText(event.previous_message, names, options) === text))
		return undefined;
	return {
		...admitted,
		origin: knownOrigin ?? previous.origin,
		messageId: slackMessageId(message.channel, message.ts),
		text,
		receivedAt: timestamp(message.edited?.ts ?? event.ts),
	};
}

function hasNativeImageEdit(event: SlackInboundMessage): boolean {
	return (
		(event.message?.files ?? []).some(isSlackNativeImage) ||
		(event.previous_message?.files ?? []).some(isSlackNativeImage)
	);
}

/** Bounded inbound identity memory prevents replay/reconnect duplicate turns. */
export class LruSet {
	readonly #values = new Map<string, undefined>();
	constructor(readonly limit = 10_000) {
		if (!Number.isSafeInteger(limit) || limit < 1) throw new Error("Slack LRU limit must be a positive integer");
	}
	addIfAbsent(value: string): boolean {
		const present = this.#values.has(value);
		this.#values.delete(value);
		this.#values.set(value, undefined);
		if (this.#values.size > this.limit) this.#values.delete(this.#values.keys().next().value as string);
		return !present;
	}

	has(value: string): boolean {
		return this.#values.has(value);
	}
}

/** Reserve arrival order before asynchronous directory work; unrelated conversations stay parallel. */
export class OrderedIngress {
	private readonly chains = new Map<string, Promise<void>>();
	run(key: string, task: () => Promise<void>): void {
		const previous = this.chains.get(key) ?? Promise.resolve();
		// A rejected task must not poison the chain for later messages.
		const next = previous
			.then(task)
			.catch((error: unknown) => console.error(`Slack ingress failed: ${errorText(error)}`));
		this.chains.set(key, next);
		void next.then(() => {
			if (this.chains.get(key) === next) this.chains.delete(key);
		});
	}
	async drain(): Promise<void> {
		while (this.chains.size > 0) await Promise.all([...this.chains.values()]);
	}
	/** Wait only for work already queued when called; later appended tasks do not extend it. */
	async barrier(): Promise<void> {
		const pending = [...this.chains.values()];
		if (pending.length > 0) await Promise.all(pending);
	}
}

const SLACK_BARE_TS = /^\d+\.\d+$/;

/** The Slack channel a delivery for this origin is posted in. */
export function deliveryChannel(origin: OriginRef): string {
	return origin.kind === "thread" ? (origin.parentId ?? origin.conversationId) : origin.conversationId;
}

/**
 * Resolves where a reply is posted: inside its thread, or at the top level.
 *
 * A bare Slack `ts` reply target (`1790575366.547779`, the model dropping the
 * `channel:` prefix of a header id) names a message in the origin channel, so it
 * is read as one. A target that is still not a `channel:ts` pair carries no
 * routing intent at all: the reply goes to the top level of the origin channel,
 * the conversation it was written for, instead of being dropped whole.
 *
 * Throws a definitive `SlackApiError` when a real routing intent cannot be
 * honoured - a thread origin whose id is not a `channel:ts` pair, or a reply
 * target in another channel. Posting at the top level instead would silently
 * answer in a place the target explicitly did not name.
 */
export function replyThreadTs(message: Pick<ChatMessagePayload, "origin" | "replyToMessageId">): string | undefined {
	const channel = deliveryChannel(message.origin);
	if (message.origin.kind === "thread") {
		const root = parseSlackMessageId(message.origin.conversationId);
		if (!root || root.channel !== channel)
			throw new SlackApiError(0, "invalid_target", `Slack thread origin ${message.origin.conversationId} is malformed`);
		return root.ts;
	}
	if (message.replyToMessageId === undefined) return undefined;
	const target = parseSlackMessageId(
		SLACK_BARE_TS.test(message.replyToMessageId) ? `${channel}:${message.replyToMessageId}` : message.replyToMessageId,
	);
	if (!target) return undefined;
	if (target.channel !== channel)
		throw new SlackApiError(0, "invalid_target", "Slack reply target belongs to a foreign channel");
	return target.ts;
}

/**
 * Told of every message this adapter posts: what it posted, where, and for which origin.
 * Replies under a top-level post quote it, and reactions to any post follow its session.
 */
export interface SlackPostedMessages {
	remember(origin: OriginRef, channel: string, ts: string, text: string, threadTs: string | undefined): void;
	/**
	 * Told of a file upload's reserved Slack file id before it completes (the upload returns no
	 * message ts): the share's own message event is matched to this origin and delivery by that id later.
	 * The returned function withdraws it if the upload fails.
	 */
	expectFileShare?(fileId: string, origin: OriginRef, deliveryId?: string): () => void;
	/** The share event's platform message id if it landed before the upload returned, consumed. */
	fileShareMessage?(deliveryId: string): string | undefined;
	/** Marks the upload settled so a later share event can attach its platform message id. */
	settleFileShare?(deliveryId: string): void;
	/** Drops a share event remembered for an upload that failed. */
	forgetFileShare?(deliveryId: string): void;
	/** Retries durable late confirmations after a gateway (re)connect or restart. */
	flushPending?(): Promise<void>;
}

export async function settleSlackDelivery(
	gateway: Pick<GatewayClientLike, "request">,
	api: Pick<SlackWebApi, "postMessage" | "addReaction" | "removeReaction"> & Partial<Pick<SlackWebApi, "uploadFile">>,
	message: ChatMessagePayload,
	_log: Pick<Console, "error"> = console,
	status?: Pick<WorkingStatus, "clear" | "reassert">,
	mentions?: MentionDirectory,
	live?: LiveReplyTracker,
	posted?: SlackPostedMessages,
	voiceReplies?: SlackVoiceReplies,
): Promise<void> {
	if (message.origin.platform !== "slack" || !message.deliveryId) return;
	const replyWithVoice = (channel: string, threadTs: string | undefined): void => {
		void voiceReplies?.reply(api, message, channel, threadTs, (fileId) =>
			posted?.expectFileShare?.(fileId, message.origin),
		);
	};
	if (message.reaction) {
		try {
			await settleSlackReaction(gateway, api, message);
		} finally {
			await settleTurnPresence(message, status);
		}
		return;
	}
	if (message.file) {
		try {
			await settleSlackFile(gateway, api, message, posted);
		} finally {
			await settleTurnPresence(message, status);
		}
		return;
	}
	const deliveryId = message.deliveryId;
	let visibleTextPosted = false;
	try {
		const channel = deliveryChannel(message.origin);
		// Routing is decided before any write, so a bad target never half-posts.
		const threadTs = replyThreadTs(message);
		// Handle interactive panels (ask-user and approval)
		if (message.askUserPanel) {
			const blocks = askUserPanelBlocks(message);
			const fallback = askUserPanelFallback(message);
			const sent = await api.postMessage(channel, fallback || message.text, threadTs, "delivery", blocks);
			posted?.remember(message.origin, sent.channel || channel, sent.ts, fallback || message.text, threadTs);
			await gateway.request("delivery.confirm", {
				deliveryId,
				platformMessageId: slackMessageId(sent.channel || channel, sent.ts),
			});
			return;
		}
		if (message.approvalPanel) {
			const blocks = approvalPanelBlocks(message);
			const fallback = approvalPanelFallback(message);
			const sent = await api.postMessage(channel, fallback || message.text, threadTs, "delivery", blocks);
			posted?.remember(message.origin, sent.channel || channel, sent.ts, fallback || message.text, threadTs);
			await gateway.request("delivery.confirm", {
				deliveryId,
				platformMessageId: slackMessageId(sent.channel || channel, sent.ts),
			});
			return;
		}
		// Mentions are repaired before Markdown → mrkdwn: a `<@U…>` the model wrapped
		// in backticks, a bare `@U…`, or an `@handle` the directory knows, all become
		// a real ping instead of literal text. Unknown or ambiguous names are left alone.
		const repaired = mentions ? repairMentions(message.text, mentions) : message.text;
		const text = markdownToMrkdwn(message.duplicateWarning ? `[recovered - may be a duplicate] ${repaired}` : repaired);
		// Live replies (opt-in): the first mid-turn part of a turn posts the live
		// message and later parts are edited into it. `untracked` covers every
		// case the tracker does not own - a single-part turn, a sealed entry, a
		// refusal to edit - and falls through to the ordinary post below.
		if (live) {
			const outcome = await live.deliver({
				turnId: message.turnId,
				deliveryId,
				channel,
				...(threadTs === undefined ? {} : { threadTs }),
				text,
				final: message.final,
				// Every opening chunk is recorded as it lands, even if a later chunk fails.
				...(posted
					? {
							onPosted: (sent: LiveMessage) =>
								posted.remember(message.origin, sent.channel, sent.ts, sent.text, threadTs),
						}
					: {}),
			});
			if (outcome.kind !== "untracked") {
				// A fold changes what the live message says.
				if (outcome.kind === "folded" || outcome.kind === "replayed")
					posted?.remember(message.origin, outcome.message.channel, outcome.message.ts, outcome.message.text, threadTs);
				const platformMessageId = slackMessageId(outcome.message.channel, outcome.message.ts);
				const topLevelIds = outcome.message.topLevel?.length
					? [
							...new Set([
								...outcome.message.topLevel.map((chunk) => slackMessageId(chunk.channel, chunk.ts)),
								platformMessageId,
							]),
						]
					: [];
				await gateway.request("delivery.confirm", {
					deliveryId,
					platformMessageId,
					...(topLevelIds.length > 1 ? { platformMessageIds: topLevelIds } : {}),
					...(outcome.kind === "folded" || (outcome.kind === "replayed" && live.hasMultipleParts(message.turnId))
						? { contextText: outcome.message.text }
						: {}),
				});
				replyWithVoice(channel, threadTs);
				return;
			}
		}
		// Every chunk must stay in the same Slack thread, not just the first chunk.
		let firstChunkSent: { channel: string; ts: string } | undefined;
		const topLevelChunkIds: string[] = [];
		for (const chunk of chunkSlackMessage(text)) {
			const sent = await api.postMessage(channel, chunk, threadTs);
			if (!firstChunkSent) firstChunkSent = sent;
			if (threadTs === undefined) topLevelChunkIds.push(slackMessageId(sent.channel || channel, sent.ts));
			// Every chunk is recorded for reactions; only the first can be a thread root.
			posted?.remember(
				message.origin,
				sent.channel || channel,
				sent.ts,
				visibleTextPosted ? chunk : repaired,
				threadTs,
			);
			visibleTextPosted = true;
		}
		await gateway.request("delivery.confirm", {
			deliveryId,
			platformMessageId: firstChunkSent
				? slackMessageId(firstChunkSent.channel || channel, firstChunkSent.ts)
				: undefined,
			...(topLevelChunkIds.length > 1 ? { platformMessageIds: topLevelChunkIds } : {}),
		});
		// Voice rides AFTER the text, and only after the text landed and the
		// delivery is confirmed: the readable half is the guaranteed one, and a
		// slow synthesis must not delay ACKs for later queued deliveries. `reply`
		// never throws, and without a configured speech section it is absent.
		replyWithVoice(channel, threadTs);
	} catch (error) {
		await gateway.request("delivery.fail", {
			deliveryId,
			reason: errorText(error),
			ambiguous: visibleTextPosted || deliveryFailureIsAmbiguous(error),
		});
	} finally {
		await settleTurnPresence(message, status);
	}
}

/**
 * Only the turn's final reply ends its working status. Mid-turn speech and
 * reactions arrive with `final: false` while the persona is still streaming;
 * clearing on them left the thread looking idle for the rest of the turn.
 * A posted reply does clear Slack's native status line, so it is re-set.
 * Cosmetic cleanup must never turn a confirmed Slack delivery into a failure.
 */
async function settleTurnPresence(
	message: ChatMessagePayload,
	status: Pick<WorkingStatus, "clear" | "reassert"> | undefined,
): Promise<void> {
	if (!status) return;
	const conversationId = message.origin.conversationId;
	if (!message.final) {
		if (!message.reaction) await status.reassert(conversationId, message.turnId).catch(() => {});
		return;
	}
	await status.clear(conversationId, message.turnId).catch(() => {});
}

export async function settleSlackFile(
	gateway: Pick<GatewayClientLike, "request">,
	api: Partial<Pick<SlackWebApi, "uploadFile">>,
	message: ChatMessagePayload,
	posted?: SlackPostedMessages,
): Promise<void> {
	if (message.origin.platform !== "slack" || !message.deliveryId || !message.file) return;
	const deliveryId = message.deliveryId;
	let withdraw: (() => void) | undefined;
	try {
		if (!api.uploadFile) throw new SlackApiError(0, "unsupported", "this Slack client cannot upload files");
		const channel = deliveryChannel(message.origin);
		const threadTs = replyThreadTs(message);
		const bytes = await readOutboundFile(message.file);
		const initialComment = message.duplicateWarning ? `[recovered - may be a duplicate] ${message.text}` : undefined;
		// Registered when Slack reserves the file id, before completion: the share's message event
		// can beat the upload's HTTP response.
		const origin = message.origin;
		await api.uploadFile(channel, { name: message.file.name, bytes }, threadTs, initialComment, (fileId) => {
			withdraw = posted?.expectFileShare?.(fileId, origin, deliveryId);
		});
		withdraw = undefined;
		const platformMessageId = posted?.fileShareMessage?.(deliveryId);
		posted?.settleFileShare?.(deliveryId);
		await gateway.request("delivery.confirm", {
			deliveryId,
			...(platformMessageId ? { platformMessageId } : {}),
		});
	} catch (error) {
		withdraw?.();
		posted?.forgetFileShare?.(deliveryId);
		await gateway.request("delivery.fail", {
			deliveryId,
			reason: errorText(error),
			ambiguous: deliveryFailureIsAmbiguous(error),
		});
	}
}

async function readOutboundFile(file: FileRef): Promise<Uint8Array> {
	if (!Number.isSafeInteger(file.size) || file.size < 1 || file.size > OUTBOUND_FILE_MAX_BYTES)
		throw new SlackApiError(0, "file_changed", `${file.name} has an invalid checked size`);
	let handle: Awaited<ReturnType<typeof open>>;
	try {
		handle = await open(file.path, constants.O_RDONLY | constants.O_NOFOLLOW);
	} catch (error) {
		throw new SlackApiError(0, "file_unreadable", `cannot open ${file.name}: ${errorText(error)}`);
	}
	try {
		const descriptorPath =
			process.platform === "linux"
				? `/proc/self/fd/${handle.fd}`
				: process.platform === "darwin"
					? `/dev/fd/${handle.fd}`
					: undefined;
		if (!descriptorPath || (await realpath(descriptorPath)) !== file.path)
			throw new SlackApiError(0, "file_changed", `${file.name} changed after the gateway checked it`);
		const stat = await handle.stat();
		if (!stat.isFile() || stat.size !== file.size || stat.size > OUTBOUND_FILE_MAX_BYTES)
			throw new SlackApiError(0, "file_changed", `${file.name} changed after the gateway checked it`);
		const bytes = Buffer.allocUnsafe(file.size + 1);
		let length = 0;
		while (length < bytes.length) {
			const read = await handle.read(bytes, length, bytes.length - length, null);
			if (read.bytesRead === 0) break;
			length += read.bytesRead;
		}
		if (length !== file.size)
			throw new SlackApiError(0, "file_changed", `${file.name} changed while the adapter read it`);
		return bytes.subarray(0, length);
	} catch (error) {
		if (error instanceof SlackApiError) throw error;
		throw new SlackApiError(0, "file_unreadable", `cannot read ${file.name}: ${errorText(error)}`);
	} finally {
		await handle.close().catch(() => {});
	}
}

export async function settleSlackReaction(
	gateway: Pick<GatewayClientLike, "request">,
	api: Pick<SlackWebApi, "addReaction" | "removeReaction">,
	message: ChatMessagePayload,
): Promise<void> {
	if (message.origin.platform !== "slack" || !message.deliveryId || !message.reaction) return;
	const deliveryId = message.deliveryId;
	try {
		const target = parseSlackMessageId(message.reaction.targetMessageId);
		if (!target) throw new SlackApiError(0, "invalid_target", "Slack reaction target has a malformed message id");
		if (target.channel !== deliveryChannel(message.origin))
			throw new SlackApiError(0, "invalid_target", "Slack reaction target belongs to a foreign channel");
		const action = message.reaction.action ?? "add";
		if (action === "remove") {
			await api.removeReaction(target.channel, target.ts, slackReactionFor(message.reaction));
		} else {
			await api.addReaction(target.channel, target.ts, slackReactionFor(message.reaction));
		}
		await gateway.request("delivery.confirm", { deliveryId });
	} catch (error) {
		await gateway.request("delivery.fail", {
			deliveryId,
			reason: errorText(error),
			ambiguous: deliveryFailureIsAmbiguous(error),
		});
	}
}

// Delivery and terminal progress callbacks share one queue: sealing a live reply
// must not overtake a delivery that has not yet entered the tracker.
const settlementQueues = new WeakMap<GatewayClientLike, OrderedIngress>();
function settlementQueue(gateway: GatewayClientLike): OrderedIngress {
	let queue = settlementQueues.get(gateway);
	if (!queue) {
		queue = new OrderedIngress();
		settlementQueues.set(gateway, queue);
	}
	return queue;
}
function settlementKey(origin: OriginRef): string {
	return JSON.stringify([origin.platform, origin.kind, origin.conversationId, origin.parentId, origin.peerId]);
}

export function subscribeSlackDeliveries(
	gateway: GatewayClientLike,
	api: Pick<SlackWebApi, "postMessage" | "addReaction" | "removeReaction">,
	log: Pick<Console, "error"> = console,
	status?: Pick<WorkingStatus, "clear" | "reassert">,
	mentions?: MentionDirectory,
	live?: LiveReplyTracker,
	posted?: SlackPostedMessages,
	voiceReplies?: SlackVoiceReplies,
): () => void {
	const queue = settlementQueue(gateway);
	return gateway.onChatMessage((message) => {
		if (message.origin.platform !== "slack") return;
		queue.run(settlementKey(message.origin), async () => {
			await settleSlackDelivery(gateway, api, message, log, status, mentions, live, posted, voiceReplies).catch(
				(error) => log.error(`Slack delivery settlement request failed: ${errorText(error)}`),
			);
		});
	});
}

export function subscribeSlackProgress(
	gateway: GatewayClientLike,
	status?: Pick<WorkingStatus, "update" | "clear">,
	log: Pick<Console, "error"> = console,
	live?: Pick<LiveReplyTracker, "close">,
): () => void {
	if (!gateway.onChatProgress) return () => {};
	const queue = settlementQueue(gateway);
	return gateway.onChatProgress((progress) => {
		if (progress.origin.platform !== "slack") return;
		// Final arrives even when a turn delivers nothing; delivery-only cleanup leaves silent turns orphaned.
		// It is also the authoritative end-of-turn signal, so a live reply entry
		// closes here even when the turn ended without a terminal text delivery.
		const update = async () => {
			if (progress.final) await live?.close(progress.turnId);
			if (!status) return;
			await (progress.final
				? status.clear(progress.origin.conversationId, progress.turnId)
				: status.update(progress)
			).catch((error) =>
				log.error(`Slack working status ${progress.final ? "clear" : "update"} failed: ${errorText(error)}`),
			);
		};
		if (progress.final) queue.run(settlementKey(progress.origin), update);
		else void update();
	});
}

/** A single slow status probe must not tear down a healthy delivery subscription. */
export function monitorFailureDecision(
	strikes: number,
): { action: "retry"; strikes: number } | { action: "reconnect" } {
	return strikes + 1 >= 3 ? { action: "reconnect" } : { action: "retry", strikes: strikes + 1 };
}

export class ReconnectingGateway implements GatewayClientLike {
	#client: GatewayClientLike | undefined;
	#reconnecting = false;
	#attempt = 0;
	#deliveryOff: (() => void) | undefined;
	#handlers = new Set<(message: ChatMessagePayload) => void>();
	/** Ids the gateway has acknowledged (or reported as already known). */
	readonly #inbound = new LruSet();
	/**
	 * Sends in flight, keyed by message id. A recovery pass that meets a live send
	 * for the same id must wait for THAT outcome rather than assume it succeeded:
	 * calling it a duplicate and advancing the watermark past it would lose the
	 * message if the live send then fails before the gateway accepts it.
	 */
	readonly #pendingSends = new Map<string, Promise<RecoveredSend>>();
	/** Includes image preparation, which must not be repeated for the same inbound id. */
	readonly #pendingPrepared = new Map<string, Promise<RecoveredSend>>();
	readonly #editOutbox = new Map<string, PendingEdit>();
	readonly #settlements = new OrderedIngress();
	/** RPCs issued on each client; a retired client is not closed until they settle. */
	readonly #pendingRequests = new Map<GatewayClientLike, Set<Promise<unknown>>>();
	#editFlush: Promise<void> | undefined;
	#reconnectTimer: ReturnType<typeof setTimeout> | undefined;
	#monitorTimer: ReturnType<typeof setTimeout> | undefined;
	#connectionGeneration = 0;
	#stopped = false;

	/** Runs after every successful (re)connect: recovery re-walks the gap the outage left. */
	onConnected: (() => void) | undefined;
	/** Runs when the link is lost, so the outage length can gate the next recovery pass. */
	onDisconnected: (() => void) | undefined;

	constructor(
		readonly socketPath: string,
		readonly api: Pick<SlackWebApi, "postMessage" | "addReaction" | "removeReaction">,
		initialClient?: GatewayClientLike,
		readonly status?: WorkingStatus,
		readonly mentions?: MentionDirectory,
		private readonly monitorIntervals = { healthy: 30_000, degraded: 5_000 },
		private readonly reconnectDelayMs = 500,
		readonly live?: LiveReplyTracker,
		readonly posted?: SlackPostedMessages,
		readonly voiceReplies?: SlackVoiceReplies,
	) {
		if (initialClient) this.adoptClient(initialClient);
	}

	/** True while a gateway client is attached; recovery sends are pointless without one. */
	get connected(): boolean {
		return this.#client !== undefined;
	}

	adoptClient(client: GatewayClientLike): void {
		const previous = this.#client;
		++this.#connectionGeneration;
		clearTimeout(this.#reconnectTimer);
		clearTimeout(this.#monitorTimer);
		this.#reconnecting = false;
		this.#client = client;
		this.#attempt = 0;
		this.#deliveryOff?.();
		if (previous !== undefined && previous !== client) this.#retire(previous);
		// Old in-flight Slack writes still own their place across a gateway reconnect.
		settlementQueues.set(client, this.#settlements);
		const off = subscribeSlackDeliveries(
			client,
			this.api,
			console,
			this.status,
			this.mentions,
			this.live,
			this.posted,
			this.voiceReplies,
		);
		const progressOff =
			this.status || this.live ? subscribeSlackProgress(client, this.status, console, this.live) : undefined;
		const handlersOff = client.onChatMessage((message) => {
			for (const handler of this.#handlers) handler(message);
		});
		this.#deliveryOff = () => {
			off();
			handlersOff();
			progressOff?.();
		};
		this.monitor(client);
		// Queued edits first: a backfilled message must not overtake an edit the
		// user made before the link came back. Recovery starts once they drained.
		const generation = this.#connectionGeneration;
		void this.posted?.flushPending?.().catch(() => {});
		void this.#drainEdits().then(() => {
			if (this.#client === client && generation === this.#connectionGeneration) this.onConnected?.();
		});
	}

	/**
	 * Detach a superseded connection and close its transport only after its settlements and
	 * outstanding RPCs settle. A delivery posts to Slack and then confirms through the client
	 * it arrived on, and an acknowledged inbound reaction sends a direct engagement.reaction
	 * RPC outside the settlement queue; closing mid-flight would strand them.
	 */
	#retire(client: GatewayClientLike): void {
		void (async () => {
			await this.#settlements.barrier();
			for (;;) {
				const pending = this.#pendingRequests.get(client);
				if (!pending || pending.size === 0) break;
				await Promise.allSettled([...pending]);
			}
			await client.close?.();
		})().catch(() => {});
	}

	#request<T>(client: GatewayClientLike, verb: string, params?: unknown): Promise<T> {
		let request: Promise<T>;
		try {
			request = client.request<T>(verb, params);
		} catch (error) {
			request = Promise.reject(error);
		}
		let pending = this.#pendingRequests.get(client);
		if (!pending) {
			pending = new Set();
			this.#pendingRequests.set(client, pending);
		}
		pending.add(request);
		const clear = () => {
			const current = this.#pendingRequests.get(client);
			if (!current) return;
			current.delete(request);
			if (current.size === 0) this.#pendingRequests.delete(client);
		};
		void request.then(clear, clear);
		return request;
	}

	/**
	 * Flushes until the outbox is empty or the link is gone. A flush that was
	 * already running against the previous (dead) client returns as soon as it
	 * notices, so one round is not enough right after a reconnect.
	 */
	async #drainEdits(): Promise<void> {
		for (;;) {
			await this.#flushEdits();
			if (this.#editOutbox.size === 0 || !this.#client || this.#editFlush) return;
			if (this.#reconnecting) return;
			// Something was queued or a stale flush just ended: go again.
			const before = this.#editOutbox.size;
			await this.#flushEdits();
			if (this.#editOutbox.size >= before) return;
		}
	}

	async connect(): Promise<void> {
		await this.#connect(false);
	}

	async connectInitial(): Promise<void> {
		await this.#connect(true);
	}

	async #connect(initial: boolean): Promise<void> {
		if (this.#stopped) return;
		const generation = ++this.#connectionGeneration;
		try {
			const options = {
				clientName: "adapter-slack",
				adapterPlatform: "slack",
				requiredCapabilities: ["chat.images"],
				onRetry: (attempt: number, delayMs: number, error: unknown) =>
					console.warn(
						`gateway_socket_waiting client=adapter-slack path=${this.socketPath} attempt=${attempt} retry_in_ms=${delayMs} detail=${errorText(error)}`,
					),
			};
			const client = initial
				? await GajaewayClient.connectSocketWithBackoff(this.socketPath, options)
				: await GajaewayClient.connectSocket(this.socketPath, options);
			if (generation !== this.#connectionGeneration || this.#stopped) {
				await client.close();
				return;
			}
			this.adoptClient(client);
			console.log("Slack adapter connected to gateway.");
		} catch {
			if (generation === this.#connectionGeneration && !this.#stopped) this.scheduleReconnect();
		}
	}

	async wouldEngage(origin: OriginRef, engagement: EngagementContext): Promise<boolean> {
		// A failed optional probe must not disconnect the client before chat.send.
		try {
			const client = this.#client;
			const decision = await (client
				? this.#request<{ engaged: boolean }>(client, "chat.preflight", { origin, engagement })
				: undefined);
			return decision?.engaged === true;
		} catch {
			return false;
		}
	}

	async request<T = unknown>(verb: string, params?: unknown): Promise<T> {
		const client = this.#client;
		if (!client) throw new Error("Slack gateway is not connected");
		try {
			return await this.#request<T>(client, verb, params);
		} catch (error) {
			if (this.#client === client) this.scheduleReconnect();
			throw error;
		}
	}

	onChatMessage(handler: (message: ChatMessagePayload) => void): () => void {
		this.#handlers.add(handler);
		return () => {
			this.#handlers.delete(handler);
		};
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
		send: () => Promise<RecoveredSend>,
		retryFailedPreparation = false,
	): Promise<RecoveredSend> {
		const pending = this.#pendingPrepared.get(messageId) ?? this.#pendingSends.get(messageId);
		if (pending) {
			try {
				const shared = await pending;
				return shared.verdict === "unavailable" ? shared : { verdict: "duplicate" };
			} catch (error) {
				if (!retryFailedPreparation) throw error;
				if (this.#pendingPrepared.get(messageId) === pending) this.#pendingPrepared.delete(messageId);
				return this.requestPrepared(messageId, send);
			}
		}
		if (this.#inbound.has(messageId)) return { verdict: "duplicate" };
		const attempt = send();
		this.#pendingPrepared.set(messageId, attempt);
		try {
			return await attempt;
		} finally {
			if (this.#pendingPrepared.get(messageId) === attempt) this.#pendingPrepared.delete(messageId);
		}
	}

	async requestInbound(
		messageId: string,
		origin: OriginRef,
		text: string,
		engagement: EngagementContext,
		receivedAt?: string,
		images?: readonly PromptImage[],
		/** The message was spoken, so the reply is owed in both modalities. */
		voice?: boolean,
	): Promise<{ engaged?: boolean; turnId?: string | null } | undefined> {
		const sent = await this.requestRecovered(messageId, origin, text, engagement, receivedAt, images, voice);
		return sent.verdict === "acked" ? sent.result : undefined;
	}

	/**
	 * The recovery-facing send: same LRU dedupe, same chat.send verb, but the
	 * outcome is classified so a watermark can only advance past a message the
	 * gateway actually acknowledged (or one it already knew). An `unavailable`
	 * verdict leaves the id out of the LRU so the next pass retries it.
	 */
	async requestRecovered(
		messageId: string,
		origin: OriginRef,
		text: string,
		engagement: EngagementContext,
		receivedAt?: string,
		images?: readonly PromptImage[],
		voice?: boolean,
	): Promise<RecoveredSend> {
		const pending = this.#pendingSends.get(messageId);
		// Joining an in-flight send shares its verdict; a second caller never claims
		// its own "acked" for a send it did not make.
		if (pending) {
			const shared = await pending;
			// A failed send is returned as-is so the joiner can classify it; only a
			// successful send becomes "duplicate" for the second caller.
			return shared.verdict === "unavailable" ? shared : { verdict: "duplicate" };
		}
		if (this.#inbound.has(messageId)) return { verdict: "duplicate" };
		const attempt = (async (): Promise<RecoveredSend> => {
			try {
				const result = await this.request<{ engaged?: boolean; turnId?: string | null } | undefined>("chat.send", {
					origin,
					text,
					messageId,
					engagement,
					...(receivedAt ? { receivedAt } : {}),
					...(images && images.length > 0 ? { images } : {}),
					...(voice ? { voice: true } : {}),
				});
				this.#inbound.addIfAbsent(messageId);
				// The gateway already decided engagement - including un-mentioned thread
				// follow-ups - so every accepted turn shows presence. Gating on the mention
				// here left thread replies silent until the answer landed (live, 2026-09-17).
				if (result?.engaged && result.turnId) this.status?.arm(origin, messageId, result.turnId);
				return { verdict: "acked", ...(result ? { result } : {}) };
			} catch (error) {
				console.error(`Slack chat.send failed: ${errorText(error)}`);
				if (!this.#client) this.scheduleReconnect();
				return { verdict: "unavailable", failure: error };
			}
		})();
		this.#pendingSends.set(messageId, attempt);
		try {
			return await attempt;
		} finally {
			if (this.#pendingSends.get(messageId) === attempt) this.#pendingSends.delete(messageId);
		}
	}

	sendInbound(
		messageId: string,
		origin: OriginRef,
		text: string,
		engagement: EngagementContext,
		receivedAt?: string,
		images?: readonly PromptImage[],
	): void {
		void this.requestInbound(messageId, origin, text, engagement, receivedAt, images);
	}

	/** Edits bypass inbound dedupe; the gateway owns idempotency by message + content. */
	sendEdit(
		messageId: string,
		origin: OriginRef,
		text: string,
		engagement: EngagementContext,
		receivedAt?: string,
	): void {
		this.#editOutbox.set(messageId, { messageId, origin, text, engagement, ...(receivedAt ? { receivedAt } : {}) });
		if (this.#editOutbox.size > 256) {
			const oldest = this.#editOutbox.keys().next().value as string;
			this.#editOutbox.delete(oldest);
			console.error(`Slack edit outbox full; dropped the oldest queued edit (message ${oldest}).`);
		}
		void this.#flushEdits();
	}
	get pendingEdits(): readonly PendingEdit[] {
		return [...this.#editOutbox.values()];
	}

	async #flushEdits(): Promise<void> {
		if (this.#editFlush) return this.#editFlush;
		// Defer the drain so synchronous exit cannot leave a completed promise latched.
		this.#editFlush = Promise.resolve()
			.then(async () => {
				for (;;) {
					const edit = this.#editOutbox.values().next().value as PendingEdit | undefined;
					if (!edit) return;
					const client = this.#client;
					if (!client) {
						this.scheduleReconnect();
						return;
					}
					try {
						const result = await this.#request<{ engaged?: boolean; turnId?: string | null } | undefined>(
							client,
							"chat.edit",
							edit,
						);
						if (result?.engaged && result.turnId) this.status?.arm(edit.origin, edit.messageId, result.turnId);
						// A superseding edit queued during the request must drain in this pass too.
						if (this.#editOutbox.get(edit.messageId) === edit) this.#editOutbox.delete(edit.messageId);
					} catch (error) {
						console.error(`Slack chat.edit failed; edit of ${edit.messageId} kept for replay: ${errorText(error)}`);
						if (this.#client === client) {
							this.scheduleReconnect();
							return;
						}
					}
				}
			})
			.finally(() => {
				this.#editFlush = undefined;
			});
		return this.#editFlush;
	}

	sendReaction(description: SlackReactionDescription): void {
		// Rejected engagement metadata is not a link failure; the monitor owns reconnects.
		const client = this.#client;
		if (client)
			void this.#request(client, "engagement.reaction", description).catch((error) =>
				console.error(`Slack engagement.reaction failed: ${errorText(error)}`),
			);
	}

	async sendPanelResponse(response: EngagementPanelResponseParams): Promise<void> {
		const client = this.#client;
		if (!client) throw new Error("Slack gateway is not connected");
		try {
			await this.#request(client, "engagement.panel_response", response);
		} catch (error) {
			if (error instanceof ProtocolError && (error.code === "unauthorized" || error.code === "invalid_params")) {
				console.warn(`Slack panel response rejected: ${error.code}`);
				return;
			}
			if (this.#client === client) this.scheduleReconnect();
			throw error;
		}
	}

	private monitor(client: GatewayClientLike, strikes = 0): void {
		this.#monitorTimer = setTimeout(
			() => {
				if (this.#client !== client || this.#stopped) return;
				void this.#request(client, "gateway.status").then(
					() => {
						if (this.#client === client && !this.#stopped) this.monitor(client);
					},
					() => {
						if (this.#client !== client || this.#stopped) return;
						const next = monitorFailureDecision(strikes);
						if (next.action === "reconnect") this.scheduleReconnect();
						else this.monitor(client, next.strikes);
					},
				);
			},
			strikes === 0 ? this.monitorIntervals.healthy : this.monitorIntervals.degraded,
		);
		this.#monitorTimer.unref?.();
	}

	private scheduleReconnect(): void {
		if (this.#reconnecting) return;
		this.#reconnecting = true;
		this.onDisconnected?.();
		const stale = this.#client;
		this.#client = undefined;
		this.#deliveryOff?.();
		this.#deliveryOff = undefined;
		clearTimeout(this.#monitorTimer);
		// Leave no zombie gateway connection behind, but never close one that is still settling a
		// delivery: it would still advertise this adapter's platform and could capture
		// requester-answer deliveries that only the live link can post.
		if (stale !== undefined) this.#retire(stale);
		const delay = Math.min(30_000, this.reconnectDelayMs * 2 ** Math.min(this.#attempt++, 6));
		const jitter = Math.floor(Math.random() * Math.max(1, delay / 4));
		console.log(`Slack adapter gateway reconnecting in ${delay + jitter}ms.`);
		this.#reconnectTimer = setTimeout(() => {
			this.#reconnecting = false;
			void this.connect();
		}, delay + jitter);
		this.#reconnectTimer.unref?.();
	}

	stop(): void {
		this.#stopped = true;
		clearTimeout(this.#monitorTimer);
		clearTimeout(this.#reconnectTimer);
	}
}

export async function startSlackAdapter(
	config: LoadedSlackAdapterConfig,
	ports: {
		api?: SlackWebApi;
		socketFactory?: SocketModeOptions["factory"];
		log?: Pick<Console, "log" | "error">;
		imageFetch?: ImageFetch;
		/** Speech-provider and Slack file transport for voice; tests never touch the network. */
		voiceFetch?: typeof fetch;
		/** Relay ticket exchange transport; defaults to global fetch. */
		relayFetch?: (input: string, init?: RequestInit) => Promise<Response>;
		/** Slack file transport for `inboundFiles`. */
		fileFetch?: typeof fetch;
		/** Where `inboundFiles` are saved; defaults to a directory under the adapter home. */
		inboundFilesDir?: string;
		recoveryCursorPath?: string;
		now?: () => number;
		connectGateway?: (gateway: ReconnectingGateway) => Promise<void>;
	} = {},
): Promise<{
	readonly socket: SlackSocketMode;
	readonly gateway: ReconnectingGateway;
	readonly identity: SlackIdentity;
	readonly directory: SlackDirectory;
	readonly ingress: OrderedIngress;
	readonly handleEvent: (event: Record<string, unknown>) => Promise<void>;
	readonly handleSlashCommand: (command: SlackSlashCommand) => Promise<void>;
	/** One bounded catch-up pass over configured channels and known DMs; true when it finished cleanly. */
	readonly recoverMissedMessages: () => Promise<boolean>;
	/** Schedule a recovery pass that also checks whether live event delivery has gone deaf (#710). */
	readonly checkInboundGap: () => void;
	/** Set while recovery keeps finding messages the connected socket never delivered (#710). */
	readonly eventsSuspect: () => EventsSuspect | undefined;
	/** Resets quarantine strike counts so the next pass probes unreadable channels again. */
	readonly reprobeQuarantined: () => Promise<void>;
	readonly recovery: RecoveryScheduler;
	/** Outage bookkeeping for the recovery gate; the socket and gateway handlers call these. */
	readonly links: {
		readonly disconnected: (link: "socket" | "gateway") => void;
		readonly reconnected: (link: "socket" | "gateway") => void;
	};
}> {
	const api = ports.api ?? new SlackWebApi(config.botToken, { limiter: new OutboundLimiter() });
	const log = ports.log ?? console;
	const auth = await api.authTest();
	const identity: SlackIdentity = {
		botUserId: auth.user_id,
		...(auth.bot_id ? { botId: auth.bot_id } : {}),
		...(auth.team ? { teamName: auth.team } : {}),
	};
	const directory = new SlackDirectory(api, 10_000);
	/**
	 * Every path that hands a human message to the gateway (live, edit, recovery, slash
	 * command) states the author's trust, so the gateway's guest policy cannot be skipped
	 * by a recovered or edited message. Members are stated explicitly: the gateway treats
	 * a missing trust field as unverified and, by default, fails closed on it.
	 */
	const withAuthorTrust = async <T extends EngagementContext>(
		engagement: T,
		userId: string | undefined,
	): Promise<T> => {
		if (userId === undefined) return engagement;
		return { ...engagement, trust: slackAuthorTrust(await directory.user(userId)) };
	};
	const status = new WorkingStatus(api, log);
	const live = config.liveReplies === true ? new LiveReplyTracker(api, log) : undefined;
	const voicePorts = {
		fetch: ports.voiceFetch ?? fetch,
		log: (line: string) => log.error(`Slack ${line}`),
	};
	const voiceReplies = config.voice?.speech ? new SlackVoiceReplies(config.voice.speech, voicePorts) : undefined;
	// Without a voice section audio keeps its pre-existing `[audio · …]` line.
	const bodyOptions = { voiceClips: config.voice !== undefined };
	// Preserve the first observed routing decision across successive mention edits, and
	// the session each message this adapter posted belongs to, so reactions follow it.
	// This cache is bounded like inbound identity memory; previous_message supplies
	// the original snapshot when the adapter did not observe the message live.
	const messageOrigins = new Map<string, OriginRef>();
	const rememberOrigin = (messageId: string, origin: OriginRef): OriginRef => {
		const original = messageOrigins.get(messageId) ?? origin;
		messageOrigins.delete(messageId);
		messageOrigins.set(messageId, original);
		if (messageOrigins.size > 10_000) messageOrigins.delete(messageOrigins.keys().next().value as string);
		return original;
	};
	const fileShares = new SlackFileShares();
	// Upload returns no ts. A share event can land before the upload answers or after the
	// delivery was confirmed; both orderings feed the same delivery id -> platform message id link.
	const fileShareEvents = new Map<string, string>();
	const pendingFileShareIds = new Map<string, string>();
	const settledFileDeliveries = new LruSet(10_000);
	const roots = new SlackRootTexts(api, (text) => normalizeSlackText(text, directory));
	let flushPendingFileShareConfirms: (() => Promise<void>) | undefined;
	const posted: SlackPostedMessages = {
		remember: (origin, channel, ts, text, threadTs) => {
			rememberOrigin(slackMessageId(channel, ts), origin);
			if (threadTs === undefined) roots.remember(channel, ts, text);
		},
		expectFileShare: (fileId, origin, deliveryId) => fileShares.expect(fileId, origin, deliveryId),
		fileShareMessage: (deliveryId) => {
			const messageId = fileShareEvents.get(deliveryId);
			fileShareEvents.delete(deliveryId);
			return messageId;
		},
		settleFileShare: (deliveryId) => void settledFileDeliveries.addIfAbsent(deliveryId),
		forgetFileShare: (deliveryId) => void fileShareEvents.delete(deliveryId),
		flushPending: () => flushPendingFileShareConfirms?.() ?? Promise.resolve(),
	};
	const gateway = new ReconnectingGateway(
		config.gatewaySocket ?? join(adapterHome(), "gateway.sock"),
		api,
		undefined,
		status,
		directory,
		{ healthy: 30_000, degraded: 5_000 },
		500,
		live,
		posted,
		voiceReplies,
	);
	const ingress = new OrderedIngress();
	const imageBudget = new ImagePreparationBudget();
	const prepareImages = (files: SlackFileCarrier["files"]) =>
		(files ?? []).some(isSlackNativeImage)
			? imageBudget.run(() => prepareSlackImages(files, config.botToken, ports.imageFetch))
			: prepareSlackImages(files, config.botToken, ports.imageFetch);
	const inboundFiles =
		config.inboundFiles === true
			? new SlackInboundFiles({
					directory: ports.inboundFilesDir ?? slackInboundFilesDir(adapterHome()),
					botToken: config.botToken,
					...(ports.fileFetch ? { fetch: ports.fileFetch } : {}),
					log: (line) => log.error(line),
				})
			: undefined;
	if (inboundFiles) {
		void inboundFiles.sweep();
		// Retention must also hold for an adapter that receives no further files.
		setInterval(() => void inboundFiles.sweep(), INBOUND_FILE_SWEEP_INTERVAL_MS).unref();
	}
	type SavedInboundFiles = { readonly lines: readonly string[]; readonly newlySavedIds: readonly string[] };
	const noSavedFiles: SavedInboundFiles = { lines: [], newlySavedIds: [] };
	/** Lines naming the saved files, or none when the gateway would not answer this message anyway. */
	const saveInboundFiles = async (
		message: SlackInboundMessage,
		origin: OriginRef,
		engagement: EngagementContext,
		retryBudget: boolean,
	): Promise<SavedInboundFiles> => {
		if (!inboundFiles || !SlackInboundFiles.wants(message.files)) return noSavedFiles;
		if (!(await gateway.wouldEngage(origin, engagement))) return noSavedFiles;
		const saved = await inboundFiles.saveDetailed(message.files, { retryBudget });
		return { lines: saved.lines, newlySavedIds: saved.savedIds };
	};
	/** A declined authoritative send must not leave files this message newly wrote. */
	const discardDeclinedSaved = async (result: RecoveredSend, saved: SavedInboundFiles): Promise<void> => {
		if (result.verdict !== "acked" || result.result?.engaged === true || saved.newlySavedIds.length === 0) return;
		await inboundFiles?.discardSaved(saved.newlySavedIds);
	};
	const prepareVoiceInbound = async (
		message: SlackInboundMessage,
		rendered: string,
		command: string | undefined,
		origin: OriginRef,
		engagement: EngagementContext,
	): Promise<{ readonly text: string; readonly voice: boolean }> => {
		const clip = command === undefined && config.voice ? firstSlackVoiceClip(message.files) : undefined;
		if (!clip || !config.voice || !(await gateway.wouldEngage(origin, engagement)))
			return { text: rendered, voice: false };
		return {
			text: withTranscript(
				rendered,
				await transcribeSlackVoiceClip(clip, config.voice.transcription, config.botToken, voicePorts),
			),
			voice: true,
		};
	};
	const now = ports.now ?? Date.now;
	const cursorPath = ports.recoveryCursorPath ?? recoveryCursorPath();
	let cursors: RecoveryCursorState | undefined;
	// Single-flight load: two first-contact DMs arriving together must not each
	// load an empty store and then overwrite one another's registration.
	let cursorLoad: Promise<RecoveryCursorState | undefined> | undefined;
	// The persist chain keeps cursor writes ordered. `dirty` marks state that is in
	// memory but not yet on disk: a pass may not report completion while it is
	// set, otherwise a disk fault silently strands a watermark or a known DM.
	let cursorSaves: Promise<void> = Promise.resolve();
	let dirty = false;
	let cursorSaveInFlight = false;
	const ensureCursors = (): Promise<RecoveryCursorState | undefined> => {
		if (cursors) return Promise.resolve(cursors);
		cursorLoad ??= loadRecoveryCursors(cursorPath)
			.then((loaded) => {
				cursors = loaded;
				return loaded;
			})
			.catch((error: unknown) => {
				log.error(`Slack recovery refused: cursor store ${cursorPath} is unusable (${errorText(error)}).`);
				return undefined;
			})
			.finally(() => {
				cursorLoad = undefined;
			});
		return cursorLoad;
	};
	const persist = (next: RecoveryCursorState): void => {
		cursors = next;
		dirty = true;
		if (cursorSaveInFlight) return;
		cursorSaveInFlight = true;
		cursorSaves = cursorSaves
			.then(async () => {
				try {
					while (dirty) {
						const snapshot = cursors;
						if (!snapshot) {
							dirty = false;
							break;
						}
						await saveRecoveryCursors(cursorPath, snapshot);
						if (cursors === snapshot) dirty = false;
					}
				} finally {
					cursorSaveInFlight = false;
				}
			})
			.catch((error: unknown) => {
				cursorSaveInFlight = false;
				log.error(`Slack recovery cursor persist failed: ${errorText(error)}`);
			});
	};
	/** Applies a mutation to the CURRENT state after the load settled, never to a stale snapshot. */
	const mutate = async (change: (state: RecoveryCursorState) => RecoveryCursorState): Promise<void> => {
		const state = await ensureCursors();
		if (!state) return;
		const next = change(cursors ?? state);
		if (next !== (cursors ?? state)) persist(next);
	};
	const mutateAndPersist = async (change: (state: RecoveryCursorState) => RecoveryCursorState): Promise<void> => {
		await mutate(change);
		await cursorSaves;
	};
	let pendingConfirmFlush: Promise<void> | undefined;
	const flushPendingConfirms = (): Promise<void> => {
		if (pendingConfirmFlush) return pendingConfirmFlush;
		pendingConfirmFlush = (async () => {
			for (;;) {
				const state = await ensureCursors();
				if (!state || !gateway.connected) return;
				const pending = Object.entries(cursors?.pendingDeliveryConfirms ?? state.pendingDeliveryConfirms);
				if (pending.length === 0) return;
				let acknowledged = 0;
				for (const [deliveryId, platformMessageId] of pending) {
					try {
						await gateway.request("delivery.confirm", { deliveryId, platformMessageId });
					} catch (error) {
						log.error(`Slack file share confirm failed: ${errorText(error)}`);
						return;
					}
					await mutateAndPersist((current) => forgetPendingDeliveryConfirm(current, deliveryId, platformMessageId));
					const fileId = pendingFileShareIds.get(deliveryId);
					if (fileId) {
						pendingFileShareIds.delete(deliveryId);
						fileShares.ackShare(fileId);
					}
					acknowledged += 1;
				}
				if (acknowledged === 0) return;
			}
		})()
			.catch((error: unknown) => log.error(`Slack file share confirm flush failed: ${errorText(error)}`))
			.finally(() => {
				pendingConfirmFlush = undefined;
			});
		return pendingConfirmFlush;
	};
	flushPendingFileShareConfirms = flushPendingConfirms;
	// The bot's own file share is never admitted, and its upload returned no ts: Slack's message event
	// is the first sight of it. Its logical origin comes from the upload that posted it, never from
	// where it sits; an own share with no recorded upload stays unknown (channel fallback).
	const rememberOwnFileShare = (message: SlackInboundMessage): Promise<void> | undefined => {
		const own = message.user === identity.botUserId || (identity.botId && message.bot_id === identity.botId);
		if (!own || !message.files?.length || !message.channel || !message.ts) return;
		const messageId = slackMessageId(message.channel, message.ts);
		if (!parseSlackMessageId(messageId)) return;
		return (async () => {
			for (const file of message.files ?? []) {
				const claimed = file.id ? fileShares.peekShare(file.id) : undefined;
				if (!claimed) continue;
				rememberOrigin(messageId, claimed.origin);
				if (!claimed.deliveryId) {
					if (file.id) fileShares.ackShare(file.id);
					return;
				}
				const deliveryId = claimed.deliveryId;
				if (settledFileDeliveries.has(deliveryId)) {
					if (file.id) {
						pendingFileShareIds.set(deliveryId, file.id);
						if (pendingFileShareIds.size > 500)
							pendingFileShareIds.delete(pendingFileShareIds.keys().next().value as string);
					}
					await mutateAndPersist((state) => rememberPendingDeliveryConfirm(state, deliveryId, messageId));
					await flushPendingConfirms();
					const pending = (cursors ?? (await ensureCursors()))?.pendingDeliveryConfirms ?? {};
					if (pending[deliveryId] !== messageId && file.id) {
						pendingFileShareIds.delete(deliveryId);
						fileShares.ackShare(file.id);
					}
				} else {
					fileShareEvents.delete(deliveryId);
					fileShareEvents.set(deliveryId, messageId);
					if (fileShareEvents.size > 10_000) fileShareEvents.delete(fileShareEvents.keys().next().value as string);
					if (file.id) fileShares.ackShare(file.id);
				}
				return;
			}
		})();
	};
	const rememberDm = (message: SlackInboundMessage): Promise<void> => {
		if (!isSlackDmChannel(message.channel, message.channel_type)) return Promise.resolve();
		return mutate((state) => rememberKnownDm(state, message.channel, now()));
	};
	/** Physical threads the persona took part in stay recoverable after a missed event. */
	const rememberThread = (origin: OriginRef, message: SlackInboundMessage): Promise<void> => {
		if (origin.kind === "dm") return Promise.resolve();
		const threadId =
			message.thread_ts && message.thread_ts !== message.ts
				? slackMessageId(message.channel, message.thread_ts)
				: origin.kind === "thread"
					? origin.conversationId
					: undefined;
		if (!threadId) return Promise.resolve();
		return mutate((state) => rememberParticipatedThread(state, threadId, now()));
	};
	// Optional context only: answered from memory, so a cold root never delays this message.
	const withRootExcerpt = (engagement: EngagementContext): EngagementContext => {
		const replyTo = engagement.replyTo;
		if (replyTo?.fromSelf !== true || replyTo.excerpt !== undefined) return engagement;
		const excerpt = roots.excerpt(replyTo.messageId);
		return excerpt ? { ...engagement, replyTo: { ...replyTo, excerpt } } : engagement;
	};
	// A cold root is looked up only after the gateway engaged a reply under it, so a message
	// the gateway refuses never spends Slack quota.
	const warmRoot = (engagement: EngagementContext): void => {
		if (engagement.replyTo?.fromSelf === true && engagement.replyTo.excerpt === undefined)
			roots.warm(engagement.replyTo.messageId);
	};
	const prime = async (message: SlackInboundMessage): Promise<void> => {
		await Promise.all([
			...(message.user ? [directory.user(message.user)] : []),
			...(!isSlackDmChannel(message.channel, message.channel_type) ? [directory.conversation(message.channel)] : []),
			...mentionedUserIds(message.text ?? "")
				.slice(0, 10)
				.map((id) => directory.user(id)),
		]);
	};
	const deliverSlackReaction = (reaction: SlackReactionEvent, attempt = 0): void => {
		if (directory.isBot(reaction.user) !== undefined) {
			const description = describeSlackReaction(reaction, identity.botUserId, directory, (id) =>
				messageOrigins.get(id),
			);
			if (description) gateway.sendReaction(description);
			return;
		}
		if (attempt >= 4) {
			log.error(`Slack reaction from ${reaction.user} ignored: reactor identity lookup failed`);
			return;
		}
		void directory.user(reaction.user).then(async () => {
			if (directory.isBot(reaction.user) === undefined) {
				directory.forgetUser(reaction.user);
				if (attempt >= 4) {
					log.error(`Slack reaction from ${reaction.user} ignored: reactor identity lookup failed`);
					return;
				}
				await new Promise((resolve) => setTimeout(resolve, 50 * (attempt + 1)));
				deliverSlackReaction(reaction, attempt + 1);
				return;
			}
			deliverSlackReaction(reaction, attempt);
		});
	};
	const handleEvent = async (event: Record<string, unknown>): Promise<void> => {
		// A mention in a channel the bot has not joined yet arrives ONLY as app_mention
		// (Slack sends no message.channels event for it, even after the user accepts the
		// "add to channel" prompt). Both shapes share one path: the turn identity is
		// `channel:ts`, so whichever of message/app_mention lands second is dropped by
		// requestInbound's in-flight join + LRU (and the gateway inbox is idempotent on it).
		if (event.type === "message" || event.type === "app_mention") {
			const envelope = event as unknown as SlackInboundMessage;
			const message =
				envelope.subtype === "message_changed" && envelope.message
					? { ...envelope.message, channel: envelope.channel }
					: envelope;
			if (envelope.subtype !== "message_changed") {
				const fileShare = rememberOwnFileShare(message);
				if (fileShare) await fileShare;
			}
			const admitted = decideInbound(message, identity, directory, config.channels);
			if (!admitted) return;
			const messageId = slackMessageId(message.channel, message.ts);
			if (envelope.subtype === "message_changed") {
				if (hasNativeImageEdit(envelope)) {
					log.error("Slack image edit rejected; native image edits are unsupported.");
					return;
				}
			}
			const edit =
				envelope.subtype === "message_changed"
					? describeMessageEdit(
							envelope,
							identity,
							directory,
							config.channels,
							messageOrigins.get(messageId),
							bodyOptions,
						)
					: undefined;
			if (envelope.subtype === "message_changed" && !edit) return;
			const routedOrigin = rememberOrigin(messageId, edit?.origin ?? admitted.origin);
			ingress.run(routedOrigin.conversationId, async () => {
				await prime(message);
				// DMs cannot be enumerated from Slack's history API without a channel
				// id, so live traffic records the bounded set recovery will revisit.
				await rememberDm(message);
				if (envelope.subtype === "message_changed") {
					let editToSend = describeMessageEdit(
						envelope,
						identity,
						directory,
						config.channels,
						messageOrigins.get(messageId),
						bodyOptions,
					);
					if (editToSend) {
						editToSend = {
							...editToSend,
							engagement: await withAuthorTrust(editToSend.engagement, envelope.message?.user),
						};
						rememberOrigin(messageId, editToSend.origin);
						gateway.sendEdit(
							editToSend.messageId,
							editToSend.origin,
							editToSend.text,
							editToSend.engagement,
							editToSend.receivedAt,
						);
					}
					return;
				}
				const command = extractBotCommand(message, identity.botUserId);
				const rendered = command ?? renderInboundText(message, directory, bodyOptions);
				if (rendered === "") return;
				// A voice clip carries no text, so without a transcript the history
				// shows a url and nothing about what was said. It runs inside this
				// conversation's ingress chain, so a text sent right after a long clip
				// still reaches the gateway second.
				let engagement = withRootExcerpt(
					engagementForMessage(message, admitted.origin, identity, directory, config.channels),
				);
				engagement = await withAuthorTrust(engagement, message.user);
				const origin = routedOrigin;
				let voice = false;
				let prepared: Awaited<ReturnType<typeof prepareSlackImages>> | undefined;
				let sent: RecoveredSend;
				try {
					sent = await gateway.requestPrepared(
						messageId,
						async () => {
							const saved = await saveInboundFiles(message, origin, engagement, false);
							prepared = await prepareImages(message.files);
							const spoken = await prepareVoiceInbound(message, rendered, command, origin, engagement);
							voice = spoken.voice;
							const result = await gateway.requestRecovered(
								messageId,
								origin,
								[spoken.text, ...saved.lines].join("\n"),
								engagement,
								timestamp(message.ts),
								prepared.images,
								voice,
							);
							await discardDeclinedSaved(result, saved);
							return result;
						},
						true,
					);
				} catch {
					// Gateway authorization is authoritative and cannot be established locally. Do not
					// post into a channel whose authorization is unknown, or send text without the image.
					log.error("Slack image input preparation failed; chat.send was not dispatched.");
					return;
				}
				if (sent.verdict === "acked" && sent.result?.engaged) {
					if (voice && message.user && sent.result.turnId)
						voiceReplies?.rememberSpeaker(sent.result.turnId, message.user);
					warmRoot(engagement);
					await rememberThread(origin, message);
				}
			});
		} else if (event.type === "reaction_added" || event.type === "reaction_removed") {
			const reaction = event as unknown as SlackReactionEvent;
			// Our own reactions are never conversation input. Cached reactors are
			// classified immediately; an unclassified cache miss is withheld and
			// retried through the bounded directory cache rather than forwarded as a
			// confirmed human or dropped on the first transient users.info failure.
			if (reaction.user === identity.botUserId) return;
			deliverSlackReaction(reaction);
		} else if (event.type === "block_actions") {
			const blockAction = event as unknown as SlackBlockAction;
			const response = describePanelResponse(blockAction);
			if (response) await gateway.sendPanelResponse(response);
		}
	};
	const handleSlashCommand = async (command: SlackSlashCommand): Promise<void> => {
		try {
			if (!SLASH_COMMANDS.has(command.command)) {
				await api.respond(command.response_url, { response_type: "ephemeral", text: "unknown command" });
				return;
			}
			const origin = slackMessageOrigin({ channel: command.channel_id, user: command.user_id });
			// Slack splits a slash command into name and arguments; the gateway parses one
			// line. Dropping the argument silently turned `/model <id>` into a bare
			// `/model` read, so a rebind looked like it was accepted and changed nothing.
			const argument = (command.text ?? "").trim();
			const commandLine = argument ? `${command.command} ${argument}` : command.command;
			const sent = await gateway.requestRecovered(
				`slash-${command.trigger_id}`,
				origin,
				commandLine,
				await withAuthorTrust(
					{
						mentioned: true,
						group: origin.kind !== "dm",
						authorId: command.user_id,
						...(command.user_name ? { authorHandle: command.user_name } : {}),
					},
					command.user_id,
				),
			);
			// Honest ack: the gateway owns command authorization, not the adapter, and
			// "we could not ask" is a different answer from "it said no".
			await api.respond(command.response_url, {
				response_type: "ephemeral",
				text: slashCommandAck(command.command, sent),
			});
		} catch (error) {
			log.error(`Slack slash command failed: ${errorText(error)}`);
		}
	};
	/**
	 * Bounded catch-up for messages missed while the socket or the gateway link was
	 * down. Replays through the same decideInbound -> chat.send path as live events;
	 * the gateway dedupes durably on `channel:ts`, so overlap with live traffic is
	 * safe. The watermark moves only past messages the gateway acked or already knew.
	 */
	// Recovery is a burst of history reads per configured channel. A socket
	// blip that reconnects within seconds cannot have created a gap the gateway
	// does not already dedupe, so a pass is skipped when the previous clean pass
	// is recent and no outage longer than RECOVERY_OUTAGE_GATE_MS was observed.
	let lastCleanPassAt: number | undefined;
	// Socket and gateway links drop independently; each outage is timed on its own
	// so a long socket outage is not erased by a quick gateway reconnect.
	const disconnectedAt: { socket?: number; gateway?: number } = {};
	let longOutageSeen = false;
	// Assigned once the socket exists; recovery can run earlier, on the gateway connect.
	let liveSocket: SlackSocketMode | undefined;
	let eventsSuspect: EventsSuspect | undefined;
	const recoverMissedMessages = async (): Promise<boolean> => {
		if (!gateway.connected) return false;
		await flushPendingConfirms();
		const loaded = await ensureCursors();
		if (!loaded) return false;
		const nowMs = now();
		const current = (): RecoveryCursorState => cursors ?? loaded;
		await mutate((state) => pruneParticipatedThreads(pruneKnownDms(state, nowMs), nowMs));
		const channels = [...new Set([...Object.keys(config.channels ?? {}), ...Object.keys(current().knownDms)])];
		let completed = true;
		// Messages the gateway first heard of through history although the socket said
		// hello before they were posted and carried no envelope since: Slack is not
		// delivering events to this app (#710).
		let missedWhileConnected = 0;
		const connectedSince = liveSocket?.connectedSince;
		const lastEnvelopeAt = liveSocket?.lastEnvelopeAt ?? 0;
		const port = {
			history: (channel: string, options: { oldest: string; latest?: string; cursor?: string; limit: number }) =>
				api.conversationsHistory(channel, options),
			replies: (channel: string, threadTs: string, options: { oldest: string; cursor?: string; limit: number }) =>
				api.conversationsReplies(channel, threadTs, options),
		};
		const deliver = async (message: SlackInboundMessage, stale: boolean): Promise<RecoveryDelivery> => {
			const admitted = decideInbound(message, identity, directory, config.channels);
			if (!admitted) return "skip";
			await prime(message);
			const command = extractBotCommand(message, identity.botUserId);
			const text = command ?? renderInboundText(message, directory, bodyOptions);
			if (text === "") return "skip";
			// A clip this recent can still arrive live; prepare it identically so whichever
			// path claims the id first carries the transcript and voice flag. Older history
			// stays raw-only (the voice-message line without transcription).
			const mayStillArriveLive = !stale && nowMs - Number(message.ts) * 1000 < LIVE_DELIVERY_GRACE_MS;
			const messageId = slackMessageId(message.channel, message.ts);
			const origin = rememberOrigin(messageId, admitted.origin);
			const engagement = await withAuthorTrust(
				withRootExcerpt(engagementForMessage(message, admitted.origin, identity, directory, config.channels)),
				message.user,
			);
			const recordFailure = async (
				classification: ReturnType<typeof classifyRecoveryFailure>,
				reason: string,
			): Promise<RecoveryDelivery> => {
				let exhausted = false;
				await mutate((state) => {
					const recorded = recordAttempt(state, messageId, message.channel, classification, reason, nowMs);
					exhausted = recorded.exhausted;
					return recorded.state;
				});
				if (!exhausted) return "unavailable";
				log.error(`Slack recovery discarded ${messageId} after repeated ${classification} failures: ${reason}`);
				await mutate((state) =>
					recordDeadLetter(state, {
						messageId,
						conversationId: message.channel,
						classification,
						attempts: RECOVERY_MAX_ATTEMPTS,
						reason,
						at: new Date(nowMs).toISOString(),
					}),
				);
				return "discard";
			};
			let prepared: Awaited<ReturnType<typeof prepareSlackImages>> | undefined;
			let sent: RecoveredSend;
			let voice = false;
			// A stale backfill (old, and the bot already posted after it in that
			// conversation) is recorded so the persona's context is complete, but it
			// never opens a turn: answering it now would re-answer something the room
			// watched get answered hours ago (live, 2026-09-17).
			try {
				sent = await gateway.requestPrepared(messageId, async () => {
					const saved = stale ? noSavedFiles : await saveInboundFiles(message, origin, engagement, true);
					prepared = await prepareImages(message.files);
					let outbound = text;
					if (mayStillArriveLive) {
						const spoken = await prepareVoiceInbound(message, outbound, command, origin, engagement);
						outbound = spoken.text;
						voice = spoken.voice;
					}
					const result = await gateway.requestRecovered(
						messageId,
						origin,
						[outbound, ...saved.lines].join("\n"),
						stale ? { ...engagement, contextOnly: true } : engagement,
						timestamp(message.ts),
						prepared.images,
						voice,
					);
					await discardDeclinedSaved(result, saved);
					return result;
				});
			} catch (error) {
				log.error("Slack recovery image input preparation failed; chat.send was not dispatched.");
				if (
					error instanceof ImagePreparationBudgetError ||
					(error instanceof PromptImageDownloadError && error.retryable)
				)
					return "unavailable";
				return recordFailure("terminal-message", "Slack image input preparation failed.");
			}
			if (sent.verdict !== "unavailable") {
				const postedAt = Number(message.ts) * 1000;
				const isWithinGrace = nowMs - postedAt < LIVE_DELIVERY_GRACE_MS;
				if (
					sent.verdict === "acked" &&
					connectedSince !== undefined &&
					postedAt >= connectedSince &&
					postedAt > lastEnvelopeAt &&
					!isWithinGrace
				)
					missedWhileConnected++;
				// Keep the attempt record for messages within the grace period so we can re-evaluate
				// after the grace period expires. Only clear once the grace period has passed.
				if (!isWithinGrace) await mutate((state) => clearAttempt(state, messageId));
				if (sent.verdict === "acked" && sent.result?.engaged) {
					if (voice && message.user && sent.result.turnId)
						voiceReplies?.rememberSpeaker(sent.result.turnId, message.user);
					warmRoot(engagement);
					await rememberThread(origin, message);
				}
				return sent.verdict;
			}
			// Only a payload-specific refusal burns this message's budget; a link outage
			// says nothing about the message and leaves the cursor exactly where it is.
			const classification = classifyRecoveryFailure(sent.failure);
			const reason = errorText(sent.failure);
			return recordFailure(classification, reason);
		};
		for (const channel of channels) {
			if ((current().quarantined[channel]?.failures ?? 0) >= RECOVERY_UNREADABLE_QUARANTINE_ATTEMPTS) continue;
			const resume = current().continuation[channel];
			const outcome = await recoverConversation(port, channel, {
				cursor: current().recoveredThrough[channel],
				...(resume ? { latest: resume.olderThan } : {}),
				nowMs,
				botUserId: identity.botUserId,
				deliver,
			});
			if (outcome.failed) {
				completed = false;
				if (outcome.permanent) {
					// A channel the bot cannot read stops driving the retry loop after a few
					// strikes; the next socket/gateway connect resets the count and probes again.
					await mutate((state) => ({
						...state,
						quarantined: {
							...state.quarantined,
							[channel]: {
								reason: outcome.fetchError ?? "unreadable",
								failures: (state.quarantined[channel]?.failures ?? 0) + 1,
								since: state.quarantined[channel]?.since ?? new Date(nowMs).toISOString(),
							},
						},
					}));
					log.error(`Slack recovery cannot read ${channel}: ${outcome.fetchError ?? "unreadable"}`);
				} else log.error(`Slack recovery incomplete for ${channel}: ${outcome.fetchError ?? "gateway unavailable"}`);
				continue;
			}
			await mutate((state) => {
				const { [channel]: _cleared, ...quarantined } = state.quarantined;
				const { [channel]: _done, ...continuation } = state.continuation;
				if (outcome.truncated && outcome.continuation) {
					// The newest suffix of the gap is delivered; resume BELOW it next pass so
					// an oversized gap drains in bounded slices instead of refetching forever.
					// The watermark waits until the gap closes.
					return {
						...state,
						quarantined,
						continuation: {
							...continuation,
							[channel]: { olderThan: outcome.continuation.olderThan, through: outcome.continuation.through },
						},
					};
				}
				// Gap closed: the watermark becomes the newest ts of the whole gap, which is
				// the continuation's `through` when this was the last slice.
				const through = resume?.through ?? outcome.advancedTo;
				return {
					...state,
					quarantined,
					continuation,
					...(through ? { recoveredThrough: { ...state.recoveredThrough, [channel]: through } } : {}),
				};
			});
			if (outcome.truncated) completed = false;
			// A reply walk that hit its bound is drained per root on later passes,
			// whether or not the persona engaged in anything fetched so far: the
			// unread reply that mentions it may be exactly the one still unfetched.
			for (const threadTs of outcome.truncatedThreads ?? []) {
				completed = false;
				await mutate((state) => ({
					...state,
					pendingThreads: {
						...state.pendingThreads,
						[slackMessageId(channel, threadTs)]: { since: new Date(nowMs).toISOString() },
					},
				}));
			}
		}
		// Threads walked on their own bounded cursor: ones the persona took part in
		// (their parents may be below the channel watermark by now) and ones whose
		// reply walk was cut short above.
		const threadKeys = new Set([
			...Object.keys(current().participatedThreads),
			...Object.keys(current().pendingThreads),
		]);
		for (const threadKey of threadKeys) {
			const root = parseSlackMessageId(threadKey);
			if (!root) continue;
			if ((current().quarantined[root.channel]?.failures ?? 0) >= RECOVERY_UNREADABLE_QUARANTINE_ATTEMPTS) continue;
			// The root's cursor lives on whichever record knows it; an unengaged pending
			// root advances its own so repeated bounded walks drain toward the tail.
			const cursor = current().participatedThreads[threadKey]?.through ?? current().pendingThreads[threadKey]?.through;
			const outcome = await recoverThread(port, root.channel, root.ts, {
				cursor,
				nowMs,
				botUserId: identity.botUserId,
				deliver,
			});
			if (outcome.failed) {
				completed = false;
				if (outcome.permanent) {
					// The thread is gone or unreadable: forget it rather than strike the channel.
					await mutate((state) => {
						const { [threadKey]: _gone, ...participatedThreads } = state.participatedThreads;
						const { [threadKey]: _pending, ...pendingThreads } = state.pendingThreads;
						return { ...state, participatedThreads, pendingThreads };
					});
				}
				continue;
			}
			await mutate((state) => {
				// Only `through` moves here, and only on an entry that still exists: a
				// live message may have refreshed lastSeenAt (or the prune may have
				// removed the entry) while this walk was in flight, and the captured
				// snapshot must neither clobber that nor resurrect the entry.
				const live = state.participatedThreads[threadKey];
				const participatedThreads =
					live && outcome.advancedTo
						? { ...state.participatedThreads, [threadKey]: { ...live, through: outcome.advancedTo } }
						: state.participatedThreads;
				const { [threadKey]: pending, ...pendingThreads } = state.pendingThreads;
				return {
					...state,
					participatedThreads,
					// A truncated walk keeps its pending entry, advanced to what it walked past.
					pendingThreads:
						outcome.truncated && pending
							? {
									...pendingThreads,
									[threadKey]: { ...pending, ...(outcome.advancedTo ? { through: outcome.advancedTo } : {}) },
								}
							: pendingThreads,
				};
			});
			if (outcome.truncated) completed = false;
		}
		await cursorSaves;
		if (missedWhileConnected > 0 && liveSocket?.connectedSince === connectedSince) {
			eventsSuspect = { since: eventsSuspect?.since ?? nowMs, missed: missedWhileConnected };
			log.error(
				`slack_events_possibly_disabled missed=${missedWhileConnected}: recovery found messages the connected socket never delivered; check that the Slack app's Event Subscriptions (Enable Events) are on. Restarting the socket.`,
			);
			liveSocket?.restart("Slack events possibly disabled");
		} else if (eventsSuspect && lastEnvelopeAt > eventsSuspect.since) {
			eventsSuspect = undefined;
		}
		// Progress that is not on disk is not progress: keep retrying until it is.
		const clean = completed && !dirty;
		if (clean) {
			lastCleanPassAt = now();
			longOutageSeen = false;
		}
		return clean;
	};
	const noteDisconnected = (link: "socket" | "gateway"): void => {
		disconnectedAt[link] ??= now();
	};
	const noteConnected = (link: "socket" | "gateway"): void => {
		const since = disconnectedAt[link];
		if (since !== undefined && now() - since >= RECOVERY_OUTAGE_GATE_MS) longOutageSeen = true;
		disconnectedAt[link] = undefined;
	};
	/**
	 * A fresh link is the moment to re-check channels that were unreadable: the
	 * operator may have fixed scopes or membership since. Their strike count is
	 * reset so the next pass actually probes them again.
	 */
	const reprobeQuarantined = (): Promise<void> =>
		mutate((state) => {
			if (Object.keys(state.quarantined).length === 0) return state;
			const quarantined = Object.fromEntries(
				Object.entries(state.quarantined).map(([channel, entry]) => [channel, { ...entry, failures: 0 }]),
			);
			return { ...state, quarantined };
		});
	// A reconnect requests a reprobe; the flag is consumed by the next scheduled
	// pass (so a coalesced trigger cannot skip it) and NOT re-armed by the
	// scheduler's own retries, otherwise strikes would reset on every retry and a
	// channel could never actually reach quarantine.
	let reprobeRequested = false;
	const recovery = new RecoveryScheduler(async () => {
		// A short blip after a recent clean pass is not worth a burst of history
		// reads - unless there are quarantined channels to re-probe, which is the
		// one thing only a reconnect can do for them. An explicit call to
		// recoverMissedMessages is never gated.
		const hasQuarantine = Object.keys(cursors?.quarantined ?? {}).length > 0;
		if (
			!longOutageSeen &&
			!(reprobeRequested && hasQuarantine) &&
			lastCleanPassAt !== undefined &&
			now() - lastCleanPassAt < RECOVERY_RECENT_PASS_MS
		)
			return true;
		if (reprobeRequested) {
			reprobeRequested = false;
			await reprobeQuarantined();
		}
		return recoverMissedMessages();
	});
	const reconnected = (link: "socket" | "gateway"): void => {
		noteConnected(link);
		reprobeRequested = true;
		recovery.trigger();
	};
	gateway.onConnected = () => reconnected("gateway");
	gateway.onDisconnected = () => noteDisconnected("gateway");
	await (ports.connectGateway ?? ((current) => current.connectInitial()))(gateway);
	const openSocketConnection = async (signal?: AbortSignal): Promise<{ readonly url: string }> => {
		if (config.relay) {
			const fetcher = ports.relayFetch ?? ((input: string, init?: RequestInit) => fetch(input, init));
			const response = await fetcher(`${config.relay.url}/v1/connections/open`, {
				method: "POST",
				headers: { authorization: `Bearer ${config.relay.token}` },
				signal,
			});
			const body = (await response.json().catch(() => ({}))) as { ok?: unknown; url?: unknown; error?: unknown };
			if (!response.ok || body.ok !== true || typeof body.url !== "string" || body.url.length === 0) {
				const reason = typeof body.error === "string" ? body.error : `http_${response.status}`;
				throw new Error(`Slack relay connection open failed: ${reason}`);
			}
			const parsedWs = new URL(body.url);
			const relayIsHttps = new URL(config.relay.url).protocol === "https:";
			if (relayIsHttps && parsedWs.protocol !== "wss:") {
				throw new Error("Slack relay connection open refused plaintext ws:// downgrade for an https:// relay.");
			}
			if (parsedWs.protocol !== "wss:" && parsedWs.protocol !== "ws:") {
				throw new Error(`Slack relay connection open returned invalid websocket protocol: ${parsedWs.protocol}`);
			}
			return { url: body.url };
		}
		if (!config.appToken) {
			throw new Error("Slack adapter requires either appToken or relay configuration.");
		}
		return api.connectionsOpen(config.appToken, signal);
	};
	const socket = new SlackSocketMode(
		openSocketConnection,
		{
			onEvent: handleEvent,
			onSlashCommand: handleSlashCommand,
			onConnected: () => {
				log.log("Slack adapter connected.");
				reconnected("socket");
			},
			onDisconnected: (reason) => {
				log.log(`Slack socket disconnected: ${reason}`);
				noteDisconnected("socket");
			},
		},
		{
			factory: ports.socketFactory,
			log,
			// One clock for socket and recovery: the events-disabled check compares them (#710).
			now,
			...(config.socketLivenessTimeoutMs === undefined ? {} : { livenessTimeoutMs: config.socketLivenessTimeoutMs }),
		},
	);
	liveSocket = socket;
	log.log("Slack adapter starting.");
	await socket.start();
	return {
		socket,
		gateway,
		identity,
		directory,
		ingress,
		handleEvent,
		handleSlashCommand,
		recoverMissedMessages,
		checkInboundGap: () => recovery.trigger(),
		eventsSuspect: () => eventsSuspect,
		reprobeQuarantined,
		recovery,
		links: { disconnected: noteDisconnected, reconnected },
	};
}

function timestamp(ts: string): string {
	return new Date(Number(ts) * 1000).toISOString();
}
function errorText(error: unknown): string {
	return error instanceof Error ? error.message : String(error);
}

export async function runSlackAdapterWithLease<T>(home: string, start: (lease: Lease) => Promise<T>): Promise<T> {
	let lease: Lease;
	try {
		lease = await acquireLease(home, "adapter-slack");
		console.info(`lease_acquired name=adapter-slack pid=${process.pid}`);
	} catch (error) {
		if (!(error instanceof LeaseHeldError)) console.error(`lease_failed name=adapter-slack detail=${errorText(error)}`);
		throw error;
	}
	try {
		return await start(lease);
	} finally {
		await lease.release();
	}
}

export const SLACK_USAGE = [
	"usage: gajaeway-slack [--help] [--version]",
	"",
	"Runs the Slack adapter in the foreground. Configuration is read from",
	"$GAJAEWAY_HOME/adapter-slack.json; one instance at a time per home.",
].join("\n");
export const USAGE_EXIT_CODE = 2;
/** Every command the gateway implements as a chat command; anything else is refused here. */
const SLASH_COMMANDS: ReadonlySet<string> = new Set(["/new", "/reset", "/stop", "/restart", "/model", "/monitor"]);
/** A clean recovery pass younger than this is not repeated for a short blip. */
export const RECOVERY_RECENT_PASS_MS = 60_000;
/** An outage at least this long always earns a fresh recovery pass. */
export const RECOVERY_OUTAGE_GATE_MS = 5_000;
/**
 * A connected adapter re-checks history this often, so a socket that stopped
 * receiving events is caught and replaced well inside Slack's 60-minute window
 * for auto-disabling an app's event delivery (#710).
 */
export const INBOUND_GAP_CHECK_INTERVAL_MS = 10 * 60_000;
/** A message younger than this may still be on its way over the socket. */
export const LIVE_DELIVERY_GRACE_MS = 2 * 60_000;

export interface EventsSuspect {
	/** When recovery first found live delivery missing. */
	readonly since: number;
	/** Messages the last detecting pass recovered. */
	readonly missed: number;
}

/** The `service_alive` detail: inbound health, not just process uptime (#710). */
export function slackHeartbeatDetails(
	socket: Pick<SlackSocketMode, "connected" | "lastEnvelopeAt" | "connections">,
	suspect: EventsSuspect | undefined,
	nowMs: number,
): string {
	const parts = [`socket=${socket.connected ? "connected" : "disconnected"}`, `connections=${socket.connections}`];
	const last = socket.lastEnvelopeAt;
	parts.push(`last_envelope_age=${last === undefined ? "never" : `${Math.round((nowMs - last) / 1000)}s`}`);
	if (suspect) parts.push(`events_possibly_disabled_since=${new Date(suspect.since).toISOString()}`);
	return parts.join(" ");
}

/**
 * What the invoking user is told. Wording follows what the gateway actually did:
 * `/restart` restarts the process and keeps sessions, so it never claims a reset;
 * a link that could not carry the command is reported as such, not as a denial.
 */
export function slashCommandAck(command: string, sent: Pick<RecoveredSend, "verdict" | "result">): string {
	if (sent.verdict === "unavailable") return "the gateway is unreachable right now; try again shortly";
	if (sent.verdict === "duplicate") return "already handled";
	if (!sent.result?.engaged) return "not authorized for session commands here";
	if (command === "/restart") return "🦞 restarting the gateway";
	// `/model` neither resets the session nor restarts anything: it reads or rebinds
	// the model for this conversation and the gateway answers with the selection.
	if (command === "/model") return "🦞 model command accepted";
	// The gateway posts whether anything was actually running.
	if (command === "/stop") return "🦞 stop command accepted";
	if (command === "/monitor") return "🦞 monitor command accepted";
	return "🦞 session reset";
}

/** Outcome of one gateway send, classified for recovery; `failure` carries the raw error for classification. */
export interface RecoveredSend {
	readonly verdict: RecoveryDelivery;
	readonly result?: { engaged?: boolean; turnId?: string | null };
	readonly failure?: unknown;
}

export type SlackArgv =
	| { readonly kind: "run" }
	| { readonly kind: "help" }
	| { readonly kind: "version" }
	| { readonly kind: "usage"; readonly message: string };

/** Resolve before taking a lease or opening either connection. */
export function parseSlackArgs(args: readonly string[]): SlackArgv {
	if (args.length === 0) return { kind: "run" };
	if (args.length === 1 && (args[0] === "--help" || args[0] === "-h")) return { kind: "help" };
	if (args.length === 1 && (args[0] === "--version" || args[0] === "-v")) return { kind: "version" };
	return { kind: "usage", message: `gajaeway-slack: unexpected argument ${args[0]}\n${SLACK_USAGE}` };
}

if (import.meta.main) {
	const argv = parseSlackArgs(process.argv.slice(2));
	if (argv.kind === "help") console.log(SLACK_USAGE);
	else if (argv.kind === "version") console.log(pkg.version);
	else if (argv.kind === "usage") {
		console.error(argv.message);
		process.exit(USAGE_EXIT_CODE);
	} else {
		let running: Awaited<ReturnType<typeof startSlackAdapter>> | undefined;
		const disposeLogging = installStructuredLogging({
			path: join(adapterHome(), "adapter-slack.log"),
			heartbeatDetails: () =>
				running ? slackHeartbeatDetails(running.socket, running.eventsSuspect(), Date.now()) : "",
		});
		void runSlackAdapterWithLease(adapterHome(), async (lease) => {
			const shutdown = (): void => {
				void lease.release().then(
					() => {
						disposeLogging();
						process.exit(0);
					},
					(error) => {
						console.error(`Slack adapter lease release failed: ${errorText(error)}`);
						disposeLogging();
						process.exit(1);
					},
				);
			};
			process.once("SIGINT", shutdown);
			process.once("SIGTERM", shutdown);
			running = await startSlackAdapter(await loadSlackAdapterConfig());
			const adapter = running;
			setInterval(() => {
				if (adapter.socket.connected) adapter.checkInboundGap();
			}, INBOUND_GAP_CHECK_INTERVAL_MS).unref();
			await new Promise<void>(() => {});
		}).catch((error) => {
			if (error instanceof LeaseHeldError) exitOnLeaseHeld(error);
			console.error(`Slack adapter startup failed: ${errorText(error)}`);
			disposeLogging();
			process.exitCode = 1;
		});
	}
}
