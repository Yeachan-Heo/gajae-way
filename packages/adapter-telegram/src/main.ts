import { constants } from "node:fs";
import { open, realpath } from "node:fs/promises";
import { acquireLease, exitOnLeaseHeld, installUpStopEndpoint, type Lease, LeaseHeldError } from "@gajae-gateway/home";

import {
	type ChatMessagePayload,
	type EngagementContext,
	type FileRef,
	type OriginRef,
	OUTBOUND_FILE_MAX_BYTES,
	originKey,
	type PromptImage,
	ProtocolError,
} from "@gajae-gateway/protocol";
import { GajaewayClient } from "@gajae-gateway/sdk";
import {
	describeInboundBody,
	prepareTelegramImage,
	pruneTelegramAttachments,
	type TelegramAttachmentCarrier,
	TelegramAttachmentRetryableError,
	type TelegramAttachmentSaver,
	TelegramAttachmentStore,
	type TelegramFileApi,
	telegramAttachment,
} from "./attachments";
import { adapterHome, type LoadedTelegramAdapterConfig, loadTelegramAdapterConfig } from "./config";
import {
	escapeHtml,
	markdownToTelegramHtml,
	splitTelegramHtml,
	TELEGRAM_MESSAGE_LIMIT,
	TELEGRAM_PARSE_MODE,
	telegramHtmlToPlainText,
} from "./format";
import { type TelegramMessageOriginShape, telegramMessageOrigin } from "./origin";
import { telegramReactionFor } from "./reactions";
import { resolveTelegramReplyContext, type TelegramReplyMessageShape } from "./reply";
import { TelegramAdapterState } from "./state";

/**
 * sendPhoto refuses photos over 10 MB (https://core.telegram.org/bots/api#sendphoto).
 * Decimal megabytes keep us under the limit whichever unit Telegram means;
 * anything larger goes out as a document, which Telegram accepts up to 50 MB.
 */
export const TELEGRAM_PHOTO_MAX_BYTES = 10_000_000;
/**
 * Deliveries settle one at a time per chat, so a Bot API request that never
 * answers would hold back every later reply to that chat. Each request is
 * abandoned after this long; the delivery then fails as ambiguous.
 */
export const TELEGRAM_REQUEST_TIMEOUT_MS = 30_000;
/** Uploads carry up to 50 MB, so they get longer than a JSON call. */
export const TELEGRAM_UPLOAD_TIMEOUT_MS = 120_000;
/** getUpdates long-polls for this long before answering with no updates. */
const TELEGRAM_POLL_SECONDS = 30;
const ATTACHMENT_PRUNE_INTERVAL_MS = 6 * 60 * 60 * 1000;

export interface GatewayClientLike {
	request<T = unknown>(verb: string, params?: unknown): Promise<T>;
	onChatMessage(handler: (message: ChatMessagePayload) => void): () => void;
	close?(): Promise<void>;
}

const TELEGRAM_BOT_ADDRESSED_CONTROL_COMMAND = /^\/(new|reset|restart|model|monitor)@([A-Za-z0-9_]+)(?=$|[ \t])/;

/**
 * Telegram group commands are addressed as `/command@bot_username`. Strip that
 * suffix when it addresses this bot so the gateway dispatches the command like
 * `/command`; ordinary messages and commands for other bots stay verbatim.
 */
export function normalizeTelegramControlCommand(text: string, botUsername: string): string {
	if (!botUsername) return text;
	const match = TELEGRAM_BOT_ADDRESSED_CONTROL_COMMAND.exec(text);
	if (!match || match[2]?.toLocaleLowerCase() !== botUsername.toLocaleLowerCase()) return text;
	return `/${match[1]}${text.slice(match[0].length)}`;
}

export interface TelegramMessage extends TelegramMessageOriginShape, TelegramAttachmentCarrier {
	readonly message_id: number;
	readonly text?: string;
	/** Media messages carry their text here instead of in `text`. */
	readonly caption?: string;
	readonly reply_to_message?: TelegramReplyMessageShape;
	/** Service message: forum topic was created. */
	readonly forum_topic_created?: {
		readonly name: string;
		readonly icon_color?: number;
		readonly icon_custom_emoji_id?: string;
	};
}

/** One entry of Telegram's `ReactionType` union; bots only ever set/read `type: "emoji"`. */
export interface TelegramReactionType {
	readonly type: string;
	readonly emoji?: string;
	readonly custom_emoji_id?: string;
}

/**
 * `MessageReactionUpdated`: a user changed their reactions on one message.
 *
 * OPERATOR NOTE (https://core.telegram.org/bots/api, fetched 2026-08-27): this
 * update is delivered ONLY if the bot is an administrator in the chat AND
 * "message_reaction" is explicitly listed in `allowed_updates`. It is not in the
 * default update set, and Telegram never sends it for reactions set by bots. If
 * inbound reactions never arrive, check bot admin rights first.
 */
export interface TelegramMessageReactionUpdated {
	readonly chat: TelegramMessageOriginShape["chat"];
	readonly message_id: number;
	readonly user?: {
		readonly id: number | string;
		readonly username?: string;
		readonly first_name?: string;
		readonly is_bot?: boolean;
	};
	readonly actor_chat?: { readonly id: number | string; readonly title?: string };
	readonly date: number;
	readonly old_reaction: readonly TelegramReactionType[];
	readonly new_reaction: readonly TelegramReactionType[];
}

/**
 * Telegram callback_query update when a user presses an inline button.
 * Only messages sent by the bot fire callback_query; Telegram itself filters by origin.
 */
export interface TelegramCallbackQuery {
	readonly id: string;
	readonly from: {
		readonly id: number | string;
		readonly username?: string;
		readonly first_name?: string;
		readonly is_bot?: boolean;
	};
	readonly chat_instance: string;
	/** Callback query fires on any message with inline keyboard buttons. */
	readonly message?: {
		readonly message_id: number;
		readonly date: number;
		readonly chat: TelegramMessageOriginShape["chat"];
		readonly is_topic_message?: boolean;
		readonly message_thread_id?: number;
	};
	/** Inline mode callbacks have only inline_message_id, which we cannot answer. */
	readonly inline_message_id?: string;
	/** Button data as configured; at most 64 bytes. */
	readonly data?: string;
}

export interface TelegramUpdate {
	readonly update_id: number;
	readonly message?: TelegramMessage;
	readonly message_reaction?: TelegramMessageReactionUpdated;
	readonly callback_query?: TelegramCallbackQuery;
}

export type FetchLike = (input: string | URL | Request, init?: RequestInit) => Promise<Response>;

export class TelegramApiError extends Error {
	constructor(
		readonly status: number,
		message: string,
		/** Telegram's flood-control `parameters.retry_after`, in seconds, when it sent one. */
		readonly retryAfterSeconds?: number,
	) {
		super(message);
		this.name = "TelegramApiError";
	}
}

/** One local file to upload; `name` is the file name Telegram shows. */
export interface TelegramUpload {
	readonly name: string;
	readonly bytes: Uint8Array;
}

/** Where a reply lands: the chat, and the forum topic inside it when there is one. */
export interface TelegramUploadTarget {
	readonly chatId: string;
	readonly messageThreadId?: number;
	readonly caption?: string;
}

export interface TelegramBotApiTimeouts {
	readonly requestMs: number;
	readonly uploadMs: number;
}

export class TelegramBotApi implements TelegramFileApi {
	constructor(
		readonly token: string,
		readonly fetcher: FetchLike = fetch,
		readonly timeouts: TelegramBotApiTimeouts = {
			requestMs: TELEGRAM_REQUEST_TIMEOUT_MS,
			uploadMs: TELEGRAM_UPLOAD_TIMEOUT_MS,
		},
	) {}

	/**
	 * The timeout covers the whole exchange, response body included, and is
	 * combined with any caller signal.
	 */
	async call<T>(
		method: string,
		parameters: Record<string, unknown> = {},
		signal?: AbortSignal,
		timeoutMs: number = this.timeouts.requestMs,
	): Promise<T> {
		const response = await this.#post(method, {
			method: "POST",
			headers: { "content-type": "application/json" },
			body: JSON.stringify(parameters),
			signal: withTimeout(timeoutMs, signal),
		});
		return this.#result<T>(method, response);
	}

	/** Posts one photo (JPEG/PNG/WebP, at most {@link TELEGRAM_PHOTO_MAX_BYTES}) into the chat or topic. */
	sendPhoto(target: TelegramUploadTarget, file: TelegramUpload): Promise<{ readonly message_id?: number }> {
		return this.#upload("sendPhoto", "photo", target, file);
	}

	/** Posts any file as a document into the chat or topic. */
	sendDocument(target: TelegramUploadTarget, file: TelegramUpload): Promise<{ readonly message_id?: number }> {
		return this.#upload("sendDocument", "document", target, file);
	}

	/**
	 * multipart/form-data upload: the bytes and their file name travel in one
	 * request, so nothing is left half-posted on failure.
	 */
	async #upload<T>(
		method: "sendPhoto" | "sendDocument",
		field: "photo" | "document",
		target: TelegramUploadTarget,
		file: TelegramUpload,
	): Promise<T> {
		const form = new FormData();
		form.append("chat_id", target.chatId);
		if (target.messageThreadId !== undefined) form.append("message_thread_id", String(target.messageThreadId));
		if (target.caption !== undefined) form.append("caption", target.caption);
		form.append(field, new Blob([file.bytes as Uint8Array<ArrayBuffer>]), file.name);
		const response = await this.#post(method, {
			method: "POST",
			body: form,
			signal: withTimeout(this.timeouts.uploadMs),
		});
		return this.#result<T>(method, response);
	}

	/**
	 * The request url embeds the bot token, and a transport error may echo it, so
	 * such errors are rethrown with the token removed. They stay plain Errors so
	 * the delivery is still treated as ambiguous (the request may have landed).
	 */
	async #post(method: string, init: RequestInit): Promise<Response> {
		try {
			return await this.fetcher(`https://api.telegram.org/bot${this.token}/${method}`, init);
		} catch (error) {
			throw new Error(`Telegram ${method} request failed: ${this.#redact(error)}`);
		}
	}

	#redact(error: unknown): string {
		const message = error instanceof Error ? error.message : String(error);
		return this.token ? message.replaceAll(this.token, "<redacted>") : message;
	}

	/**
	 * The request was dispatched before any of this runs, so only an answer that
	 * proves it was refused is a definitive TelegramApiError: a parsed Telegram
	 * rejection (`ok: false`), or a 4xx whose body is not a Telegram answer. A body
	 * that fails to arrive (reset, timeout), a 2xx that is not a well-formed
	 * success, or a 5xx proxy page means Telegram may already have posted, so
	 * those stay plain Errors and the delivery is reported ambiguous.
	 */
	async #result<T>(method: string, response: Response): Promise<T> {
		let text: string;
		try {
			text = await response.text();
		} catch (error) {
			throw new Error(`Telegram ${method} response failed: ${this.#redact(error)}`);
		}
		let body: unknown;
		try {
			body = JSON.parse(text);
		} catch {
			body = undefined;
		}
		if (isObject(body) && body.ok === false) {
			const description =
				typeof body.description === "string" ? this.#redact(body.description) : `Telegram ${method} failed`;
			const retryAfter = isObject(body.parameters) ? body.parameters.retry_after : undefined;
			throw new TelegramApiError(
				response.status,
				description,
				typeof retryAfter === "number" && Number.isFinite(retryAfter) && retryAfter >= 0 ? retryAfter : undefined,
			);
		}
		if (response.ok && isTelegramResult(body)) return body.result as T;
		const detail = `Telegram ${method} returned an invalid response (HTTP ${response.status})`;
		if (response.status >= 400 && response.status < 500) throw new TelegramApiError(response.status, detail);
		throw new Error(detail);
	}

	getUpdates(offset?: number): Promise<TelegramUpdate[]> {
		// `allowed_updates` REPLACES Telegram's default set, so "message" has to be
		// listed explicitly to keep the existing text path working while opting into
		// "message_reaction" (which is never in the default set).
		return this.call(
			"getUpdates",
			{
				timeout: TELEGRAM_POLL_SECONDS,
				allowed_updates: ["message", "message_reaction", "callback_query"],
				...(offset === undefined ? {} : { offset }),
			},
			undefined,
			// The long poll legitimately holds the request open for its whole window.
			TELEGRAM_POLL_SECONDS * 1_000 + this.timeouts.requestMs,
		);
	}

	sendMessage(
		chatId: string,
		text: string,
		messageThreadId?: number,
		parseMode?: typeof TELEGRAM_PARSE_MODE,
	): Promise<{ readonly message_id: number }> {
		return this.call("sendMessage", {
			chat_id: chatId,
			text,
			...(messageThreadId === undefined ? {} : { message_thread_id: messageThreadId }),
			...(parseMode === undefined ? {} : { parse_mode: parseMode }),
		});
	}

	setMessageReaction(chatId: string, messageId: string, emoji?: string): Promise<unknown> {
		// setMessageReaction sets the bot's chosen reactions on one message and returns
		// True; a single-element array is exactly one reaction, and bots may not use
		// paid reactions. An empty array removes all reactions.
		// https://core.telegram.org/bots/api (fetched 2026-08-27)
		return this.call("setMessageReaction", {
			chat_id: chatId,
			message_id: Number(messageId),
			reaction: emoji ? [{ type: "emoji", emoji }] : [],
		});
	}

	/** Answers a callback query to stop the client spinning. */
	answerCallbackQuery(callbackQueryId: string, text?: string): Promise<unknown> {
		return this.call("answerCallbackQuery", {
			callback_query_id: callbackQueryId,
			...(text ? { text } : {}),
		});
	}

	getFile(fileId: string, signal: AbortSignal): Promise<{ readonly file_path?: string; readonly file_size?: number }> {
		return this.call("getFile", { file_id: fileId }, signal);
	}

	/** The url embeds the bot token: callers must never log or forward it. */
	downloadFile(filePath: string, signal: AbortSignal): Promise<Response> {
		return this.fetcher(`https://api.telegram.org/file/bot${this.token}/${filePath}`, { signal });
	}
}

function withTimeout(timeoutMs: number, signal?: AbortSignal): AbortSignal {
	const timeout = AbortSignal.timeout(timeoutMs);
	return signal ? AbortSignal.any([signal, timeout]) : timeout;
}

const DUPLICATE_WARNING_PREFIX = `${escapeHtml("[recovered - may be a duplicate]")} `;

/**
 * Renders a persona reply the way GJC's Telegram notifier does: Markdown becomes
 * Telegram HTML, then the result is split without breaking a tag or entity (open
 * tags are closed and reopened across chunks). Every chunk leaves room for the
 * duplicate-warning prefix, so a resumed delivery can warn on whichever chunk
 * it resends first. A reply that renders to markup with no visible text (`>`,
 * `# `) is posted as its literal text instead of not at all.
 */
function telegramDeliveryChunks(text: string): string[] {
	const max = TELEGRAM_MESSAGE_LIMIT - DUPLICATE_WARNING_PREFIX.length;
	const html = markdownToTelegramHtml(text);
	const markupOnly = telegramHtmlToPlainText(html).trim() === "" && text.trim() !== "";
	// The literal fallback drops NUL just as the renderer does: it must never reach Telegram.
	return splitTelegramHtml(markupOnly ? escapeHtml(text.replaceAll("\u0000", "")) : html, max);
}

/** The Telegram HTML messages one delivery posts, in order. */
export function renderTelegramDelivery(text: string, duplicateWarning = false): string[] {
	const chunks = telegramDeliveryChunks(text);
	return duplicateWarning
		? chunks.map((chunk, index) => (index === 0 ? DUPLICATE_WARNING_PREFIX + chunk : chunk))
		: chunks;
}

/** Telegram's HTML parser rejects the chunk itself; resending it unformatted is safe. */
function isEntityParseError(error: unknown): boolean {
	return error instanceof TelegramApiError && error.status === 400 && /can't parse entities/i.test(error.message);
}

async function sendTelegramHtml(
	bot: Pick<TelegramBotApi, "sendMessage">,
	chatId: string,
	html: string,
	messageThreadId: number | undefined,
): Promise<number> {
	try {
		const result = await bot.sendMessage(chatId, html, messageThreadId, TELEGRAM_PARSE_MODE);
		return result.message_id;
	} catch (error) {
		if (!isEntityParseError(error)) throw error;
		const result = await bot.sendMessage(chatId, telegramHtmlToPlainText(html), messageThreadId);
		return result.message_id;
	}
}

export function deliveryFailureIsAmbiguous(error: unknown): boolean {
	// Telegram's HTTP Bot API errors are definitive non-delivery; thrown fetch/timeout errors are not.
	return !(error instanceof TelegramApiError);
}

/**
 * A partly delivered reply ends ambiguous so the ledger keeps it (and warns on a
 * replay after restart), but a retry whose next chunk Telegram refuses again
 * gets no further: the stall that reaches this count reports definitive
 * non-delivery, so the ledger's definitive-failure cap ends the delivery instead
 * of retrying it for the whole freshness window. A transport failure stays
 * ambiguous (the chunk may have landed) and is resent alone, under the
 * duplicate warning, until the freshness window ends.
 */
const TELEGRAM_PARTIAL_STALL_LIMIT = 5;
/**
 * Longest total flood-control wait one settlement honors; a longer `retry_after`
 * fails the attempt and leaves the wait to the ledger's retry backoff. A
 * settlement that outlasts the gateway's 60-second ack window is replayed onto
 * the same per-chat queue and finds its progress, so it resumes rather than
 * reposting.
 */
const TELEGRAM_RETRY_AFTER_BUDGET_MS = 30_000;
/** Bounds the in-memory progress kept for deliveries this process settled. */
const TELEGRAM_PROGRESS_LIMIT = 256;

interface TelegramChunkProgress {
	/**
	 * The chunks rendered on first sight; a resume never re-renders, so boundaries
	 * cannot shift. A fully posted delivery drops them (0 of 0 sent).
	 */
	readonly chunks: readonly string[];
	/** Chunks Telegram accepted, in order. `sent === chunks.length` means posted in full. */
	sent: number;
	/** The chunk at `sent` may have been posted (transport failure), so its resend carries the warning. */
	uncertain: boolean;
	/** Retries that got no further chunk accepted. */
	stalls: number;
	/** The first accepted chunk's reply target, retained across retries and lost confirms. */
	platformMessageId?: string;
}

/**
 * What this process already posted for each delivery, so a ledger retry resumes
 * at the first chunk Telegram has not accepted instead of reposting the reply
 * from its first chunk, and a delivery replayed after it was posted in full
 * (a lost confirm, an ack-timeout replay) is confirmed without reposting. The
 * gateway ledger never re-dispatches a confirmed delivery on its own, so a
 * completed entry is only ever hit by such a replay. Memory only: after an
 * adapter restart (or an eviction) the ledger replays the reply from its first
 * chunk under the duplicate warning, and a definitive refusal of such a replay
 * counts toward the ledger's definitive-failure cap.
 */
export class TelegramDeliveryProgress {
	readonly #entries = new Map<string, TelegramChunkProgress>();
	readonly #limit: number;

	constructor(limit = TELEGRAM_PROGRESS_LIMIT) {
		this.#limit = limit;
	}

	get(deliveryId: string): TelegramChunkProgress | undefined {
		return this.#entries.get(deliveryId);
	}

	remember(deliveryId: string, entry: TelegramChunkProgress): void {
		this.#entries.delete(deliveryId);
		this.#entries.set(deliveryId, entry);
		// Completed entries only absorb replays; unresolved ones hold a resume point,
		// so they are evicted last.
		for (const evictUnresolved of [false, true])
			for (const [id, oldest] of this.#entries) {
				if (this.#entries.size <= this.#limit) return;
				if (evictUnresolved || oldest.sent === oldest.chunks.length) this.#entries.delete(id);
			}
	}
}

export interface TelegramSettleOptions {
	/** Shared across settlements so retries resume; a fresh one remembers nothing. */
	readonly progress?: TelegramDeliveryProgress;
	readonly sleep?: (ms: number) => Promise<void>;
}

/**
 * A flood-control refusal posted nothing, so the chunk may be resent after its
 * wait. At least one second per wait, so a `retry_after: 0` answer cannot spin
 * inside the wait budget.
 */
function floodWaitMs(error: unknown): number | undefined {
	return error instanceof TelegramApiError && error.status === 429 && error.retryAfterSeconds !== undefined
		? Math.max(1, error.retryAfterSeconds) * 1_000
		: undefined;
}

export async function settleTelegramDelivery(
	gateway: Pick<GatewayClientLike, "request">,
	bot: Pick<TelegramBotApi, "sendMessage">,
	state: TelegramAdapterState,
	message: ChatMessagePayload,
	options: TelegramSettleOptions = {},
): Promise<void> {
	if (message.origin.platform !== "telegram" || !message.deliveryId) return;
	const deliveryId = message.deliveryId;
	const progress = options.progress ?? new TelegramDeliveryProgress();
	const sleep = options.sleep ?? Bun.sleep;
	const known = progress.get(deliveryId);
	if (known && known.sent === known.chunks.length) {
		await gateway.request("delivery.confirm", {
			deliveryId,
			...(known.platformMessageId === undefined ? {} : { platformMessageId: known.platformMessageId }),
		});
		return;
	}
	let chunks: readonly string[];
	try {
		chunks = known?.chunks ?? telegramDeliveryChunks(message.text);
	} catch (error) {
		// Nothing was sent, so a reply that cannot be rendered is definitively not
		// delivered; the ledger's definitive-failure cap ends it.
		await gateway.request("delivery.fail", {
			deliveryId,
			reason: `Telegram rendering failed: ${error instanceof Error ? error.message : String(error)}`,
			ambiguous: false,
		});
		return;
	}
	// A known entry already knows what Telegram accepted, so the gateway's
	// duplicate flag (raised for any ambiguous retry) does not apply to it.
	const entry: TelegramChunkProgress = known ?? {
		chunks,
		sent: 0,
		uncertain: message.duplicateWarning === true,
		stalls: 0,
	};
	const startedAt = entry.sent;
	let waitedMs = 0;
	const route = state.routeFor(message.origin);
	try {
		if (!route)
			throw new TelegramApiError(400, `No persisted Telegram reply route for ${message.origin.conversationId}`);
		while (entry.sent < entry.chunks.length) {
			const chunk = entry.chunks[entry.sent] ?? "";
			try {
				const messageId = await sendTelegramHtml(
					bot,
					route.chatId,
					entry.uncertain ? DUPLICATE_WARNING_PREFIX + chunk : chunk,
					route.messageThreadId,
				);
				entry.platformMessageId ??= `${route.chatId}:${messageId}`;
			} catch (error) {
				const waitMs = floodWaitMs(error);
				if (waitMs === undefined || waitedMs + waitMs > TELEGRAM_RETRY_AFTER_BUDGET_MS) throw error;
				waitedMs += waitMs;
				await sleep(waitMs);
				continue;
			}
			entry.sent++;
			entry.uncertain = false;
			progress.remember(deliveryId, entry);
		}
		// A fully posted reply only absorbs replays: keep a chunkless marker
		// (0 of 0 sent) instead of up to a megabyte of rendered text.
		if (entry.chunks.length > 0)
			progress.remember(deliveryId, {
				chunks: [],
				sent: 0,
				uncertain: false,
				stalls: 0,
				platformMessageId: entry.platformMessageId,
			});
		const platformMessageId = entry.platformMessageId;
		await gateway.request("delivery.confirm", {
			deliveryId,
			...(platformMessageId ? { platformMessageId } : {}),
		});
	} catch (error) {
		const transport = deliveryFailureIsAmbiguous(error);
		const posted = entry.sent === entry.chunks.length;
		if (!posted && entry.sent > 0) {
			// A definitive refusal only proves this attempt did not land; an earlier
			// uncertain send of the same chunk still may have, so its label stays.
			entry.uncertain ||= transport;
			// Only consecutive retries that get no further count: a chunk that
			// finally landed must not charge its stalls to the next one.
			entry.stalls = entry.sent === startedAt ? entry.stalls + 1 : 0;
		}
		// A redelivery this process holds no progress for (adapter restart, evicted
		// entry) has lost its resume point and just reposted the prefix, so a
		// definitive refusal is counted definitive: the ledger's attempt cap then
		// bounds such replays exactly as it bounded base's from-the-start resends.
		const resumable = known !== undefined || message.redelivered !== true;
		await gateway.request("delivery.fail", {
			deliveryId,
			reason: error instanceof Error ? error.message : String(error),
			ambiguous: transport || posted || (entry.sent > 0 && resumable && entry.stalls < TELEGRAM_PARTIAL_STALL_LIMIT),
		});
	}
}

/**
 * Settles a reaction delivery: react to the target message, post nothing, then
 * confirm or fail the SAME delivery ledger entry a text message would use.
 *
 * Every failure path — an emoji outside Telegram's 73-emoji reaction set, a chat
 * that rejects the reaction (reactions disabled/not permitted, a service message
 * that "can't be reacted to"), or a missing persisted reply route — reports
 * `delivery.fail` with `ambiguous: false`, never a text fallback and never a
 * silent no-op. See the IMPOSSIBLE-CASE POLICY comment in ./reactions.
 */
export async function settleTelegramReaction(
	gateway: Pick<GatewayClientLike, "request">,
	bot: Pick<TelegramBotApi, "setMessageReaction">,
	state: TelegramAdapterState,
	message: ChatMessagePayload,
): Promise<void> {
	if (message.origin.platform !== "telegram" || !message.deliveryId || !message.reaction) return;
	const deliveryId = message.deliveryId;
	const reaction = message.reaction;
	const action = reaction.action ?? "add";
	try {
		const route = state.routeFor(message.origin);
		if (!route)
			throw new TelegramApiError(400, `No persisted Telegram reply route for ${message.origin.conversationId}`);
		const target = telegramReactionMessageId(reaction.targetMessageId, route.chatId);
		if (typeof target !== "string") throw new TelegramApiError(400, target.invalid);
		if (action === "remove") {
			// Remove the reaction by passing no emoji
			await bot.setMessageReaction(route.chatId, target, undefined);
		} else {
			const mapped = telegramReactionFor(reaction);
			// TelegramApiError keeps `deliveryFailureIsAmbiguous` honest: an emoji Telegram
			// refuses is definitively not delivered, exactly like a rejected API call.
			if ("unsupported" in mapped) throw new TelegramApiError(400, mapped.unsupported);
			await bot.setMessageReaction(route.chatId, target, mapped.emoji);
		}
		await gateway.request("delivery.confirm", { deliveryId });
	} catch (error) {
		await gateway.request("delivery.fail", {
			deliveryId,
			reason: error instanceof Error ? error.message : String(error),
			ambiguous: deliveryFailureIsAmbiguous(error),
		});
	}
}

/**
 * Settles a file delivery (a persona `MEDIA:<path>` line the gateway checked):
 * upload the file into the same chat and forum topic the text reply goes to,
 * post nothing else, then confirm or fail the delivery's own ledger entry.
 *
 * Photos (see {@link telegramPhotoEligible}) go through sendPhoto so they render
 * inline; everything else, and any photo Telegram refuses as a photo, goes
 * through sendDocument. A refused photo posted nothing, so the document retry
 * cannot duplicate it. A transport failure is never retried here: the upload may
 * have landed, so it is reported ambiguous and the ledger decides.
 */
export async function settleTelegramFile(
	gateway: Pick<GatewayClientLike, "request">,
	bot: Partial<Pick<TelegramBotApi, "sendPhoto" | "sendDocument">>,
	state: TelegramAdapterState,
	message: ChatMessagePayload,
): Promise<void> {
	if (message.origin.platform !== "telegram" || !message.deliveryId || !message.file) return;
	const deliveryId = message.deliveryId;
	try {
		if (!bot.sendPhoto || !bot.sendDocument)
			throw new TelegramApiError(400, "this Telegram client cannot upload files");
		const route = state.routeFor(message.origin);
		if (!route)
			throw new TelegramApiError(400, `No persisted Telegram reply route for ${message.origin.conversationId}`);
		const bytes = await readOutboundFile(message.file);
		const upload: TelegramUpload = { name: message.file.name, bytes };
		const target: TelegramUploadTarget = {
			chatId: route.chatId,
			...(route.messageThreadId === undefined ? {} : { messageThreadId: route.messageThreadId }),
			...(message.duplicateWarning ? { caption: `[recovered - may be a duplicate] ${message.text}` } : {}),
		};
		let sent = false;
		if (telegramPhotoEligible(bytes)) {
			try {
				await bot.sendPhoto(target, upload);
				sent = true;
			} catch (error) {
				if (!telegramRefusedPhoto(error)) throw error;
			}
		}
		if (!sent) await bot.sendDocument(target, upload);
		await gateway.request("delivery.confirm", { deliveryId });
	} catch (error) {
		await gateway.request("delivery.fail", {
			deliveryId,
			reason: error instanceof Error ? error.message : String(error),
			ambiguous: deliveryFailureIsAmbiguous(error),
		});
	}
}

/**
 * True for bytes sendPhoto can show inline: a JPEG, PNG or WebP (decided by
 * magic bytes, not the file name, because Telegram decodes the content) within
 * the photo size limit. GIF is deliberately excluded: sendPhoto keeps only a
 * still frame, while a GIF sent with sendDocument is shown as an animation.
 */
export function telegramPhotoEligible(bytes: Uint8Array): boolean {
	if (bytes.byteLength > TELEGRAM_PHOTO_MAX_BYTES) return false;
	const startsWith = (offset: number, signature: readonly number[]) =>
		signature.every((byte, index) => bytes[offset + index] === byte);
	return (
		startsWith(0, [0xff, 0xd8, 0xff]) ||
		startsWith(0, [0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]) ||
		(startsWith(0, [0x52, 0x49, 0x46, 0x46]) && startsWith(8, [0x57, 0x45, 0x42, 0x50]))
	);
}

/**
 * A 400 whose description names a photo/image processing error
 * (`PHOTO_INVALID_DIMENSIONS`, `PHOTO_SAVE_FILE_INVALID`, `IMAGE_PROCESS_FAILED`, ...):
 * Telegram refused these bytes as a photo, not the chat or the request. Other
 * 400s (chat or topic not found, missing rights) would fail a document too.
 */
function telegramRefusedPhoto(error: unknown): boolean {
	return (
		error instanceof TelegramApiError &&
		error.status === 400 &&
		/\b(?:PHOTO_[A-Z_]+|IMAGE_PROCESS_FAILED)\b/.test(error.message)
	);
}

/**
 * Reads the checked file again at delivery time and refuses it if it is no
 * longer the file the gateway approved: the open must not follow a symlink, the
 * descriptor must still resolve to the checked path, and the size must match
 * exactly. O_NONBLOCK keeps the open of a path swapped for a FIFO from waiting
 * for a writer (which would block it forever and, with it, every later delivery
 * to that chat), so the FIFO is refused as not a regular file; it does not
 * change reads from a regular file. O_NOCTTY keeps a swapped-in terminal from
 * becoming the controlling tty before it is refused. Every refusal is a
 * definitive non-delivery (nothing was posted).
 */
async function readOutboundFile(file: FileRef): Promise<Uint8Array> {
	if (!Number.isSafeInteger(file.size) || file.size < 1 || file.size > OUTBOUND_FILE_MAX_BYTES)
		throw new TelegramApiError(400, `${file.name} has an invalid checked size`);
	let handle: Awaited<ReturnType<typeof open>>;
	try {
		handle = await open(
			file.path,
			constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK | constants.O_NOCTTY,
		);
	} catch (error) {
		throw new TelegramApiError(
			400,
			`cannot open ${file.name}: ${error instanceof Error ? error.message : String(error)}`,
		);
	}
	try {
		const descriptorPath =
			process.platform === "linux"
				? `/proc/self/fd/${handle.fd}`
				: process.platform === "darwin"
					? `/dev/fd/${handle.fd}`
					: undefined;
		if (!descriptorPath || (await realpath(descriptorPath)) !== file.path)
			throw new TelegramApiError(400, `${file.name} changed after the gateway checked it`);
		const stat = await handle.stat();
		if (!stat.isFile() || stat.size !== file.size || stat.size > OUTBOUND_FILE_MAX_BYTES)
			throw new TelegramApiError(400, `${file.name} changed after the gateway checked it`);
		const bytes = Buffer.allocUnsafe(file.size + 1);
		let length = 0;
		while (length < bytes.length) {
			const read = await handle.read(bytes, length, bytes.length - length, null);
			if (read.bytesRead === 0) break;
			length += read.bytesRead;
		}
		if (length !== file.size) throw new TelegramApiError(400, `${file.name} changed while the adapter read it`);
		return bytes.subarray(0, length);
	} catch (error) {
		if (error instanceof TelegramApiError) throw error;
		throw new TelegramApiError(
			400,
			`cannot read ${file.name}: ${error instanceof Error ? error.message : String(error)}`,
		);
	} finally {
		await handle.close().catch(() => {});
	}
}

/**
 * Settles each conversation's deliveries one at a time, in the order the gateway
 * sent them. One reply can fan out into a text delivery and several file
 * deliveries; settled concurrently, a small upload overtakes a large one and the
 * chat shows them out of order. Different conversations still settle in parallel,
 * and a failed settlement never blocks the deliveries queued behind it.
 */
export class TelegramDeliveryOrder {
	readonly #chains = new Map<string, Promise<void>>();

	constructor(private readonly log: Pick<Console, "error"> = console) {}

	run(key: string, task: () => Promise<void>): void {
		const previous = this.#chains.get(key) ?? Promise.resolve();
		const next = previous
			.then(task)
			.catch((error: unknown) =>
				this.log.error(
					`Telegram delivery settlement request failed: ${error instanceof Error ? error.message : String(error)}`,
				),
			);
		this.#chains.set(key, next);
		void next.then(() => {
			if (this.#chains.get(key) === next) this.#chains.delete(key);
		});
	}

	/** Resolves once every queued delivery, including ones queued while waiting, has settled. */
	async drain(): Promise<void> {
		while (this.#chains.size > 0) await Promise.all([...this.#chains.values()]);
	}
}

/**
 * The Telegram conversation a delivery lands in: its persisted chat and forum
 * topic, so origins that share a destination share one order. An origin without
 * a route fails settlement anyway; it is still ordered by its own key.
 */
export function telegramDeliveryKey(state: TelegramAdapterState, origin: OriginRef): string {
	const route = state.routeFor(origin);
	return route ? `route:${route.chatId}:${route.messageThreadId ?? ""}` : `origin:${originKey(origin)}`;
}

export function subscribeTelegramDeliveries(
	gateway: GatewayClientLike,
	bot: Pick<TelegramBotApi, "sendMessage" | "setMessageReaction"> &
		Partial<Pick<TelegramBotApi, "sendPhoto" | "sendDocument">>,
	state: TelegramAdapterState,
	order: TelegramDeliveryOrder = new TelegramDeliveryOrder(),
	progress: TelegramDeliveryProgress = new TelegramDeliveryProgress(),
): () => void {
	return gateway.onChatMessage((message) => {
		if (message.origin.platform !== "telegram" || !message.deliveryId) return;
		// A file delivery's text is only the "📎 name" fallback; it must never be
		// posted as a message when the upload itself is what was asked for.
		order.run(telegramDeliveryKey(state, message.origin), () =>
			message.reaction
				? settleTelegramReaction(gateway, bot, state, message)
				: message.file
					? settleTelegramFile(gateway, bot, state, message)
					: settleTelegramDelivery(gateway, bot, state, message, { progress }),
		);
	});
}

export class TelegramAdapter {
	constructor(
		readonly state: TelegramAdapterState,
		readonly botUsername: string,
		readonly botUserId: string,
		readonly config: Pick<LoadedTelegramAdapterConfig, "chats">,
		readonly attachments: TelegramAttachmentSaver,
	) {}

	async handleUpdate(
		gateway: Pick<GatewayClientLike, "request">,
		update: TelegramUpdate,
		bot?: Pick<TelegramBotApi, "answerCallbackQuery">,
	): Promise<boolean> {
		if (!Number.isSafeInteger(update.update_id)) throw new Error("Telegram update_id must be a safe integer");
		if (this.state.updateId !== undefined && update.update_id <= this.state.updateId) return false;
		// An inbound callback_query: a user pressed an inline button.
		// Answer every callback immediately by id, before routeability filtering,
		// so unsupported or rejected callbacks do not pin the client or update cursor.
		if (update.callback_query) {
			// Dismissing Telegram's spinner does not confirm gateway admission.
			if (bot) {
				try {
					await bot.answerCallbackQuery(update.callback_query.id);
				} catch {
					console.warn("Failed to acknowledge callback_query");
				}
			}
			const callback = describeTelegramCallback(update.callback_query, this.botUserId);
			if (!callback) return this.state.acceptUpdate(update.update_id);
			const chatId =
				callback.origin.kind === "dm"
					? callback.origin.conversationId
					: (callback.origin.parentId ?? callback.origin.conversationId);
			if (this.config.chats?.[chatId]?.engagement === "open") {
				try {
					await gateway.request("engagement.callback", callback);
				} catch (error) {
					const code = terminalRejection("engagement.callback", error);
					if (!code) throw error;
					return this.state.rejectUpdate(update.update_id, "engagement.callback", code);
				}
			}
			return this.state.acceptUpdate(update.update_id);
		}
		// An inbound reaction is engagement metadata, never a turn: it is reported via
		// engagement.reaction and must never reach chat.send.
		const reaction = describeTelegramReaction(update.message_reaction, this.botUserId);
		if (reaction) {
			try {
				await gateway.request("engagement.reaction", reaction);
			} catch (error) {
				if (!(error instanceof ProtocolError) || error.code !== "invalid_params") throw error;
				return this.state.rejectUpdate(update.update_id, "engagement.reaction");
			}
			return this.state.acceptUpdate(update.update_id);
		}
		const message = update.message;
		if (!message?.from) return this.state.acceptUpdate(update.update_id);
		// A photo or file has no `text`; forwarding text alone dropped it without a trace.
		const content = message.text ?? message.caption ?? "";
		const attachment = telegramAttachment(message);
		// A forum topic's creation service message is the topic root: its message id is the
		// topic's message_thread_id. Record it as context only, so the gateway can show it as
		// the thread root on the topic's first turn without answering the service message.
		if (message.forum_topic_created && content === "" && !attachment) {
			const origin = telegramMessageOrigin(message);
			await this.state.rememberOrigin(origin, origin.kind === "topic" ? message.message_thread_id : undefined);
			try {
				await gateway.request("chat.send", {
					origin,
					text: `Forum topic created: ${message.forum_topic_created.name}`,
					engagement: { ...engagementForMessage(message, origin, this.botUsername, this.botUserId), contextOnly: true },
					messageId: telegramInboundMessageId(message.chat.id, message.message_id),
				});
			} catch (error) {
				if (!(error instanceof ProtocolError) || error.code !== "invalid_params") throw error;
				return this.state.rejectUpdate(update.update_id, "chat.send");
			}
			return this.state.acceptUpdate(update.update_id);
		}
		if (content === "" && !attachment) return this.state.acceptUpdate(update.update_id);
		const origin = telegramMessageOrigin(message);
		await this.state.rememberOrigin(origin, origin.kind === "topic" ? message.message_thread_id : undefined);
		const baseEngagement = engagementForMessage(message, origin, this.botUsername, this.botUserId);
		const engagement =
			origin.kind !== "dm" && this.config.chats?.[origin.parentId ?? origin.conversationId]?.engagement === "open"
				? { ...baseEngagement, mentioned: true }
				: baseEngagement;
		let stored: Awaited<ReturnType<TelegramAttachmentSaver["save"]>> | undefined;
		let images: PromptImage[] | undefined;
		if (attachment?.kind === "image") {
			try {
				stored = await this.attachments.save(attachment, String(message.chat.id), message.message_id);
				if (!stored) throw new Error("image attachment was not saved");
				if (!("path" in stored) && stored.retryable) throw new TelegramAttachmentRetryableError();
				const prepared = await prepareTelegramImage(stored);
				if (prepared.images.length === 0) throw new Error("image preparation produced no images");
				images = prepared.images;
			} catch (error) {
				if (error instanceof TelegramAttachmentRetryableError) throw error;
				// Telegram has no local allowlist that proves a failure notice is authorized.
				// Do not dispatch a text-only turn or post into a chat the gateway may reject.
				console.error(
					`Telegram inbound image rejected message=${telegramInboundMessageId(message.chat.id, message.message_id)}.`,
				);
				return this.state.acceptUpdate(update.update_id);
			}
		} else if (attachment) {
			stored = await this.attachments.save(attachment, String(message.chat.id), message.message_id);
			if (!("path" in stored) && stored.retryable) throw new TelegramAttachmentRetryableError();
		}
		const commandText = normalizeTelegramControlCommand(content, this.botUsername);
		const body = describeInboundBody(commandText, attachment, stored, images !== undefined);
		try {
			await gateway.request("chat.send", {
				origin,
				text: body,
				engagement,
				messageId: telegramInboundMessageId(message.chat.id, message.message_id),
				...(images ? { images } : {}),
			});
		} catch (error) {
			if (!(error instanceof ProtocolError) || error.code !== "invalid_params") throw error;
			return this.state.rejectUpdate(update.update_id, "chat.send");
		}
		return this.state.acceptUpdate(update.update_id);
	}
}

/**
 * The gateway-wide id of a Telegram message. A Telegram message id is unique
 * only within its chat, while the gateway keys inbound rows, context entries and
 * reaction targets by one global id, so the id carries the chat (`<chat id>:<message
 * id>`, the same shape as Slack's `channel:ts`). Every id this adapter reports
 * (the message itself, the message it replies to, the message a user reacted to)
 * uses this shape, so the persona sees one id per message and can react to it.
 */
export function telegramInboundMessageId(chatId: number | string, messageId: number | string): string {
	return `${chatId}:${messageId}`;
}

/**
 * Resolves a gateway reaction target to a Telegram message id in `chatId`. Only an
 * id from telegramInboundMessageId for that same chat resolves: the gateway keys
 * its reaction budget (duplicates, per-message cap, add/remove pairing) by the
 * target string, so one Telegram message must have exactly one spelling, and a
 * bare id would be a second one. Anything else (a bare id, an id of another chat,
 * or a gateway-minted UUID from a row keyed before inbound ids carried the chat)
 * fails definitively without calling Telegram.
 */
export function telegramReactionMessageId(targetMessageId: string, chatId: string): string | { invalid: string } {
	// Canonical decimals only (no leading zero): `22:0555` would alias `22:555` at Telegram.
	const scoped = /^(-?\d+):([1-9]\d*)$/.exec(targetMessageId);
	const messageId = scoped?.[1] === chatId ? scoped[2] : undefined;
	if (messageId !== undefined && Number.isSafeInteger(Number(messageId))) return messageId;
	return {
		invalid: `Telegram cannot react to message ${targetMessageId}: it is not a <chat id>:<message id> in chat ${chatId}`,
	};
}

export interface TelegramReactionEvent {
	readonly origin: OriginRef;
	readonly targetMessageId: string;
	readonly emoji: string;
	readonly action: "add" | "remove";
	readonly engagement: EngagementContext;
}

/**
 * Telegram callback_query event: a user pressed an inline button on a message.
 * When forwarded to the gateway, it becomes engagement.callback — not a turn.
 */
export interface TelegramCallbackEvent {
	readonly sourceEventId: string;
	readonly origin: OriginRef;
	readonly targetMessageId: string;
	readonly data: string;
	readonly engagement: EngagementContext;
}

/**
 * Diffs `old_reaction` against `new_reaction` to describe what the reacting user
 * just did. An emoji that appeared is an "add", one that disappeared is a
 * "remove"; nothing changed (or a non-emoji custom/paid reaction) yields
 * undefined. One update that SWAPS a reaction contains both an add and a remove:
 * the addition is reported, because the emoji the user just chose is the current
 * signal and the retraction it replaced is not news. Reactions authored by our
 * own bot account are ignored so the persona never reacts to itself.
 */
export function describeTelegramReaction(
	update: TelegramMessageReactionUpdated | undefined,
	botUserId: string,
): TelegramReactionEvent | undefined {
	if (!update) return undefined;
	const actorId = String(update.user?.id ?? update.actor_chat?.id ?? "");
	if (!actorId || actorId === botUserId) return undefined;
	const before = new Set(emojiReactions(update.old_reaction));
	const after = emojiReactions(update.new_reaction);
	const added = after.find((emoji) => !before.has(emoji));
	for (const emoji of after) before.delete(emoji);
	const removed = [...before][0];
	const emoji = added ?? removed;
	if (!emoji) return undefined;
	const action = added ? ("add" as const) : ("remove" as const);
	// MessageReactionUpdated carries no message_thread_id, so a forum topic reaction
	// resolves to its parent chat origin — the finest grain Telegram gives us here.
	const origin = telegramMessageOrigin({ chat: update.chat, from: update.user ?? { id: actorId } });
	const authorName = update.user?.username ?? update.user?.first_name ?? update.actor_chat?.title;
	return {
		origin,
		targetMessageId: telegramInboundMessageId(update.chat.id, update.message_id),
		emoji,
		action,
		engagement: {
			mentioned: false,
			group: origin.kind !== "dm",
			authorId: actorId,
			authorIsBot: update.user?.is_bot === true,
			...(authorName ? { authorName } : {}),
			...(update.chat.title ? { channelLabel: update.chat.title } : {}),
		},
	};
}

function emojiReactions(reactions: readonly TelegramReactionType[]): string[] {
	return reactions.flatMap((reaction) => (reaction.type === "emoji" && reaction.emoji ? [reaction.emoji] : []));
}

/**
 * Describes a callback_query update: a user pressed an inline button on a message.
 * Callback queries on messages the bot did not send are silently ignored (Telegram's
 * own filter), and queries without data are discarded. Queries from the bot itself
 * are ignored. Only the message path reports the callback (inline_message_id queries
 * have no message, so they cannot be answered by adapters).
 */
export function describeTelegramCallback(
	update: TelegramCallbackQuery | undefined,
	botUserId: string,
): TelegramCallbackEvent | undefined {
	if (!update?.id || !update.data || !update.message) return undefined;
	const actorId = String(update.from?.id ?? "");
	if (!actorId || actorId === botUserId) return undefined;
	const chat = update.message.chat;
	const declaresTopic = update.message.is_topic_message === true;
	const hasThread = update.message.message_thread_id !== undefined;
	const inaccessible = !(update.message.date > 0);
	const isGroupChat = chat.type === "group" || chat.type === "supergroup";
	if (isGroupChat) {
		// Topic flags must agree whenever present. An inaccessible message carries no
		// trustworthy topic metadata, so a forum chat remains ambiguous and is rejected;
		// ordinary groups and non-forum supergroups route by chat/message_id alone.
		if (declaresTopic !== hasThread) return undefined;
		if (chat.is_forum === true && (inaccessible || (!declaresTopic && !hasThread))) return undefined;
	}
	let origin: OriginRef;
	try {
		origin = telegramMessageOrigin({
			chat,
			from: update.from,
			...(inaccessible
				? {}
				: {
						is_topic_message: update.message.is_topic_message,
						message_thread_id: update.message.message_thread_id,
					}),
		});
	} catch {
		return undefined;
	}
	const authorName = update.from?.username ?? update.from?.first_name;
	return {
		sourceEventId: update.id,
		origin,
		targetMessageId: telegramInboundMessageId(chat.id, update.message.message_id),
		data: update.data,
		engagement: {
			mentioned: false,
			group: origin.kind !== "dm",
			authorId: actorId,
			...(authorName ? { authorName } : {}),
			...(chat.title ? { channelLabel: chat.title } : {}),
		},
	};
}

export function engagementForMessage(
	message: TelegramMessage,
	origin: OriginRef,
	botUsername: string,
	botUserId: string,
): EngagementContext {
	const replyTo = resolveTelegramReplyContext(message.reply_to_message, botUserId);
	// A reply to our own message is the same "addressed to us" signal as an @mention,
	// so it keeps reading as one — derived from replyTo instead of a second identity check.
	const mentioned =
		(message.text ?? message.caption)?.toLocaleLowerCase().includes(`@${botUsername.toLocaleLowerCase()}`) === true ||
		replyTo?.fromSelf === true;
	const authorName = message.from?.username ?? message.from?.first_name;
	return {
		mentioned,
		group: origin.kind !== "dm",
		authorId: String(message.from?.id ?? ""),
		...(message.from?.is_bot ? { authorIsBot: true } : {}),
		...(authorName ? { authorName } : {}),
		...(message.chat.title ? { channelLabel: message.chat.title } : {}),
		// `reply_to_message` is always in the same chat, so its id is scoped like the message's own.
		...(replyTo
			? { replyTo: { ...replyTo, messageId: telegramInboundMessageId(message.chat.id, replyTo.messageId) } }
			: {}),
	};
}

export async function startTelegramAdapter(config: LoadedTelegramAdapterConfig): Promise<void> {
	const state = await TelegramAdapterState.load(adapterHome());
	const bot = new TelegramBotApi(config.token);
	const identity = await bot.call<{ id: number | string; username?: string }>("getMe");
	if (!identity.username) throw new Error("Telegram bot account has no username");
	const attachmentDirectory = `${adapterHome()}/attachments/telegram`;
	const pruneAttachments = () =>
		void pruneTelegramAttachments(attachmentDirectory).catch((error) =>
			console.error(`Telegram attachment prune failed: ${error instanceof Error ? error.message : String(error)}`),
		);
	pruneAttachments();
	setInterval(pruneAttachments, ATTACHMENT_PRUNE_INTERVAL_MS).unref();
	const adapter = new TelegramAdapter(
		state,
		identity.username,
		String(identity.id),
		config,
		new TelegramAttachmentStore(attachmentDirectory, bot),
	);
	const gateway = new ReconnectingGateway(config.gatewaySocket ?? defaultGatewaySocket(), bot, state);
	await gateway.connectInitial();

	for (;;) {
		try {
			for (const update of await bot.getUpdates(state.updateId === undefined ? undefined : state.updateId + 1))
				await adapter.handleUpdate(gateway, update, bot);
		} catch {
			await Bun.sleep(1_000);
		}
	}
}

function terminalRejection(verb: string, error: unknown): "invalid_params" | "unauthorized" | undefined {
	if (!(error instanceof ProtocolError)) return undefined;
	if (error.code === "invalid_params") return error.code;
	if (verb === "engagement.callback" && error.code === "unauthorized") return error.code;
	return undefined;
}

export class ReconnectingGateway implements GatewayClientLike {
	#client: GajaewayClient | undefined;
	#reconnecting = false;
	#attempt = 0;
	#deliveryOff: (() => void) | undefined;
	// Shared across reconnects so a delivery replayed on a new connection still
	// waits behind the conversation's in-flight settlement.
	readonly #deliveryOrder = new TelegramDeliveryOrder();
	// Shared across reconnects so a retry replayed on a new connection resumes
	// after the chunks this process already posted.
	readonly #deliveryProgress = new TelegramDeliveryProgress(4_096);
	#handlers = new Set<(message: ChatMessagePayload) => void>();

	constructor(
		readonly socketPath: string,
		readonly bot: TelegramBotApi,
		readonly state: TelegramAdapterState,
	) {}

	async connect(): Promise<void> {
		await this.#connect(false);
	}

	async connectInitial(): Promise<void> {
		await this.#connect(true);
	}

	async #connect(initial: boolean): Promise<void> {
		try {
			const options = {
				clientName: "adapter-telegram",
				adapterPlatform: "telegram",
				requiredCapabilities: ["chat.images"],
				onRetry: (attempt: number, delayMs: number, error: unknown) =>
					console.warn(
						`gateway_socket_waiting client=adapter-telegram path=${this.socketPath} attempt=${attempt} retry_in_ms=${delayMs} detail=${error instanceof Error ? error.message : String(error)}`,
					),
			};
			const client = initial
				? await GajaewayClient.connectSocketWithBackoff(this.socketPath, options)
				: await GajaewayClient.connectSocket(this.socketPath, options);
			this.#client = client;
			this.#attempt = 0;
			this.#deliveryOff?.();
			this.#deliveryOff = subscribeTelegramDeliveries(
				client,
				this.bot,
				this.state,
				this.#deliveryOrder,
				this.#deliveryProgress,
			);
			this.monitor(client);
		} catch {
			this.scheduleReconnect();
		}
	}

	async request<T = unknown>(verb: string, params?: unknown): Promise<T> {
		if (!this.#client) throw new Error("gateway is not connected");
		try {
			return await this.#client.request<T>(verb, params);
		} catch (error) {
			if (!terminalRejection(verb, error)) this.scheduleReconnect();
			throw error;
		}
	}

	onChatMessage(handler: (message: ChatMessagePayload) => void): () => void {
		this.#handlers.add(handler);
		return () => this.#handlers.delete(handler);
	}

	private monitor(client: GajaewayClient): void {
		setTimeout(() => {
			if (this.#client !== client) return;
			void client.request("gateway.status").then(
				() => this.monitor(client),
				() => this.scheduleReconnect(),
			);
		}, 30_000);
	}

	private scheduleReconnect(): void {
		if (this.#reconnecting) return;
		this.#reconnecting = true;
		this.#client = undefined;
		this.#deliveryOff?.();
		const delay = Math.min(30_000, 500 * 2 ** Math.min(this.#attempt++, 6));
		const jitter = Math.floor(Math.random() * Math.max(1, delay / 4));
		setTimeout(() => {
			this.#reconnecting = false;
			void this.connect();
		}, delay + jitter);
	}
}

function defaultGatewaySocket(): string {
	return `${adapterHome()}/gateway.sock`;
}

function isObject(value: unknown): value is Record<string, unknown> {
	return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isTelegramResult(value: unknown): value is { readonly ok: true; readonly result: unknown } {
	return isObject(value) && value.ok === true && "result" in value;
}

export async function runTelegramAdapterWithLease<T>(home: string, start: (lease: Lease) => Promise<T>): Promise<T> {
	let lease: Lease;
	try {
		lease = await acquireLease(home, "adapter-telegram");
		console.info(`lease_acquired name=adapter-telegram pid=${process.pid}`);
	} catch (error) {
		if (!(error instanceof LeaseHeldError))
			console.error(
				`lease_failed name=adapter-telegram detail=${error instanceof Error ? error.message : String(error)}`,
			);
		throw error;
	}
	try {
		return await start(lease);
	} finally {
		await lease.release();
	}
}

if (import.meta.main) {
	void runTelegramAdapterWithLease(adapterHome(), async (lease) => {
		let shuttingDown = false;
		const shutdown = (): void => {
			if (shuttingDown) return;
			shuttingDown = true;
			void lease.release().then(
				() => process.exit(0),
				(error) => {
					console.error(
						`Telegram adapter lease release failed: ${error instanceof Error ? error.message : String(error)}`,
					);
					process.exit(1);
				},
			);
		};
		await installUpStopEndpoint({ onStop: shutdown });
		process.once("SIGINT", shutdown);
		process.once("SIGTERM", shutdown);
		await startTelegramAdapter(await loadTelegramAdapterConfig());
		await new Promise<void>(() => {});
	}).catch((error) => {
		if (error instanceof LeaseHeldError) exitOnLeaseHeld(error);
		console.error(error instanceof Error ? error.message : String(error));
		process.exitCode = 1;
	});
}
