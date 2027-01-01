import type { SlackConversationLike, SlackUserLike } from "./author";

export type FetchLike = (input: string | URL | Request, init?: RequestInit) => Promise<Response>;

/**
 * A response Slack sent but this client could not interpret. Deliberately NOT a
 * SlackApiError: `deliveryFailureIsAmbiguous` treats it as an unknown outcome.
 */
export class SlackUnreadableResponseError extends Error {
	constructor(
		readonly status: number,
		cause?: unknown,
	) {
		super(`Slack returned an unreadable response (HTTP ${status})`, cause === undefined ? undefined : { cause });
		this.name = "SlackUnreadableResponseError";
	}
}

export class SlackApiError extends Error {
	constructor(
		readonly status: number,
		readonly code: string,
		message?: string,
	) {
		super(message ?? `Slack API request failed: ${code}`);
		this.name = "SlackApiError";
	}
}

export interface SlackAuthIdentity {
	readonly user_id: string;
	readonly user: string;
	readonly team_id: string;
	readonly team: string;
	readonly bot_id?: string;
}

export interface SlackHistoryPage {
	readonly messages: readonly Record<string, unknown>[];
	readonly has_more: boolean;
	readonly next_cursor?: string;
}

type HistoryResponse = SlackHistoryPage & { readonly response_metadata?: { readonly next_cursor?: string } };

/**
 * Slack said "slow down" and kept saying it for the whole retry budget. NOT a
 * SlackApiError: the write was never refused on its merits, so the delivery is
 * ambiguous and stays in the ledger for a later attempt instead of being
 * recorded as a definitive failure.
 */
export class SlackRateLimitedError extends Error {
	constructor(
		readonly retryAfterMs: number,
		readonly attempts: number,
	) {
		super(`Slack rate limited after ${attempts} attempts; retry after ${retryAfterMs}ms`);
		this.name = "SlackRateLimitedError";
	}
}

/** Bounded, Retry-After-driven retry for HTTP 429 / `ratelimited`. */
export const RATE_LIMIT_MAX_RETRIES = 3;
export const RATE_LIMIT_MAX_WAIT_MS = 30_000;
const RATE_LIMIT_DEFAULT_WAIT_MS = 1_000;

export interface SlackWebApiOptions {
	readonly fetcher?: FetchLike;
	readonly sleep?: (ms: number) => Promise<void>;
	/** Total upload budget, including pacing and retries. Defaults to 60 seconds. */
	readonly uploadTimeoutMs?: number;
	/** Outbound pacing shared by every write on a channel; absent means unpaced. */
	readonly limiter?: OutboundLimiter;
}

/**
 * Per-channel outbound pacing. Slack's chat.postMessage tier is about one
 * message per second per channel, and cosmetic traffic (working-status edits)
 * must never crowd out a reply: deliveries take the next slot first, cosmetics
 * wait, and a cosmetic that has waited longer than its usefulness is dropped
 * by its caller rather than sent late.
 */
export class OutboundLimiter {
	readonly #channels = new Map<string, ChannelLane>();
	constructor(
		readonly minIntervalMs = 1_000,
		readonly now: () => number = Date.now,
		readonly sleep: (ms: number) => Promise<void> = (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
	) {}

	/**
	 * Waits for this channel's next slot. Slots are handed out one at a time,
	 * and at each hand-out every waiting delivery goes before any waiting
	 * cosmetic - priority is decided at dispatch, not by arrival order, so a
	 * burst of status traffic can never delay a reply that arrived after it.
	 */
	async acquire(channel: string, priority: "delivery" | "cosmetic" = "delivery", signal?: AbortSignal): Promise<void> {
		signal?.throwIfAborted();
		const lane = this.#lane(channel);
		await new Promise<void>((resolve, reject) => {
			const queue = priority === "delivery" ? lane.deliveries : lane.cosmetics;
			const waiter: LimiterWaiter = {
				resolve: () => {
					signal?.removeEventListener("abort", onAbort);
					resolve();
				},
			};
			const onAbort = () => {
				const index = queue.indexOf(waiter);
				if (index >= 0) queue.splice(index, 1);
				reject(signal?.reason);
			};
			queue.push(waiter);
			signal?.addEventListener("abort", onAbort, { once: true });
			void this.#drain(channel, lane);
		});
	}

	/** How long a new write on this channel would wait right now; 0 once the lane is idle. */
	pendingMs(channel: string): number {
		const lane = this.#channels.get(channel);
		if (!lane) return 0;
		const queued = lane.deliveries.length + lane.cosmetics.length;
		return Math.max(0, lane.nextAt - this.now()) + queued * this.minIntervalMs;
	}

	#lane(channel: string): ChannelLane {
		let lane = this.#channels.get(channel);
		if (!lane) {
			lane = { nextAt: 0, deliveries: [], cosmetics: [], draining: false };
			this.#channels.set(channel, lane);
		}
		return lane;
	}

	async #drain(channel: string, lane: ChannelLane): Promise<void> {
		if (lane.draining) return;
		lane.draining = true;
		try {
			while (lane.deliveries.length > 0 || lane.cosmetics.length > 0) {
				const wait = lane.nextAt - this.now();
				if (wait > 0) await this.sleep(wait);
				const next = lane.deliveries.shift() ?? lane.cosmetics.shift();
				if (!next) break;
				lane.nextAt = Math.max(this.now(), lane.nextAt) + this.minIntervalMs;
				next.resolve();
			}
		} finally {
			lane.draining = false;
			// An empty lane is retired once its cooldown has elapsed, so the map is
			// bounded by activity. The cooldown is still running right here, so the
			// retirement is scheduled and re-checks the lane is the same and still idle.
			if (lane.deliveries.length === 0 && lane.cosmetics.length === 0) {
				const retireAt = lane.nextAt;
				void this.sleep(Math.max(0, retireAt - this.now())).then(() => {
					const current = this.#channels.get(channel);
					if (
						current === lane &&
						!lane.draining &&
						lane.deliveries.length === 0 &&
						lane.cosmetics.length === 0 &&
						lane.nextAt <= this.now()
					)
						this.#channels.delete(channel);
				});
			}
		}
	}
}

interface LimiterWaiter {
	resolve(): void;
}

interface ChannelLane {
	nextAt: number;
	readonly deliveries: LimiterWaiter[];
	readonly cosmetics: LimiterWaiter[];
	draining: boolean;
}

/**
 * Read methods that only accept form/query parameters. Everything the adapter
 * writes with accepts JSON, so the set is the read surface, not a guess.
 */
const SLACK_FORM_ENCODED_METHODS: ReadonlySet<string> = new Set([
	"conversations.history",
	"conversations.replies",
	"conversations.info",
	"users.info",
	"reactions.get",
	// Slack documents both upload steps as form-encoded; `files` travels as a JSON string.
	"files.getUploadURLExternal",
	"files.completeUploadExternal",
]);

/** Form-encodes the flat parameter objects this client sends; undefined is omitted, not sent as "undefined". */
export function formEncode(parameters: Record<string, unknown>): string {
	const body = new URLSearchParams();
	for (const [key, value] of Object.entries(parameters)) {
		if (value === undefined || value === null) continue;
		body.set(key, typeof value === "string" ? value : String(value));
	}
	return body.toString();
}

export class SlackWebApi {
	readonly fetcher: FetchLike;
	readonly #sleep: (ms: number) => Promise<void>;
	readonly #uploadTimeoutMs: number;
	readonly limiter: OutboundLimiter | undefined;

	constructor(
		readonly botToken: string,
		options: FetchLike | SlackWebApiOptions = {},
	) {
		const resolved = typeof options === "function" ? { fetcher: options } : options;
		this.fetcher = resolved.fetcher ?? fetch;
		this.#sleep = resolved.sleep ?? ((ms) => new Promise((resolve) => setTimeout(resolve, ms)));
		this.limiter = resolved.limiter;
		this.#uploadTimeoutMs = resolved.uploadTimeoutMs ?? 60_000;
		if (!Number.isFinite(this.#uploadTimeoutMs) || this.#uploadTimeoutMs <= 0 || this.#uploadTimeoutMs > 2_147_483_647)
			throw new RangeError("uploadTimeoutMs must be a positive finite timer duration");
	}

	async call<T>(
		method: string,
		parameters: Record<string, unknown> = {},
		token?: string,
		signal?: AbortSignal,
		rateLimitRetries = RATE_LIMIT_MAX_RETRIES,
	): Promise<T> {
		// Response URLs are already credentials: never forward the bot token to them.
		const responseUrl = method.startsWith("https://");
		// Slack honours a JSON body only on write methods (chat.*, reactions.add/remove,
		// apps.connections.open, auth.test). Read methods - conversations.*, users.info,
		// reactions.get - ignore it and answer `invalid_arguments` / `user_not_found` /
		// `no_item_specified` as if nothing was sent. That made every recovery backfill
		// fail on its first `conversations.replies` and left missed messages unrecovered
		// (live, 2026-09-17: "Slack recovery incomplete … invalid_arguments" on loop).
		const encoding = responseUrl || !SLACK_FORM_ENCODED_METHODS.has(method) ? "json" : "form";
		let response: Response | undefined;
		let parsedBody: unknown;
		let hasParsedBody = false;
		let parseError: unknown;
		let retryAfterMs = 0;
		for (let attempt = 0; ; attempt++) {
			parsedBody = undefined;
			hasParsedBody = false;
			parseError = undefined;
			try {
				response = await abortable(signal, () =>
					this.fetcher(responseUrl ? method : `https://slack.com/api/${method}`, {
						method: "POST",
						headers: {
							"content-type": encoding === "json" ? "application/json" : "application/x-www-form-urlencoded",
							...(responseUrl ? {} : { Authorization: `Bearer ${token ?? this.botToken}` }),
						},
						body: encoding === "json" ? JSON.stringify(parameters) : formEncode(parameters),
						...(signal ? { signal } : {}),
					}),
				);
			} catch (err) {
				// If the request was aborted, propagate the error
				if (signal?.aborted || (err instanceof Error && err.name === "AbortError")) throw err;
				// Other fetch errors are treated as network failures
				throw err;
			}
			// Parse JSON ONCE instead of calling response.clone().json() + response.json().
			let limited = response.status === 429;
			if (!limited && response.ok && !responseUrl) {
				const currentResponse = response;
				try {
					parsedBody = await abortable(signal, () => currentResponse.json());
					hasParsedBody = true;
					limited = isObject(parsedBody) && parsedBody.ok === false && parsedBody.error === "ratelimited";
				} catch (error) {
					if (signal?.aborted || (error instanceof Error && error.name === "AbortError")) throw error;
					parseError = error;
				}
			} else if (!limited && response.ok && responseUrl) {
				const currentResponse = response;
				limited = await abortable(signal, () => bodySaysRateLimited(currentResponse));
			}
			if (!limited) break;
			const header = Number(response.headers.get("retry-after"));
			retryAfterMs = Math.min(
				RATE_LIMIT_MAX_WAIT_MS,
				Number.isFinite(header) && header > 0 ? header * 1000 : RATE_LIMIT_DEFAULT_WAIT_MS,
			);
			if (attempt >= rateLimitRetries) throw new SlackRateLimitedError(retryAfterMs, attempt + 1);
			await abortable(signal, () => this.#sleep(retryAfterMs));
		}
		// Slash-command responses may return plain text rather than a Web API envelope.
		if (responseUrl) {
			if (!response.ok) throw new SlackApiError(response.status, `http_${response.status}`);
			return undefined as T;
		}
		// An unreadable or truncated body cannot prove Slack rejected the write.
		// Structured errors retain their status and code for ambiguity classification.
		let body: unknown;
		if (hasParsedBody) {
			body = parsedBody;
		} else if (parseError !== undefined) {
			throw new SlackUnreadableResponseError(response.status, parseError);
		} else {
			try {
				const currentResponse = response;
				body = await abortable(signal, () => currentResponse.json());
			} catch (error) {
				throw new SlackUnreadableResponseError(response.status, error);
			}
		}
		if (isObject(body) && body.ok === false) {
			throw new SlackApiError(response.status, typeof body.error === "string" ? body.error : `http_${response.status}`);
		}
		if (!response.ok) throw new SlackApiError(response.status, `http_${response.status}`);
		// Success needs an affirmative `ok: true`; `{}` is not evidence that anything happened.
		if (!isObject(body) || body.ok !== true) throw new SlackUnreadableResponseError(response.status);
		return body as T;
	}

	async postMessage(
		channel: string,
		text: string,
		threadTs?: string,
		priority: "delivery" | "cosmetic" = "delivery",
		blocks?: unknown[],
	): Promise<{ readonly ts: string; readonly channel: string }> {
		await this.limiter?.acquire(channel, priority);
		return this.call("chat.postMessage", {
			channel,
			text,
			mrkdwn: true,
			unfurl_links: false,
			...(threadTs === undefined ? {} : { thread_ts: threadTs }),
			...(blocks === undefined || blocks.length === 0 ? {} : { blocks }),
		});
	}

	/**
	 * Edits a message this bot already posted (chat.update; same chat:write
	 * scope as posting). Content settlement, so it takes delivery priority —
	 * an edit that carries ledger text must not queue behind status writes.
	 */
	async updateMessage(
		channel: string,
		ts: string,
		text: string,
		priority: "delivery" | "cosmetic" = "delivery",
	): Promise<void> {
		await this.limiter?.acquire(channel, priority);
		await this.call("chat.update", { channel, ts, text, mrkdwn: true });
	}

	async addReaction(
		channel: string,
		timestamp: string,
		name: string,
		priority: "delivery" | "cosmetic" = "delivery",
	): Promise<void> {
		await this.limiter?.acquire(channel, priority);
		try {
			await this.call("reactions.add", { channel, timestamp, name });
		} catch (error) {
			if (!(error instanceof SlackApiError) || error.code !== "already_reacted") throw error;
		}
	}

	/**
	 * Slack's native "<App> <status>" line under a thread. Empty `status` clears
	 * it; Slack also clears it when the app posts a reply, and expires it after
	 * two minutes of silence. Works on any thread the bot can post in (channel
	 * threads and DMs both verified live, 2026-09-17) without the app being an
	 * Agent. Cosmetic: never allowed to crowd out a reply.
	 */
	async setThreadStatus(channel: string, threadTs: string, status: string): Promise<void> {
		await this.limiter?.acquire(channel, "cosmetic");
		await this.call("assistant.threads.setStatus", { channel_id: channel, thread_ts: threadTs, status });
	}

	/**
	 * Uploads one file into a channel (or a thread of it) with Slack's external
	 * upload flow: reserve an upload URL, send the bytes there, then complete the
	 * upload into the conversation. Needs the `files:write` scope.
	 *
	 * The byte transfer goes to a Slack-issued URL, never with the bot token. A
	 * failure before `completeUploadExternal` leaves nothing visible in the room;
	 * only the final step can be ambiguous.
	 */
	async uploadFile(
		channel: string,
		file: { readonly name: string; readonly bytes: Uint8Array },
		threadTs?: string,
		initialComment?: string,
		/** Told the reserved Slack file id before the upload completes, so its share event can be matched. */
		onReserved?: (fileId: string) => void,
	): Promise<void> {
		const controller = new AbortController();
		const timer = setTimeout(
			() => controller.abort(new Error("Slack file upload deadline exceeded")),
			this.#uploadTimeoutMs,
		);
		try {
			await this.#uploadFile(channel, file, controller.signal, threadTs, initialComment, onReserved);
		} finally {
			clearTimeout(timer);
		}
	}

	async #uploadFile(
		channel: string,
		file: { readonly name: string; readonly bytes: Uint8Array },
		signal: AbortSignal,
		threadTs?: string,
		initialComment?: string,
		onReserved?: (fileId: string) => void,
	): Promise<void> {
		let fileId: string;
		try {
			await this.limiter?.acquire(channel, "delivery", signal);
			signal.throwIfAborted();
			const reserved = await this.call<{ readonly upload_url?: unknown; readonly file_id?: unknown }>(
				"files.getUploadURLExternal",
				{ filename: file.name, length: file.bytes.byteLength },
				undefined,
				signal,
			);
			if (typeof reserved.upload_url !== "string" || typeof reserved.file_id !== "string")
				throw new SlackApiError(
					0,
					"invalid_upload_reservation",
					"files.getUploadURLExternal returned no upload_url/file_id",
				);
			onReserved?.(reserved.file_id);
			const uploadUrl = reserved.upload_url;
			const sent = await abortable(signal, () =>
				this.fetcher(uploadUrl, {
					method: "POST",
					headers: { "content-type": "application/octet-stream" },
					body: file.bytes,
					signal,
				}),
			);
			if (!sent.ok) throw new SlackApiError(sent.status, `upload_http_${sent.status}`);
			fileId = reserved.file_id;
		} catch (error) {
			// Nothing is in the room until the upload is completed, so a failure here
			// is a definitive non-delivery whatever its cause.
			if (error instanceof SlackApiError) throw error;
			throw new SlackApiError(
				0,
				"upload_failed",
				`file upload failed before completion: ${error instanceof Error ? error.message : String(error)}`,
			);
		}
		await this.call(
			"files.completeUploadExternal",
			{
				files: JSON.stringify([{ id: fileId, title: file.name }]),
				channel_id: channel,
				...(threadTs === undefined ? {} : { thread_ts: threadTs }),
				...(initialComment === undefined ? {} : { initial_comment: initialComment }),
			},
			undefined,
			signal,
		);
	}

	/** Removes our own reaction; one that is already gone counts as removed. */
	async removeReaction(channel: string, timestamp: string, name: string): Promise<void> {
		await this.limiter?.acquire(channel, "cosmetic");
		try {
			await this.call("reactions.remove", { channel, timestamp, name });
		} catch (error) {
			if (!(error instanceof SlackApiError) || error.code !== "no_reaction") throw error;
		}
	}

	authTest(): Promise<SlackAuthIdentity> {
		return this.call("auth.test");
	}

	async usersInfo(user: string): Promise<SlackUserLike> {
		return (await this.call<{ user: SlackUserLike }>("users.info", { user })).user;
	}

	async conversationsInfo(channel: string): Promise<SlackConversationLike> {
		return (await this.call<{ channel: SlackConversationLike }>("conversations.info", { channel })).channel;
	}

	async conversationsHistory(
		channel: string,
		options: { oldest?: string; latest?: string; cursor?: string; limit?: number; inclusive?: boolean } = {},
	): Promise<SlackHistoryPage> {
		return historyPage(await this.call<HistoryResponse>("conversations.history", { channel, ...options }));
	}

	async conversationsReplies(
		channel: string,
		ts: string,
		options: {
			oldest?: string;
			cursor?: string;
			limit?: number;
			/** Retries after a 429; 0 makes one HTTP attempt and surfaces the limit to the caller. */
			rateLimitRetries?: number;
		} = {},
	): Promise<SlackHistoryPage> {
		const { rateLimitRetries, ...query } = options;
		return historyPage(
			await this.call<HistoryResponse>(
				"conversations.replies",
				{ channel, ts, ...query },
				undefined,
				undefined,
				rateLimitRetries,
			),
		);
	}

	connectionsOpen(appToken: string, signal?: AbortSignal): Promise<{ readonly url: string }> {
		return this.call("apps.connections.open", {}, appToken, signal);
	}

	respond(responseUrl: string, payload: Record<string, unknown>): Promise<void> {
		if (!responseUrl.startsWith("https://"))
			return Promise.reject(new SlackApiError(0, "invalid_response", "Slack response URL must use HTTPS"));
		return this.call(responseUrl, payload);
	}
}

/** Server failures and transport failures cannot prove whether Slack accepted the write. */
export function deliveryFailureIsAmbiguous(error: unknown): boolean {
	return (
		!(error instanceof SlackApiError) ||
		(error.status >= 500 && error.status < 600) ||
		error.code === "internal_error" ||
		error.code === "fatal_error"
	);
}

function historyPage(body: HistoryResponse): SlackHistoryPage {
	const cursor = body.response_metadata?.next_cursor ?? body.next_cursor;
	return { messages: body.messages, has_more: body.has_more, ...(cursor ? { next_cursor: cursor } : {}) };
}

/**
 * Peeks at a cloned body for `{"ok":false,"error":"ratelimited"}` without
 * consuming the response the caller still has to parse. Anything unreadable
 * is "not rate limited" - the normal path will classify it.
 */
async function bodySaysRateLimited(response: Response): Promise<boolean> {
	if (response.status !== 200) return false;
	try {
		const body = (await response.clone().json()) as unknown;
		return isObject(body) && body.ok === false && body.error === "ratelimited";
	} catch {
		return false;
	}
}

/** Bound even injected transports/body readers that do not implement signal cancellation. */
async function abortable<T>(signal: AbortSignal | undefined, operation: () => Promise<T>): Promise<T> {
	if (!signal) return operation();
	signal.throwIfAborted();
	let onAbort: () => void = () => {};
	const aborted = new Promise<never>((_resolve, reject) => {
		onAbort = () => reject(signal.reason);
		signal.addEventListener("abort", onAbort, { once: true });
	});
	try {
		return await Promise.race([operation(), aborted]);
	} finally {
		signal.removeEventListener("abort", onAbort);
	}
}

function isObject(value: unknown): value is Record<string, unknown> {
	return typeof value === "object" && value !== null && !Array.isArray(value);
}
