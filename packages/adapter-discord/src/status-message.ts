import { createHash, randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import {
	type ChatProgressActivity,
	type ChatProgressPayload,
	channelPolicyAdmitsBotChatter,
} from "@gajae-gateway/protocol";
import { atomicWriteFile } from "./atomic-file";
import { adapterHome, type DiscordChannelPolicy, type DiscordStatusMessageConfig } from "./config";

export const DEFAULT_STATUS_MESSAGE_DELAY_MS = 60_000;
export const DEFAULT_STATUS_MESSAGE_EDIT_THROTTLE_MS = 15_000;
export const DEFAULT_STATUS_MESSAGE_DELETE_RETRIES = 3;
export const DEFAULT_STATUS_MESSAGE_DELETE_RETRY_DELAY_MS = 5_000;
/**
 * Startup orphan cleanup waits this long after the gateway link is live before
 * deleting recorded messages that no in-memory entry owns. A restarted adapter
 * has empty memory during a gateway-owned turn; the next progress heartbeat
 * reattaches the persisted message inside this window instead of losing it.
 */
export const DEFAULT_STATUS_MESSAGE_ORPHAN_RECONCILE_MS = 30_000;
/** Retry delay for pending sends whose history scan failed while the adapter stays up. */
export const DEFAULT_STATUS_MESSAGE_PENDING_RETRY_MS = 30_000;
/** How far a recovered bot-authored post may sit from the recorded send time. */
const PENDING_RECONCILE_TIME_WINDOW_MS = 10 * 60_000;
/** Recent channel history pages scanned for a crash-interrupted status post. */
const PENDING_RECONCILE_HISTORY_LIMIT = 100;
const PENDING_RECONCILE_MAX_PAGES = 5;
/** Ambiguous sends are retained until this age so a delayed history read can recover them. */
const PENDING_RECONCILE_MAX_AGE_MS = 24 * 60 * 60 * 1000;

class StatusMessageDeleteAborted extends Error {
	constructor() {
		super("status message delete aborted because a live turn claimed the message");
		this.name = "StatusMessageDeleteAborted";
	}
}

/** Durable runtime state lives next to the Discord recovery cursor. */
export function statusMessageStorePath(home: string = adapterHome()): string {
	return join(home, "adapters", "discord", "status-messages.json");
}

/**
 * A status message is never posted in a room configured to admit bot-authored
 * chatter. In those multi-bot rooms another bot would see it as input; the
 * opt-in feature yields to collaboration safety instead.
 */
export function statusMessageAllowedForChannel(
	policy: DiscordChannelPolicy | undefined,
	context?: Parameters<typeof channelPolicyAdmitsBotChatter>[1],
): boolean {
	return !channelPolicyAdmitsBotChatter(policy, context);
}

/** Human-readable current activity, bounded because it lands in a chat message. */
export function renderStatusActivity(activity: ChatProgressActivity | undefined): string {
	if (!activity) return "Working";
	// Status messages are public. Render only the bounded tool label (or the
	// fixed thinking/writing label), never model-authored intent or argument
	// detail, which can carry operator profile data injected into the model.
	if (activity.kind === "tool") return activity.label || "tool";
	return activity.label || activity.kind;
}

/** Compact elapsed rendering used in the status line: `45s`, `4 min`, `1h 5m`. */
export function formatStatusElapsed(elapsedMs: number): string {
	const safe = Math.max(0, Math.floor(elapsedMs));
	if (safe < 60_000) return `${Math.floor(safe / 1_000)}s`;
	const minutes = Math.floor(safe / 60_000);
	if (minutes < 60) return `${minutes} min`;
	const hours = Math.floor(minutes / 60);
	const remainder = minutes % 60;
	return remainder > 0 ? `${hours}h ${remainder}m` : `${hours}h`;
}

export function formatStatusMessage(activity: ChatProgressActivity | undefined, elapsedMs: number): string {
	return `${renderStatusActivity(activity)} \u00b7 ${formatStatusElapsed(elapsedMs)}`;
}

interface PersistedStatusMessage {
	readonly conversationId: string;
	readonly channelId: string;
	readonly turnId?: string;
}

/**
 * A send recorded before Discord accepts it. Its nonce (and content/time) is
 * persisted first so a crash between Discord accepting the post and the
 * returned id being stored still leaves a discoverable bot-authored message.
 */
interface PersistedPendingStatusSend {
	readonly conversationId: string;
	readonly channelId: string;
	readonly nonce: string;
	readonly content: string;
	readonly createdAt: number;
	readonly turnId?: string;
}

export interface StatusMessageEditPayload {
	readonly content: string;
	readonly allowedMentions?: { readonly parse: readonly string[] };
}

export interface StatusMessageSendPayload extends StatusMessageEditPayload {
	readonly nonce?: string;
	readonly enforceNonce?: boolean;
}

/** Minimal structural slice of a Discord message the status tracker edits/deletes. */
export interface StatusMessageTarget {
	edit?(payload: StatusMessageEditPayload): Promise<unknown>;
	delete?(): Promise<unknown>;
}

export interface StatusMessageChannel {
	send(payload: StatusMessageSendPayload): Promise<unknown>;
	messages?: {
		fetch?(target: string | { readonly limit?: number; readonly before?: string }): Promise<unknown>;
		edit?(id: string, payload: StatusMessageEditPayload): Promise<unknown>;
		delete?(id: string): Promise<unknown>;
	};
}

export interface StatusMessageDiscordLike {
	readonly user?: unknown;
	channels: { fetch(id: string): Promise<unknown> };
}

export interface ActivityStatusMessageOptions {
	/** Resolves this adapter's Discord user id for matching bot-authored posts at startup. */
	readonly botUserId?: () => string | undefined;
	/** Override for tests; production waits {@link DEFAULT_STATUS_MESSAGE_ORPHAN_RECONCILE_MS}. */
	readonly orphanReconcileMs?: number;
	/** Override for tests; how long to wait before retrying an unresolved pending send scan. */
	readonly pendingReconcileRetryMs?: number;
}

function isStatusMessageChannel(value: unknown): value is StatusMessageChannel {
	return typeof value === "object" && value !== null && "send" in value && typeof value.send === "function";
}

function isStatusMessageTarget(value: unknown): value is StatusMessageTarget {
	return typeof value === "object" && value !== null;
}

function statusMessageId(value: unknown): string | undefined {
	return typeof value === "object" &&
		value !== null &&
		"id" in value &&
		typeof value.id === "string" &&
		value.id.length > 0
		? value.id
		: undefined;
}

function nonEmptyString(value: unknown): string | undefined {
	return typeof value === "string" && value.length > 0 ? value : undefined;
}

function statusMessageUserId(value: unknown): string | undefined {
	if (typeof value !== "object" || value === null) return undefined;
	return nonEmptyString((value as { id?: unknown }).id);
}

function statusMessageAuthorId(value: unknown): string | undefined {
	if (typeof value !== "object" || value === null || !("author" in value)) return undefined;
	return statusMessageUserId((value as { author?: unknown }).author);
}

function statusMessageAuthorIsBot(value: unknown): boolean {
	if (typeof value !== "object" || value === null || !("author" in value)) return false;
	const author = (value as { author?: unknown }).author;
	return typeof author === "object" && author !== null && (author as { bot?: unknown }).bot === true;
}

function statusMessageNonce(value: unknown): string | undefined {
	if (typeof value !== "object" || value === null || !("nonce" in value)) return undefined;
	const nonce = (value as { nonce?: unknown }).nonce;
	return typeof nonce === "string" || typeof nonce === "number" ? String(nonce) : undefined;
}

function statusMessageContent(value: unknown): string | undefined {
	if (typeof value !== "object" || value === null || !("content" in value)) return undefined;
	return typeof (value as { content?: unknown }).content === "string"
		? (value as { content: string }).content
		: undefined;
}

function statusMessageCreatedAt(value: unknown): number | undefined {
	if (typeof value !== "object" || value === null) return undefined;
	const candidate = value as { createdAt?: unknown; createdTimestamp?: unknown };
	if (typeof candidate.createdTimestamp === "number" && Number.isFinite(candidate.createdTimestamp))
		return candidate.createdTimestamp;
	if (typeof candidate.createdAt === "number" && Number.isFinite(candidate.createdAt)) return candidate.createdAt;
	if (candidate.createdAt instanceof Date) return candidate.createdAt.getTime();
	if (typeof candidate.createdAt === "string") {
		const parsed = Date.parse(candidate.createdAt);
		if (Number.isFinite(parsed)) return parsed;
	}
	return undefined;
}

function collectionValues(value: unknown): readonly unknown[] {
	if (Array.isArray(value)) return value;
	if (typeof value !== "object" || value === null) return [];
	const values = (value as { values?: unknown }).values;
	if (typeof values === "function") {
		try {
			return [...(values as () => Iterable<unknown>).call(value)];
		} catch {
			return [];
		}
	}
	return [];
}

function matchesPendingStatusSend(
	message: unknown,
	pending: PersistedPendingStatusSend,
	botUserId: string | undefined,
): boolean {
	if (!statusMessageId(message)) return false;
	// Fail closed unless the author can be verified as this bot. A configured bot
	// id is authoritative; without one, only an explicitly bot-authored message is
	// eligible for nonce recovery.
	const authorId = statusMessageAuthorId(message);
	if (botUserId !== undefined) {
		if (authorId !== botUserId) return false;
	} else if (!statusMessageAuthorIsBot(message)) {
		return false;
	}
	const nonce = statusMessageNonce(message);
	if (nonce !== undefined) return nonce === pending.nonce;
	// Discord can omit the nonce on some fetched payloads. Fall back only to an
	// exact content match with a bounded send time; a missing timestamp is not
	// safe enough for destructive cleanup.
	if (statusMessageContent(message) !== pending.content) return false;
	const createdAt = statusMessageCreatedAt(message);
	if (createdAt === undefined) return false;
	return Math.abs(createdAt - pending.createdAt) <= PENDING_RECONCILE_TIME_WINDOW_MS;
}

function statusMessageNonceForSend(entry: StatusMessageEntry): string {
	const turn = entry.turnId ?? "";
	return createHash("sha256")
		.update(`${entry.conversationId}:${turn}:${entry.armedAt}:${randomUUID()}`)
		.digest("hex")
		.slice(0, 25);
}

function errorText(error: unknown): string {
	return error instanceof Error ? error.message : String(error);
}

function isGoneError(error: unknown): boolean {
	if (typeof error !== "object" || error === null) return false;
	const candidate = error as { readonly code?: unknown; readonly status?: unknown; readonly httpStatus?: unknown };
	if (
		candidate.code === 10_008 ||
		candidate.code === "10008" ||
		candidate.code === 10_003 ||
		candidate.code === "10003"
	) {
		return true;
	}
	return candidate.status === 404 || candidate.httpStatus === 404;
}

class StatusMessageStore {
	readonly #messages = new Map<string, PersistedStatusMessage>();
	readonly #pending = new Map<string, PersistedPendingStatusSend>();
	#loaded: Promise<void> | undefined;
	#operations: Promise<void> = Promise.resolve();

	constructor(
		readonly path: string,
		readonly log: Pick<Console, "error">,
	) {}

	ensureLoaded(): Promise<void> {
		if (!this.#loaded) this.#loaded = this.#load();
		return this.#loaded;
	}

	async #load(): Promise<void> {
		let raw: string;
		try {
			raw = await readFile(this.path, "utf8");
		} catch (error) {
			const code = (error as NodeJS.ErrnoException).code;
			if (code !== "ENOENT") {
				this.log.error(`Discord status message store could not be read at ${this.path}: ${errorText(error)}`);
			}
			return;
		}
		let parsed: unknown;
		try {
			parsed = JSON.parse(raw);
		} catch (error) {
			this.log.error(`Discord status message store is malformed at ${this.path}: ${errorText(error)}`);
			return;
		}
		if (typeof parsed !== "object" || parsed === null) return;
		const root = parsed as { messages?: unknown; pending?: unknown };
		if (typeof root.messages === "object" && root.messages !== null && !Array.isArray(root.messages)) {
			for (const [messageId, value] of Object.entries(root.messages)) {
				if (!messageId || typeof value !== "object" || value === null || Array.isArray(value)) continue;
				const entry = value as { conversationId?: unknown; channelId?: unknown; turnId?: unknown };
				if (typeof entry.conversationId !== "string" || entry.conversationId.length === 0) continue;
				const channelId =
					typeof entry.channelId === "string" && entry.channelId.length > 0 ? entry.channelId : entry.conversationId;
				const turnId = nonEmptyString(entry.turnId);
				this.#messages.set(messageId, {
					conversationId: entry.conversationId,
					channelId,
					...(turnId ? { turnId } : {}),
				});
			}
		}
		if (typeof root.pending === "object" && root.pending !== null && !Array.isArray(root.pending)) {
			for (const [nonce, value] of Object.entries(root.pending)) {
				if (!nonce || typeof value !== "object" || value === null || Array.isArray(value)) continue;
				const entry = value as {
					conversationId?: unknown;
					channelId?: unknown;
					nonce?: unknown;
					content?: unknown;
					createdAt?: unknown;
					turnId?: unknown;
				};
				const recordedNonce = nonEmptyString(entry.nonce) ?? nonce;
				if (typeof entry.conversationId !== "string" || entry.conversationId.length === 0) continue;
				if (typeof entry.content !== "string") continue;
				if (typeof entry.createdAt !== "number" || !Number.isFinite(entry.createdAt)) continue;
				const channelId =
					typeof entry.channelId === "string" && entry.channelId.length > 0 ? entry.channelId : entry.conversationId;
				const turnId = nonEmptyString(entry.turnId);
				this.#pending.set(recordedNonce, {
					conversationId: entry.conversationId,
					channelId,
					nonce: recordedNonce,
					content: entry.content,
					createdAt: entry.createdAt,
					...(turnId ? { turnId } : {}),
				});
			}
		}
	}

	#serialize<T>(operation: () => Promise<T>): Promise<T> {
		const run = this.#operations.then(operation, operation);
		this.#operations = run.then(
			() => undefined,
			() => undefined,
		);
		return run;
	}

	async entries(): Promise<readonly (readonly [string, PersistedStatusMessage])[]> {
		await this.ensureLoaded();
		await this.#operations;
		return [...this.#messages.entries()];
	}

	async pendingEntries(): Promise<readonly PersistedPendingStatusSend[]> {
		await this.ensureLoaded();
		await this.#operations;
		return [...this.#pending.values()];
	}

	async messagesForConversation(
		conversationId: string,
	): Promise<readonly { readonly messageId: string; readonly message: PersistedStatusMessage }[]> {
		await this.ensureLoaded();
		await this.#operations;
		const matches: Array<{ readonly messageId: string; readonly message: PersistedStatusMessage }> = [];
		for (const [messageId, message] of this.#messages) {
			if (message.conversationId === conversationId) matches.push({ messageId, message });
		}
		return matches;
	}

	async rememberPending(pending: PersistedPendingStatusSend, expireBeforeMs?: number): Promise<void> {
		await this.ensureLoaded();
		await this.#serialize(async () => {
			const previousPending = new Map(this.#pending);
			if (expireBeforeMs !== undefined) {
				for (const [nonce, entry] of this.#pending) {
					if (entry.createdAt < expireBeforeMs) this.#pending.delete(nonce);
				}
			}
			this.#pending.set(pending.nonce, pending);
			try {
				await this.#write();
			} catch (error) {
				this.#pending.clear();
				for (const [nonce, entry] of previousPending) this.#pending.set(nonce, entry);
				throw error;
			}
		});
	}

	async settlePending(nonce: string, messageId: string, entry: PersistedStatusMessage): Promise<void> {
		await this.ensureLoaded();
		await this.#serialize(async () => {
			const previousPending = this.#pending.get(nonce);
			const previousMessage = this.#messages.get(messageId);
			this.#pending.delete(nonce);
			this.#messages.set(messageId, entry);
			try {
				await this.#write();
			} catch (error) {
				if (previousPending) this.#pending.set(nonce, previousPending);
				if (previousMessage) this.#messages.set(messageId, previousMessage);
				else this.#messages.delete(messageId);
				throw error;
			}
		});
	}

	async forget(messageId: string): Promise<void> {
		await this.ensureLoaded();
		await this.#serialize(async () => {
			if (!this.#messages.delete(messageId)) return;
			try {
				await this.#write();
			} catch {
				// #write already logged the persist failure; the Discord message is gone
				// and any stale durable record is retried by startup cleanup.
			}
		});
	}

	async forgetPending(nonce: string): Promise<void> {
		await this.ensureLoaded();
		await this.#serialize(async () => {
			if (!this.#pending.delete(nonce)) return;
			try {
				await this.#write();
			} catch {
				// The stale pending record is reconciled again on the next startup.
			}
		});
	}

	async #write(): Promise<void> {
		const payload = {
			version: 1,
			messages: Object.fromEntries(this.#messages),
			...(this.#pending.size > 0 ? { pending: Object.fromEntries(this.#pending) } : {}),
		};
		try {
			await atomicWriteFile(this.path, `${JSON.stringify(payload, null, "\t")}\n`);
		} catch (error) {
			this.log.error(`Discord status message store persist failed at ${this.path}: ${errorText(error)}`);
			throw error;
		}
	}
}

type StatusMessageEntry = {
	readonly conversationId: string;
	readonly channelId: string;
	readonly armedAt: number;
	/** Turn identity from the engaged response or the first progress frame. */
	turnId?: string;
	activity: ChatProgressActivity | undefined;
	elapsedMs: number;
	phase: "scheduled" | "posting" | "posted" | "failed";
	progressSeen: boolean;
	delayElapsed: boolean;
	messageId?: string;
	message?: StatusMessageTarget;
	/** Nonce of the in-flight send this entry owns until it settles or fails. */
	pendingNonce?: string;
	lastRenderedActivity?: string;
	lastRenderedAt: number;
	delayTimer?: ReturnType<typeof setTimeout>;
	editTimer?: ReturnType<typeof setTimeout>;
	retired: boolean;
	chain: Promise<void>;
};

/**
 * Opt-in single status message for long Discord turns.
 *
 * The message is posted only after the configured delay, never edited merely
 * because the clock advanced, and edited on activity changes at most once per
 * throttle window. Its Discord message id is persisted so a crash leaves no
 * permanent orphan: the next adapter start deletes recorded messages that are
 * no longer owned by a live turn. Deletion retries on transient failures and
 * logs a final failure while keeping the durable record for the next cleanup.
 */
export class ActivityStatusMessage {
	readonly #entries = new Map<string, StatusMessageEntry>();
	readonly #liveProgressConversations = new Set<string>();
	readonly #clearEpochs = new Map<string, number>();
	readonly #inflight = new Set<Promise<void>>();
	readonly #orphanSweeps = new Set<Promise<void>>();
	readonly #orphanReconcileMs: number;
	readonly #pendingReconcileRetryMs: number;
	readonly #store: StatusMessageStore;
	#pendingReconcileChain: Promise<void> = Promise.resolve();
	#pendingRetryTimer: ReturnType<typeof setTimeout> | undefined;
	#pendingDeleteOnRecovery = new Set<string>();
	#confirmedAbsentPendingNonces = new Set<string>();
	#recoveredMessageIds = new Set<string>();
	#orphanLiveConversations: ReadonlySet<string> | undefined;

	constructor(
		readonly discord: StatusMessageDiscordLike,
		readonly log: Pick<Console, "error"> = console,
		readonly now: () => number = Date.now,
		readonly config: DiscordStatusMessageConfig | undefined = undefined,
		readonly channels: Readonly<Record<string, DiscordChannelPolicy>> = {},
		readonly storePath: string = statusMessageStorePath(),
		readonly options: ActivityStatusMessageOptions = {},
	) {
		this.#store = new StatusMessageStore(storePath, log);
		this.#orphanReconcileMs = options.orphanReconcileMs ?? DEFAULT_STATUS_MESSAGE_ORPHAN_RECONCILE_MS;
		this.#pendingReconcileRetryMs = options.pendingReconcileRetryMs ?? DEFAULT_STATUS_MESSAGE_PENDING_RETRY_MS;
	}

	/** Whether status messages are enabled and safe to post for this conversation. */
	enabledFor(conversationId: string, parentId?: string): boolean {
		// Discord thread origins carry no policy of their own in channel config;
		// mirror gateway resolveChannelPolicy by falling back to the parent.
		const channel = this.channels[conversationId] ?? (parentId ? this.channels[parentId] : undefined);
		const override =
			this.channels[conversationId]?.statusMessage ?? (parentId ? this.channels[parentId]?.statusMessage : undefined);
		const enabled = override !== undefined ? override : this.config?.enabled === true;
		if (!enabled) return false;
		return statusMessageAllowedForChannel(channel);
	}

	/**
	 * An engaged input was accepted in `conversationId`. A follow-up or edit
	 * steered into an ongoing turn re-arms the same conversation: keep the
	 * existing status message and its delay/elapsed clock instead of deleting it
	 * and starting over. A turn that already ended cleared its entry, so the next
	 * arm schedules a fresh status message; a failed post is not preserved so
	 * the next engaged input can retry it.
	 */
	arm(conversationId: string, parentId?: string, turnId?: string | null): void {
		const existing = this.#entries.get(conversationId);
		const staleScheduled =
			existing !== undefined &&
			existing.phase === "scheduled" &&
			!existing.progressSeen &&
			existing.delayElapsed &&
			existing.turnId === undefined;
		if (existing && !existing.retired && existing.phase !== "failed" && !staleScheduled) {
			if (!this.enabledFor(conversationId, parentId)) void this.clear(conversationId);
			return;
		}
		if (existing) void this.clear(conversationId);
		if (!this.enabledFor(conversationId, parentId)) return;
		this.#scheduleEntry(conversationId, this.now(), turnId);
	}

	#scheduleEntry(conversationId: string, armedAt: number, turnId?: string | null): StatusMessageEntry {
		const entry: StatusMessageEntry = {
			conversationId,
			channelId: conversationId,
			armedAt,
			...(typeof turnId === "string" && turnId.length > 0 ? { turnId } : {}),
			activity: undefined,
			elapsedMs: 0,
			phase: "scheduled",
			progressSeen: false,
			delayElapsed: false,
			lastRenderedAt: 0,
			retired: false,
			chain: Promise.resolve(),
		};
		this.#entries.set(conversationId, entry);
		const delayMs = this.config?.delayMs ?? DEFAULT_STATUS_MESSAGE_DELAY_MS;
		const remainingMs = Math.max(0, delayMs - Math.max(0, this.now() - armedAt));
		if (remainingMs === 0) {
			entry.delayElapsed = true;
			return entry;
		}
		const timer = setTimeout(() => {
			entry.delayTimer = undefined;
			entry.delayElapsed = true;
			if (entry.progressSeen) void this.#enqueue(entry, () => this.#post(entry));
		}, remainingMs);
		timer.unref?.();
		entry.delayTimer = timer;
		return entry;
	}

	async update(progress: ChatProgressPayload): Promise<void> {
		if (progress.origin.platform !== "discord") return;
		const conversationId = progress.origin.conversationId;
		if (progress.final || progress.statusMessageAllowed !== true) {
			await this.clear(conversationId);
			return;
		}
		// Claim liveness synchronously before any await so a concurrent orphan
		// sweep or final-clear cannot delete a status message this live progress
		// frame is about to reattach.
		this.#liveProgressConversations.add(conversationId);
		const clearEpoch = this.#clearEpochs.get(conversationId) ?? 0;
		// The adapter is still connected and heartbeating: retry any unresolved
		// pending send reconciliation for this conversation before rendering.
		await this.#reconcilePendingSends(conversationId);
		if ((this.#clearEpochs.get(conversationId) ?? 0) !== clearEpoch) return;
		let entry = this.#entries.get(conversationId);
		if (!entry || entry.retired) {
			if (!this.enabledFor(conversationId, progress.origin.parentId)) {
				this.#liveProgressConversations.delete(conversationId);
				await this.#clearPersistedConversation(conversationId);
				return;
			}
			// A restarted adapter has no in-memory entry during a gateway-owned
			// turn. Reattach the persisted status message from this progress frame
			// instead of leaving it orphaned or posting a duplicate. A restart that
			// happened before the delay elapsed (or an authoritative allowed=false
			// frame that cleared the entry) has no persisted message to adopt, so
			// schedule a fresh entry anchored to the turn's elapsed clock.
			const adopted = await this.#adoptPersisted(conversationId, progress);
			if ((this.#clearEpochs.get(conversationId) ?? 0) !== clearEpoch) return;
			// A concurrent progress frame may have installed the entry meanwhile;
			// replacing it would post a second message for the same turn.
			const installed = this.#entries.get(conversationId);
			entry = installed && !installed.retired ? installed : adopted;
			if (entry) {
				this.#entries.set(conversationId, entry);
			} else {
				entry = this.#scheduleEntry(conversationId, this.now() - Math.max(0, progress.elapsedMs), progress.turnId);
			}
		}
		if (!entry || entry.retired) return;
		if (entry.turnId !== undefined && entry.turnId !== progress.turnId) {
			// A different authoritative turn id means the old entry survived a
			// missed final frame; this is a genuine new turn, not a steer. Anchor
			// the fresh delay to the turn's own start, not the re-arm time.
			const armedAt = this.now() - Math.max(0, progress.elapsedMs);
			if (!this.enabledFor(conversationId, progress.origin.parentId)) {
				void this.clear(conversationId);
				return;
			}
			this.#retireReplacedEntry(conversationId, entry);
			entry = this.#scheduleEntry(conversationId, armedAt, progress.turnId);
		}
		entry.turnId = progress.turnId;
		entry.progressSeen = true;
		entry.activity = progress.activity;
		entry.elapsedMs = Math.max(0, progress.elapsedMs);
		if (entry.phase === "scheduled") {
			// A pending send that was unresolved on an earlier frame may have
			// reconciled into a persisted message since. Adopt that recovered id
			// instead of posting a replacement while the original is visible.
			const adopted = await this.#adoptPersistedIntoEntry(entry, progress.turnId);
			if (entry.retired || this.#entries.get(conversationId) !== entry) return;
			if (!adopted) {
				// Fail closed: post only after at least one gateway progress frame has
				// carried the authoritative room safety decision.
				if (entry.delayElapsed) await this.#enqueue(entry, () => this.#post(entry));
				return;
			}
		}
		if (entry.phase === "posting") return;
		if (entry.phase !== "posted") return;
		if (entry.messageId && this.#recoveredMessageIds.size > 0) {
			// History can surface an earlier send after a scan reported it absent and
			// a replacement was posted. Keep only the message this turn is editing.
			await this.#discardStalePersisted(await this.#store.messagesForConversation(conversationId), entry.messageId);
			if (entry.retired || this.#entries.get(conversationId) !== entry) return;
		}
		const rendered = renderStatusActivity(entry.activity);
		if (rendered === entry.lastRenderedActivity) {
			if (entry.editTimer) {
				clearTimeout(entry.editTimer);
				entry.editTimer = undefined;
			}
			return;
		}
		await this.#scheduleEdit(entry);
	}

	#pendingOwnedByLiveEntry(pending: PersistedPendingStatusSend): boolean {
		const entry = this.#entries.get(pending.conversationId);
		if (!entry || entry.retired) return false;
		return entry.pendingNonce === pending.nonce;
	}

	#retireEntry(conversationId: string, entry: StatusMessageEntry): void {
		if (this.#entries.get(conversationId) === entry) this.#entries.delete(conversationId);
		entry.retired = true;
		entry.pendingNonce = undefined;
		if (entry.delayTimer) {
			clearTimeout(entry.delayTimer);
			entry.delayTimer = undefined;
		}
		if (entry.editTimer) {
			clearTimeout(entry.editTimer);
			entry.editTimer = undefined;
		}
	}

	async #markPendingForRecoveryDeletion(conversationId: string): Promise<void> {
		for (const pending of await this.#store.pendingEntries()) {
			if (pending.conversationId !== conversationId) continue;
			// A replacement turn can begin posting while the retired turn's
			// deferred cleanup is still running; keep its in-flight send so
			// recovery never deletes the new turn's message.
			if (this.#pendingOwnedByLiveEntry(pending)) continue;
			this.#pendingDeleteOnRecovery.add(pending.nonce);
		}
	}

	async #cleanupRetiredEntry(conversationId: string, entry: StatusMessageEntry, keepLiveTurn: boolean): Promise<void> {
		await this.#enqueue(entry, () => this.#deleteEntry(entry));
		// Turn end is also a reconciliation point for an ambiguous pending send:
		// settle it first so any accepted post becomes a persisted record, then
		// delete records this conversation no longer owns. Skip the entry's own id:
		// a failed delete already retained its record for startup retry.
		await this.#reconcilePendingSends(conversationId);
		await this.#clearPersistedConversation(conversationId, entry.messageId, keepLiveTurn);
		await this.#markPendingForRecoveryDeletion(conversationId);
	}

	/**
	 * Retires one turn's entry while a replacement turn takes over the same
	 * conversation. Unlike {@link clear}, this keeps the conversation's
	 * live-progress marker intact so the replacement turn's in-flight send and
	 * persisted status stay owned until that turn actually ends, while still
	 * deleting the retired turn's own persisted records.
	 */
	#retireReplacedEntry(conversationId: string, entry: StatusMessageEntry): void {
		this.#clearEpochs.set(conversationId, (this.#clearEpochs.get(conversationId) ?? 0) + 1);
		this.#retireEntry(conversationId, entry);
		void this.#cleanupRetiredEntry(conversationId, entry, true).catch((error: unknown) => {
			this.log.error(`Discord status message retired turn cleanup failed for ${conversationId}: ${errorText(error)}`);
		});
	}

	async clear(conversationId: string): Promise<void> {
		this.#liveProgressConversations.delete(conversationId);
		this.#clearEpochs.set(conversationId, (this.#clearEpochs.get(conversationId) ?? 0) + 1);
		const entry = this.#entries.get(conversationId);
		if (!entry) {
			// Turn end can arrive before a restarted adapter adopts a persisted
			// status (e.g., the turn ends inside the first heartbeat window).
			await this.#reconcilePendingSends(conversationId);
			await this.#clearPersistedConversation(conversationId);
			await this.#markPendingForRecoveryDeletion(conversationId);
			return;
		}
		this.#retireEntry(conversationId, entry);
		await this.#cleanupRetiredEntry(conversationId, entry, false);
	}

	/**
	 * Reconciles crash-interrupted sends and removes persisted status messages
	 * that no live turn owns. Pending sends are matched against recent
	 * bot-authored channel history first. When the gateway supplies the live
	 * conversation set, non-live records are swept immediately; otherwise
	 * deletion is deferred by the orphan reconcile window so a restarted adapter
	 * can reattach a message from its next progress frame. Failed deletions are
	 * retried, logged, and retained for the next attempt.
	 */
	async cleanupOrphans(options?: {
		readonly liveConversations?: ReadonlySet<string>;
	}): Promise<{ readonly deleted: number; readonly failed: number }> {
		this.#orphanLiveConversations = options?.liveConversations ? new Set(options.liveConversations) : undefined;
		const pending = await this.#reconcilePendingSends();
		if (options?.liveConversations) {
			const sweep = await this.#sweepOrphans(options.liveConversations);
			return { deleted: sweep.deleted, failed: sweep.failed + pending.failed };
		}
		if (this.#orphanReconcileMs <= 0) {
			const sweep = await this.#sweepOrphans();
			return { deleted: sweep.deleted, failed: sweep.failed + pending.failed };
		}
		this.#scheduleOrphanSweep();
		return { deleted: 0, failed: pending.failed };
	}

	#scheduleOrphanSweep(): void {
		const delay = Math.max(0, this.#orphanReconcileMs);
		const run = (async () => {
			if (delay > 0) {
				await new Promise<void>((resolve) => {
					const timer = setTimeout(resolve, delay);
					timer.unref?.();
				});
			}
			await this.#sweepOrphans();
		})().catch((error: unknown) => {
			this.log.error(`Discord status message orphan sweep failed: ${errorText(error)}`);
		});
		this.#orphanSweeps.add(run);
		void run.finally(() => this.#orphanSweeps.delete(run));
	}

	#isMessageLiveOwned(messageId: string, conversationId: string, liveConversations?: ReadonlySet<string>): boolean {
		if (liveConversations?.has(conversationId)) return true;
		if (this.#liveProgressConversations.has(conversationId)) return true;
		return this.#activeMessageIds().has(messageId);
	}

	async #sweepOrphans(
		liveConversations?: ReadonlySet<string>,
	): Promise<{ readonly deleted: number; readonly failed: number }> {
		const persisted = await this.#store.entries();
		let deleted = 0;
		let failed = 0;
		for (const [messageId, target] of persisted) {
			if (this.#isMessageLiveOwned(messageId, target.conversationId, liveConversations)) continue;
			try {
				await this.#effortDelete(() =>
					this.#deletePersisted(target.channelId, messageId, () =>
						this.#isMessageLiveOwned(messageId, target.conversationId, liveConversations),
					),
				);
				await this.#store.forget(messageId);
				this.#recoveredMessageIds.delete(messageId);
				deleted++;
			} catch (error) {
				if (error instanceof StatusMessageDeleteAborted) continue;
				failed++;
				this.log.error(
					`Discord status message orphan cleanup failed for message=${messageId} channel=${target.channelId}: ${errorText(error)}`,
				);
			}
		}
		return { deleted, failed };
	}

	#activeMessageIds(): Set<string> {
		const active = new Set<string>();
		for (const entry of this.#entries.values()) if (entry.messageId) active.add(entry.messageId);
		return active;
	}

	#botUserId(): string | undefined {
		return nonEmptyString(this.options.botUserId?.()) ?? statusMessageUserId(this.discord.user);
	}

	async #reconcilePendingSends(
		conversationId?: string,
	): Promise<{ readonly failed: number; readonly remaining: number; readonly settled: number }> {
		const run = this.#pendingReconcileChain.then(() => this.#runReconcilePendingSends(conversationId));
		this.#pendingReconcileChain = run.then(
			() => undefined,
			() => undefined,
		);
		return await run;
	}

	async #runReconcilePendingSends(
		conversationId?: string,
	): Promise<{ readonly failed: number; readonly remaining: number; readonly settled: number }> {
		let failed = 0;
		let settled = 0;
		for (const pending of await this.#store.pendingEntries()) {
			if (conversationId !== undefined && pending.conversationId !== conversationId) continue;
			const result = await this.#reconcilePendingSend(pending);
			if (result.failed) failed++;
			if (result.settled) settled++;
		}
		const remaining = (await this.#store.pendingEntries()).length;
		if (remaining > 0) this.#schedulePendingRetry();
		else this.#cancelPendingRetry();
		return { failed, remaining, settled };
	}

	#schedulePendingRetry(): void {
		if (this.#pendingRetryTimer) return;
		const delay = Math.max(1, this.#pendingReconcileRetryMs);
		const timer = setTimeout(() => {
			this.#pendingRetryTimer = undefined;
			void this.#retryPendingReconciliation();
		}, delay);
		timer.unref?.();
		this.#pendingRetryTimer = timer;
	}

	async #retryPendingReconciliation(): Promise<void> {
		let result: { readonly failed: number; readonly remaining: number; readonly settled: number };
		try {
			result = await this.#reconcilePendingSends();
		} catch (error) {
			this.log.error(`Discord status message pending reconciliation failed: ${errorText(error)}`);
			return;
		}
		if (result.settled === 0) return;
		// The initial orphan sweep ran before this send was recovered. Once the
		// pending identity settles into a persisted message id, run the same
		// liveness-aware cleanup so a turn that ended while the adapter was down
		// cannot leave the recovered message visible until another restart.
		await this.#sweepRecoveredOrphans();
	}

	async #sweepRecoveredOrphans(): Promise<void> {
		if (this.#orphanLiveConversations !== undefined) {
			await this.#trackedSweepOrphans(this.#orphanLiveConversations);
			return;
		}
		if (this.#orphanReconcileMs <= 0) {
			await this.#trackedSweepOrphans();
			return;
		}
		// No gateway liveness snapshot: keep the deferred window so a live turn's
		// next progress frame can adopt the recovered message first.
		this.#scheduleOrphanSweep();
	}

	async #trackedSweepOrphans(liveConversations?: ReadonlySet<string>): Promise<void> {
		const run = this.#sweepOrphans(liveConversations).then(
			() => undefined,
			(error: unknown) => {
				this.log.error(`Discord status message orphan sweep failed: ${errorText(error)}`);
			},
		);
		this.#orphanSweeps.add(run);
		try {
			await run;
		} finally {
			this.#orphanSweeps.delete(run);
		}
	}

	#cancelPendingRetry(): void {
		if (!this.#pendingRetryTimer) return;
		clearTimeout(this.#pendingRetryTimer);
		this.#pendingRetryTimer = undefined;
	}

	async #scanPendingSend(
		pending: PersistedPendingStatusSend,
	): Promise<
		| { readonly status: "found"; readonly messageId: string }
		| { readonly status: "unmatched" }
		| { readonly status: "scan-failed" }
	> {
		let channel: unknown;
		try {
			channel = await this.discord.channels.fetch(pending.channelId);
		} catch (error) {
			this.log.error(
				`Discord status message pending send lookup failed for channel=${pending.channelId}: ${errorText(error)}`,
			);
			return { status: "scan-failed" };
		}
		if (!isStatusMessageChannel(channel)) {
			this.log.error(
				`Discord status message pending send cannot scan channel=${pending.channelId}: channel history is unavailable`,
			);
			return { status: "scan-failed" };
		}
		const messages = channel.messages;
		const fetchHistory = messages?.fetch;
		if (!messages || typeof fetchHistory !== "function") {
			this.log.error(
				`Discord status message pending send cannot scan channel=${pending.channelId}: channel history is unavailable`,
			);
			return { status: "scan-failed" };
		}
		const botUserId = this.#botUserId();
		let before: string | undefined;
		let coveredRecordedWindow = false;
		for (let page = 0; page < PENDING_RECONCILE_MAX_PAGES; page++) {
			let fetched: unknown;
			try {
				fetched = await fetchHistory.call(messages, {
					limit: PENDING_RECONCILE_HISTORY_LIMIT,
					...(before ? { before } : {}),
				});
			} catch (error) {
				this.log.error(
					`Discord status message pending send history scan failed for channel=${pending.channelId}: ${errorText(error)}`,
				);
				return { status: "scan-failed" };
			}
			const values = collectionValues(fetched);
			const match = values.find((message) => matchesPendingStatusSend(message, pending, botUserId));
			const messageId = match ? statusMessageId(match) : undefined;
			if (messageId) return { status: "found", messageId };
			if (values.length < PENDING_RECONCILE_HISTORY_LIMIT) {
				coveredRecordedWindow = true;
				break;
			}
			const oldest = values.at(-1);
			const oldestId = statusMessageId(oldest);
			const oldestCreatedAt = statusMessageCreatedAt(oldest);
			if (oldestCreatedAt !== undefined && oldestCreatedAt <= pending.createdAt - PENDING_RECONCILE_TIME_WINDOW_MS) {
				coveredRecordedWindow = true;
				break;
			}
			if (!oldestId || oldestId === before) break;
			before = oldestId;
		}
		// If the scan could not reach the recorded send time (or the channel could
		// not be read), keep the pending identity for a later reconciliation.
		return coveredRecordedWindow ? { status: "unmatched" } : { status: "scan-failed" };
	}

	/** Reports whether reconciliation failed and whether a recovered message id was persisted. */
	async #reconcilePendingSend(
		pending: PersistedPendingStatusSend,
	): Promise<{ readonly failed: boolean; readonly settled: boolean }> {
		const scan = await this.#scanPendingSend(pending);
		if (scan.status === "scan-failed") {
			// Never discard an ambiguous identity on a failed scan: only a complete
			// history scan proving the post absent may drop it.
			this.#confirmedAbsentPendingNonces.delete(pending.nonce);
			return { failed: true, settled: false };
		}
		if (scan.status === "unmatched") {
			if (this.now() - pending.createdAt >= PENDING_RECONCILE_MAX_AGE_MS) {
				await this.#store.forgetPending(pending.nonce);
				this.#pendingDeleteOnRecovery.delete(pending.nonce);
				this.#confirmedAbsentPendingNonces.delete(pending.nonce);
			} else {
				// A complete history scan proved the post absent; retain the identity
				// for a later lookup without blocking a replacement status.
				this.#confirmedAbsentPendingNonces.add(pending.nonce);
			}
			return { failed: false, settled: false };
		}
		if (scan.status === "found") {
			this.#confirmedAbsentPendingNonces.delete(pending.nonce);
			if (this.#pendingDeleteOnRecovery.has(pending.nonce)) {
				if (this.#pendingOwnedByLiveEntry(pending)) {
					// The replacement turn claimed this send before its response
					// returned; keep the message and let settlePending persist it.
					this.#pendingDeleteOnRecovery.delete(pending.nonce);
				} else {
					try {
						await this.#effortDelete(() => this.#deletePersisted(pending.channelId, scan.messageId));
						await this.#store.forgetPending(pending.nonce);
						this.#pendingDeleteOnRecovery.delete(pending.nonce);
						return { failed: false, settled: false };
					} catch (error) {
						this.log.error(
							`Discord status message pending send cleanup failed for message=${scan.messageId}: ${errorText(error)}`,
						);
						return { failed: true, settled: false };
					}
				}
			}
		}
		try {
			await this.#store.settlePending(pending.nonce, scan.messageId, {
				conversationId: pending.conversationId,
				channelId: pending.channelId,
				...(pending.turnId ? { turnId: pending.turnId } : {}),
			});
			this.#recoveredMessageIds.add(scan.messageId);
			return { failed: false, settled: true };
		} catch (error) {
			this.log.error(
				`Discord status message pending send could not be recorded for message=${scan.messageId}: ${errorText(error)}`,
			);
			return { failed: true, settled: false };
		}
	}

	#matchPersistedForTurn(
		matches: readonly { readonly messageId: string; readonly message: PersistedStatusMessage }[],
		turnId: string | undefined,
	): { readonly messageId: string; readonly message: PersistedStatusMessage } | undefined {
		return (
			(turnId !== undefined ? matches.find(({ message }) => message.turnId === turnId) : undefined) ??
			matches.find(({ message }) => message.turnId === undefined)
		);
	}

	async #findPersistedForTurn(
		conversationId: string,
		turnId: string | undefined,
	): Promise<{ readonly messageId: string; readonly message: PersistedStatusMessage } | undefined> {
		const matches = await this.#store.messagesForConversation(conversationId);
		const match = this.#matchPersistedForTurn(matches, turnId);
		// Stale same-conversation records (for example a turn whose delete failed)
		// must not linger beside the live turn, and the live turn must adopt its own
		// record so a restart cannot post a duplicate.
		await this.#discardStalePersisted(matches, match?.messageId);
		return match;
	}

	/**
	 * Adopts a persisted status for a scheduled entry's turn before it posts. A
	 * just-recovered pending send wins over ordinary saved records, and any saved
	 * record for the turn (for example one kept alive by startup cleanup after a
	 * restart, then left behind when a follow-up armed an entry before the first
	 * progress frame) must be adopted instead of posting a second message.
	 */
	async #adoptPersistedIntoEntry(entry: StatusMessageEntry, turnId: string | undefined): Promise<boolean> {
		const matches = await this.#store.messagesForConversation(entry.conversationId);
		const recovered =
			this.#recoveredMessageIds.size > 0
				? matches.filter(({ messageId }) => this.#recoveredMessageIds.has(messageId))
				: [];
		const match = this.#matchPersistedForTurn(recovered, turnId) ?? this.#matchPersistedForTurn(matches, turnId);
		if (!match) return false;
		// A concurrent post may have claimed the entry during the store lookup.
		if (entry.retired || entry.phase !== "scheduled" || this.#entries.get(entry.conversationId) !== entry) return false;
		const now = this.now();
		const throttleMs = this.config?.editThrottleMs ?? DEFAULT_STATUS_MESSAGE_EDIT_THROTTLE_MS;
		this.#recoveredMessageIds.delete(match.messageId);
		entry.messageId = match.messageId;
		entry.message = undefined;
		entry.phase = "posted";
		entry.delayElapsed = true;
		entry.lastRenderedAt = now - throttleMs;
		return true;
	}

	async #hasUnresolvedPending(entry: StatusMessageEntry): Promise<boolean> {
		for (const pending of await this.#store.pendingEntries()) {
			if (this.#confirmedAbsentPendingNonces.has(pending.nonce)) continue;
			if (pending.conversationId !== entry.conversationId) continue;
			if (pending.turnId !== undefined && entry.turnId !== undefined && pending.turnId !== entry.turnId) continue;
			return true;
		}
		return false;
	}

	async #adoptPersisted(
		conversationId: string,
		progress: ChatProgressPayload,
	): Promise<StatusMessageEntry | undefined> {
		const match = await this.#findPersistedForTurn(conversationId, progress.turnId);
		if (!match) return undefined;
		this.#recoveredMessageIds.delete(match.messageId);
		const now = this.now();
		const throttleMs = this.config?.editThrottleMs ?? DEFAULT_STATUS_MESSAGE_EDIT_THROTTLE_MS;
		return {
			conversationId,
			channelId: match.message.channelId,
			armedAt: now - Math.max(0, progress.elapsedMs),
			...(match.message.turnId ? { turnId: match.message.turnId } : {}),
			activity: progress.activity,
			elapsedMs: Math.max(0, progress.elapsedMs),
			phase: "posted",
			progressSeen: true,
			delayElapsed: true,
			messageId: match.messageId,
			lastRenderedAt: now - throttleMs,
			retired: false,
			chain: Promise.resolve(),
		};
	}

	async #discardStalePersisted(
		matches: readonly { readonly messageId: string; readonly message: PersistedStatusMessage }[],
		keepMessageId: string | undefined,
	): Promise<void> {
		for (const match of matches) {
			if (match.messageId === keepMessageId) continue;
			if (this.#activeMessageIds().has(match.messageId)) continue;
			try {
				await this.#effortDelete(() =>
					this.#deletePersisted(match.message.channelId, match.messageId, () =>
						this.#activeMessageIds().has(match.messageId),
					),
				);
				await this.#store.forget(match.messageId);
				this.#recoveredMessageIds.delete(match.messageId);
			} catch (error) {
				if (error instanceof StatusMessageDeleteAborted) continue;
				this.log.error(
					`Discord status message stale cleanup failed for message=${match.messageId} channel=${match.message.channelId}: ${errorText(error)}`,
				);
			}
		}
	}

	#persistedMessageOwnedByLiveTurn(conversationId: string, messageId: string, turnId: string | undefined): boolean {
		if (this.#activeMessageIds().has(messageId)) return true;
		const liveEntry = this.#entries.get(conversationId);
		if (!liveEntry || liveEntry.retired) return false;
		const liveTurnId = nonEmptyString(liveEntry.turnId);
		// Without a known live turn id, fail closed and keep every persisted
		// record; a replacement turn's records are keyed by its turn id.
		if (liveTurnId === undefined) return true;
		return turnId === liveTurnId;
	}

	async #clearPersistedConversation(
		conversationId: string,
		skipMessageId?: string,
		keepLiveTurn = false,
	): Promise<void> {
		const isOwned = (messageId: string, message: PersistedStatusMessage): boolean =>
			keepLiveTurn
				? this.#persistedMessageOwnedByLiveTurn(conversationId, messageId, message.turnId)
				: this.#isMessageLiveOwned(messageId, conversationId);
		for (const match of await this.#store.messagesForConversation(conversationId)) {
			if (match.messageId === skipMessageId) continue;
			if (isOwned(match.messageId, match.message)) continue;
			try {
				await this.#effortDelete(() =>
					this.#deletePersisted(match.message.channelId, match.messageId, () =>
						isOwned(match.messageId, match.message),
					),
				);
				await this.#store.forget(match.messageId);
				this.#recoveredMessageIds.delete(match.messageId);
			} catch (error) {
				if (error instanceof StatusMessageDeleteAborted) continue;
				this.log.error(
					`Discord status message cleanup failed for message=${match.messageId} channel=${match.message.channelId}: ${errorText(error)}`,
				);
			}
		}
	}

	/** Test/operator seam: wait for queued status-message operations to settle. */
	async drain(): Promise<void> {
		for (let pass = 0; pass < 16; pass++) {
			if (this.#inflight.size === 0 && this.#orphanSweeps.size === 0) return;
			await Promise.all([...this.#inflight, ...this.#orphanSweeps]);
		}
	}

	#enqueue(entry: StatusMessageEntry, task: () => Promise<void>): Promise<void> {
		const next = entry.chain.then(task, task).catch((error: unknown) => {
			this.log.error(`Discord status message operation failed for ${entry.conversationId}: ${errorText(error)}`);
		});
		entry.chain = next;
		this.#inflight.add(next);
		void next.finally(() => this.#inflight.delete(next));
		return next;
	}

	#scheduleEdit(entry: StatusMessageEntry): Promise<void> {
		if (entry.retired || this.#entries.get(entry.conversationId) !== entry) return Promise.resolve();
		const throttleMs = this.config?.editThrottleMs ?? DEFAULT_STATUS_MESSAGE_EDIT_THROTTLE_MS;
		const sinceLast = this.now() - entry.lastRenderedAt;
		if (sinceLast >= throttleMs) {
			if (entry.editTimer) {
				clearTimeout(entry.editTimer);
				entry.editTimer = undefined;
			}
			return this.#enqueue(entry, () => this.#edit(entry));
		}
		if (entry.editTimer) return Promise.resolve();
		const timer = setTimeout(() => {
			entry.editTimer = undefined;
			void this.#enqueue(entry, () => this.#edit(entry));
		}, throttleMs - sinceLast);
		timer.unref?.();
		entry.editTimer = timer;
		return Promise.resolve();
	}

	async #post(entry: StatusMessageEntry): Promise<void> {
		if (
			entry.retired ||
			this.#entries.get(entry.conversationId) !== entry ||
			entry.phase !== "scheduled" ||
			!entry.progressSeen
		)
			return;
		// A crash-interrupted send for this turn may already be visible even though
		// history reconciliation has not confirmed it yet. Do not post a replacement
		// that would remain beside the recovered original.
		if (await this.#hasUnresolvedPending(entry)) return;
		// Reconciliation may have persisted the original send since the last frame;
		// adopt it instead of creating a duplicate.
		if (await this.#adoptPersistedIntoEntry(entry, entry.turnId)) {
			if (!entry.retired && this.#entries.get(entry.conversationId) === entry) void this.#scheduleEdit(entry);
			return;
		}
		if (
			entry.retired ||
			this.#entries.get(entry.conversationId) !== entry ||
			entry.phase !== "scheduled" ||
			!entry.progressSeen
		)
			return;
		entry.phase = "posting";
		const rendered = renderStatusActivity(entry.activity);
		const elapsedMs = Math.max(entry.elapsedMs, this.now() - entry.armedAt);
		const content = formatStatusMessage(entry.activity, elapsedMs);
		const nonce = statusMessageNonceForSend(entry);
		const persisted: PersistedStatusMessage = {
			conversationId: entry.conversationId,
			channelId: entry.channelId,
			...(entry.turnId ? { turnId: entry.turnId } : {}),
		};
		try {
			const channel = await this.discord.channels.fetch(entry.channelId);
			if (!isStatusMessageChannel(channel))
				throw new Error(`Discord channel ${entry.channelId} cannot receive messages`);
			if (entry.retired || this.#entries.get(entry.conversationId) !== entry) return;
			// Persist the recoverable send identity before touching Discord. A crash
			// after Discord accepts the post but before the id is stored leaves this
			// record for startup reconciliation against recent bot-authored history.
			const pending: PersistedPendingStatusSend = {
				...persisted,
				nonce,
				content,
				createdAt: this.now(),
			};
			entry.pendingNonce = nonce;
			await this.#store.rememberPending(pending, this.now() - PENDING_RECONCILE_MAX_AGE_MS);
			// clear() can retire the entry while the pending identity is being
			// persisted; never post after that turn-end decision.
			if (entry.retired || this.#entries.get(entry.conversationId) !== entry) {
				entry.pendingNonce = undefined;
				await this.#store.forgetPending(nonce);
				return;
			}
			let sent: unknown;
			try {
				sent = await channel.send({
					content,
					allowedMentions: { parse: [] },
					nonce,
					enforceNonce: true,
				});
			} catch (sendError) {
				entry.pendingNonce = undefined;
				// The send response may have been lost after Discord accepted the post.
				// Reconcile immediately so the same process does not leave an orphan or
				// a stale pending identity until restart; an unmatched scan retains the
				// record for bounded retry because history may not have surfaced it yet.
				const scan = await this.#scanPendingSend(pending);
				if (scan.status === "unmatched") this.#confirmedAbsentPendingNonces.add(nonce);
				else this.#confirmedAbsentPendingNonces.delete(nonce);
				let pendingCleared = false;
				if (scan.status === "found") {
					try {
						await this.#effortDelete(() => this.#deletePersisted(entry.channelId, scan.messageId));
						await this.#store.forgetPending(nonce);
						pendingCleared = true;
					} catch (deleteError) {
						if (!isGoneError(deleteError)) {
							this.log.error(
								`Discord status message post cleanup failed for ${entry.conversationId} message=${scan.messageId} after lost send response: ${errorText(deleteError)}`,
							);
						} else {
							await this.#store.forgetPending(nonce);
							pendingCleared = true;
						}
					}
				}
				if (!pendingCleared) {
					this.#pendingDeleteOnRecovery.add(nonce);
					this.#schedulePendingRetry();
				}
				throw sendError;
			}
			const messageId = statusMessageId(sent);
			if (messageId) {
				entry.messageId = messageId;
				if (isStatusMessageTarget(sent)) entry.message = sent;
				try {
					await this.#store.settlePending(nonce, messageId, persisted);
					entry.pendingNonce = undefined;
				} catch (storeError) {
					// Discord accepted the send but the id was not persisted. Delete the
					// message immediately; if that fails keep it in memory so the normal
					// turn-end clear retries the delete. The pending send record stays for
					// the next startup reconciliation.
					try {
						await this.#deleteMessage(entry);
					} catch (deleteError) {
						if (!isGoneError(deleteError)) {
							this.log.error(
								`Discord status message post cleanup failed for ${entry.conversationId} message=${messageId} after store persist failure: ${errorText(deleteError)}`,
							);
							entry.lastRenderedActivity = rendered;
							entry.lastRenderedAt = this.now();
							entry.phase = "posted";
							this.#schedulePendingRetry();
							return;
						}
					}
					entry.messageId = undefined;
					entry.message = undefined;
					await this.#store.forgetPending(nonce);
					entry.pendingNonce = undefined;
					entry.phase = "failed";
					this.log.error(
						`Discord status message post rolled back for ${entry.conversationId} message=${messageId} after store persist failure: ${errorText(storeError)}`,
					);
					return;
				}
			} else {
				if (isStatusMessageTarget(sent)) entry.message = sent;
				await this.#store.forgetPending(nonce);
				entry.pendingNonce = undefined;
			}
			entry.lastRenderedActivity = rendered;
			entry.lastRenderedAt = this.now();
			entry.phase = "posted";
			if (!entry.retired) {
				const current = renderStatusActivity(entry.activity);
				if (current !== rendered) void this.#scheduleEdit(entry);
			}
		} catch (error) {
			entry.pendingNonce = undefined;
			entry.phase = "failed";
			this.log.error(`Discord status message post failed for ${entry.conversationId}: ${errorText(error)}`);
		}
	}

	async #edit(entry: StatusMessageEntry): Promise<void> {
		if (entry.retired || this.#entries.get(entry.conversationId) !== entry) return;
		if (entry.phase !== "posted") return;
		const rendered = renderStatusActivity(entry.activity);
		if (rendered === entry.lastRenderedActivity) return;
		const content = formatStatusMessage(entry.activity, entry.elapsedMs);
		try {
			await this.#editMessage(entry, content);
		} catch (error) {
			this.log.error(`Discord status message edit failed for ${entry.conversationId}: ${errorText(error)}`);
		}
		// Whether the edit landed or failed, remember the attempted activity so
		// clock-only heartbeats never turn into an edit retry storm.
		entry.lastRenderedActivity = rendered;
		entry.lastRenderedAt = this.now();
	}

	async #deleteEntry(entry: StatusMessageEntry): Promise<void> {
		if (!entry.messageId && !entry.message) return;
		try {
			await this.#effortDelete(() => this.#deleteMessage(entry));
			if (entry.messageId) await this.#store.forget(entry.messageId);
		} catch (error) {
			const retries = this.config?.deleteRetries ?? DEFAULT_STATUS_MESSAGE_DELETE_RETRIES;
			this.log.error(
				`Discord status message delete failed for ${entry.conversationId} message=${entry.messageId ?? "unknown"} after ${retries + 1} attempts: ${errorText(error)}`,
			);
		}
	}

	async #effortDelete(deleteFn: () => Promise<void>): Promise<void> {
		const retries = this.config?.deleteRetries ?? DEFAULT_STATUS_MESSAGE_DELETE_RETRIES;
		const retryDelayMs = this.config?.deleteRetryDelayMs ?? DEFAULT_STATUS_MESSAGE_DELETE_RETRY_DELAY_MS;
		let lastError: unknown;
		for (let attempt = 0; attempt <= retries; attempt++) {
			try {
				await deleteFn();
				return;
			} catch (error) {
				if (error instanceof StatusMessageDeleteAborted) throw error;
				if (isGoneError(error)) return;
				lastError = error;
				if (attempt < retries) await new Promise((resolve) => setTimeout(resolve, retryDelayMs));
			}
		}
		throw lastError;
	}

	async #deleteMessage(entry: StatusMessageEntry): Promise<void> {
		if (entry.message && typeof entry.message.delete === "function") {
			await entry.message.delete();
			return;
		}
		if (!entry.messageId) return;
		await this.#deletePersisted(entry.channelId, entry.messageId);
	}

	async #deletePersisted(channelId: string, messageId: string, shouldAbort?: () => boolean): Promise<void> {
		if (shouldAbort?.()) throw new StatusMessageDeleteAborted();
		const raw = await this.discord.channels.fetch(channelId);
		if (shouldAbort?.()) throw new StatusMessageDeleteAborted();
		if (!isStatusMessageChannel(raw)) throw new Error(`Discord channel ${channelId} cannot receive messages`);
		const messages = raw.messages;
		if (messages && typeof messages.delete === "function") {
			if (shouldAbort?.()) throw new StatusMessageDeleteAborted();
			await messages.delete(messageId);
			return;
		}
		if (messages && typeof messages.fetch === "function") {
			const message = await messages.fetch(messageId);
			if (shouldAbort?.()) throw new StatusMessageDeleteAborted();
			if (message === undefined || message === null) return;
			if (isStatusMessageTarget(message) && typeof message.delete === "function") {
				await message.delete();
				return;
			}
		}
		throw new Error(`Discord message ${messageId} cannot be deleted from channel ${channelId}`);
	}

	async #editMessage(entry: StatusMessageEntry, content: string): Promise<void> {
		// Edits recompute mentions when allowed_mentions is omitted, so every edit
		// must repeat the create-time suppression; the client supplies no default.
		const payload: StatusMessageEditPayload = { content, allowedMentions: { parse: [] } };
		if (entry.message && typeof entry.message.edit === "function") {
			await entry.message.edit(payload);
			return;
		}
		if (!entry.messageId) throw new Error("Discord status message has no id to edit");
		const raw = await this.discord.channels.fetch(entry.channelId);
		if (!isStatusMessageChannel(raw)) throw new Error(`Discord channel ${entry.channelId} cannot receive messages`);
		const messages = raw.messages;
		if (messages && typeof messages.fetch === "function") {
			const message = await messages.fetch(entry.messageId);
			if (isStatusMessageTarget(message) && typeof message.edit === "function") {
				await message.edit(payload);
				entry.message = message;
				return;
			}
		}
		if (messages && typeof messages.edit === "function") {
			await messages.edit(entry.messageId, payload);
			return;
		}
		throw new Error(`Discord message ${entry.messageId} cannot be edited in channel ${entry.channelId}`);
	}
}
