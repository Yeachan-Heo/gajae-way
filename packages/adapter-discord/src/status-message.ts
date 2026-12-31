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

/** Durable runtime state lives next to the Discord recovery cursor. */
export function statusMessageStorePath(home: string = adapterHome()): string {
	return join(home, "adapters", "discord", "status-messages.json");
}

/**
 * A status message is never posted in a room configured to admit bot-authored
 * chatter. In those multi-bot rooms another bot would see it as input; the
 * opt-in feature yields to collaboration safety instead.
 */
export function statusMessageAllowedForChannel(policy: DiscordChannelPolicy | undefined): boolean {
	return !channelPolicyAdmitsBotChatter(policy);
}

/** Human-readable current activity, bounded because it lands in a chat message. */
export function renderStatusActivity(activity: ChatProgressActivity | undefined): string {
	if (!activity) return "Working";
	if (activity.kind === "tool") {
		// Public rooms must not see raw argument summaries (paths, commands).
		// `detail` is only safe to render when the gateway classified it as the
		// model's own stated intent.
		if (activity.detail && activity.detailSource === "intent") return activity.detail;
		return activity.label || "tool";
	}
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
}

/** Minimal structural slice of a Discord message the status tracker edits/deletes. */
export interface StatusMessageTarget {
	edit?(content: string): Promise<unknown>;
	delete?(): Promise<unknown>;
}

export interface StatusMessageChannel {
	send(payload: { content: string; allowedMentions?: { parse: readonly string[] } }): Promise<unknown>;
	messages?: {
		fetch?(id: string): Promise<unknown>;
		edit?(id: string, payload: { content: string }): Promise<unknown>;
		delete?(id: string): Promise<unknown>;
	};
}

export interface StatusMessageDiscordLike {
	channels: { fetch(id: string): Promise<unknown> };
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
	#loaded: Promise<void> | undefined;
	#saving: Promise<void> = Promise.resolve();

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
		if (typeof parsed !== "object" || parsed === null || !("messages" in parsed)) return;
		const messages = (parsed as { messages?: unknown }).messages;
		if (typeof messages !== "object" || messages === null || Array.isArray(messages)) return;
		for (const [messageId, value] of Object.entries(messages)) {
			if (!messageId || typeof value !== "object" || value === null || Array.isArray(value)) continue;
			const entry = value as { conversationId?: unknown; channelId?: unknown };
			if (typeof entry.conversationId !== "string" || entry.conversationId.length === 0) continue;
			const channelId =
				typeof entry.channelId === "string" && entry.channelId.length > 0 ? entry.channelId : entry.conversationId;
			this.#messages.set(messageId, { conversationId: entry.conversationId, channelId });
		}
	}

	async entries(): Promise<readonly (readonly [string, PersistedStatusMessage])[]> {
		await this.ensureLoaded();
		return [...this.#messages.entries()];
	}

	async remember(messageId: string, entry: PersistedStatusMessage): Promise<void> {
		await this.ensureLoaded();
		this.#messages.set(messageId, entry);
		await this.#save();
	}

	async forget(messageId: string): Promise<void> {
		await this.ensureLoaded();
		if (!this.#messages.delete(messageId)) return;
		try {
			await this.#save();
		} catch {
			// #save already logged the persist failure; the Discord message is gone
			// and any stale durable record is retried by startup cleanup.
		}
	}

	async #save(): Promise<void> {
		const payload = {
			version: 1,
			messages: Object.fromEntries(this.#messages),
		};
		let failure: unknown;
		const run = this.#saving.then(async () => {
			try {
				await atomicWriteFile(this.path, `${JSON.stringify(payload, null, "\t")}\n`);
			} catch (error) {
				failure = error;
				this.log.error(`Discord status message store persist failed at ${this.path}: ${errorText(error)}`);
			}
		});
		this.#saving = run;
		await run;
		if (failure !== undefined) throw failure;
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
	readonly #inflight = new Set<Promise<void>>();
	readonly #store: StatusMessageStore;

	constructor(
		readonly discord: StatusMessageDiscordLike,
		readonly log: Pick<Console, "error"> = console,
		readonly now: () => number = Date.now,
		readonly config: DiscordStatusMessageConfig | undefined = undefined,
		readonly channels: Readonly<Record<string, DiscordChannelPolicy>> = {},
		readonly storePath: string = statusMessageStorePath(),
	) {
		this.#store = new StatusMessageStore(storePath, log);
	}

	#enabledFor(conversationId: string, parentId?: string): boolean {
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
			if (!this.#enabledFor(conversationId, parentId)) void this.clear(conversationId);
			return;
		}
		if (existing) void this.clear(conversationId);
		if (!this.#enabledFor(conversationId, parentId)) return;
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
		let entry = this.#entries.get(conversationId);
		if (!entry || entry.retired) return;
		if (entry.turnId !== undefined && entry.turnId !== progress.turnId) {
			// A different authoritative turn id means the old entry survived a
			// missed final frame; this is a genuine new turn, not a steer. Anchor
			// the fresh delay to the turn's own start, not the re-arm time.
			const armedAt = this.now() - Math.max(0, progress.elapsedMs);
			void this.clear(conversationId);
			if (!this.#enabledFor(conversationId, progress.origin.parentId)) return;
			entry = this.#scheduleEntry(conversationId, armedAt, progress.turnId);
		}
		entry.turnId = progress.turnId;
		entry.progressSeen = true;
		entry.activity = progress.activity;
		entry.elapsedMs = Math.max(0, progress.elapsedMs);
		if (entry.phase === "scheduled") {
			// Fail closed: post only after at least one gateway progress frame has
			// carried the authoritative room safety decision.
			if (entry.delayElapsed) await this.#enqueue(entry, () => this.#post(entry));
			return;
		}
		if (entry.phase === "posting") return;
		if (entry.phase !== "posted") return;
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

	async clear(conversationId: string): Promise<void> {
		const entry = this.#entries.get(conversationId);
		if (!entry) return;
		this.#entries.delete(conversationId);
		entry.retired = true;
		if (entry.delayTimer) {
			clearTimeout(entry.delayTimer);
			entry.delayTimer = undefined;
		}
		if (entry.editTimer) {
			clearTimeout(entry.editTimer);
			entry.editTimer = undefined;
		}
		await this.#enqueue(entry, () => this.#deleteEntry(entry));
	}

	/**
	 * Deletes persisted status messages that no live turn owns. Called on
	 * adapter startup after Discord is ready; failed deletions are retried,
	 * logged, and retained in the store for the next attempt.
	 */
	async cleanupOrphans(): Promise<{ readonly deleted: number; readonly failed: number }> {
		const persisted = await this.#store.entries();
		const active = new Set<string>();
		for (const entry of this.#entries.values()) if (entry.messageId) active.add(entry.messageId);
		let deleted = 0;
		let failed = 0;
		for (const [messageId, target] of persisted) {
			if (active.has(messageId)) continue;
			try {
				await this.#effortDelete(() => this.#deletePersisted(target.channelId, messageId));
				await this.#store.forget(messageId);
				deleted++;
			} catch (error) {
				failed++;
				this.log.error(
					`Discord status message orphan cleanup failed for message=${messageId} channel=${target.channelId}: ${errorText(error)}`,
				);
			}
		}
		return { deleted, failed };
	}

	/** Test/operator seam: wait for queued status-message operations to settle. */
	async drain(): Promise<void> {
		for (let pass = 0; pass < 16; pass++) {
			if (this.#inflight.size === 0) return;
			await Promise.all([...this.#inflight]);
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
		entry.phase = "posting";
		const rendered = renderStatusActivity(entry.activity);
		const elapsedMs = Math.max(entry.elapsedMs, this.now() - entry.armedAt);
		const content = formatStatusMessage(entry.activity, elapsedMs);
		try {
			const channel = await this.discord.channels.fetch(entry.channelId);
			if (!isStatusMessageChannel(channel))
				throw new Error(`Discord channel ${entry.channelId} cannot receive messages`);
			if (entry.retired || this.#entries.get(entry.conversationId) !== entry) return;
			const sent = await channel.send({ content, allowedMentions: { parse: [] } });
			const messageId = statusMessageId(sent);
			if (messageId) {
				entry.messageId = messageId;
				if (isStatusMessageTarget(sent)) entry.message = sent;
				try {
					await this.#store.remember(messageId, {
						conversationId: entry.conversationId,
						channelId: entry.channelId,
					});
				} catch (storeError) {
					// Discord accepted the send but the id was not persisted. Delete the
					// message immediately; if that fails keep it in memory so the normal
					// turn-end clear retries the delete.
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
							return;
						}
					}
					entry.messageId = undefined;
					entry.message = undefined;
					await this.#store.forget(messageId);
					entry.phase = "failed";
					this.log.error(
						`Discord status message post rolled back for ${entry.conversationId} message=${messageId} after store persist failure: ${errorText(storeError)}`,
					);
					return;
				}
			} else if (isStatusMessageTarget(sent)) {
				entry.message = sent;
			}
			entry.lastRenderedActivity = rendered;
			entry.lastRenderedAt = this.now();
			entry.phase = "posted";
			if (!entry.retired) {
				const current = renderStatusActivity(entry.activity);
				if (current !== rendered) void this.#scheduleEdit(entry);
			}
		} catch (error) {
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

	async #deletePersisted(channelId: string, messageId: string): Promise<void> {
		const raw = await this.discord.channels.fetch(channelId);
		if (!isStatusMessageChannel(raw)) throw new Error(`Discord channel ${channelId} cannot receive messages`);
		const messages = raw.messages;
		if (messages && typeof messages.delete === "function") {
			await messages.delete(messageId);
			return;
		}
		if (messages && typeof messages.fetch === "function") {
			const message = await messages.fetch(messageId);
			if (message === undefined || message === null) return;
			if (isStatusMessageTarget(message) && typeof message.delete === "function") {
				await message.delete();
				return;
			}
		}
		throw new Error(`Discord message ${messageId} cannot be deleted from channel ${channelId}`);
	}

	async #editMessage(entry: StatusMessageEntry, content: string): Promise<void> {
		if (entry.message && typeof entry.message.edit === "function") {
			await entry.message.edit(content);
			return;
		}
		if (!entry.messageId) throw new Error("Discord status message has no id to edit");
		const raw = await this.discord.channels.fetch(entry.channelId);
		if (!isStatusMessageChannel(raw)) throw new Error(`Discord channel ${entry.channelId} cannot receive messages`);
		const messages = raw.messages;
		if (messages && typeof messages.fetch === "function") {
			const message = await messages.fetch(entry.messageId);
			if (isStatusMessageTarget(message) && typeof message.edit === "function") {
				await message.edit(content);
				entry.message = message;
				return;
			}
		}
		if (messages && typeof messages.edit === "function") {
			await messages.edit(entry.messageId, { content });
			return;
		}
		throw new Error(`Discord message ${entry.messageId} cannot be edited in channel ${entry.channelId}`);
	}
}
