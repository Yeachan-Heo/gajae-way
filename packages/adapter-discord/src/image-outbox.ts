import { Buffer } from "node:buffer";
import { randomUUID } from "node:crypto";
import { mkdir, open, readFile, realpath, rename, stat, unlink } from "node:fs/promises";
import { dirname } from "node:path";
import type { OriginRef } from "@gajae-gateway/protocol";

export type PendingImage = {
	readonly messageId: string;
	readonly channelId: string;
	readonly request?: Readonly<Record<string, unknown>>;
	readonly terminal?: boolean;
	readonly completed?: boolean;
	readonly completedAt?: number;
	readonly createdAt?: number;
	readonly origin?: OriginRef;
	/** Attachment identity captured at admission, before preparation can fail. */
	readonly sourceIdentity?: string;
	/** Message text captured at admission, kept with sourceIdentity. */
	readonly sourceText?: string;
	readonly failureAt?: number;
	readonly audited?: boolean;
	/** The intent started as live ingress, so a retry may still select its destination. */
	readonly live?: boolean;
	/**
	 * Live image engagement gate: pending waits for the gateway probe, authorized
	 * permits preparation and delivery, retryable means the probe was unavailable
	 * and must run again, and declined is the durable preflight refusal that must
	 * only repair context and can never be promoted by a later policy change. A
	 * persisted intent with none of these predates the gate.
	 */
	readonly preflight?: "pending" | "authorized" | "retryable" | "declined";
	/** Gateway policy or adapter pre-send policy declined this send: no work ran, so no quota-charged tombstone. */
	readonly declined?: boolean;
	/**
	 * A durable preflight-declined disposition whose context-only ingestion has not
	 * been finalized. Retries and restart recovery must repair context only, never
	 * promote the message into an engaged image turn while this marker is present.
	 */
	readonly declinedPending?: boolean;
	/**
	 * A completed declined fence whose context repair was queued by gateway restore
	 * reconciliation. It keeps its dedupe-fence identity but blocks newer ingress
	 * through context-only ingestion or terminal refusal.
	 */
	readonly restoredContextPending?: boolean;
	/** Rejected by adapter policy before any gateway call: no gateway context row ever existed. */
	readonly adapterDeclined?: boolean;
	/**
	 * Fallback disposition for a declined image that could not join the bounded declined-fence
	 * budget. It keeps the same replay fence but is charged to its own bounded context-only
	 * evidence budget instead of evicting a live fence or dropping context-only ingestion.
	 */
	readonly contextOnly?: boolean;
	/**
	 * The gateway accepted this message id, but no durable source evidence proved
	 * which image payload it accepted. Keep the tombstone across restores so an
	 * image edited while offline can never replay as a fresh turn.
	 */
	readonly payloadUnknown?: boolean;
	/** A restore turned this completion into a replay target; it is already queued. */
	readonly restored?: boolean;
	readonly dm?: boolean;
	/**
	 * Parked on shared image-budget backpressure: no bytes are prepared and no
	 * authorization has been obtained, so it holds its own quota instead of the
	 * pool authorized images compete for.
	 */
	readonly deferred?: boolean;
};

export function imageReplayEvidence({ sourceIdentity, sourceText, origin }: PendingImage) {
	return {
		...(origin !== undefined ? { origin } : {}),
		...(sourceIdentity !== undefined ? { sourceIdentity } : {}),
		...(sourceText !== undefined ? { sourceText } : {}),
	};
}

const SNOWFLAKE = /^\d{1,20}$/;
/** New unresolved intents are refused past this bound; existing intents keep retrying. */
const MAX_UNRESOLVED_IMAGES = 1_000;
/**
 * One request can fill a frame of almost 1 MiB and every write rewrites the whole
 * journal, so unresolved requests are bounded in total bytes as well as in count.
 */
export const MAX_UNRESOLVED_IMAGE_BYTES = 64 * 1024 * 1024;
/** Terminal evidence is finite without eviction: admission backs off at these bounds. */
const MAX_TERMINAL_IMAGES_PER_CHANNEL = 500;
const MAX_TERMINAL_IMAGES = 10_000;
const MAX_COMPLETED_IMAGES = 10_000;
/**
 * A successful completion stays as restore evidence for the whole replay horizon, so
 * ordinary watermark progress does not free recent capacity. A per-channel share keeps
 * one noisy channel from consuming the shared global completion budget while the global
 * cap still bounds journal storage.
 */
const MAX_COMPLETED_IMAGES_PER_CHANNEL = 2_000;
/**
 * A row parked on shared-budget backpressure is not deliverable work: its bytes
 * were never prepared and the gateway has not been asked about it. It therefore
 * holds its own bound, so a member whose images are denied before authorization
 * cannot fill the pool that authorized images compete for. Overflow refuses
 * admission and dead-letters, which is the same contract as the work pool.
 */
const MAX_DEFERRED_IMAGES_PER_CHANNEL = 50;
const MAX_DEFERRED_IMAGES = 250;
/**
 * Declined sends keep dedupe evidence, not delivery evidence: they never charge
 * the completed quota and never keep another image's delivery evidence out. A
 * declined send creates no gateway inbound ledger row, so its tombstone is the
 * only thing that stops a restore or legacy rewind from replaying the message
 * as new work once policy changes. It must therefore outlive the 30-day replay
 * horizon and is never evicted by count; compacting it by message age is the
 * only safe removal because an aged-out message can never be rediscovered.
 *
 * Because fences are not silently evicted, growth is bounded on the admission
 * path instead: already-declined tombstones plus unresolved intents that could
 * still become declined share a separate row and byte budget, and both new
 * intents and new first-seen fences are refused past it. The quota is scoped
 * per channel as well as globally: one noisy channel can only exhaust its own
 * share, and cannot stop another channel from admitting images. This keeps the
 * journal's storage and rewrite cost bounded while preserving every live
 * dedupe fence.
 */
const MAX_DECLINED_IMAGES_PER_CHANNEL = 2_000;
const MAX_DECLINED_IMAGES = 10_000;
const MAX_DECLINED_BYTES_PER_CHANNEL = 512 * 1024;
const MAX_DECLINED_BYTES = 1024 * 1024;
// Preflight-authorized intents may settle as declined tombstones even when
// unengaged traffic has filled the ordinary fence budget. They reserve a
// bounded overflow share instead of bypassing capacity, and completion must
// enforce the ordinary fence bound or transfer the row to the context-only
// budget so aggregate declined count and byte limits stay hard bounds.
const MAX_PREFLIGHT_DECLINED_RESERVE_PER_CHANNEL = 50;
const MAX_PREFLIGHT_DECLINED_RESERVE = 250;
const MAX_PREFLIGHT_DECLINED_RESERVE_BYTES_PER_CHANNEL = 256 * 1024;
const MAX_PREFLIGHT_DECLINED_RESERVE_BYTES = 1024 * 1024;
// First-seen declines that overflow the fence budget are charged to a separate
// context-only budget with the same per-channel share and byte backpressure, so
// they stay durable without letting one channel exhaust delivery evidence.
const MAX_CONTEXT_ONLY_IMAGES_PER_CHANNEL = 2_000;
const MAX_CONTEXT_ONLY_IMAGES = 10_000;
const MAX_CONTEXT_ONLY_BYTES_PER_CHANNEL = 512 * 1024;
const MAX_CONTEXT_ONLY_BYTES = 1024 * 1024;
export const IMAGE_REPLAY_RETENTION_MS = 30 * 24 * 60 * 60 * 1000;

export class ImageOutboxCapacityError extends Error {
	constructor() {
		super("Image outbox admission bound reached");
		this.name = "ImageOutboxCapacityError";
	}
}

export class ImageOutboxClosedError extends Error {
	constructor() {
		super("Image outbox closed");
		this.name = "ImageOutboxClosedError";
	}
}
const DISCORD_EPOCH_MS = 1_420_070_400_000n;

function isRecord(value: unknown): value is Record<string, unknown> {
	return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isSnowflake(value: unknown): value is string {
	return typeof value === "string" && SNOWFLAKE.test(value);
}

function snowflakeTime(messageId: string): number {
	return Number((BigInt(messageId) >> 22n) + DISCORD_EPOCH_MS);
}

function validateEntry(value: unknown): asserts value is PendingImage {
	if (
		!isRecord(value) ||
		!isSnowflake(value.messageId) ||
		typeof value.channelId !== "string" ||
		value.channelId === "" ||
		("request" in value && !isRecord(value.request)) ||
		("terminal" in value && typeof value.terminal !== "boolean") ||
		("completed" in value && typeof value.completed !== "boolean") ||
		("completedAt" in value && typeof value.completedAt !== "number") ||
		("createdAt" in value && typeof value.createdAt !== "number") ||
		("origin" in value && !isRecord(value.origin)) ||
		("sourceIdentity" in value && typeof value.sourceIdentity !== "string") ||
		("sourceText" in value && typeof value.sourceText !== "string") ||
		("failureAt" in value && typeof value.failureAt !== "number") ||
		("audited" in value && typeof value.audited !== "boolean") ||
		("live" in value && typeof value.live !== "boolean") ||
		("preflight" in value &&
			!(
				value.preflight === "pending" ||
				value.preflight === "authorized" ||
				value.preflight === "retryable" ||
				value.preflight === "declined"
			)) ||
		("declined" in value && typeof value.declined !== "boolean") ||
		("declinedPending" in value && typeof value.declinedPending !== "boolean") ||
		("restoredContextPending" in value && typeof value.restoredContextPending !== "boolean") ||
		("adapterDeclined" in value && typeof value.adapterDeclined !== "boolean") ||
		("contextOnly" in value && typeof value.contextOnly !== "boolean") ||
		("restored" in value && typeof value.restored !== "boolean") ||
		("payloadUnknown" in value && typeof value.payloadUnknown !== "boolean") ||
		("deferred" in value && typeof value.deferred !== "boolean") ||
		("dm" in value && typeof value.dm !== "boolean") ||
		(value.declined === true && value.completed !== true) ||
		(value.payloadUnknown === true && (value.completed !== true || value.declined === true)) ||
		(value.declinedPending === true && (value.completed !== true || value.declined !== true)) ||
		(value.restoredContextPending === true && (value.completed !== true || value.declined !== true)) ||
		(value.contextOnly === true && (value.completed !== true || value.declined !== true)) ||
		(value.terminal === true && value.completed === true)
	) {
		throw new TypeError("Invalid pending image record");
	}
}

/**
 * Loads every readable entry and drops individual corrupt records. One damaged
 * record must not disable image delivery for the whole adapter, and the dropped
 * record's id is logged (never its payload).
 */
async function readEntries(path: string): Promise<{ entries: PendingImage[]; dropped: number }> {
	let contents: string;
	try {
		contents = await readFile(path, "utf8");
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ENOENT") return { entries: [], dropped: 0 };
		throw error;
	}
	const value: unknown = JSON.parse(contents);
	if (!Array.isArray(value)) throw new TypeError("Invalid image outbox");
	const entries: PendingImage[] = [];
	let dropped = 0;
	for (const entry of value) {
		try {
			validateEntry(entry);
			entries.push(entry);
		} catch {
			dropped++;
			const id = isRecord(entry) && isSnowflake(entry.messageId) ? entry.messageId : "unknown";
			console.error(`Discord image outbox dropped an invalid record for message ${id}.`);
		}
	}
	return { entries, dropped };
}

/**
 * Count and bytes reserved by the declined-fence budget. Unresolved rows are
 * projected as the smallest declined tombstone they could become, so admitting
 * a new intent cannot overshoot the budget when existing intents later settle
 * as declines. Terminal and regular completed rows are excluded; only declined
 * tombstones and unresolved rows that could still become declined count. The
 * channel share is reported separately so one channel's fences cannot consume
 * another channel's admission budget.
 */
function reachableGuildOrigin(entry: PendingImage): OriginRef | undefined {
	if (entry.origin !== undefined) return entry.origin;
	const origin = entry.request?.origin;
	return isRecord(origin) ? (origin as unknown as OriginRef) : undefined;
}

function requestBytes(entry: PendingImage | undefined): number {
	return entry?.request === undefined ? 0 : Buffer.byteLength(JSON.stringify(entry.request), "utf8");
}

function compactDeclinedFence(entry: PendingImage): PendingImage {
	// Keep the durable dedupe fence and its DM/repairability flags; drop optional
	// presence evidence that would push the stored tombstone over its byte budget.
	const { origin: _origin, sourceIdentity: _sourceIdentity, sourceText: _sourceText, ...compact } = entry;
	return compact;
}

function contextOnlyUsage(
	entries: readonly PendingImage[],
	channelId: string,
): {
	readonly total: { readonly count: number; readonly bytes: number };
	readonly channel: { readonly count: number; readonly bytes: number };
} {
	let totalCount = 0;
	let totalBytes = 0;
	let channelCount = 0;
	let channelBytes = 0;
	for (const entry of entries) {
		if (entry.contextOnly !== true) continue;
		const bytes = Buffer.byteLength(JSON.stringify(entry), "utf8");
		totalCount++;
		totalBytes += bytes;
		if (entry.channelId === channelId) {
			channelCount++;
			channelBytes += bytes;
		}
	}
	return {
		total: { count: totalCount, bytes: totalBytes },
		channel: { count: channelCount, bytes: channelBytes },
	};
}

function holdsDeclinedReservation(entry: PendingImage | undefined): boolean {
	return (
		entry !== undefined &&
		entry.completed !== true &&
		entry.terminal !== true &&
		entry.preflight !== "pending" &&
		entry.preflight !== "retryable" &&
		entry.preflight !== "declined"
	);
}

function projectedDeclinedBytes(entry: PendingImage, now: number): number {
	const origin = entry.dm ? undefined : reachableGuildOrigin(entry);
	const projected: PendingImage = {
		messageId: entry.messageId,
		channelId: entry.channelId,
		completed: true,
		completedAt: now,
		declined: true,
		...(entry.dm
			? { ...imageReplayEvidence({ ...entry, origin: undefined }), dm: true }
			: origin !== undefined
				? { origin }
				: {}),
	};
	return Buffer.byteLength(JSON.stringify(projected), "utf8");
}

function projectedCompactContextOnlyBytes(entry: PendingImage, now: number): number {
	const projected: PendingImage = {
		messageId: entry.messageId,
		channelId: entry.channelId,
		completed: true,
		completedAt: now,
		declined: true,
		adapterDeclined: true,
		contextOnly: true,
		...(entry.dm ? { dm: true } : {}),
	};
	return Buffer.byteLength(JSON.stringify(projected), "utf8");
}

function spillForBudget(
	dCount: number,
	dBytes: number,
	maxDCount: number,
	maxDBytes: number,
	uCount: number,
	uProjectedBytes: number,
	uMaxProjectedBytes: number,
	uMaxCompactBytes: number,
): { readonly count: number; readonly bytes: number } {
	if (uCount === 0) return { count: 0, bytes: 0 };
	if (dCount + uCount <= maxDCount && dBytes + uProjectedBytes <= maxDBytes) return { count: 0, bytes: 0 };
	const freeCount = Math.max(0, maxDCount - dCount);
	const freeBytes = freeCount === 0 ? 0 : Math.max(0, maxDBytes - dBytes);
	const fit =
		uMaxProjectedBytes === 0
			? Math.min(uCount, freeCount)
			: Math.min(uCount, freeCount, Math.floor(freeBytes / uMaxProjectedBytes));
	const spillCount = Math.max(0, uCount - fit);
	return { count: spillCount, bytes: spillCount * uMaxCompactBytes };
}

type DeclinedBudgetStats = {
	dCount: number;
	dBytes: number;
	uCount: number;
	uProjectedBytes: number;
	uMaxProjectedBytes: number;
	uMaxCompactBytes: number;
};

function emptyDeclinedBudgetStats(): DeclinedBudgetStats {
	return {
		dCount: 0,
		dBytes: 0,
		uCount: 0,
		uProjectedBytes: 0,
		uMaxProjectedBytes: 0,
		uMaxCompactBytes: 0,
	};
}

/**
 * Context-only capacity reserved by in-flight authorized intents whose declined
 * completion cannot fit inside the ordinary declined-fence budget. Keeping this
 * spillover reserved guarantees that neither concurrent unengaged declines nor
 * other authorized promotions can steal the fallback slot before the intent
 * records a durable disposition. Channel-specific spill is included in the
 * shared total so the reservation protects the global context-only budget too.
 */
function reservedContextOnlySpill(
	entries: readonly PendingImage[],
	channelId: string,
	now = Date.now(),
): {
	readonly total: { readonly count: number; readonly bytes: number };
	readonly channel: { readonly count: number; readonly bytes: number };
} {
	const globalStats = emptyDeclinedBudgetStats();
	const channels = new Map<string, DeclinedBudgetStats>();
	const statsFor = (id: string): DeclinedBudgetStats => {
		let stats = channels.get(id);
		if (stats === undefined) {
			stats = emptyDeclinedBudgetStats();
			channels.set(id, stats);
		}
		return stats;
	};
	for (const entry of entries) {
		if (entry.contextOnly === true) continue;
		if (entry.completed) {
			if (!entry.declined) continue;
			const bytes = Buffer.byteLength(JSON.stringify(entry), "utf8");
			globalStats.dCount++;
			globalStats.dBytes += bytes;
			const chan = statsFor(entry.channelId);
			chan.dCount++;
			chan.dBytes += bytes;
		} else if (holdsDeclinedReservation(entry)) {
			const projected = projectedDeclinedBytes(entry, now);
			const compact = projectedCompactContextOnlyBytes(entry, now);
			globalStats.uCount++;
			globalStats.uProjectedBytes += projected;
			if (projected > globalStats.uMaxProjectedBytes) globalStats.uMaxProjectedBytes = projected;
			if (compact > globalStats.uMaxCompactBytes) globalStats.uMaxCompactBytes = compact;
			const chan = statsFor(entry.channelId);
			chan.uCount++;
			chan.uProjectedBytes += projected;
			if (projected > chan.uMaxProjectedBytes) chan.uMaxProjectedBytes = projected;
			if (compact > chan.uMaxCompactBytes) chan.uMaxCompactBytes = compact;
		}
	}
	const globalSpill = spillForBudget(
		globalStats.dCount,
		globalStats.dBytes,
		MAX_DECLINED_IMAGES,
		MAX_DECLINED_BYTES,
		globalStats.uCount,
		globalStats.uProjectedBytes,
		globalStats.uMaxProjectedBytes,
		globalStats.uMaxCompactBytes,
	);
	// Channel-specific spill also consumes the shared context-only budget. The
	// worst-case shared demand is the larger of the global overflow and the sum of
	// per-channel overflows: when global overflow dominates it already contains the
	// channel spill, so the two must not be added together.
	let channelSpillCount = 0;
	let channelSpillBytes = 0;
	for (const stats of channels.values()) {
		const spill = spillForBudget(
			stats.dCount,
			stats.dBytes,
			MAX_DECLINED_IMAGES_PER_CHANNEL,
			MAX_DECLINED_BYTES_PER_CHANNEL,
			stats.uCount,
			stats.uProjectedBytes,
			stats.uMaxProjectedBytes,
			stats.uMaxCompactBytes,
		);
		channelSpillCount += spill.count;
		channelSpillBytes += spill.bytes;
	}
	const total = {
		count: Math.max(globalSpill.count, channelSpillCount),
		bytes: Math.max(globalSpill.bytes, channelSpillBytes),
	};
	const chanStats = channels.get(channelId);
	const dChanCount = chanStats?.dCount ?? 0;
	const dChanBytes = chanStats?.dBytes ?? 0;
	const uChanCount = chanStats?.uCount ?? 0;
	const uChanProjectedBytes = chanStats?.uProjectedBytes ?? 0;
	const uChanMaxProjectedBytes = chanStats?.uMaxProjectedBytes ?? 0;
	const uChanMaxCompactBytes = chanStats?.uMaxCompactBytes ?? 0;
	// A row in `channelId` can only land in the ordinary declined budget when both
	// its channel share and the global budget (after other channels' in-flight
	// reservations) have room; otherwise it must spill into `channelId`'s context-only pool.
	const globalRemainingCountForChan = Math.max(
		0,
		MAX_DECLINED_IMAGES - globalStats.dCount - (globalStats.uCount - uChanCount),
	);
	const globalRemainingBytesForChan = Math.max(
		0,
		MAX_DECLINED_BYTES - globalStats.dBytes - (globalStats.uProjectedBytes - uChanProjectedBytes),
	);
	const chanEffectiveMaxCount =
		dChanCount + Math.min(Math.max(0, MAX_DECLINED_IMAGES_PER_CHANNEL - dChanCount), globalRemainingCountForChan);
	const chanEffectiveMaxBytes =
		dChanBytes + Math.min(Math.max(0, MAX_DECLINED_BYTES_PER_CHANNEL - dChanBytes), globalRemainingBytesForChan);
	const channel = spillForBudget(
		dChanCount,
		dChanBytes,
		chanEffectiveMaxCount,
		chanEffectiveMaxBytes,
		uChanCount,
		uChanProjectedBytes,
		uChanMaxProjectedBytes,
		uChanMaxCompactBytes,
	);
	return { total, channel };
}

function declinedFenceUsage(
	entries: readonly PendingImage[],
	channelId: string,
	now = Date.now(),
): {
	readonly total: { readonly count: number; readonly bytes: number };
	readonly channel: { readonly count: number; readonly bytes: number };
} {
	let totalCount = 0;
	let totalBytes = 0;
	let channelCount = 0;
	let channelBytes = 0;
	for (const entry of entries) {
		// Context-only fallback dispositions are charged to the general completion
		// evidence budget rather than the declined-fence budget, so a full fence quota
		// can still persist them without evicting an existing live fence.
		if (entry.contextOnly === true) continue;
		// A preflight-pending, probe-retryable, or preflight-declined row has not
		// been authorized for image dispatch: if it declines it settles through the
		// ordinary fence or the separate context-only budget, so it must not consume
		// the authorized per-channel fence reservation that live preflight-approved
		// work relies on.
		if (entry.preflight === "pending" || entry.preflight === "retryable" || entry.preflight === "declined") continue;
		let bytes: number;
		if (entry.completed) {
			if (!entry.declined) continue;
			bytes = Buffer.byteLength(JSON.stringify(entry), "utf8");
		} else {
			if (entry.terminal) continue;
			bytes = projectedDeclinedBytes(entry, now);
		}
		totalCount++;
		totalBytes += bytes;
		if (entry.channelId === channelId) {
			channelCount++;
			channelBytes += bytes;
		}
	}
	return {
		total: { count: totalCount, bytes: totalBytes },
		channel: { count: channelCount, bytes: channelBytes },
	};
}

/**
 * Projected retained evidence, reserving the slot each unsettled or terminal row
 * may later occupy. Terminal rows can still advance to completion evidence, and
 * unresolved rows can settle as either terminal or completion evidence, so a
 * channel that admits within these projections cannot later exceed its hard
 * terminal or completion caps through those transitions. Declined fences keep
 * their separate budget and are excluded; a declined row that converts to a
 * non-declined completion is checked as a transfer instead.
 */
function projectedEvidenceUsage(
	entries: readonly PendingImage[],
	channelId: string,
): {
	readonly terminal: { readonly total: number; readonly channel: number };
	readonly completed: { readonly total: number; readonly channel: number };
} {
	let terminalTotal = 0;
	let terminalChannel = 0;
	let unresolvedTotal = 0;
	let unresolvedChannel = 0;
	let completedTotal = 0;
	let completedChannel = 0;
	for (const entry of entries) {
		const channel = entry.channelId === channelId;
		if (entry.terminal) {
			terminalTotal++;
			if (channel) terminalChannel++;
		} else if (!entry.completed) {
			unresolvedTotal++;
			if (channel) unresolvedChannel++;
		} else if (entry.declined !== true) {
			completedTotal++;
			if (channel) completedChannel++;
		}
	}
	return {
		terminal: { total: terminalTotal + unresolvedTotal, channel: terminalChannel + unresolvedChannel },
		completed: {
			total: terminalTotal + unresolvedTotal + completedTotal,
			channel: terminalChannel + unresolvedChannel + completedChannel,
		},
	};
}

/**
 * Keeps every readable row; time-based eviction is unsafe because a lagging
 * watermark could resurrect a rejected or already-delivered send. Completed and
 * terminal evidence is removed by watermark compaction in the caller, and
 * unresolved rows alone use admission backoff. Declined fences are the one
 * exception: they are compacted by the replay horizon itself, so their lifetime
 * is bounded without ever dropping a message a rewind can still rediscover.
 */
function pruneEntries(entries: readonly PendingImage[], now = Date.now()): PendingImage[] {
	const kept: PendingImage[] = [];
	for (const entry of entries) {
		try {
			snowflakeTime(entry.messageId);
			kept.push(entry);
		} catch {}
	}
	// Compaction is safe only once the message itself is outside the replay
	// horizon: a restore rewinds every watermark to that floor, so an older
	// message can never be rediscovered and replayed as new work.
	const floor = now - IMAGE_REPLAY_RETENTION_MS;
	return kept.filter((entry) => entry.declined !== true || snowflakeTime(entry.messageId) >= floor);
}

async function writeEntries(path: string, entries: readonly PendingImage[]): Promise<void> {
	const contents = `${JSON.stringify(entries)}\n`;
	const directory = dirname(path);
	await ensureDurableDirectory(directory);
	const temporary = `${path}.${process.pid}.${randomUUID()}.tmp`;
	try {
		const file = await open(temporary, "w", 0o600);
		try {
			await file.writeFile(contents, "utf8");
			await file.sync();
		} finally {
			await file.close();
		}
		await rename(temporary, path);
	} finally {
		await unlink(temporary).catch(() => {});
	}
	await syncDirectory(directory);
}

/** Directories whose own entry this process has already fsynced in their parent, with the identity that was synced. */
const durableDirectories = new Map<string, { readonly dev: number; readonly ino: number }>();

/**
 * Creates `directory` and fsyncs the entry of every directory on its path, so a
 * host crash cannot lose the hierarchy under an admitted file. An existing
 * directory is not proof of durability: the adapter lease, the gateway or an
 * attempt whose fsync failed may have just created it. Each entry is therefore
 * synced once per process, up to the filesystem's mount point, and cached by
 * filesystem identity so an externally replaced directory is synced again.
 * Callers still fsync the leaf after renaming a file into it.
 */
export async function ensureDurableDirectory(directory: string, openFile: typeof open = open): Promise<void> {
	const created = await mkdir(directory, { recursive: true, mode: 0o700 });
	// Something removed a directory this process had synced; start over.
	if (created !== undefined) durableDirectories.clear();
	const unsynced: Array<{ readonly path: string; readonly dev: number; readonly ino: number }> = [];
	let current = await realpath(directory);
	let currentInfo = await stat(current);
	while (true) {
		const cached = durableDirectories.get(current);
		if (cached !== undefined && cached.dev === currentInfo.dev && cached.ino === currentInfo.ino) break;
		const parent = dirname(current);
		if (parent === current) break;
		const parentInfo = await stat(parent);
		if (parentInfo.dev !== currentInfo.dev) break;
		unsynced.push({ path: current, dev: currentInfo.dev, ino: currentInfo.ino });
		current = parent;
		currentInfo = parentInfo;
	}
	// Shallowest first: a parent is durable before the entry created inside it.
	for (const entry of unsynced.reverse()) {
		try {
			await syncDirectory(dirname(entry.path), openFile);
		} catch (error) {
			// Hosts commonly deny reading an ancestor such as /home. This process can
			// never fsync it, and refusing would block every image and cursor save.
			if ((error as NodeJS.ErrnoException | null)?.code !== "EACCES") throw error;
			continue;
		}
		durableDirectories.set(entry.path, { dev: entry.dev, ino: entry.ino });
	}
}

/** Fsync the renamed directory entry; only unsupported directory syncs may degrade. */
export async function syncDirectory(directory: string, openFile: typeof open = open): Promise<void> {
	try {
		const parent = await openFile(directory, "r");
		try {
			await parent.sync();
		} finally {
			await parent.close();
		}
	} catch (error) {
		// The rename is atomic, but its durability depends on the directory fsync.
		// Only platforms that cannot fsync a directory may degrade; real I/O errors
		// must fail admission rather than claim a crash-durable intent.
		const code = (error as { code?: unknown } | null | undefined)?.code;
		if (code !== "EINVAL" && code !== "ENOTSUP" && code !== "EISDIR" && code !== "EPERM" && code !== "EBADF")
			throw error;
	}
}

export class ImageOutbox {
	readonly #path: string;
	#pending: Promise<void> = Promise.resolve();
	#inFlight = 0;
	#idleWaiters = new Set<() => void>();
	#entries: PendingImage[] | undefined;
	#index: Map<string, PendingImage> | undefined;
	#dropped = 0;
	#closed = false;

	constructor(path: string) {
		this.#path = path;
	}

	#serialize<T>(operation: () => Promise<T>): Promise<T> {
		if (this.#closed) return Promise.reject(new ImageOutboxClosedError());
		this.#inFlight++;
		const result = this.#pending
			.then(operation)
			.catch((error: unknown) => {
				this.#entries = undefined;
				this.#index = undefined;
				if (error instanceof ImageOutboxCapacityError || error instanceof ImageOutboxClosedError) throw error;
				// Do not log error messages: callers may have supplied sensitive payloads.
				const code =
					typeof error === "object" &&
					error !== null &&
					"code" in error &&
					typeof error.code === "string" &&
					/^[A-Z0-9_]+$/.test(error.code)
						? ` code=${error.code}`
						: "";
				console.error(`Discord image outbox persistence operation failed${code}; the caller must retry.`);
				throw error;
			})
			.finally(() => {
				this.#inFlight--;
				if (this.#inFlight !== 0) return;
				const waiters = [...this.#idleWaiters];
				this.#idleWaiters.clear();
				for (const resolve of waiters) resolve();
			});
		this.#pending = result.then(
			() => undefined,
			() => undefined,
		);
		return result;
	}

	/** Resolves once every journal operation in flight right now has settled. */
	async flush(): Promise<void> {
		while (this.#inFlight > 0) await new Promise<void>((resolve) => this.#idleWaiters.add(resolve));
	}

	/**
	 * Stop accepting new journal operations, then drain every operation already
	 * accepted into the queue. A closed outbox belongs to a retiring owner: late
	 * resumptions from suspended image or recovery work reject instead of
	 * overwriting a successor's journal, while pre-close accepted writes still land
	 * before the caller releases its lease.
	 */
	close(): Promise<void> {
		this.#closed = true;
		return this.flush();
	}

	async load(): Promise<readonly PendingImage[]> {
		return this.#serialize(async () => {
			const entries = await this.#loadEntries();
			const pruned = pruneEntries(entries);
			if (this.#dropped > 0 || pruned.length !== entries.length) {
				await writeEntries(this.#path, pruned);
				this.#entries = pruned;
				this.#index = new Map(pruned.map((entry) => [entry.messageId, entry]));
				this.#dropped = 0;
			}
			return [...pruned];
		});
	}

	async #loadEntries(): Promise<PendingImage[]> {
		if (!this.#entries) {
			const loaded = await readEntries(this.#path);
			this.#entries = loaded.entries;
			this.#dropped = loaded.dropped;
			this.#index = new Map(this.#entries.map((entry) => [entry.messageId, entry]));
		}
		return this.#entries;
	}

	/**
	 * Retain non-enumerable sources as replay intents after a gateway restore. A
	 * declined fence queued for context repair is marked restored-pending so newer
	 * ingress cannot pass it before its context-only continuation settles.
	 * Restored intents already existed before the evidence reservation and are never
	 * rejected here: they keep settling terminally even if a restored channel already
	 * holds over-cap terminal or completion evidence, matching the restored-overfull
	 * journal contract while new admissions stay refused until it drains.
	 */
	async invalidateCompleted(
		retainGuild: (entry: PendingImage) => boolean,
		restoredDeclinedPending?: (entry: PendingImage) => boolean,
	): Promise<void> {
		return this.#serialize(async () => {
			const entries = await this.#loadEntries();
			if (!entries.some((entry) => entry.completed)) return;
			const kept: PendingImage[] = entries.flatMap((entry) => {
				if (!entry.completed) return [entry];
				// A declined send never created a gateway turn, so its tombstone is the only
				// dedupe fence left after a database restore. Keep it instead of resurrecting
				// the message as replayable work when policy later allows the sender. A
				// restored fence whose context repair is queued stays an ingress barrier
				// until that repair finalizes or rejects it terminally.
				if (entry.declined) {
					if (entry.restoredContextPending !== true && restoredDeclinedPending?.(entry) === true)
						return [{ ...entry, restoredContextPending: true }];
					return [entry];
				}
				// ID-only acceptance does not prove the currently observed image was the
				// accepted payload; never turn this tombstone back into a replay intent.
				if (entry.payloadUnknown === true) return [entry];
				if (!entry.dm && !retainGuild(entry)) return [];
				// A completed DM beyond the replay horizon can never be rediscovered by the
				// rewind, so replaying it would post a duplicate turn for a message the
				// restore did not lose. Keep it as completion evidence; routine reclamation
				// drops aged rows once no rewind can reach them.
				if (entry.dm && Date.now() - snowflakeTime(entry.messageId) >= IMAGE_REPLAY_RETENTION_MS) return [entry];
				const { messageId, channelId } = entry;
				return [
					{ messageId, channelId, ...imageReplayEvidence(entry), ...(entry.dm ? { dm: true } : {}), restored: true },
				];
			});
			await writeEntries(this.#path, kept);
			this.#entries = kept;
			this.#index = new Map(kept.map((entry) => [entry.messageId, entry]));
		});
	}

	async get(messageId: string): Promise<PendingImage | undefined> {
		return this.#serialize(async () => {
			await this.#loadEntries();
			return this.#index?.get(messageId);
		});
	}

	async put(entry: PendingImage, admission: { readonly authorized?: boolean } = {}): Promise<void> {
		return this.#serialize(async () => {
			validateEntry(entry);
			const entries = [...(await this.#loadEntries())];
			const index = entries.findIndex((pending) => pending.messageId === entry.messageId);
			const existing = index === -1 ? undefined : entries[index];
			// Final evidence is monotonic: a stale owner that prepared before a delete/edit
			// or before acknowledgement must never turn a terminal or completed row back
			// into a fresh send. In particular an async edit/delete terminalization that
			// resumes after ACK completion must never downgrade the completed row; replay
			// treats completed rows as authoritative and skips terminal rows. Forward evidence
			// writes (terminal -> completed) still land.
			if (existing?.completed === true && entry.completed !== true) return;
			if (existing?.terminal === true && entry.terminal !== true && entry.completed !== true) return;
			if (index === -1) entries.push(entry);
			else entries[index] = entry;
			// Enforce the journal bounds on the write path too: a long-lived session
			// must not grow until the next recovery load.
			let pruned = pruneEntries(entries);
			if (!entry.completed && !entry.terminal) {
				// Parked rows keep their own bound. Re-marking an already parked row is a
				// retry, not a new occupant, so only a row entering the pool is counted.
				if (entry.deferred === true && existing?.deferred !== true) {
					const deferred = pruned.filter(
						(pending) => !pending.completed && !pending.terminal && pending.deferred === true,
					);
					// The row being admitted already counts here, so the rule is "at most the
					// bound": the last free slot admits and only the next one is refused.
					if (
						deferred.filter((pending) => pending.channelId === entry.channelId).length >
							MAX_DEFERRED_IMAGES_PER_CHANNEL ||
						deferred.length > MAX_DEFERRED_IMAGES
					)
						throw new ImageOutboxCapacityError();
				}
				// Predecessors and a full parked pool can both stall preparation.
				// Bound this stage separately with the same channel share as parked
				// rows, without relaxing ordering for non-parked intents.
				if (!entry.request && !entry.deferred && (!existing || existing.deferred)) {
					const preparing = pruned.filter((row) => !row.completed && !row.terminal && !row.request && !row.deferred);
					if (
						preparing.length > MAX_DEFERRED_IMAGES ||
						preparing.filter((row) => row.channelId === entry.channelId).length > MAX_DEFERRED_IMAGES_PER_CHANNEL
					)
						throw new ImageOutboxCapacityError();
				}
				if (entry.request) {
					const work = pruned.filter((row) => !row.completed && !row.terminal && row.request);
					if (!existing?.request && work.length > MAX_UNRESOLVED_IMAGES) throw new ImageOutboxCapacityError();
					// Only a request that adds bytes is refused: retry bookkeeping on an
					// admitted request must land even when the journal is already full.
					if (
						requestBytes(entry) > requestBytes(existing) &&
						work.reduce((total, row) => total + requestBytes(row), 0) > MAX_UNRESOLVED_IMAGE_BYTES
					)
						throw new ImageOutboxCapacityError();
				}
				// Declined-disposition capacity is reserved whenever an intent first enters
				// the dispatch-eligible set (either a brand-new non-pending intent or an
				// existing pending/retryable row promoted to preflight=authorized). When the
				// ordinary fence budget is already full, admission must also secure a
				// spillover slot in the context-only budget so a later final chat.send
				// decline is guaranteed to persist a local fence.
				if (!holdsDeclinedReservation(existing) && holdsDeclinedReservation(entry)) {
					const now = Date.now();
					const declined = declinedFenceUsage(pruned, entry.channelId, now);
					const authorizedAdmission = admission.authorized === true || entry.preflight === "authorized";
					const declinedLimits = authorizedAdmission
						? {
								perChannelCount: MAX_DECLINED_IMAGES_PER_CHANNEL + MAX_PREFLIGHT_DECLINED_RESERVE_PER_CHANNEL,
								totalCount: MAX_DECLINED_IMAGES + MAX_PREFLIGHT_DECLINED_RESERVE,
								perChannelBytes: MAX_DECLINED_BYTES_PER_CHANNEL + MAX_PREFLIGHT_DECLINED_RESERVE_BYTES_PER_CHANNEL,
								totalBytes: MAX_DECLINED_BYTES + MAX_PREFLIGHT_DECLINED_RESERVE_BYTES,
							}
						: {
								perChannelCount: MAX_DECLINED_IMAGES_PER_CHANNEL,
								totalCount: MAX_DECLINED_IMAGES,
								perChannelBytes: MAX_DECLINED_BYTES_PER_CHANNEL,
								totalBytes: MAX_DECLINED_BYTES,
							};
					const spill = reservedContextOnlySpill(pruned, entry.channelId, now);
					const contextOnly = contextOnlyUsage(pruned, entry.channelId);
					const contextOnlyOverflow =
						(spill.channel.count > 0 &&
							(contextOnly.channel.count + spill.channel.count > MAX_CONTEXT_ONLY_IMAGES_PER_CHANNEL ||
								contextOnly.channel.bytes + spill.channel.bytes > MAX_CONTEXT_ONLY_BYTES_PER_CHANNEL)) ||
						(spill.total.count > 0 &&
							(contextOnly.total.count + spill.total.count > MAX_CONTEXT_ONLY_IMAGES ||
								contextOnly.total.bytes + spill.total.bytes > MAX_CONTEXT_ONLY_BYTES));
					if (
						declined.channel.count > declinedLimits.perChannelCount ||
						declined.total.count > declinedLimits.totalCount ||
						declined.channel.bytes > declinedLimits.perChannelBytes ||
						declined.total.bytes > declinedLimits.totalBytes ||
						contextOnlyOverflow
					)
						throw new ImageOutboxCapacityError();
				}
			}
			// Evidence caps gate new rows and reserve the slot each unsettled or terminal
			// row may later occupy. Terminal rows can advance to completion evidence and
			// unresolved rows can settle as terminal or completion evidence, so projected
			// capacity keeps per-channel and global evidence caps hard after settlement;
			// existing reserved rows still progress so a full journal never freezes one.
			if (index === -1 && entry.declined !== true) {
				const projected = projectedEvidenceUsage(pruned, entry.channelId);
				if (
					projected.completed.total > MAX_COMPLETED_IMAGES ||
					projected.completed.channel > MAX_COMPLETED_IMAGES_PER_CHANNEL ||
					(entry.completed !== true &&
						(projected.terminal.channel > MAX_TERMINAL_IMAGES_PER_CHANNEL ||
							projected.terminal.total > MAX_TERMINAL_IMAGES))
				)
					throw new ImageOutboxCapacityError();
			}
			if (
				entry.completed === true &&
				entry.declined !== true &&
				existing?.completed === true &&
				existing.declined === true
			) {
				// A declined fence that becomes accepted completion evidence leaves the
				// separate declined budget for the shared completion budget, so it must not
				// consume a completion slot already reserved by another admitted row.
				const projected = projectedEvidenceUsage(pruned, entry.channelId);
				if (
					projected.completed.total > MAX_COMPLETED_IMAGES ||
					projected.completed.channel > MAX_COMPLETED_IMAGES_PER_CHANNEL
				)
					throw new ImageOutboxCapacityError();
			}
			if (entry.completed === true && entry.declined === true) {
				// Updating a row already charged to the same declined budget keeps
				// progressing even when a legacy journal is already overfull. A row
				// entering (or transferring between) a declined budget must obey its
				// hard count and byte bounds, including preflight-authorized intents
				// whose admission used the bounded reservation above.
				const replacesSameBudget =
					existing?.completed === true &&
					existing.declined === true &&
					(existing.contextOnly === true) === (entry.contextOnly === true);
				if (entry.contextOnly === true) {
					const now = Date.now();
					let usage = contextOnlyUsage(pruned, entry.channelId);
					let spill = reservedContextOnlySpill(pruned, entry.channelId, now);
					if (
						usage.channel.bytes + spill.channel.bytes > MAX_CONTEXT_ONLY_BYTES_PER_CHANNEL ||
						usage.total.bytes + spill.total.bytes > MAX_CONTEXT_ONLY_BYTES
					) {
						const target = entries.findIndex((pending) => pending.messageId === entry.messageId);
						if (target !== -1) entries[target] = compactDeclinedFence(entry);
						pruned = pruneEntries(entries, now);
						usage = contextOnlyUsage(pruned, entry.channelId);
						spill = reservedContextOnlySpill(pruned, entry.channelId, now);
					}
					if (
						!replacesSameBudget &&
						(usage.channel.count + spill.channel.count > MAX_CONTEXT_ONLY_IMAGES_PER_CHANNEL ||
							usage.total.count + spill.total.count > MAX_CONTEXT_ONLY_IMAGES ||
							usage.channel.bytes + spill.channel.bytes > MAX_CONTEXT_ONLY_BYTES_PER_CHANNEL ||
							usage.total.bytes + spill.total.bytes > MAX_CONTEXT_ONLY_BYTES)
					)
						throw new ImageOutboxCapacityError();
				} else {
					let usage = declinedFenceUsage(pruned, entry.channelId);
					if (usage.channel.bytes > MAX_DECLINED_BYTES_PER_CHANNEL || usage.total.bytes > MAX_DECLINED_BYTES) {
						// Completion can carry origin metadata resolved after admission, and a
						// first-seen preflight decline never passes admission at all. Keep the
						// fence within the byte budget by dropping optional evidence first.
						const target = entries.findIndex((pending) => pending.messageId === entry.messageId);
						if (target !== -1) entries[target] = compactDeclinedFence(entry);
						pruned = pruneEntries(entries);
						usage = declinedFenceUsage(pruned, entry.channelId);
					}
					if (
						!replacesSameBudget &&
						(usage.channel.count > MAX_DECLINED_IMAGES_PER_CHANNEL ||
							usage.total.count > MAX_DECLINED_IMAGES ||
							usage.channel.bytes > MAX_DECLINED_BYTES_PER_CHANNEL ||
							usage.total.bytes > MAX_DECLINED_BYTES)
					)
						throw new ImageOutboxCapacityError();
				}
			}
			await writeEntries(this.#path, pruned);
			this.#entries = pruned;
			this.#dropped = 0;
			this.#index = new Map(pruned.map((pending) => [pending.messageId, pending]));
		});
	}

	/**
	 * Drops records rejected by `keep` in one atomic write. Terminal rows are
	 * removed only after the recovery watermark has passed them, so a replay can
	 * never turn an intentionally rejected image back into a fresh send.
	 */
	async compact(keep: (entry: PendingImage) => boolean): Promise<void> {
		return this.#serialize(async () => {
			const entries = await this.#loadEntries();
			const kept = entries.filter(keep);
			if (kept.length === entries.length) return;
			await writeEntries(this.#path, kept);
			this.#entries = kept;
			this.#dropped = 0;
			this.#index = new Map(kept.map((entry) => [entry.messageId, entry]));
		});
	}

	/** Clear pending context-repair markers for a batch of declined fences in one write. */
	async finalizeDeclinedPending(ids: ReadonlySet<string>): Promise<void> {
		if (ids.size === 0) return;
		return this.#serialize(async () => {
			const entries = await this.#loadEntries();
			let changed = false;
			const kept = entries.map((entry) => {
				if (!ids.has(entry.messageId) || (entry.declinedPending !== true && entry.restoredContextPending !== true))
					return entry;
				changed = true;
				const { declinedPending: _pending, restoredContextPending: _restoredPending, ...finalized } = entry;
				return finalized;
			});
			if (!changed) return;
			await writeEntries(this.#path, kept);
			this.#entries = kept;
			this.#dropped = 0;
			this.#index = new Map(kept.map((entry) => [entry.messageId, entry]));
		});
	}

	async remove(messageId: string): Promise<void> {
		return this.#serialize(async () => {
			const entries = (await this.#loadEntries()).filter((entry) => entry.messageId !== messageId);
			await writeEntries(this.#path, entries);
			this.#entries = entries;
			this.#dropped = 0;
			this.#index?.delete(messageId);
		});
	}
}
