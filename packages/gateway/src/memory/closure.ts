import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { originKey, validateOriginRef } from "@gajae-gateway/protocol";
import type { Store } from "../store";
import { isSuppressedDeliveryReason } from "../store/groups/memory";
import {
	appendDaily,
	CorpusWriter,
	captureEntryFields,
	captureRoot,
	corpusEntries,
	initializeMemory,
	MemoryGitLockedError,
	MemoryGitTimeoutError,
	memoryGit,
	memoryGitVerbatim,
	regenerateMap,
} from "./doctrine";

export interface DailyCaptureMutation {
	readonly kind: "daily_capture" | "monitor-event";
	readonly originRefJson: string;
	readonly userText: string;
	readonly replyText: string;
}
export type MemoryMutation = DailyCaptureMutation;
type Intent = {
	id: string;
	kind: string;
	payload_json: string;
	state: "queued" | "written" | "committed" | "receipted" | "quarantined";
	attempts: number;
	quarantine_reason: string | null;
	created_at: string;
	updated_at: string;
};

const CAPTURE_ORIGIN_PREFIX = "- origin: ";
const CAPTURE_INTENT_PREFIX = "- intent-id: ";
const CAPTURE_USER_PREFIX = "- user: ";
const CAPTURE_REPLY_PREFIX = "- reply: ";

/**
 * Whether Markdown carries a well-formed capture entry with the exact metadata
 * line for this intent. Inline text on a `- user:`/`- reply:` line cannot
 * satisfy the structured header shape, and when the intent payload is known the
 * entry must also match its captured snapshot.
 */
function captureEntryMatches(content: string, intentId: string, mutation?: DailyCaptureMutation): boolean {
	const expected = mutation
		? captureEntryFields(mutation.originRefJson, mutation.userText, mutation.replyText, intentId)
		: undefined;
	const lines = content.split(/\r?\n/);
	let index = 0;
	while (index < lines.length) {
		if (!lines[index].startsWith("## ")) {
			index++;
			continue;
		}
		index++;
		while (index < lines.length && lines[index].trim() === "") index++;
		if (!lines[index]?.startsWith(CAPTURE_ORIGIN_PREFIX)) continue;
		const origin = lines[index].slice(CAPTURE_ORIGIN_PREFIX.length);
		index++;
		let entryIntentId: string | undefined;
		if (lines[index]?.startsWith(CAPTURE_INTENT_PREFIX)) {
			entryIntentId = lines[index].slice(CAPTURE_INTENT_PREFIX.length);
			index++;
		}
		if (!lines[index]?.startsWith(CAPTURE_USER_PREFIX)) continue;
		const user = lines[index].slice(CAPTURE_USER_PREFIX.length);
		index++;
		if (!lines[index]?.startsWith(CAPTURE_REPLY_PREFIX)) continue;
		const reply = lines[index].slice(CAPTURE_REPLY_PREFIX.length);
		index++;
		if (entryIntentId !== intentId) continue;
		if (!expected || (origin === expected.origin && user === expected.user && reply === expected.reply)) return true;
	}
	return false;
}

/** Remove every capture heading block carrying this intent id from a daily file. */
function removeCaptureIntentEntry(content: string, intentId: string): string {
	const marker = `${CAPTURE_INTENT_PREFIX}${intentId}`;
	const eol = content.includes("\r\n") ? "\r\n" : "\n";
	// Split on both endings so a CRLF line never carries a trailing `\r` into the
	// exact marker comparison; a rewrite keeps the file's existing ending style.
	const lines = content.split(/\r?\n/);
	const kept: string[] = [];
	let block: string[] = [];
	let removed = false;
	const flush = () => {
		if (block.length === 0) return;
		if (block.some((line) => line === marker)) removed = true;
		else kept.push(...block);
		block = [];
	};
	for (const line of lines) {
		if (line.startsWith("## ")) flush();
		block.push(line);
	}
	flush();
	return removed ? kept.join(eol) : content;
}

class MemoryContentNotFoundError extends Error {
	readonly reference: string;
	readonly ageMs: number;

	constructor(intentId: string, reference: string, ageMs: number) {
		super(`memory intent ${intentId} content not found (reference=${reference}, age_ms=${ageMs})`);
		this.reference = reference;
		this.ageMs = ageMs;
	}
}
export type RecoveryReport = {
	queued: number;
	written: number;
	committed: number;
	receipted: number;
	quarantined: number;
};

function resolveMemoryBatchSize(requested?: number): number {
	if (requested !== undefined) return Math.max(1, Math.min(256, Math.floor(requested)));
	const raw = process.env.GAJAEWAY_MEMORY_BATCH_SIZE;
	if (!raw) return 1;
	const parsed = Number(raw);
	return Number.isSafeInteger(parsed) && parsed >= 1 ? Math.min(256, parsed) : 1;
}

export class MemoryClosureQueue {
	readonly #database: Store;
	readonly #home: string;
	readonly #maxBatchSize: number;
	#tail: Promise<void> = Promise.resolve();
	#depth = 0;
	readonly #pendingLive: Array<{ readonly id: string; readonly attemptsAtSchedule: number }> = [];
	#liveFlushScheduled = false;
	/** Intents whose processing failed in this process and were left for boot recovery. */
	failures = 0;
	#initializing: Promise<RecoveryReport> | undefined;
	readonly recovery: RecoveryReport = { queued: 0, written: 0, committed: 0, receipted: 0, quarantined: 0 };
	/** Test hook: invoked after appendDaily, before commit (for #341 regression test). */
	readonly #afterWrite?: () => Promise<void>;

	constructor(database: Store, home: string, options?: { afterWrite?: () => Promise<void>; maxBatchSize?: number }) {
		this.#database = database;
		this.#home = home;
		this.#afterWrite = options?.afterWrite;
		this.#maxBatchSize = resolveMemoryBatchSize(options?.maxBatchSize);
	}

	get queueDepth(): number {
		return this.#depth;
	}

	initialize(): Promise<RecoveryReport> {
		return this.enqueueWork(async () => {
			const report = await this.#ensureInitialized();
			await this.#purgeSuppressedCaptures();
			return report;
		});
	}

	/** Remove revoked cross-post captures after a delivery suppression cascade. */
	revokeSuppressedDeliveries(): Promise<void> {
		return this.enqueueWork(async () => {
			await this.#ensureInitialized();
			await this.#purgeSuppressedCaptures();
		});
	}

	/** Adds a memory writer transaction behind all previously queued intents and writes. */
	enqueueWork<T>(work: () => Promise<T>): Promise<T> {
		this.#depth++;
		const result = this.#tail.then(work);
		this.#tail = result.then(
			() => {
				this.#depth--;
			},
			() => {
				this.#depth--;
			},
		);
		return result;
	}

	#ensureInitialized(): Promise<RecoveryReport> {
		if (!this.#initializing) {
			// A failed initialization is not cached: now that a fault no longer exits
			// the process, a cached rejection would fail every later intent until restart.
			this.#initializing = this.#initialize().catch((error: unknown) => {
				this.#initializing = undefined;
				throw error;
			});
		}
		return this.#initializing;
	}

	/**
	 * A suppressed cross-post's capture is revoked even if its intent already
	 * reached a written or committed state. Remove its entry from every daily
	 * file and commit the removal so prompts and memory search cannot read it.
	 */
	async #purgeSuppressedCaptures(): Promise<number> {
		const intents = this.#database.memory.suppressedDeliveryIntents();
		if (intents.length === 0) return 0;
		const root = await initializeMemory(this.#home);
		const intentIds = intents.map((intent) => intent.id);
		const changedPaths = new Set<string>();
		for (const intent of intents) {
			for (const path of await corpusEntries(root)) {
				if (path === "MEMORY.md") continue;
				const file = join(root, path);
				let content: string;
				try {
					content = await readFile(file, "utf8");
				} catch (error) {
					if ((error as NodeJS.ErrnoException).code === "ENOENT") continue;
					throw error;
				}
				const stripped = removeCaptureIntentEntry(content, intent.id);
				if (stripped === content) continue;
				await writeFile(file, stripped, "utf8");
				changedPaths.add(path);
			}
		}
		// A prior attempt may have rewritten and staged the worktree before its
		// commit failed. Those files no longer differ from HEAD in the worktree, so
		// recover pending removals from HEAD rather than skipping the commit.
		const pending = await this.#headPathsWithSuppressedCaptures(root, intentIds);
		if (pending.length > 0) {
			// A path already gone from the index is a staged deletion: the commit
			// carries it, and `git add` would refuse it as an unknown pathspec.
			const tracked = new Set((await memoryGitVerbatim(root, ["ls-files", "-z"])).split("\0"));
			for (const path of pending) if (tracked.has(path)) changedPaths.add(path);
		}
		if (changedPaths.size > 0 || pending.length > 0) {
			await regenerateMap(root);
			const writer = this.getWriter(root);
			await writer.stageFiles(...changedPaths, "MEMORY.md");
			const commitSha = await writer.commit(`Memory revocation (${intents.length})`);
			if (!commitSha) throw new Error("memory revocation commit produced no commit");
		}
		// Record revocation complete only after the removals are gone from HEAD.
		const remaining = await this.#headPathsWithSuppressedCaptures(root, intentIds);
		if (remaining.length > 0)
			throw new Error(`memory revocation left suppressed captures in HEAD: ${remaining.join(", ")}`);
		this.#database.transaction((tx) => {
			for (const intent of intents) this.#database.memory.markSuppressedDeliveryRevoked(tx, intent.id);
		});
		return intents.length;
	}

	/** Daily paths in HEAD that still carry a capture block for any of these intents. */
	async #headPathsWithSuppressedCaptures(root: string, ids: readonly string[]): Promise<string[]> {
		const head = await this.#headCommit(root);
		if (!head || ids.length === 0) return [];
		let matches: string;
		try {
			matches = await memoryGitVerbatim(root, [
				"grep",
				"-l",
				"-z",
				"-F",
				...ids.flatMap((id) => ["-e", `- intent-id: ${id}`]),
				head,
				"--",
				"*.md",
			]);
		} catch (error) {
			if (!(error instanceof Error)) throw error;
			if (error.message.includes("memory git grep failed (exit 1,") && error.message.endsWith(": (no output)"))
				return [];
			throw error;
		}
		const paths: string[] = [];
		const prefix = `${head}:`;
		for (const entry of matches.split("\0")) {
			if (!entry.startsWith(prefix)) continue;
			const path = entry.slice(prefix.length);
			if (!path || path === "MEMORY.md") continue;
			const content = await memoryGitVerbatim(root, ["show", `${prefix}${path}`]);
			if (ids.some((id) => removeCaptureIntentEntry(content, id) !== content)) paths.push(path);
		}
		return paths;
	}

	async #initialize(): Promise<RecoveryReport> {
		await initializeMemory(this.#home);
		await this.#purgeSuppressedCaptures();
		for (const intent of this.#database.memory.openRows()) {
			if (intent.state === "receipted") continue;
			if (intent.state === "quarantined") {
				const reason = intent.quarantine_reason ?? "reason unavailable (legacy quarantined intent)";
				if (!intent.quarantine_reason)
					this.#database.transaction((tx) => this.#database.memory.quarantine(tx, intent.id, reason));
				continue;
			}
			try {
				await this.#recover(intent);
			} catch (error) {
				// A lock or a stuck git is transient: quarantine would end the intent for good.
				if (error instanceof MemoryGitLockedError || error instanceof MemoryGitTimeoutError) {
					this.failures++;
					console.error(`memory intent ${intent.id} failed; left for boot recovery: ${error.name}: ${error.message}`);
					continue;
				}
				const reason = this.#quarantineReason(error);
				this.#database.transaction((tx) => this.#database.memory.quarantine(tx, intent.id, reason));
				this.recovery.quarantined++;
				this.#logQuarantined(intent, error, reason);
			}
		}
		return this.recovery;
	}

	enqueue(mutation: MemoryMutation): string {
		const id = crypto.randomUUID();
		// The SQLite insert is the acceptance boundary; work starts only after it returns.
		this.#database.transaction((tx) =>
			this.#database.memory.createIntent(tx, { id, kind: mutation.kind, payloadJson: JSON.stringify(mutation) }),
		);
		this.#kill("after-intent");
		this.#schedule(id);
		return id;
	}

	/**
	 * Idempotent admission for intents whose DB row was already written
	 * atomically by another writer (e.g. `store.monitors.authorFenced` plus a memory-intent write):
	 * schedules the EXISTING intent for processing without inserting a
	 * duplicate row, so same-run closure still happens while the atomic crash
	 * boundary is preserved. Safe to call multiple times for the same id —
	 * each call re-reads current state and skips terminal intents.
	 */
	enqueueExistingId(id: string): void {
		this.#schedule(id);
	}

	/** Worker failures stay contained and retain non-terminal DB state for a later retry. */
	#schedule(id: string): void {
		const attemptsAtSchedule = this.#database.memory.get(id)?.attempts ?? 0;
		// Preserve one-commit-per-intent ordering unless multi-intent batching is enabled (and no hooks/faults).
		if (this.#maxBatchSize <= 1 || this.#afterWrite || process.env.GAJAEWAY_FAULT_MEMORY) {
			void this.enqueueWork(async () => {
				try {
					await this.#ensureInitialized();
					const intent = this.#database.memory.get(id);
					if (
						intent &&
						intent.attempts === attemptsAtSchedule &&
						intent.state !== "receipted" &&
						intent.state !== "quarantined"
					)
						await this.#process(intent);
				} catch (error) {
					this.failures++;
					const reason = error instanceof Error ? `${error.name}: ${error.message}` : String(error);
					console.error(`memory intent ${id} failed; left for boot recovery: ${reason}`);
				}
			});
			return;
		}
		this.#pendingLive.push({ id, attemptsAtSchedule });
		if (this.#liveFlushScheduled) return;
		this.#liveFlushScheduled = true;
		void this.enqueueWork(async () => {
			await this.#flushPendingLive();
		});
	}

	async #flushPendingLive(): Promise<void> {
		try {
			await this.#ensureInitialized();
			while (this.#pendingLive.length > 0) {
				const batch = this.#pendingLive.splice(0, this.#maxBatchSize);
				const eligible: Intent[] = [];
				const batchIds = new Set<string>();
				for (const item of batch) {
					// The same intent may be scheduled more than once before this flush.
					if (batchIds.has(item.id)) continue;
					batchIds.add(item.id);
					const intent = this.#database.memory.get(item.id);
					if (
						intent &&
						intent.attempts === item.attemptsAtSchedule &&
						intent.state !== "receipted" &&
						intent.state !== "quarantined"
					) {
						eligible.push(intent);
					}
				}
				if (eligible.length === 0) continue;
				if (eligible.length === 1) {
					const intent = eligible[0]!;
					try {
						await this.#process(intent);
					} catch (error) {
						this.failures++;
						const reason = error instanceof Error ? `${error.name}: ${error.message}` : String(error);
						console.error(`memory intent ${intent.id} failed; left for boot recovery: ${reason}`);
					}
					continue;
				}
				// Batch-process queued live intents into ONE map check + ONE git add + ONE git commit.
				const freshQueued = eligible.filter((intent) => intent.state === "queued" && intent.attempts === 0);
				if (freshQueued.length === eligible.length) {
					try {
						await this.#processBatch(freshQueued);
						continue;
					} catch {
						// Fall back to individual processing so any bad/locked intent is isolated cleanly.
					}
				}
				for (const intent of eligible) {
					const latest = this.#database.memory.get(intent.id);
					if (!latest || latest.state === "receipted" || latest.state === "quarantined") continue;
					try {
						await this.#process(latest);
					} catch (error) {
						this.failures++;
						const reason = error instanceof Error ? `${error.name}: ${error.message}` : String(error);
						console.error(`memory intent ${intent.id} failed; left for boot recovery: ${reason}`);
					}
				}
			}
		} catch (error) {
			this.failures++;
			const reason = error instanceof Error ? `${error.name}: ${error.message}` : String(error);
			console.error(`memory closure batch failed; left for boot recovery: ${reason}`);
		} finally {
			this.#liveFlushScheduled = false;
			if (this.#pendingLive.length > 0) {
				this.#liveFlushScheduled = true;
				void this.enqueueWork(async () => {
					await this.#flushPendingLive();
				});
			}
		}
	}

	async #processBatch(intents: readonly Intent[]): Promise<void> {
		const root = await initializeMemory(this.#home);
		const initial = await this.#dropSuppressed(intents.map((intent) => ({ intent })));
		if (initial.length === 0) return;
		let parsed = initial.map(({ intent }) => ({ intent, mutation: this.#parse(intent) }));
		this.#database.transaction((tx) => {
			for (const { intent } of parsed) this.#database.memory.beginAttempt(tx, intent.id);
		});
		const paths = new Map<string, string>();
		for (let i = 0; i < parsed.length; i++) {
			const { intent, mutation } = parsed[i]!;
			const rel = await appendDaily(
				root,
				mutation.originRefJson,
				mutation.userText,
				mutation.replyText,
				intent.id,
				intent.created_at,
				{ skipMapRegen: i < parsed.length - 1 },
			);
			paths.set(intent.id, rel);
		}
		parsed = await this.#advanceBatch(parsed, "written");
		if (parsed.length === 0) return;
		await memoryGit(root, ["add", "--all", "."]);
		const trailers = parsed.map(({ intent }) => `Gajaeway-Mutation-Id: ${intent.id}`).join("\n");
		const writer = this.getWriter(root);
		const commitSha = await writer.commit(`Memory mutation batch (${parsed.length})`, trailers);
		if (!commitSha) throw new Error("memory batch commit produced no commit");
		// Verify every intent's capture is present in the committed tree before receipting.
		const cachedFiles = new Map<string, string>();
		for (const { intent } of parsed) {
			const rel = paths.get(intent.id);
			if (rel === undefined) continue;
			cachedFiles.set(rel, await memoryGit(root, ["show", `${commitSha}:${rel}`]));
		}
		for (const { intent, mutation } of parsed) {
			let found = false;
			for (const content of cachedFiles.values()) {
				if (captureEntryMatches(content, intent.id, mutation)) {
					found = true;
					break;
				}
			}
			if (!found) {
				const ok = await this.#hasCommittedIntentContent(root, commitSha, intent.id, mutation);
				if (!ok) {
					const reference = await this.#contentReference(root, intent);
					throw new MemoryContentNotFoundError(intent.id, reference, this.#intentAgeMs(intent));
				}
			}
		}
		parsed = await this.#advanceBatch(parsed, "committed");
		if (parsed.length > 0) parsed = await this.#advanceBatch(parsed, "receipted");
	}

	async drain(): Promise<void> {
		await this.#tail;
	}

	getWriter(root: string): CorpusWriter {
		return new CorpusWriter(root);
	}

	async #recover(intent: Intent): Promise<void> {
		if (intent.state === "queued") this.recovery.queued++;
		if (intent.state === "written") this.recovery.written++;
		if (intent.state === "committed") this.recovery.committed++;
		await this.#process(intent);
		this.recovery.receipted++;
	}

	#suppressedNow(id: string): boolean {
		const latest = this.#database.memory.get(id);
		return latest?.state === "quarantined" && isSuppressedDeliveryReason(latest.quarantine_reason);
	}

	async #dropSuppressed<T extends { readonly intent: Intent }>(items: readonly T[]): Promise<T[]> {
		let active: T[] = [...items];
		let purge = false;
		for (;;) {
			const filtered = active.filter((item) => !this.#suppressedNow(item.intent.id));
			if (filtered.length < active.length) {
				active = filtered;
				purge = true;
			}
			if (!purge) return active;
			await this.#purgeSuppressedCaptures();
			purge = false;
		}
	}

	async #advanceBatch<T extends { readonly intent: Intent }>(
		items: readonly T[],
		state: "written" | "committed" | "receipted",
	): Promise<T[]> {
		const active = await this.#dropSuppressed(items);
		if (active.length > 0) {
			this.#database.transaction((tx) => {
				for (const item of active) {
					if (this.#suppressedNow(item.intent.id)) continue;
					this.#database.memory.update(tx, item.intent.id, state);
				}
			});
		}
		return this.#dropSuppressed(active);
	}

	async #isSuppressedIntent(id: string): Promise<boolean> {
		if (!this.#suppressedNow(id)) return false;
		await this.#purgeSuppressedCaptures();
		return true;
	}

	async #process(intent: Intent): Promise<void> {
		if (await this.#isSuppressedIntent(intent.id)) return;
		const isFreshQueued = intent.state === "queued" && intent.attempts === 0 && !this.#afterWrite;
		this.#database.transaction((tx) => this.#database.memory.beginAttempt(tx, intent.id));
		const root = await initializeMemory(this.#home);
		const mutation = this.#parse(intent);
		let state = intent.state;
		let capturePath: string | undefined;

		// appendDaily regenerates the map; the enclosing FIFO task keeps its file
		// write and later commit together with all other memory writes.
		if (state === "queued") {
			capturePath = await appendDaily(
				root,
				mutation.originRefJson,
				mutation.userText,
				mutation.replyText,
				intent.id,
				intent.created_at,
			);
			const current = this.#database.memory.get(intent.id);
			if (current && current.state === "quarantined" && isSuppressedDeliveryReason(current.quarantine_reason)) {
				await this.#purgeSuppressedCaptures();
				return;
			}
			this.#database.transaction((tx) => this.#database.memory.update(tx, intent.id, "written"));
			state = "written";
			this.#kill("after-write");
			if (this.#afterWrite) await this.#afterWrite();
		}

		// A trailer is durable evidence only when the commit it names carries the
		// exact capture. An older base could commit unrelated staged files under the
		// trailer while an ignored capture stayed untracked, and a hook can mutate the
		// index after the staged-content guard; neither commit tree holds this intent's
		// capture. Such a trailer is not evidence of closure, so recovery falls through
		// to the persisted payload snapshot instead of quarantining the intent forever.
		// A valid historical trailer keeps the no-rematerialization path below.
		const candidate = await this.#commitFor(root, intent.id, isFreshQueued ? 1 : undefined);
		const existing =
			candidate !== undefined && (await this.#hasCommittedIntentContent(root, candidate, intent.id, mutation))
				? candidate
				: undefined;
		if (!existing) {
			// A `committed` row whose only trailer lacks the capture has nothing durable
			// to verify, but its payload still holds the capture, so restore it as a
			// written intent and prove closure with a newly created, verified commit.
			if (state === "committed") state = "written";
			if (state !== "written") throw new Error(`memory intent ${intent.id} lacks recoverable written evidence`);
			// The intent payload snapshots the capture content at enqueue time. If the
			// source file was rotated, rewritten or deleted before this commit, restore
			// the entry from that snapshot instead of quarantining a recoverable intent.
			// A rotation that moved the entry to another file leaves `capturePath`
			// stale, so the corpus is searched before anything is appended again.
			const hasContent =
				(capturePath !== undefined && (await this.#fileHasIntent(join(root, capturePath), intent.id, mutation))) ||
				(await this.#hasIntentContent(root, intent.id, mutation));
			if (!hasContent)
				capturePath = await appendDaily(
					root,
					mutation.originRefJson,
					mutation.userText,
					mutation.replyText,
					intent.id,
					intent.created_at,
				);

			const writer = this.getWriter(root);
			const trailer = `Gajaeway-Mutation-Id: ${intent.id}`;
			await memoryGit(root, ["add", "--all", "."]);
			// The exact capture must be in the index, which is the tree this commit
			// records, not only in the worktree. An ignored capture is invisible to
			// `git add --all`, so an unrelated staged edit would otherwise produce a
			// non-empty commit carrying this intent's trailer while the capture stayed
			// untracked forever (and a staged removal could drop a HEAD capture).
			if (!(await this.#hasIndexedIntentContent(root, intent.id, mutation))) {
				const reference = await this.#contentReference(root, intent);
				throw new MemoryContentNotFoundError(intent.id, reference, this.#intentAgeMs(intent));
			}
			let intentCommit = await writer.commit("Memory mutation", trailer);

			// Nothing staged means the capture already reached HEAD through another
			// writer; record the trailer in an empty commit for durable recovery
			// evidence only while HEAD's tree actually carries the exact capture.
			if (!intentCommit) {
				const head = await this.#headCommit(root);
				if (!head || !(await this.#hasCommittedIntentContent(root, head, intent.id, mutation))) {
					const reference = await this.#contentReference(root, intent);
					throw new MemoryContentNotFoundError(intent.id, reference, this.#intentAgeMs(intent));
				}
				intentCommit = await writer.commit("Memory mutation", trailer, { allowEmpty: true });
			}
			if (!intentCommit) {
				const reference = await this.#contentReference(root, intent);
				throw new MemoryContentNotFoundError(intent.id, reference, this.#intentAgeMs(intent));
			}
			// A pre-commit hook can mutate the index after the staged-content check
			// and before git records the tree; an empty fallback commits whatever the
			// index became. Verify the exact capture in the commit that was actually
			// created before recording durable receipt evidence for its trailer.
			if (!(await this.#hasCommittedIntentContent(root, intentCommit, intent.id, mutation))) {
				const reference = await this.#contentReference(root, intent);
				throw new MemoryContentNotFoundError(intent.id, reference, this.#intentAgeMs(intent));
			}

			if (await this.#isSuppressedIntent(intent.id)) return;
			this.#database.transaction((tx) => this.#database.memory.update(tx, intent.id, "committed"));
			this.#kill("after-commit");
		}

		if (await this.#isSuppressedIntent(intent.id)) return;
		this.#database.transaction((tx) => this.#database.memory.update(tx, intent.id, "receipted"));
	}

	async redriveQuarantined(now = Date.now()): Promise<number> {
		return this.enqueueWork(async () => {
			await this.#ensureInitialized();
			await this.#purgeSuppressedCaptures();
			const root = await initializeMemory(this.#home);
			let retried = 0;
			for (const intent of this.#database.memory.quarantinedRows()) {
				if (isSuppressedDeliveryReason(intent.quarantine_reason)) continue;
				if (!this.#redriveEligible(intent, now)) continue;
				let requeued = false;
				let current: Intent | undefined;
				try {
					let mutation: DailyCaptureMutation | undefined;
					try {
						mutation = this.#parse(intent);
					} catch {
						// Invalid payloads are quarantined by #process with the parse error.
					}
					// Existing commit evidence means the mutation already landed. Never
					// rematerialize a capture that was rotated or deleted afterwards:
					// `#process` would skip the commit and leave the restored content
					// uncommitted. A trailer whose own commit tree omits the exact capture
					// (a base-era false trailer) is not evidence; the payload snapshot is
					// then restored and committed anew like any other written intent.
					const candidate = await this.#commitFor(root, intent.id);
					const existing =
						candidate !== undefined && (await this.#hasCommittedIntentContent(root, candidate, intent.id, mutation))
							? candidate
							: undefined;
					const startState: "queued" | "written" | "committed" = existing
						? "committed"
						: (await this.#hasIntentContent(root, intent.id, mutation))
							? "written"
							: "queued";
					this.#database.transaction((tx) => this.#database.memory.requeue(tx, intent.id, startState));
					requeued = true;
					current = this.#database.memory.get(intent.id);
					if (!current) continue;
					await this.#process(current);
					retried++;
				} catch (error) {
					if (error instanceof MemoryGitLockedError || error instanceof MemoryGitTimeoutError) {
						this.failures++;
						if (requeued) {
							this.#database.transaction((tx) =>
								this.#database.memory.quarantine(
									tx,
									intent.id,
									intent.quarantine_reason ?? this.#quarantineReason(error),
								),
							);
						} else {
							// A preflight that never left quarantine still counts as a failed retry,
							// so the next sweep waits out the exponential delay instead of hitting
							// the same lock or stuck git again immediately.
							this.#recordRedriveFailure(intent.id);
						}
						console.error(`memory intent ${intent.id} failed; left for boot recovery: ${error.name}: ${error.message}`);
						continue;
					}
					const reason = this.#quarantineReason(error);
					if (!requeued) {
						// Preflight could not read the corpus. Leave the row quarantined instead
						// of treating unreadable content as absent, keep later rows moving, and
						// record the failed retry so the row backs off before its next attempt.
						this.#recordRedriveFailure(intent.id);
						console.error(`memory intent ${intent.id} redrive preflight failed; left quarantined: ${reason}`);
						continue;
					}
					this.#database.transaction((tx) => this.#database.memory.quarantine(tx, intent.id, reason));
					this.#logQuarantined(current ?? intent, error, reason);
				}
			}
			return retried;
		});
	}

	#recordRedriveFailure(id: string): void {
		this.#database.transaction((tx) => this.#database.memory.recordRedriveFailure(tx, id));
	}

	#redriveEligible(intent: Intent, now: number): boolean {
		const updated = Date.parse(intent.updated_at);
		if (!Number.isFinite(updated)) return true;
		// The first recorded attempt gets a 60s delay rather than none: a redrive that
		// already failed (including at preflight) must back off before the next sweep
		// touches the same corpus again. The delay doubles up to one hour.
		const delayMs = intent.attempts < 1 ? 0 : Math.min(60_000 * 2 ** Math.min(intent.attempts - 1, 6), 3_600_000);
		return now - updated >= delayMs;
	}

	#quarantineReason(error: unknown): string {
		return error instanceof Error ? `${error.name}: ${error.message}` : String(error);
	}

	#logQuarantined(intent: Intent, error: unknown, reason: string): void {
		const ageMs = this.#intentAgeMs(intent);
		const reference =
			error instanceof MemoryContentNotFoundError ? ` content_ref=${this.#logField(error.reference)}` : "";
		console.warn(
			`memory_intent_quarantined id=${this.#logField(intent.id)} kind=${this.#logField(intent.kind)} origin=${this.#originKey(intent)} reason=${this.#logField(reason)} age_ms=${ageMs}${reference}`,
		);
	}

	#intentAgeMs(intent: Intent, now = Date.now()): number {
		const created = Date.parse(intent.created_at);
		return Number.isFinite(created) ? Math.max(0, now - created) : 0;
	}

	async #contentReference(root: string, intent: Intent): Promise<string> {
		let identity: string | undefined;
		try {
			const raw = JSON.parse(intent.payload_json) as { identity?: unknown };
			if (typeof raw?.identity === "string" && raw.identity !== "") identity = raw.identity;
		} catch {
			// Malformed payloads still report their capture reference below.
		}
		const date = (intent.created_at || intent.updated_at || new Date().toISOString()).slice(0, 10);
		const capture = `${await captureRoot(root)}/${date}.md`;
		return identity ? `${identity} (${capture})` : capture;
	}

	async #fileHasIntent(path: string, id: string, mutation: DailyCaptureMutation): Promise<boolean> {
		try {
			return captureEntryMatches(await readFile(path, "utf8"), id, mutation);
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code === "ENOENT") return false;
			throw error;
		}
	}

	async #hasIntentContent(root: string, id: string, mutation?: DailyCaptureMutation): Promise<boolean> {
		for (const path of await corpusEntries(root)) {
			try {
				if (captureEntryMatches(await readFile(join(root, path), "utf8"), id, mutation)) return true;
			} catch (error) {
				if ((error as NodeJS.ErrnoException).code === "ENOENT") continue;
				throw error;
			}
		}
		return false;
	}

	/**
	 * Exact capture content in the staged index, which is the tree the next commit
	 * records. Worktree-only content (an ignored capture) or a staged removal must
	 * not satisfy receipt.
	 */
	async #hasIndexedIntentContent(
		root: string,
		id: string,
		mutation: DailyCaptureMutation | undefined,
	): Promise<boolean> {
		return this.#hasScopedIntentContent(root, id, mutation);
	}

	/** Exact capture content in a commit's tree, for durable trailer evidence. */
	async #hasCommittedIntentContent(
		root: string,
		commit: string,
		id: string,
		mutation: DailyCaptureMutation | undefined,
	): Promise<boolean> {
		return this.#hasScopedIntentContent(root, id, mutation, commit);
	}

	async #hasScopedIntentContent(
		root: string,
		id: string,
		mutation: DailyCaptureMutation | undefined,
		commit?: string,
	): Promise<boolean> {
		const marker = `- intent-id: ${id}`;
		const grepArgs = commit
			? ["grep", "-l", "-z", "-F", "-e", marker, commit, "--", "*.md"]
			: ["grep", "-l", "-z", "-F", "-e", marker, "--cached", "--", "*.md"];
		// For a tree-ish, git grep prefixes each NUL-delimited entry with `<rev>:`.
		const outputPrefix = commit ? `${commit}:` : "";
		const objectPrefix = commit ? `${commit}:` : ":";
		try {
			// Verbatim: `memoryGit` trims successful stdout, which would drop the
			// leading space from a valid root-level path like ` capture.md` and make
			// the lookup fail. NUL-delimited output also avoids Git's C-quoting of a
			// non-ASCII name, which `git show` cannot open.
			const matches = await memoryGitVerbatim(root, grepArgs);
			for (const entry of matches.split("\0")) {
				if (!entry?.startsWith(outputPrefix)) continue;
				const path = entry.slice(outputPrefix.length);
				if (!path) continue;
				const content = await memoryGitVerbatim(root, ["show", `${objectPrefix}${path}`]);
				if (captureEntryMatches(content, id, mutation)) return true;
			}
			return false;
		} catch (error) {
			if (!(error instanceof Error)) throw error;
			// An empty index or one without the entry makes git grep exit 1 with no output.
			if (error.message.includes("memory git grep failed (exit 1,") && error.message.endsWith(": (no output)"))
				return false;
			throw error;
		}
	}

	#parse(intent: Intent): DailyCaptureMutation {
		if (intent.kind !== "daily_capture" && intent.kind !== "monitor-event")
			throw new Error(`unsupported memory intent ${intent.kind}`);
		const value = JSON.parse(intent.payload_json) as DailyCaptureMutation;
		if (
			!value ||
			typeof value.originRefJson !== "string" ||
			typeof value.userText !== "string" ||
			typeof value.replyText !== "string"
		)
			throw new Error(`invalid memory intent ${intent.id}`);
		return value;
	}

	async #commitFor(root: string, id: string, maxCount?: number): Promise<string | undefined> {
		try {
			const args = [
				"log",
				...(maxCount !== undefined ? ["-n", String(maxCount)] : []),
				"--format=%H",
				"--grep",
				`Gajaeway-Mutation-Id: ${id}`,
			];
			const output = await memoryGit(root, args);
			return output.split("\n").find(Boolean);
		} catch (error) {
			if (error instanceof Error && error.message.includes("does not have any commits")) return undefined;
			throw error;
		}
	}

	async #headCommit(root: string): Promise<string | undefined> {
		try {
			return (await memoryGit(root, ["rev-parse", "--verify", "HEAD"])).trim();
		} catch (error) {
			if (error instanceof Error && error.message.includes("Needed a single revision")) return undefined;
			throw error;
		}
	}

	#originKey(intent: Intent): string {
		try {
			const payload = JSON.parse(intent.payload_json) as { originRefJson?: unknown };
			if (typeof payload.originRefJson !== "string") return "unknown";
			return originKey(validateOriginRef(JSON.parse(payload.originRefJson) as never));
		} catch {
			return "unknown";
		}
	}

	#logField(value: string): string {
		return JSON.stringify(value).slice(1, -1);
	}

	#kill(point: string): void {
		if (process.env.GAJAEWAY_MEMORY_KILL_POINT === point) process.kill(process.pid, "SIGKILL");
	}
}
