import { constants } from "node:fs";
import { type FileHandle, open } from "node:fs/promises";
import {
	WORK_PROGRESS_INTENT_MAX_CHARS,
	WORK_PROGRESS_TEXT_MAX_CHARS,
	type WorkProgressText,
	type WorkProgressToolCall,
} from "@gajae-gateway/protocol";

/**
 * Read-only progress from the tail of a saved gjc session transcript (#814).
 *
 * The transcript is `<agentDir>/sessions/<scope>/<created>_<sessionId>.jsonl`,
 * one JSON row per line, appended while the lane works and often many MB. It is
 * read backwards from its current end in fixed chunks and the scan stops as soon
 * as the requested rows are found, so cost tracks what is shown, not file size.
 * The file is opened read-only and never written, locked or touched otherwise:
 * the lane cannot tell it was read.
 */

/** Never read further back than this from the end. */
export const TRANSCRIPT_TAIL_MAX_SCAN_BYTES = 16 * 1024 * 1024;
/** A row longer than this (an image or huge tool output) is skipped, never buffered whole. */
export const TRANSCRIPT_TAIL_MAX_ROW_BYTES = 4 * 1024 * 1024;
const CHUNK_BYTES = 256 * 1024;
const TOOL_NAME_MAX_CHARS = 64;

export interface TranscriptTailOptions {
	/** Assistant text blocks and tool calls to return, each. */
	readonly limit: number;
	/** Applied to every returned string before it is cut to size. */
	readonly redact: (text: string) => string;
	/** Optional cross-field redaction for secrets split across arbitrary fields. */
	readonly redactFields?: (fields: readonly string[]) => {
		readonly fields: readonly string[];
		readonly counts: Readonly<Record<string, number>>;
	};
	readonly maxScanBytes?: number;
	readonly maxRowBytes?: number;
}

export interface TranscriptTail {
	readonly bytes: number;
	readonly scannedBytes: number;
	readonly complete: boolean;
	readonly skippedRows: number;
	readonly turnStartedAt: string | null;
	readonly toolInFlight: WorkProgressToolCall | null;
	readonly assistantTexts: readonly WorkProgressText[];
	readonly toolCalls: readonly WorkProgressToolCall[];
}

type Row = Record<string, unknown>;

function record(value: unknown): Row | undefined {
	return value !== null && typeof value === "object" && !Array.isArray(value) ? (value as Row) : undefined;
}

function iso(value: unknown): string | null {
	const time = typeof value === "number" ? value : typeof value === "string" ? Date.parse(value) : Number.NaN;
	return Number.isFinite(time) && time >= 0 && time <= 8.64e15 ? new Date(time).toISOString() : null;
}

/** Redacts first, then cuts, so a cut can never expose part of a secret the full text would hide. */
function bounded(text: string, max: number, redact: (text: string) => string): { text: string; truncated: boolean } {
	const redacted = redact(text);
	const truncated = redacted.length > max;
	return { text: truncated ? `${redacted.slice(0, max - 1)}…` : redacted, truncated };
}

interface RedactField {
	get(): string;
	set(value: string): void;
}

type MutableToolCall = {
	name: string;
	intent?: string;
	at: string | null;
	status: WorkProgressToolCall["status"];
};

/**
 * Redacts the separate returned strings as one stream. Known secrets shorter
 * than the guard's matching window can be split across messages or fields so
 * no single field matches; when a combination matches, the affected fields are
 * merged into one redacted value and the earlier fragments are cleared.
 */
function redactAcrossFields(fields: readonly RedactField[], redact: (text: string) => string): void {
	const changed = (values: readonly string[]): string | undefined => {
		for (const separator of ["\n", ""]) {
			const merged = redact(values.join(separator));
			const individual = values.map((value) => redact(value)).join(separator);
			if (merged !== individual) return merged;
		}
		return undefined;
	};
	// Merge consecutive fields until every window of adjacent fields is clean.
	for (let guard = 0; guard <= fields.length; guard++) {
		let merged = false;
		for (let start = 0; start < fields.length && !merged; start++) {
			let values = [fields[start]!.get()];
			if (!values[0]) continue;
			for (let end = start + 1; end < fields.length; end++) {
				values.push(fields[end]!.get());
				const replacement = changed(values);
				if (replacement === undefined) continue;
				fields[end]!.set(replacement);
				for (let clear = start; clear < end; clear++) fields[clear]!.set("");
				merged = true;
				break;
			}
		}
		if (!merged) break;
	}
	// Also catch fragments placed in non-adjacent returned fields.
	for (let guard = 0; guard <= fields.length * fields.length; guard++) {
		let merged = false;
		for (let i = 0; i < fields.length && !merged; i++) {
			const first = fields[i]!.get();
			if (!first) continue;
			for (let j = i + 1; j < fields.length; j++) {
				const second = fields[j]!.get();
				if (!second) continue;
				const replacement = changed([first, second]);
				if (replacement === undefined) continue;
				fields[j]!.set(replacement);
				fields[i]!.set("");
				merged = true;
				break;
			}
		}
		if (!merged) break;
	}
	// Last-resort fallback for arbitrary interleaved fragments when no richer
	// cross-field redactor was supplied: try small subsets of short fields.
	const candidates = fields
		.map((_, index) => index)
		.filter((index) => {
			const value = fields[index]!.get().trim();
			return value.length > 0 && value.length <= 64;
		});
	if (candidates.length > 2 && candidates.length <= 10) {
		for (let guard = 0; guard <= fields.length; guard++) {
			let merged = false;
			const search = (start: number, chosen: number[]): boolean => {
				if (chosen.length >= 3) {
					const values = chosen.map((index) => fields[index]!.get());
					const replacement = changed(values);
					if (replacement !== undefined) {
						fields[chosen.at(-1)!]!.set(replacement);
						for (const index of chosen.slice(0, -1)) fields[index]!.set("");
						return true;
					}
				}
				if (chosen.length >= 6) return false;
				for (let position = start; position < candidates.length; position++) {
					chosen.push(candidates[position]!);
					if (search(position + 1, chosen)) return true;
					chosen.pop();
				}
				return false;
			};
			merged = search(0, []);
			if (!merged) break;
		}
	}
	// Format-shaped credentials can be split across more fields than the subset
	// search above, with punctuation inserted between the fragments. Compact the
	// fields to the credential alphabet and probe from each field's early offsets;
	// a format match means every non-empty field belongs to the leaked sequence,
	// so fail closed on all of them.
	const compactFields = fields.map((field) =>
		field
			.get()
			.replace(/\[REDACTED:[^\]]+\]/g, "")
			.replace(/[^A-Za-z0-9_-]/g, ""),
	);
	const compacted = compactFields.join("");
	if (compacted.length > 0 && compacted.length <= 4096) {
		const starts = new Set<number>();
		let offset = 0;
		for (const compact of compactFields) {
			for (let index = 0; index < Math.min(compact.length, 32); index++) starts.add(offset + index);
			offset += compact.length;
		}
		for (const start of starts) {
			const candidate = compacted.slice(start);
			const redacted = redact(candidate);
			if (redacted === candidate) continue;
			const marker = redacted.match(/\[REDACTED:[^\]]+\]/)?.[0] ?? "[REDACTED:known_secret]";
			for (const field of fields) if (field.get().trim()) field.set(marker);
			break;
		}
	}
}

/**
 * Feeds complete rows to `visit`, newest first, until it returns true or the
 * scan floor is reached. The bytes after the last newline are a row still being
 * written and are never parsed; the first row of a window that does not start at
 * offset 0 is cut and dropped the same way.
 */
async function scanBackward(
	handle: FileHandle,
	size: number,
	maxScanBytes: number,
	maxRowBytes: number,
	visit: (row: Buffer) => boolean,
	skip: () => void,
): Promise<{ scannedBytes: number; stopped: boolean }> {
	const floor = Math.max(0, size - maxScanBytes);
	let position = size;
	// Pieces of the row that continues before `position`, oldest first.
	let pending: Buffer[] = [];
	let pendingBytes = 0;
	let oversized = false;
	let tail = true;
	while (position > floor) {
		const start = Math.max(floor, position - CHUNK_BYTES);
		const chunk = Buffer.allocUnsafe(position - start);
		let read = 0;
		while (read < chunk.length) {
			const result = await handle.read(chunk, read, chunk.length - read, start + read);
			if (result.bytesRead === 0) throw new Error("transcript shrank while it was read");
			read += result.bytesRead;
		}
		position = start;
		let end = chunk.length;
		let index = end === 0 ? -1 : chunk.lastIndexOf(0x0a, end - 1);
		while (index !== -1) {
			const piece = chunk.subarray(index + 1, end);
			if (tail) {
				tail = false;
				if (piece.length > 0) skip();
			} else if (oversized) skip();
			else {
				const row = pending.length === 0 ? piece : Buffer.concat([piece, ...pending]);
				if (row.length > maxRowBytes) skip();
				else if (row.length > 0 && visit(row)) return { scannedBytes: size - start, stopped: true };
			}
			pending = [];
			pendingBytes = 0;
			oversized = false;
			end = index;
			index = end === 0 ? -1 : chunk.lastIndexOf(0x0a, end - 1);
		}
		if (!oversized && end > 0) {
			pendingBytes += end;
			if (pendingBytes > maxRowBytes) {
				oversized = true;
				pending = [];
			} else pending.unshift(chunk.subarray(0, end));
		}
	}
	if (tail && pendingBytes > 0) skip();
	// Only a window that reaches offset 0 holds the first row whole.
	if (floor === 0 && !tail) {
		if (oversized) skip();
		else if (pendingBytes > 0 && visit(Buffer.concat(pending))) return { scannedBytes: size, stopped: true };
	}
	return { scannedBytes: size - floor, stopped: false };
}

/** Reads the progress view from the end of the transcript at `path`. Throws when it cannot be read. */
export async function readTranscriptTail(path: string, options: TranscriptTailOptions): Promise<TranscriptTail> {
	const limit = options.limit;
	const redact = options.redact;
	const handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW);
	try {
		const stat = await handle.stat();
		if (!stat.isFile()) throw new Error("transcript is not a regular file");
		const results = new Map<string, boolean>();
		const texts: Array<{ at: string | null; text: string }> = [];
		const tools: MutableToolCall[] = [];
		const fields: RedactField[] = [];
		let toolInFlight: MutableToolCall | null = null;
		let turnStartedAt: string | null = null;
		let newestUserSeen = false;
		// Any assistant or user message newer than the row being visited.
		let newerMessage = false;
		let skippedRows = 0;
		const visit = (bytes: Buffer): boolean => {
			let row: Row | undefined;
			try {
				row = record(JSON.parse(bytes.toString("utf8")));
			} catch {
				skippedRows++;
				return false;
			}
			const message = row?.type === "message" ? record(row.message) : undefined;
			if (!message) return false;
			const at = iso(row?.timestamp) ?? iso(message.timestamp);
			if (message.role === "toolResult") {
				if (typeof message.toolCallId === "string") results.set(message.toolCallId, message.isError === true);
				return false;
			}
			if (message.role === "user") {
				if (!newestUserSeen) {
					turnStartedAt = at;
					newestUserSeen = true;
				}
				newerMessage = true;
			} else if (message.role === "assistant") {
				const content = Array.isArray(message.content) ? message.content : [];
				for (let i = content.length - 1; i >= 0; i--) {
					const block = record(content[i]);
					if (block?.type === "toolCall" && typeof block.name === "string") {
						const id = typeof block.id === "string" ? block.id : "";
						const saved = results.get(id);
						const status =
							saved === undefined
								? skippedRows > 0
									? "unknown"
									: newerMessage
										? "no_result"
										: "running"
								: saved
									? "error"
									: "ok";
						const intent = record(block.arguments)?._i;
						// Keep complete redacted fields until cross-field detection has run; clipping here
						// would drop a secret fragment before the matcher could see it.
						const call: MutableToolCall = {
							name: redact(block.name),
							...(typeof intent === "string" && intent.trim() ? { intent: redact(intent.trim()) } : {}),
							at,
							status,
						};
						if (status === "running") toolInFlight ??= call;
						if (tools.length < limit) {
							tools.push(call);
							// Encounter order is newest-first; reversed later to name then intent.
							if (call.intent !== undefined)
								fields.push({ get: () => call.intent ?? "", set: (value) => (call.intent = value) });
							fields.push({ get: () => call.name, set: (value) => (call.name = value) });
						}
					} else if (block?.type === "text" && typeof block.text === "string" && block.text.trim()) {
						if (texts.length < limit) {
							const item = { at, text: redact(block.text.trim()) };
							texts.push(item);
							fields.push({ get: () => item.text, set: (value) => (item.text = value) });
						}
					}
				}
				newerMessage = true;
			}
			return newestUserSeen && texts.length >= limit && tools.length >= limit;
		};
		const scan = await scanBackward(
			handle,
			stat.size,
			options.maxScanBytes ?? TRANSCRIPT_TAIL_MAX_SCAN_BYTES,
			options.maxRowBytes ?? TRANSCRIPT_TAIL_MAX_ROW_BYTES,
			visit,
			() => {
				skippedRows++;
			},
		);
		fields.reverse();
		// Narrowing does not see assignments made inside the scan closure.
		const pendingCall = toolInFlight as MutableToolCall | null;
		if (pendingCall && !tools.includes(pendingCall)) {
			const inflight = pendingCall;
			fields.push({ get: () => inflight.name, set: (value) => (inflight.name = value) });
			if (inflight.intent !== undefined)
				fields.push({ get: () => inflight.intent ?? "", set: (value) => (inflight.intent = value) });
		}
		if (options.redactFields && fields.length > 1) {
			const cross = options.redactFields(fields.map((field) => field.get()));
			if (cross.fields.length === fields.length)
				for (let index = 0; index < fields.length; index++) {
					const value = cross.fields[index] ?? "";
					if (value !== fields[index]!.get()) fields[index]!.set(value);
				}
		}
		redactAcrossFields(fields, redact);
		const assistantTexts: WorkProgressText[] = texts.reverse().flatMap((item) => {
			if (!item.text) return [];
			const clipped = bounded(item.text, WORK_PROGRESS_TEXT_MAX_CHARS, redact);
			return [{ at: item.at, text: clipped.text, truncated: clipped.truncated }];
		});
		const boundedTool = (call: MutableToolCall): WorkProgressToolCall => {
			const intent = call.intent ? bounded(call.intent, WORK_PROGRESS_INTENT_MAX_CHARS, redact).text : undefined;
			return {
				name: bounded(call.name, TOOL_NAME_MAX_CHARS, redact).text,
				...(intent ? { intent } : {}),
				at: call.at,
				status: call.status,
			};
		};
		const toolCalls: WorkProgressToolCall[] = tools.reverse().map(boundedTool);
		const toolInFlightResult = toolInFlight ? boundedTool(toolInFlight) : null;
		return {
			bytes: stat.size,
			scannedBytes: scan.scannedBytes,
			complete: scan.stopped || scan.scannedBytes === stat.size,
			skippedRows,
			turnStartedAt,
			toolInFlight: toolInFlightResult,
			assistantTexts,
			toolCalls,
		};
	} finally {
		await handle.close();
	}
}
