/**
 * Audit log for the mutation gate.
 *
 * `MutationGate` only knows how to hand an entry to a sink. An audit trail
 * nobody can read is a compliance ornament, so the log is a two-way surface:
 * `append` for the gate, `tail` for `GET /api/audit` and the console panel that
 * renders it directly under the mutation form.
 */

import { appendFile, mkdir, open } from "node:fs/promises";
import { dirname } from "node:path";
import type { AuditEntry } from "./gate";

export type AuditLog = {
	append(entry: AuditEntry): Promise<void>;
	/** Newest first, at most `limit` entries. */
	tail(limit: number): Promise<readonly AuditEntry[]>;
};

const MEMORY_AUDIT_CAP = 10_000;
const AUDIT_TAIL_CHUNK_BYTES = 64 * 1024;

/** In-memory log for tests and for a deployment that deliberately keeps no file. */
export function memoryAuditLog(): AuditLog {
	const entries: AuditEntry[] = [];
	return {
		append: async (entry) => {
			entries.push(entry);
			if (entries.length > MEMORY_AUDIT_CAP) entries.splice(0, entries.length - MEMORY_AUDIT_CAP);
		},
		tail: async (limit) => (limit <= 0 ? [] : entries.slice(-limit).reverse()),
	};
}

/**
 * Append-only JSONL at `$GAJAEWAY_HOME/admin-audit.jsonl`. Appends are
 * serialised through a promise chain so two concurrent mutations cannot
 * interleave partial lines, and a malformed line never hides the rest of the
 * file from the reader.
 */
export function jsonlAuditLog(path: string): AuditLog {
	let writes: Promise<void> = Promise.resolve();
	let directoryReady: Promise<void> | undefined;

	const ready = (): Promise<void> => {
		directoryReady ??= mkdir(dirname(path), { recursive: true }).then(() => undefined);
		return directoryReady;
	};

	return {
		append: async (entry) => {
			writes = writes.then(async () => {
				await ready();
				await appendFile(path, `${JSON.stringify(entry)}\n`, "utf8");
			});
			await writes;
		},
		tail: async (limit) => {
			if (limit <= 0) return [];
			let handle: Awaited<ReturnType<typeof open>>;
			try {
				handle = await open(path, "r");
			} catch {
				return [];
			}
			try {
				const info = await handle.stat();
				if (info.size === 0) return [];
				const newestFirst: AuditEntry[] = [];
				let position = info.size;
				let carry: Buffer = Buffer.alloc(0);
				const chunk = Buffer.allocUnsafe(Math.min(AUDIT_TAIL_CHUNK_BYTES, info.size));
				while (position > 0 && newestFirst.length < limit) {
					const readSize = Math.min(chunk.length, position);
					position -= readSize;
					const { bytesRead } = await handle.read(chunk, 0, readSize, position);
					if (bytesRead <= 0) break;
					// Split on newline bytes first: a chunk edge can fall inside a UTF-8 character.
					const combined = Buffer.concat([chunk.subarray(0, bytesRead), carry]);
					const firstBreak = combined.indexOf(0x0a);
					if (position > 0 && firstBreak === -1) {
						carry = combined;
						continue;
					}
					carry = position > 0 ? combined.subarray(0, firstBreak) : Buffer.alloc(0);
					const lines = combined
						.subarray(position > 0 ? firstBreak + 1 : 0)
						.toString("utf8")
						.split("\n");
					for (let i = lines.length - 1; i >= 0 && newestFirst.length < limit; i--) {
						const line = lines[i]!.trim();
						if (line.length === 0) continue;
						try {
							newestFirst.push(JSON.parse(line) as AuditEntry);
						} catch {
							// A truncated tail line is not a reason to hide the audit trail.
						}
					}
				}
				return newestFirst;
			} finally {
				await handle.close();
			}
		},
	};
}
