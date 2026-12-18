import { readFile, stat } from "node:fs/promises";
import { join } from "node:path";
import { isGeneratedFile } from "./autolink";
import { corpusEntries } from "./doctrine";
import { NAVIGATION_SOURCE_MAX_BYTES, RULES_INDEX_PATH } from "./registry";

/** Default de-bloat byte threshold (config `memory` section): a memory file over 100 KB gets restructured. */
export const DEFAULT_DEBLOAT_BYTE_THRESHOLD = 102_400;

export interface OversizedMemoryFile {
	/** Corpus-root-relative path. */
	readonly path: string;
	readonly bytes: number;
	/** Set when this file's limit is lower than the scan threshold. */
	readonly limitBytes?: number;
}

/**
 * Memory files strictly larger than `thresholdBytes`, largest first.
 *
 * Walks the same corpus the validator audits (Markdown only, `.git` excluded),
 * and skips the generated surfaces: `MEMORY.md` and any file whose frontmatter
 * carries `generated_by`, since those are rewritten by their generator rather
 * than restructured by hand.
 *
 * The operating rules index is held to the session bootstrap ceiling when that
 * is lower than the threshold: the bootstrap drops the whole index above it, so
 * an index between the two sizes would never be injected and never be listed.
 */
export async function oversizedMemoryFiles(root: string, thresholdBytes: number): Promise<OversizedMemoryFile[]> {
	const found: OversizedMemoryFile[] = [];
	for (const path of await corpusEntries(root)) {
		if (path === "MEMORY.md") continue;
		const file = join(root, path);
		const bytes = (await stat(file).catch(() => undefined))?.size;
		const limitBytes =
			path === RULES_INDEX_PATH ? Math.min(thresholdBytes, NAVIGATION_SOURCE_MAX_BYTES) : thresholdBytes;
		if (bytes === undefined || bytes <= limitBytes) continue;
		const text = await readFile(file, "utf8").catch(() => undefined);
		if (text === undefined || isGeneratedFile(text)) continue;
		found.push(limitBytes < thresholdBytes ? { path, bytes, limitBytes } : { path, bytes });
	}
	return found.sort((a, b) => b.bytes - a.bytes || a.path.localeCompare(b.path));
}
