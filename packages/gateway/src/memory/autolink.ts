import { readFile, writeFile } from "node:fs/promises";
import { basename, join, relative } from "node:path";
import type { MemoryClosureQueue } from "./closure";
import { corpusEntries, regenerateMap } from "./doctrine";
import { loadRegistry } from "./registry";

/**
 * Deterministic crosslinker for the canonical memory corpus.
 *
 * The LLM canonicalization pass was asked to wrap entity mentions in links and
 * did it unevenly (live backfill: good on one host, thin on the others). The
 * mechanical part — "this exact name has a canonical file, link its first
 * mention" — needs no model at all, so it runs as a deterministic sweep:
 *
 * - Every canonical (non-raw-daily) note contributes aliases: its filename
 *   stem, its first `# heading` text, and any `aliases:` list in frontmatter.
 * - Every note gets the FIRST plain-text occurrence of each alias wrapped in a
 *   relative Markdown link (one link per alias per file, longest alias first).
 * - Protected regions are never rewritten: YAML frontmatter, fenced code
 *   blocks, inline code, existing links, headings, and HTML comments. Files
 *   marked with a non-empty `generated_by` frontmatter value are skipped.
 *
 * The model's job shrinks to supplying good aliases/tags metadata; the wiring
 * itself is reproducible and idempotent.
 */

export interface AliasEntry {
	readonly alias: string;
	readonly path: string;
}

export interface AutolinkReport {
	readonly filesChanged: number;
	readonly linksAdded: number;
	readonly aliases: number;
	readonly commitSha: string | null;
	readonly elapsedMs: number;
}

const MIN_ALIAS_LENGTH = 3;
/** Longest stretch of scanning between two yields to the gateway event loop. */
const YIELD_AFTER_MS = 25;

/** Frontmatter block at the very top of a note, if any. */
function frontmatterEnd(text: string): number {
	if (!text.startsWith("---\n")) return 0;
	const end = text.indexOf("\n---", 4);
	if (end === -1) return 0;
	const lineEnd = text.indexOf("\n", end + 4);
	return lineEnd === -1 ? text.length : lineEnd + 1;
}

export function frontmatterList(text: string, key: string): string[] {
	const end = frontmatterEnd(text);
	if (!end) return [];
	const block = text.slice(0, end);
	// Inline list: `key: [a, b]`
	const inline = block.match(new RegExp(`^${key}:\\s*\\[([^\\]]*)\\]`, "m"));
	if (inline?.[1] !== undefined)
		return inline[1]
			.split(",")
			.map((item) => item.trim().replace(/^["']|["']$/g, ""))
			.filter(Boolean);
	// Block list: `key:` followed by `- item` lines.
	const at = block.match(new RegExp(`^${key}:\\s*$`, "m"));
	if (!at || at.index === undefined) return [];
	const items: string[] = [];
	for (const line of block.slice(at.index + at[0].length).split("\n")) {
		const item = line.match(/^\s*-\s+(.+?)\s*$/);
		if (!item) {
			if (line.trim() === "") continue;
			break;
		}
		items.push((item[1] as string).replace(/^["']|["']$/g, ""));
	}
	return items;
}

/** Scalar frontmatter value, using the same block boundary as `frontmatterList`. */
function frontmatterValue(text: string, key: string): string | undefined {
	const end = frontmatterEnd(text);
	if (!end) return undefined;
	const escaped = key.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
	const match = text.slice(0, end).match(new RegExp(`^${escaped}:[ \\t]*([^\\r\\n]*)`, "m"));
	const value = match?.[1]
		?.trim()
		.replace(/^["']|["']$/g, "")
		.trim();
	return value || undefined;
}

export function isGeneratedFile(text: string): boolean {
	return frontmatterValue(text, "generated_by") !== undefined;
}

function headingTitle(text: string): string | undefined {
	const match = text.slice(frontmatterEnd(text)).match(/^#\s+(.+?)\s*$/m);
	return match?.[1];
}

function normalizeAlias(alias: string): string {
	return alias.trim().toLowerCase();
}

export async function buildAliasIndex(
	_root: string,
	files: readonly string[],
	texts: ReadonlyMap<string, string>,
): Promise<AliasEntry[]> {
	const entries = new Map<string, AliasEntry>();
	const claim = (alias: string, path: string) => {
		const normalized = normalizeAlias(alias);
		if (normalized.length < MIN_ALIAS_LENGTH) return;
		// Generic words make terrible link anchors; an alias that two files claim
		// is ambiguous and dropped entirely rather than linked arbitrarily.
		const existing = entries.get(normalized);
		if (existing && existing.path !== path) entries.set(normalized, { alias: normalized, path: "" });
		else entries.set(normalized, { alias: normalized, path });
	};
	for (const path of files) {
		const text = texts.get(path);
		if (text === undefined) continue;
		const stem = basename(path, ".md");
		if (!/^\d{4}-\d{2}(-\d{2})?$/.test(stem) && stem !== "index") claim(stem, path);
		const title = headingTitle(text);
		// Dated event titles ("Event — 2026-08-27 ...") are sentences, not names.
		if (title && title.length <= 40 && !/\d{4}-\d{2}-\d{2}/.test(title)) claim(title, path);
		for (const alias of frontmatterList(text, "aliases")) claim(alias, path);
	}
	return [...entries.values()]
		.filter((entry) => entry.path !== "")
		.sort((a, b) => b.alias.length - a.alias.length || a.alias.localeCompare(b.alias));
}

/**
 * Case fold at least as coarse as the `iu` matching below, so a folded lookup can
 * only over-select aliases, never miss one.
 */
function fold(text: string): string {
	return text.toLowerCase().toUpperCase().toLowerCase().replaceAll("ς", "σ");
}

/** Character trie over folded aliases; `positions` are the index entries ending at this node. */
interface AliasTrie {
	readonly next: Map<number, AliasTrie>;
	readonly positions: number[];
}

/** One trie per alias index, reused for every file of a sweep. */
const aliasTries = new WeakMap<readonly AliasEntry[], AliasTrie>();

function aliasTrie(index: readonly AliasEntry[]): AliasTrie {
	let root = aliasTries.get(index);
	if (root) return root;
	root = { next: new Map(), positions: [] };
	for (let position = 0; position < index.length; position++) {
		const alias = fold((index[position] as AliasEntry).alias);
		let node = root;
		for (let at = 0; at < alias.length; at++) {
			const code = alias.charCodeAt(at);
			let child = node.next.get(code);
			if (!child) {
				child = { next: new Map(), positions: [] };
				node.next.set(code, child);
			}
			node = child;
		}
		node.positions.push(position);
	}
	aliasTries.set(index, root);
	return root;
}

/** Aliases occurring anywhere in `text`, in index order: one pass over the text, not one per alias. */
function candidateAliases(text: string, index: readonly AliasEntry[]): AliasEntry[] {
	const root = aliasTrie(index);
	const folded = fold(text);
	const found = new Set<number>();
	for (let start = 0; start < folded.length; start++) {
		let node = root.next.get(folded.charCodeAt(start));
		for (let at = start + 1; node; at++) {
			for (const position of node.positions) found.add(position);
			node = at < folded.length ? node.next.get(folded.charCodeAt(at)) : undefined;
		}
	}
	return [...found].sort((a, b) => a - b).map((position) => index[position] as AliasEntry);
}

/** Ranges of `text` that must never be rewritten. */
function protectedRanges(text: string): Array<[number, number]> {
	const ranges: Array<[number, number]> = [];
	const front = frontmatterEnd(text);
	if (front) ranges.push([0, front]);
	for (const match of text.matchAll(/```[\s\S]*?(?:```|$)/g)) ranges.push([match.index, match.index + match[0].length]);
	for (const match of text.matchAll(/`[^`\n]*`/g)) ranges.push([match.index, match.index + match[0].length]);
	for (const match of text.matchAll(/\[[^\]\n]*\]\([^)\n]*\)/g))
		ranges.push([match.index, match.index + match[0].length]);
	for (const match of text.matchAll(/^#{1,6}\s.*$/gm)) ranges.push([match.index, match.index + match[0].length]);
	for (const match of text.matchAll(/<!--[\s\S]*?(?:-->|$)/g))
		ranges.push([match.index, match.index + match[0].length]);

	// A generated region is the span between matching start/end marker comments.
	// Pair each start with the matching end at the same nesting depth; an
	// unterminated start conservatively protects the rest of the file.
	const markers = [...text.matchAll(/<!--[ \t]*([a-z0-9][a-z0-9._-]*):(start|end)[ \t]*-->/g)];
	for (let index = 0; index < markers.length; index++) {
		const marker = markers[index] as RegExpMatchArray;
		if (marker[2] !== "start") continue;
		const name = marker[1] as string;
		let depth = 0;
		let close: RegExpMatchArray | undefined;
		for (let candidate = index + 1; candidate < markers.length; candidate++) {
			const next = markers[candidate] as RegExpMatchArray;
			if (next[1] !== name) continue;
			if (next[2] === "start") depth++;
			else if (depth === 0) {
				close = next;
				break;
			} else depth--;
		}
		const end = close ? (close.index as number) + close[0].length : text.length;
		ranges.push([marker.index as number, end]);
	}
	return ranges;
}

function inRanges(ranges: ReadonlyArray<[number, number]>, start: number, end: number): boolean {
	return ranges.some(([from, to]) => start < to && end > from);
}

export function autolinkText(
	text: string,
	selfPath: string,
	index: readonly AliasEntry[],
): { text: string; added: number } {
	if (isGeneratedFile(text)) return { text, added: 0 };
	// Single pass over the file: protected ranges are computed ONCE and edits are
	// collected first, then applied back-to-front so offsets stay valid. Using a
	// lowercased substring pre-check skips compiling/running RegExp for aliases
	// absent from this file (typically >99% of aliases on large corpora).
	const ranges = protectedRanges(text);
	const lowerText = text.toLowerCase();
	const edits: Array<{ start: number; end: number; target: string }> = [];
	const usedTargets = new Set<string>();
	const taken: Array<[number, number]> = [];
	// Most aliases never occur in a given file. Trying a path, a link lookup and a
	// regex for every one of them kept a 7,000-note sweep at 100% CPU for longer
	// than the liveness probe allows, so the sweep was killed and retried forever.
	for (const entry of candidateAliases(text, index)) {
		if (entry.path === selfPath) continue;
		const aliasLower = entry.alias.toLowerCase();
		if (!lowerText.includes(aliasLower)) continue;
		const target = relative(join(selfPath, ".."), entry.path).replaceAll("\\", "/");
		// One link per target per file, ever: a file that already links this
		// canonical note (by hand or by an earlier sweep) is left alone. This is
		// what makes the sweep idempotent and keeps prose from turning blue.
		if (usedTargets.has(target) || text.includes(`](${target})`)) continue;
		let searchFrom = 0;
		for (;;) {
			const start = lowerText.indexOf(aliasLower, searchFrom);
			if (start < 0) break;
			const end = start + aliasLower.length;
			searchFrom = start + 1;
			if (inRanges(ranges, start, end) || inRanges(taken, start, end)) continue;
			// Boundaries: prefix-strict (no letter/digit before, so "가재" never
			// matches inside "웨이가재"), suffix Latin-strict only — Korean particles
			// attach directly to the noun ("개발가재를"), so a CJK suffix is a valid
			// mention edge while a Latin/digit suffix is a longer identifier.
			const before = text[start - 1] ?? " ";
			const after = text[end] ?? " ";
			if (/[\p{L}\p{N}_]/u.test(before) || /[A-Za-z0-9_]/.test(after)) continue;
			edits.push({ start, end, target });
			usedTargets.add(target);
			taken.push([start, end]);
			break; // first occurrence per alias per file
		}
	}
	let out = text;
	for (const edit of edits.sort((a, b) => b.start - a.start))
		out = `${out.slice(0, edit.start)}[${out.slice(edit.start, edit.end)}](${edit.target})${out.slice(edit.end)}`;
	return { text: out, added: edits.length };
}

export async function autolinkCorpus(root: string, closure?: MemoryClosureQueue): Promise<AutolinkReport> {
	const startedAt = performance.now();
	const registry = await loadRegistry(root);
	const raw = new Set(registry.byPriority.filter((axis) => axis.id === "daily").map((axis) => axis.root));
	const files = (await corpusEntries(root)).filter(
		(path) => path !== "MEMORY.md" && ![...raw].some((prefix) => path.startsWith(`${prefix}/`)),
	);
	const texts = new Map<string, string>();
	for (const path of files) {
		try {
			texts.set(path, await readFile(join(root, path), "utf8"));
		} catch {
			// A mapped file may already be gone; the audit reports that separately.
		}
	}
	const writableFiles = files.filter((path) => {
		const text = texts.get(path);
		return text !== undefined && !isGeneratedFile(text);
	});
	const index = await buildAliasIndex(root, writableFiles, texts);
	let filesChanged = 0;
	let linksAdded = 0;
	const modifiedFiles: { path: string; rewritten: string; added: number }[] = [];

	// Detect changes (fast path, outside lock)
	let sliceStartedAt = performance.now();
	for (let position = 0; position < writableFiles.length; position++) {
		const path = writableFiles[position] as string;
		const text = texts.get(path);
		if (text === undefined) continue;
		const { text: rewritten, added } = autolinkText(text, path, index);
		if (added > 0) {
			modifiedFiles.push({ path, rewritten, added });
			linksAdded += added;
		}
		if (performance.now() - sliceStartedAt >= YIELD_AFTER_MS) {
			await Bun.sleep(0);
			sliceStartedAt = performance.now();
		}
	}

	if (modifiedFiles.length === 0)
		return {
			filesChanged: 0,
			linksAdded: 0,
			aliases: index.length,
			commitSha: null,
			elapsedMs: Math.round(performance.now() - startedAt),
		};
	filesChanged = modifiedFiles.length;

	// If no closure, just write locally (test mode, no commit)
	if (!closure) {
		for (const { path, rewritten } of modifiedFiles) await writeFile(join(root, path), rewritten);
		await regenerateMap(root, registry);
		return {
			filesChanged,
			linksAdded,
			aliases: index.length,
			commitSha: null,
			elapsedMs: Math.round(performance.now() - startedAt),
		};
	}

	// With closure, run the full write, map regeneration, stage and commit transaction
	// through the same FIFO as intents.
	const commitSha = await closure.enqueueWork(async () => {
		for (const { path, rewritten } of modifiedFiles) await writeFile(join(root, path), rewritten);
		await regenerateMap(root, registry);
		const writer = closure.getWriter(root);
		await writer.stageFiles(...modifiedFiles.map((item) => item.path), "MEMORY.md");
		return writer.commit(`Memory autolink sweep: ${linksAdded} links in ${filesChanged} files`);
	});

	return {
		filesChanged,
		linksAdded,
		aliases: index.length,
		commitSha: commitSha ?? null,
		elapsedMs: Math.round(performance.now() - startedAt),
	};
}
