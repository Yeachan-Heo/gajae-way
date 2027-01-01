import { readFile, stat } from "node:fs/promises";
import { join } from "node:path";
import { frontmatterList } from "./autolink";
import { axisEntries, safePointer } from "./doctrine";
import { type AxisRegistry, loadRegistry } from "./registry";

export interface MemoryHit {
	path: string;
	score: number;
	excerpt: string;
}

interface IndexedDocument {
	readonly mtimeMs: number;
	readonly size: number;
	readonly text: string;
	readonly lower: string;
	readonly tags: readonly string[];
	readonly tokenCount: number;
	readonly termCounts: ReadonlyMap<string, number>;
}

const DOC_CACHE_LIMIT = 20_000;
const READ_CONCURRENCY = 32;
const docCache = new Map<string, IndexedDocument>();

function rememberDoc(absPath: string, doc: IndexedDocument): void {
	docCache.delete(absPath);
	docCache.set(absPath, doc);
	if (docCache.size > DOC_CACHE_LIMIT) {
		const oldest = docCache.keys().next().value;
		if (oldest !== undefined) docCache.delete(oldest);
	}
}

async function loadIndexedDocument(absPath: string): Promise<IndexedDocument | undefined> {
	try {
		const info = await stat(absPath);
		const cached = docCache.get(absPath);
		if (cached && cached.mtimeMs === info.mtimeMs && cached.size === info.size) {
			rememberDoc(absPath, cached);
			return cached;
		}
		const text = await readFile(absPath, "utf8");
		const tags = documentTags(text);
		const base = words(text);
		for (const tag of tags) for (let boost = 0; boost < 2; boost++) base.push(...words(tag));
		const termCounts = new Map<string, number>();
		for (const term of base) termCounts.set(term, (termCounts.get(term) ?? 0) + 1);
		const indexed: IndexedDocument = {
			mtimeMs: info.mtimeMs,
			size: info.size,
			text,
			lower: text.toLowerCase(),
			tags,
			tokenCount: base.length,
			termCounts,
		};
		rememberDoc(absPath, indexed);
		return indexed;
	} catch {
		docCache.delete(absPath);
		return undefined;
	}
}

async function mapBounded<T, R>(items: readonly T[], limit: number, fn: (item: T) => Promise<R>): Promise<R[]> {
	const results = new Array<R>(items.length);
	let cursor = 0;
	const workers = Array.from({ length: Math.min(limit, items.length) }, async () => {
		for (;;) {
			const idx = cursor++;
			if (idx >= items.length) break;
			results[idx] = await fn(items[idx]!);
		}
	});
	await Promise.all(workers);
	return results;
}

// CJK text is unsegmented/agglutinative: a whole-word tokenizer makes the
// inflected form ("정본화를") a different term from its stem ("정본화"), so
// Korean queries silently missed. CJK words therefore index their character
// bigrams alongside the whole word, symmetrically for documents and queries.
const CJK_RE = /[\u1100-\u11ff\u3040-\u30ff\u3130-\u318f\u4e00-\u9fff\uac00-\ud7af]/u;
const words = (text: string): string[] => {
	const terms = text.toLowerCase().match(/[\p{L}\p{N}_]+/gu) ?? [];
	const out: string[] = [];
	for (const term of terms) {
		out.push(term);
		if (term.length >= 2 && CJK_RE.test(term))
			for (let index = 0; index < term.length - 1; index++) out.push(term.slice(index, index + 2));
	}
	return out;
};

/** Declared topic labels: frontmatter `tags:` plus inline `#tag` (Obsidian syntax). */
export function documentTags(text: string): string[] {
	const found = new Set<string>(frontmatterList(text, "tags").map((tag) => tag.toLowerCase().replace(/^#/, "")));
	for (const match of text.matchAll(/(?:^|\s)#([\p{L}\p{N}_/-]{2,})/gu)) {
		const tag = (match[1] as string).toLowerCase();
		// Markdown headings arrive as "# Title" with a space and never match; pure
		// numbers ("#1234", issue refs) are not topic labels.
		if (!/^\d+$/.test(tag)) found.add(tag);
	}
	return [...found];
}

async function pointers(root: string): Promise<string[]> {
	const map = await readFile(join(root, "MEMORY.md"), "utf8");
	// A hand-edited map is untrusted input: a pointer may only ever name a file
	// inside the corpus, and `safePointer` decodes escapes before deciding, so
	// `%2e%2e/secret.md` cannot walk out of the root behind a literal `..` check.
	return [...map.matchAll(/\]\(([^)]+\.md)\)/g)]
		.map((match) => safePointer(root, match[1]))
		.filter((path): path is string => path !== undefined);
}

async function axisFiles(registry: AxisRegistry, root: string): Promise<string[]> {
	// Recursive per axis, because a routable axis nests: ops keeps a rule index
	// plus rule packs under ops/rules/, and a flat walk made every rule pack
	// unsearchable unless the map happened to still point at it. Custom axes are
	// walked by exactly the same code as the built-ins.
	const perAxis = await Promise.all(registry.axes.map((axis) => axisEntries(root, axis)));
	return perAxis.flat().sort();
}

export async function searchMemory(
	root: string,
	query: string,
	limit = 10,
	registry?: AxisRegistry,
): Promise<MemoryHit[]> {
	const resolved = registry ?? (await loadRegistry(root));
	const priority = (path: string) => resolved.axisForPath(path)?.retrievalPriority ?? 0;
	const mapped = await pointers(root);
	const mappedSet = new Set(mapped);
	const files = [...mapped, ...(await axisFiles(resolved, root)).filter((path) => !mappedSet.has(path))];
	const terms = words(query);
	if (!terms.length) return [];
	// A pointer the map still advertises may already be gone; the audit reports
	// that as `map_dangling`, which means the corpus is stale rather than corrupt.
	// Recall must therefore degrade to the files it can actually read instead of
	// failing the whole query on one missing document.
	const loaded = await mapBounded(files, READ_CONCURRENCY, async (path) => {
		const doc = await loadIndexedDocument(join(root, path));
		return doc ? { path, doc } : undefined;
	});
	const documents = loaded.filter((entry): entry is { path: string; doc: IndexedDocument } => entry !== undefined);
	if (documents.length === 0) return [];
	let totalTokens = 0;
	for (const { doc } of documents) totalTokens += doc.tokenCount;
	const averageLength = totalTokens / (documents.length || 1);
	// Only compute document frequency for the unique query terms (O(Q * D) instead of O(all_vocab)).
	const uniqueTerms = [...new Set(terms)];
	const documentFrequency = new Map<string, number>();
	for (const term of uniqueTerms) {
		let df = 0;
		for (const { doc } of documents) if (doc.termCounts.has(term)) df++;
		documentFrequency.set(term, df);
	}
	const scored: MemoryHit[] = [];
	for (const { path, doc } of documents) {
		let score = 0;
		for (const term of terms) {
			const frequency = doc.termCounts.get(term) ?? 0;
			if (!frequency) continue;
			const df = documentFrequency.get(term) ?? 0;
			const idf = Math.log(1 + (documents.length - df + 0.5) / (df + 0.5));
			score += idf * ((frequency * 2.2) / (frequency + 1.2 * (1 - 0.75 + (0.75 * doc.tokenCount) / averageLength)));
		}
		if (score <= 0) continue;
		let match = Number.POSITIVE_INFINITY;
		for (const term of terms) {
			const at = doc.lower.indexOf(term);
			if (at >= 0 && at < match) match = at;
		}
		const offset = match === Number.POSITIVE_INFINITY ? 0 : match;
		scored.push({
			path,
			score,
			excerpt: doc.text.slice(Math.max(0, offset - 50), Math.max(0, offset - 50) + 200).replace(/\s+/g, " "),
		});
	}
	// Equal-scoring documents are ordered by the axis's declared retrieval
	// priority, so operating doctrine outranks raw capture on a tie instead of
	// whichever path happens to sort first.
	scored.sort(
		(a, b) =>
			b.score - a.score ||
			priority(b.path) - priority(a.path) ||
			(mappedSet.has(b.path) ? 1 : 0) - (mappedSet.has(a.path) ? 1 : 0) ||
			a.path.localeCompare(b.path),
	);
	const cap = Math.max(0, Math.min(50, Math.floor(limit)));
	const top = scored.slice(0, cap);
	// Link expansion: canonical notes crosslink related people/projects/decisions,
	// so a strong hit pulls its 1-hop neighbours in as discounted secondary hits.
	// That stitches context BM25 alone cannot see (the neighbour may not contain
	// the query terms at all), without ever displacing a direct lexical hit.
	if (top.length && top.length < cap) {
		const have = new Set(top.map((hit) => hit.path));
		const byPath = new Map(documents.map((entry) => [entry.path, entry.doc]));
		for (const hit of [...top]) {
			if (top.length >= cap) break;
			const source = byPath.get(hit.path);
			if (!source) continue;
			for (const match of source.text.matchAll(/\]\(([^)#\s]+\.md)\)/g)) {
				if (top.length >= cap) break;
				const neighbour = safePointer(root, join(hit.path, "..", match[1] as string));
				if (!neighbour || have.has(neighbour) || !byPath.has(neighbour)) continue;
				have.add(neighbour);
				const text = byPath.get(neighbour)?.text ?? "";
				top.push({
					path: neighbour,
					score: hit.score * 0.3,
					excerpt: `[linked from ${hit.path}] ${text.slice(0, 180).replace(/\s+/g, " ")}`,
				});
			}
		}
		// Tag expansion: notes sharing a declared tag with a top hit are the same
		// topic group (Obsidian tag groups), pulled in below link neighbours.
		for (const hit of [...top]) {
			if (top.length >= cap) break;
			const hitTags = new Set(byPath.get(hit.path)?.tags ?? []);
			if (!hitTags.size) continue;
			for (const { path, doc } of documents) {
				if (top.length >= cap) break;
				if (have.has(path)) continue;
				const shared = doc.tags.find((tag) => hitTags.has(tag));
				if (!shared) continue;
				have.add(path);
				top.push({
					path,
					score: hit.score * 0.2,
					excerpt: `[shared tag #${shared} with ${hit.path}] ${doc.text.slice(0, 160).replace(/\s+/g, " ")}`,
				});
			}
		}
		top.sort((a, b) => b.score - a.score || priority(b.path) - priority(a.path) || a.path.localeCompare(b.path));
	}
	return top;
}
