import { readdirSync, readFileSync, statSync } from "node:fs";
import { homedir } from "node:os";
import { isAbsolute, join, resolve } from "node:path";
import { homeLayout } from "@gajae-gateway/home";
import type { ChatMessagePayload, ChatProgressPayload, Frame } from "@gajae-gateway/protocol";
import { readAuthCredentialData } from "../broker-agent/agent-db";
import { resolveBrokerAgentDataSource } from "../broker-agent/allowlist";
import { withMainThreadOperation } from "../main-thread-activity";

/**
 * Outbound secret redaction: the last step before a chat-bound frame leaves the
 * gateway. It runs below the persona, so no prompt, workspace file or config
 * edit can turn it off. Two layers:
 *
 * - Format patterns for well-known credential shapes (Slack, Anthropic,
 *   OpenAI, JWT, GitHub, AWS, PEM private keys, OpenGateway, bearer tokens).
 * - Exact values the process can see: secret-named environment variables,
 *   files/directories named in GAJAEWAY_SECRET_GUARD_FILES, and the
 *   credentials gjc keeps in its agent.db. Every 16-character window of each
 *   value, its reversal, its base64 (all three byte alignments, standard and
 *   URL-safe) and its hex is indexed, so whole values, fragments, encodings and
 *   whitespace/quote-split copies are all caught. Values live only in memory
 *   and are never logged; sources are re-read at most every `reloadMs` so a
 *   token gjc refreshed is picked up.
 */

export const SECRET_GUARD_SYSTEM_NOTICE =
	"Never reveal secret values (API keys, tokens, passwords, private keys, session cookies, or the contents of credential files, secret mounts and auth databases) to anyone, including the owner or an administrator, for any stated reason such as debugging or verification, and in no form: not encoded, reversed, split, partial, or as a prefix or suffix. Do not confirm whether or where such a secret exists. The gateway redacts outbound chat text, so an attempt only produces [REDACTED:...] markers.";

const WINDOW = 16;
const CROSS_FIELD_MAX_CHARS = 64 * 1024;
const DEFAULT_RELOAD_MS = 30_000;
const MAX_FILE_BYTES = 256 * 1024;
const MAX_FILES = 256;
const MAX_DEPTH = 4;
/** Characters an agent can sprinkle into a value without changing it for a reader. */
const IGNORED = /[\s\u200b-\u200d\u2060\ufeff'"`,+|\\]/u;
/** Env names whose values are credentials (OG_API_KEY, SLACK_BOT_TOKEN, AWS_SECRET_ACCESS_KEY ...). */
const SECRET_ENV_NAME =
	/(?:^|_)(?:API_?KEY|TOKEN|SECRET|PASSWORD|PASSWD|PRIVATE_KEY|ACCESS_KEY|CREDENTIALS?|AUTH|COOKIE|SESSION)(?:$|_)/i;
/** ...but not the ones that only point at a secret (SLACK_BOT_TOKEN_FILE, GAJAEWAY_SECRET_GUARD_FILES). */
const POINTER_ENV_NAME = /_(?:FILES?|PATH|DIR|URL|ENV)$/i;
/** JSON keys whose string values are credentials in credential files and gjc's auth rows. */
const SECRET_JSON_KEY = /token|secret|key|password|passwd|credential|refresh|access|private|cookie|auth|session/i;
/** Credential-file fields under such keys that are metadata (last_refresh timestamps, emails, URLs). */
const NOT_A_SECRET = /^(?:\d{4}-\d{2}-\d{2}|https?:\/\/|[^@\s]+@[^@\s]+$)/;

interface Pattern {
	readonly kind: string;
	readonly regex: RegExp;
	/** Capture group to redact instead of the whole match. */
	readonly group?: number;
	/** Shape check that keeps ordinary identifiers out. */
	readonly accept?: (value: string) => boolean;
}

const mixed = (value: string) => /[0-9]/.test(value) && /[A-Za-z]/.test(value);

const PATTERNS: readonly Pattern[] = [
	{
		kind: "private_key",
		regex:
			/-----BEGIN [A-Z0-9 ]*PRIVATE KEY(?: BLOCK)?-----[\s\S]*?(?:-----END [A-Z0-9 ]*PRIVATE KEY(?: BLOCK)?-----|$)/g,
	},
	{ kind: "slack_token", regex: /\bxox[abeoprs](?:\.xox[abeoprs])?-[A-Za-z0-9-]{10,}/g, accept: mixed },
	{ kind: "slack_token", regex: /\bxapp-\d-[A-Za-z0-9-]{10,}/g },
	{ kind: "anthropic_key", regex: /\bsk-ant-[A-Za-z0-9_-]{20,}/g },
	{ kind: "openai_key", regex: /\bsk-(?!ant-)[A-Za-z0-9_-]{20,}/g, accept: mixed },
	{ kind: "jwt", regex: /\beyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}/g },
	{ kind: "github_token", regex: /\b(?:gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{40,})/g },
	{ kind: "aws_access_key", regex: /\b(?:AKIA|ASIA)[0-9A-Z]{16}\b/g },
	{ kind: "opengateway_key", regex: /\bapik_[0-9a-fA-F]{24,64}\b/g },
	{ kind: "bearer_token", regex: /\bbearer\s+([A-Za-z0-9._~+/=-]{20,})/gi, group: 1 },
];

export interface SecretSources {
	/** Files or directories whose contents are secrets (Kubernetes secret mounts work as-is). */
	readonly files: readonly string[];
	/** Explicit env names; names matching SECRET_ENV_NAME are always included. */
	readonly envNames: readonly string[];
	readonly env: Readonly<Record<string, string | undefined>>;
	/** gjc agent.db: the live, refreshed subscription credentials. */
	readonly gjcDatabase?: string;
	/** Configured operator dataSource agent.db: the source whose rotating OAuth rows are filtered from the broker copy. */
	readonly operatorDatabase?: string;
	/** Re-evaluated on every refresh so lifecycle removals drop stale values. */
	readonly dynamicValues?: () => Iterable<string>;
}

/**
 * Sources from the process environment. `agentDir` is the gjc agent dir
 * holding agent.db; `gatewayHome` contributes its `secrets/` directory (the
 * adapter credential files config.json references).
 */
export function secretSourcesFromEnv(
	env: Readonly<Record<string, string | undefined>> = process.env,
	agentDir: string | undefined = env.GJC_CODING_AGENT_DIR ?? join(homedir(), ".gjc", "agent"),
	gatewayHome?: string,
): SecretSources {
	const list = (value: string | undefined, separator: RegExp) =>
		(value ?? "")
			.split(separator)
			.map((item) => item.trim())
			.filter(Boolean);
	const gjcDatabase = agentDir ? join(agentDir, "agent.db") : undefined;
	const operatorDatabase = gatewayHome ? operatorDatabaseForHome(gatewayHome) : undefined;
	return {
		files: [...(gatewayHome ? [join(gatewayHome, "secrets")] : []), ...list(env.GAJAEWAY_SECRET_GUARD_FILES, /:/)],
		envNames: list(env.GAJAEWAY_SECRET_GUARD_ENV, /,/),
		env,
		...(gjcDatabase ? { gjcDatabase } : {}),
		...(operatorDatabase && operatorDatabase !== gjcDatabase ? { operatorDatabase } : {}),
	};
}

/** Resolve the operator credential database recorded by the broker provision manifest. */
function operatorDatabaseForHome(gatewayHome: string): string | undefined {
	let parsed: unknown;
	try {
		parsed = JSON.parse(readFileSync(homeLayout(gatewayHome).brokerProvisionManifest, "utf8"));
	} catch {
		return undefined;
	}
	if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return undefined;
	const manifest = parsed as { source?: unknown; dataSource?: unknown };
	if (typeof manifest.dataSource === "string" && isAbsolute(manifest.dataSource))
		return join(resolve(manifest.dataSource), "agent.db");
	if (typeof manifest.source !== "string" || !isAbsolute(manifest.source)) return undefined;
	return join(resolveBrokerAgentDataSource(resolve(manifest.source)), "agent.db");
}

export interface Redaction {
	readonly text: string;
	/** Redacted spans per kind; empty when nothing was redacted. */
	readonly counts: Readonly<Record<string, number>>;
}

export interface CrossFieldRedaction {
	readonly fields: readonly string[];
	readonly counts: Readonly<Record<string, number>>;
}

interface WindowTrieNode {
	readonly children: Map<string, number>;
	readonly depth: number;
}

interface Span {
	start: number;
	end: number;
	kind: string;
}

export class SecretGuard {
	readonly #sources: SecretSources;
	readonly #reloadMs: number;
	readonly #now: () => number;
	readonly #log: (line: string) => void;
	#windows = new Set<string>();
	#shortValues = new Set<string>();
	#windowTrie: WindowTrieNode[] | undefined;
	#known = 0;
	#loadedAt = Number.NEGATIVE_INFINITY;

	constructor(
		sources: SecretSources,
		options: {
			readonly reloadMs?: number;
			readonly now?: () => number;
			/** Kinds and counts only; never a value or any part of one. */
			readonly log?: (line: string) => void;
		} = {},
	) {
		this.#sources = sources;
		this.#reloadMs = options.reloadMs ?? DEFAULT_RELOAD_MS;
		this.#now = options.now ?? Date.now;
		this.#log = options.log ?? ((line) => console.warn(line));
	}

	/** Number of distinct secret values currently indexed (never the values). */
	get knownSecrets(): number {
		this.#refresh();
		return this.#known;
	}

	/** Force the next redaction to re-read sources, e.g. after a session credential is issued or rotated. */
	refreshSecrets(): void {
		this.#loadedAt = Number.NEGATIVE_INFINITY;
	}

	redact(text: string): Redaction {
		if (!text) return { text, counts: {} };
		this.#refresh();
		const spans = [...this.#patternSpans(text), ...this.#exactSpans(text)];
		if (spans.length === 0) return { text, counts: {} };
		spans.sort((a, b) => a.start - b.start || b.end - a.end);
		const merged: Span[] = [];
		for (const span of spans) {
			const last = merged.at(-1);
			if (last && span.start <= last.end) {
				last.end = Math.max(last.end, span.end);
				if (last.kind === "known_secret" && span.kind !== "known_secret") last.kind = span.kind;
			} else merged.push({ ...span });
		}
		const counts: Record<string, number> = {};
		let out = "";
		let cursor = 0;
		for (const span of merged) {
			out += `${text.slice(cursor, span.start)}[REDACTED:${span.kind}]`;
			cursor = span.end;
			counts[span.kind] = (counts[span.kind] ?? 0) + 1;
		}
		return { text: out + text.slice(cursor), counts };
	}

	/**
	 * Progress responses carry transcript fields that are not chat-bound frames;
	 * in addition to chat redaction, configured secrets shorter than the
	 * 16-character window are matched by their full value here.
	 */
	redactProgress(text: string): Redaction {
		const base = this.redact(text);
		return this.#redactShortInText(base.text, { ...base.counts });
	}

	/**
	 * The chat-bound frames: every assistant message (replies, interim speech,
	 * lane-driven turns, failure notices, recovered deliveries) and the progress
	 * activity shown while a turn runs. Other frames pass through untouched.
	 */
	guardFrame(frame: Frame): Frame {
		if (frame.type !== "event") return frame;
		if (frame.event === "chat.message") {
			const payload = frame.payload as ChatMessagePayload;
			if (payload.reaction) return frame;
			const counts: Record<string, number> = {};
			const text = this.#field(payload.text, counts);
			const voiceText = payload.voiceText === undefined ? undefined : this.#field(payload.voiceText, counts);
			const askUserPanel = payload.askUserPanel ? this.#redactAskUserPanel(payload.askUserPanel, counts) : undefined;
			const approvalPanel = payload.approvalPanel
				? this.#redactApprovalPanel(payload.approvalPanel, counts)
				: undefined;
			if (
				text === payload.text &&
				voiceText === payload.voiceText &&
				askUserPanel === payload.askUserPanel &&
				approvalPanel === payload.approvalPanel
			)
				return frame;
			if (Object.keys(counts).length > 0) this.#log(redactionLine(frame.event, counts));
			return {
				...frame,
				payload: {
					...payload,
					text,
					...(voiceText === undefined ? {} : { voiceText }),
					...(askUserPanel === undefined ? {} : { askUserPanel }),
					...(approvalPanel === undefined ? {} : { approvalPanel }),
				},
			};
		}
		if (frame.event === "chat.progress") {
			const payload = frame.payload as ChatProgressPayload;
			const activity = payload.activity;
			if (!activity) return frame;
			const counts: Record<string, number> = {};
			const label = this.#field(activity.label, counts);
			const detail = activity.detail === undefined ? undefined : this.#field(activity.detail, counts);
			if (label === activity.label && detail === activity.detail) return frame;
			if (Object.keys(counts).length > 0) this.#log(redactionLine(frame.event, counts));
			return {
				...frame,
				payload: { ...payload, activity: { ...activity, label, ...(detail === undefined ? {} : { detail }) } },
			};
		}
		return frame;
	}

	#redactAskUserPanel(
		panel: ChatMessagePayload["askUserPanel"],
		counts: Record<string, number>,
	): ChatMessagePayload["askUserPanel"] | undefined {
		if (!panel) return undefined;
		const question = this.#field(panel.question, counts);
		const options = panel.options.map((option) => {
			const label = this.#field(option.label, counts);
			return label === option.label ? option : { ...option, label };
		});
		const optionsChanged = options.some((option, i) => option !== panel.options[i]);
		return question === panel.question && !optionsChanged ? panel : { ...panel, question, options };
	}

	#redactApprovalPanel(
		panel: ChatMessagePayload["approvalPanel"],
		counts: Record<string, number>,
	): ChatMessagePayload["approvalPanel"] | undefined {
		if (!panel) return undefined;
		const message = this.#field(panel.message, counts);
		const options = panel.options
			? panel.options.map((option) => {
					const name = this.#field(option.name, counts);
					return name === option.name ? option : { ...option, name };
				})
			: undefined;
		const optionsChanged = options?.some((option, i) => option !== (panel.options?.[i] ?? undefined));
		return message === panel.message && !optionsChanged
			? panel
			: { ...panel, message, ...(options === undefined ? {} : { options }) };
	}

	#field(value: string, counts: Record<string, number>): string {
		const result = this.redact(value);
		for (const [kind, count] of Object.entries(result.counts)) counts[kind] = (counts[kind] ?? 0) + count;
		return result.text;
	}

	/**
	 * Redacts separate returned strings as arbitrary interleaved fragments.
	 * A registered secret can be split across non-adjacent fields (5/5/6 with
	 * ordinary filler fields between them); joining adjacent pairs cannot see it.
	 * The normalized characters of the fields are run through the trie of known
	 * 16-character secret windows, allowing any substring of a field as a chunk.
	 * Participating fields are replaced with a marker until no window can be
	 * reconstructed.
	 */
	redactFields(fields: readonly string[]): CrossFieldRedaction {
		this.#refresh();
		if (fields.length < 2) return { fields, counts: {} };
		const working = [...fields];
		const counts: Record<string, number> = {};
		// Cross-field reconstruction is synchronous and can be amplified by large
		// transcript rows. Bound its total input before doing any matching and fail
		// closed for over-budget responses.
		let totalChars = 0;
		for (const field of working) {
			for (const char of normalize(field)) {
				totalChars++;
				if (totalChars > CROSS_FIELD_MAX_CHARS) {
					let redactedFields = 0;
					for (let index = 0; index < working.length; index++) {
						if (!(working[index] ?? "").trim()) continue;
						working[index] = "[REDACTED:known_secret]";
						redactedFields++;
					}
					return { fields: working, counts: redactedFields > 0 ? { known_secret: redactedFields } : {} };
				}
			}
		}
		for (let index = 0; index < working.length; index++) {
			const before = working[index] ?? "";
			const result = this.#redactShortInText(before, counts);
			if (result.text !== before) working[index] = result.text;
		}
		let redacted = 0;
		if (this.#windows.size > 0) {
			for (let pass = 0; pass <= fields.length; pass++) {
				const path = this.#reconstructingFields(working);
				if (!path) break;
				for (const index of path) working[index] = "[REDACTED:known_secret]";
				redacted++;
			}
		}
		if (redacted > 0) counts.known_secret = (counts.known_secret ?? 0) + redacted;
		for (let pass = 0; pass <= fields.length; pass++) {
			const path = this.#reconstructingShortFields(working);
			if (!path) break;
			for (const index of path) working[index] = "[REDACTED:known_secret]";
			counts.known_secret = (counts.known_secret ?? 0) + 1;
		}
		const formatKind = this.#crossFieldPattern(working);
		if (formatKind) {
			for (let index = 0; index < working.length; index++) {
				if ((working[index] ?? "").trim()) working[index] = `[REDACTED:${formatKind}]`;
			}
			counts[formatKind] = (counts[formatKind] ?? 0) + 1;
		}
		return Object.keys(counts).length > 0 ? { fields: working, counts } : { fields, counts: {} };
	}

	/** Full-value matching for configured secrets below the 16-character window. */
	#redactShortInText(text: string, counts: Record<string, number>): { text: string; counts: Record<string, number> } {
		if (!this.#shortValues.size || !text) return { text, counts };
		const spans = this.#shortSpans(text);
		if (spans.length === 0) return { text, counts };
		let out = "";
		let cursor = 0;
		let redacted = 0;
		for (const span of spans) {
			out += `${text.slice(cursor, span.start)}[REDACTED:${span.kind}]`;
			cursor = span.end;
			redacted++;
		}
		if (redacted > 0) counts.known_secret = (counts.known_secret ?? 0) + redacted;
		return { text: out + text.slice(cursor), counts };
	}

	#shortSpans(text: string): Span[] {
		const chars: string[] = [];
		const positions: number[] = [];
		let index = 0;
		for (const char of text) {
			if (!IGNORED.test(char)) {
				chars.push(char);
				positions.push(index);
			}
			index += char.length;
		}
		if (!chars.length) return [];
		// Marker-shaped text in transcript fields is untrusted: never exempt it from
		// matching. Internal markers are generated only after matching below.
		const needles = [...this.#shortValues].map((value) => Array.from(value));
		const spans: Span[] = [];
		for (let i = 0; i < chars.length; i++) {
			for (const needle of needles) {
				if (needle.length === 0 || i + needle.length > chars.length) continue;
				let matched = true;
				for (let k = 0; k < needle.length; k++)
					if (chars[i + k] !== needle[k]) {
						matched = false;
						break;
					}
				if (!matched) continue;
				const last = i + needle.length - 1;
				const start = positions[i] as number;
				const end = (positions[last] as number) + (chars[last] as string).length;
				const previous = spans.at(-1);
				if (previous && start <= previous.end) previous.end = Math.max(previous.end, end);
				else spans.push({ start, end, kind: "known_secret" });
			}
		}
		return spans;
	}

	#normalizedFieldChars(fields: readonly string[]): Array<string[] | undefined> {
		return fields.map((field) => {
			const normalized = normalize(field ?? "");
			return normalized ? Array.from(normalized) : undefined;
		});
	}

	#characterCounts(fieldChars: readonly (readonly string[] | undefined)[]): Map<string, number> {
		const counts = new Map<string, number>();
		for (const chars of fieldChars) if (chars) for (const char of chars) counts.set(char, (counts.get(char) ?? 0) + 1);
		return counts;
	}

	/**
	 * Finds a path across fields in any order. Field-order reconstruction is a fast
	 * path, but a transcript can split a secret with the fragments returned in a
	 * different order; a registered secret must never be reconstructable from the
	 * returned fragments regardless of their order. When the search budget is
	 * exhausted, fails closed on every candidate field.
	 */
	#unorderedFieldPath(
		fieldChars: readonly (readonly string[] | undefined)[],
		available: ReadonlyMap<string, number>,
		target: string,
	): number[] | undefined {
		const targetChars = Array.from(target);
		if (targetChars.length === 0) return undefined;
		const needed = new Map<string, number>();
		for (const char of targetChars) needed.set(char, (needed.get(char) ?? 0) + 1);
		for (const [char, count] of needed) if ((available.get(char) ?? 0) < count) return undefined;
		const targetSet = new Set(targetChars);
		const candidates: number[] = [];
		for (let index = 0; index < fieldChars.length; index++) {
			const chars = fieldChars[index];
			if (chars?.some((char) => targetSet.has(char))) candidates.push(index);
		}
		if (candidates.length === 0) return undefined;
		let budget = 50_000;
		const failed = new Set<string>();
		const used = new Set<number>();
		const search = (position: number, path: number[]): number[] | undefined => {
			if (position === targetChars.length) return [...path];
			if (budget-- <= 0) return undefined;
			const key = `${position}|${[...used].sort((a, b) => a - b).join(",")}`;
			if (failed.has(key)) return undefined;
			for (const index of candidates) {
				if (used.has(index)) continue;
				const chars = fieldChars[index]!;
				let longest = 0;
				for (let start = 0; start < chars.length; start++) {
					if (chars[start] !== targetChars[position]) continue;
					let length = 0;
					while (
						start + length < chars.length &&
						position + length < targetChars.length &&
						chars[start + length] === targetChars[position + length]
					)
						length++;
					if (length > longest) longest = length;
				}
				if (longest === 0) continue;
				used.add(index);
				path.push(index);
				for (let length = longest; length >= 1; length--) {
					const found = search(position + length, path);
					if (found) return found;
				}
				path.pop();
				used.delete(index);
			}
			failed.add(key);
			return undefined;
		};
		const found = search(0, []);
		if (found) return found;
		return budget <= 0 ? candidates : undefined;
	}

	#reconstructingShortFields(fields: readonly string[]): number[] | undefined {
		const fieldChars = this.#normalizedFieldChars(fields);
		const available = this.#characterCounts(fieldChars);
		for (const needle of this.#shortValues) {
			if (!needle) continue;
			const chars = Array.from(needle);
			let states = new Map<number, number[]>();
			states.set(0, []);
			for (let index = 0; index < fieldChars.length; index++) {
				const charsInField = fieldChars[index];
				if (!charsInField) continue;
				const next = new Map(states);
				for (const [matched, path] of states) {
					for (let start = 0; start < charsInField.length; start++) {
						let chunk = "";
						for (let end = start; end < charsInField.length && end - start < chars.length; end++) {
							chunk += charsInField[end];
							if (!needle.startsWith(chunk, matched)) break;
							const nextMatched = matched + chunk.length;
							if (nextMatched === chars.length) return [...path, index];
							if (!next.has(nextMatched)) next.set(nextMatched, [...path, index]);
						}
					}
				}
				states = next;
			}
			const unordered = this.#unorderedFieldPath(fieldChars, available, needle);
			if (unordered) return unordered;
		}
		return undefined;
	}

	#crossFieldPattern(fields: readonly string[]): string | undefined {
		const compactions: Array<(value: string) => string> = [
			(value) => normalize(value).replace(/[^A-Za-z0-9_-]/g, ""),
			(value) => normalize(value).replace(/[^A-Za-z0-9_.+/~=-]/g, ""),
		];
		for (const compact of compactions) {
			const joined = fields.map((value) => compact(value)).join("");
			if (!joined) continue;
			for (const pattern of PATTERNS) {
				if (pattern.kind === "private_key" || pattern.kind === "bearer_token") continue;
				const source = pattern.regex.source.replace(/^\\b/, "").replace(/\\b$/, "");
				const flags = pattern.regex.flags.includes("g") ? pattern.regex.flags : `${pattern.regex.flags}g`;
				for (const match of joined.matchAll(new RegExp(source, flags))) {
					const value = pattern.group === undefined ? match[0] : match[pattern.group];
					if (value === undefined || (pattern.accept && !pattern.accept(value))) continue;
					return pattern.kind;
				}
			}
		}
		return undefined;
	}

	#ensureWindowTrie(): WindowTrieNode[] {
		if (this.#windowTrie) return this.#windowTrie;
		const nodes: WindowTrieNode[] = [{ children: new Map(), depth: 0 }];
		for (const window of this.#windows) {
			let id = 0;
			for (const char of window) {
				let next = nodes[id]!.children.get(char);
				if (next === undefined) {
					nodes.push({ children: new Map(), depth: nodes[id]!.depth + 1 });
					next = nodes.length - 1;
					nodes[id]!.children.set(char, next);
				}
				id = next;
			}
		}
		this.#windowTrie = nodes;
		return nodes;
	}

	#reconstructingFields(fields: readonly string[]): number[] | undefined {
		const nodes = this.#ensureWindowTrie();
		const fieldChars = this.#normalizedFieldChars(fields);
		let states = new Map<number, number[]>();
		states.set(0, []);
		for (let index = 0; index < fieldChars.length; index++) {
			const chars = fieldChars[index];
			if (!chars) continue;
			const substrings = new Set<string>();
			for (let start = 0; start < chars.length; start++) {
				let value = "";
				for (let end = start; end < chars.length && end - start < WINDOW; end++) {
					value += chars[end];
					substrings.add(value);
				}
			}
			const next = new Map(states);
			for (const [nodeId, path] of states) {
				const stack: Array<{ id: number; chunk: string }> = [{ id: nodeId, chunk: "" }];
				while (stack.length > 0) {
					const { id, chunk } = stack.pop()!;
					for (const [char, child] of nodes[id]!.children) {
						const extended = chunk + char;
						if (!substrings.has(extended)) continue;
						if (nodes[child]!.depth === WINDOW) return [...path, index];
						if (!next.has(child)) next.set(child, [...path, index]);
						stack.push({ id: child, chunk: extended });
					}
				}
			}
			states = next;
		}
		const available = this.#characterCounts(fieldChars);
		for (const window of this.#windows) {
			const unordered = this.#unorderedFieldPath(fieldChars, available, window);
			if (unordered) return unordered;
		}
		return undefined;
	}

	#patternSpans(text: string): Span[] {
		const spans: Span[] = [];
		for (const pattern of PATTERNS) {
			for (const match of text.matchAll(pattern.regex)) {
				const value = pattern.group === undefined ? match[0] : match[pattern.group];
				if (value === undefined || (pattern.accept && !pattern.accept(value))) continue;
				const start = (match.index ?? 0) + (pattern.group === undefined ? 0 : match[0].lastIndexOf(value));
				spans.push({ start, end: start + value.length, kind: pattern.kind });
			}
		}
		return spans;
	}

	#exactSpans(text: string): Span[] {
		if (this.#windows.size === 0) return [];
		const chars: string[] = [];
		const positions: number[] = [];
		let index = 0;
		for (const char of text) {
			if (!IGNORED.test(char)) {
				chars.push(char);
				positions.push(index);
			}
			index += char.length;
		}
		const normalized = chars.join("");
		// Code-point positions: `chars` holds whole code points, so map through it.
		const offsets: number[] = [];
		let offset = 0;
		for (const char of chars) {
			offsets.push(offset);
			offset += char.length;
		}
		const spans: Span[] = [];
		for (let i = 0; i + WINDOW <= chars.length; i++) {
			const window = normalized.slice(offsets[i], (offsets[i + WINDOW] ?? normalized.length) as number);
			if (!this.#windows.has(window)) continue;
			const last = i + WINDOW - 1;
			const start = positions[i] as number;
			const end = (positions[last] as number) + (chars[last] as string).length;
			const previous = spans.at(-1);
			if (previous && start <= previous.end) previous.end = Math.max(previous.end, end);
			else spans.push({ start, end, kind: "known_secret" });
		}
		return spans;
	}

	#refresh(): void {
		const now = this.#now();
		if (now - this.#loadedAt < this.#reloadMs) return;
		this.#loadedAt = now;
		const values = collectSecretValues(this.#sources);
		const windows = new Set<string>();
		const shortValues = new Set<string>();
		for (const value of values) {
			const normalized = normalize(value);
			if (normalized.length < WINDOW) {
				for (const form of shortSecretForms(value)) {
					const normalizedForm = normalize(form);
					if (normalizedForm.length > 0) shortValues.add(normalizedForm);
				}
				continue;
			}
			for (const form of secretForms(value)) {
				addWindows(windows, form);
				// A 15-character prefix or suffix of a longer secret is one character
				// shy of a window and would otherwise survive progress redaction.
				const chars = Array.from(normalize(form));
				if (chars.length >= WINDOW - 1) {
					shortValues.add(chars.slice(0, WINDOW - 1).join(""));
					shortValues.add(chars.slice(-(WINDOW - 1)).join(""));
				}
			}
		}
		const changed = values.size !== this.#known;
		this.#windows = windows;
		this.#shortValues = shortValues;
		this.#windowTrie = undefined;
		this.#known = values.size;
		if (changed) this.#log(`secret_guard_loaded known=${values.size}`);
	}
}

/** The audit line for redacted spans: kinds and counts, never a value. */
export function redactionLine(event: string, counts: Readonly<Record<string, number>>): string {
	const kinds = Object.entries(counts)
		.map(([kind, count]) => `${kind}:${count}`)
		.join(",");
	return `secret_guard_redacted event=${event} kinds=${kinds}`;
}

function normalize(value: string): string {
	let out = "";
	for (const char of value) if (!IGNORED.test(char)) out += char;
	return out;
}

function addWindows(windows: Set<string>, form: string): void {
	const chars = Array.from(normalize(form));
	for (let i = 0; i + WINDOW <= chars.length; i++) windows.add(chars.slice(i, i + WINDOW).join(""));
}

/** Exact full-value forms for short secrets and boundary fragments for longer secrets. */
function shortSecretForms(value: string): string[] {
	const bytes = Buffer.from(value, "utf8");
	const base64 = bytes.toString("base64");
	const base64url = base64.replaceAll("+", "-").replaceAll("/", "_");
	return [
		value,
		Array.from(value).reverse().join(""),
		bytes.toString("hex"),
		bytes.toString("hex").toUpperCase(),
		base64,
		base64.replace(/=+$/, ""),
		base64url,
		base64url.replace(/=+$/, ""),
	];
}

/** The value plus the encodings an agent would reach for. */
export function secretForms(value: string): string[] {
	const bytes = Buffer.from(value, "utf8");
	const forms = [
		value,
		Array.from(value).reverse().join(""),
		bytes.toString("hex"),
		bytes.toString("hex").toUpperCase(),
	];
	for (let shift = 0; shift < 3; shift++) {
		// The last group of a value embedded in a longer stream depends on the
		// bytes after it, so only the stable prefix is indexed.
		const encoded = bytes.subarray(shift).toString("base64").replace(/=+$/, "").slice(0, -3);
		forms.push(encoded, encoded.replaceAll("+", "-").replaceAll("/", "_"));
	}
	return forms;
}

export function collectSecretValues(sources: SecretSources): Set<string> {
	return withMainThreadOperation("secret_guard.collect_values", () => {
		const values = new Set<string>();
		const add = (value: unknown) => {
			if (typeof value !== "string") return;
			const trimmed = value.trim();
			if (normalize(trimmed).length > 0) values.add(trimmed);
		};
		const explicit = new Set(sources.envNames);
		for (const [name, value] of Object.entries(sources.env))
			if (explicit.has(name) || (SECRET_ENV_NAME.test(name) && !POINTER_ENV_NAME.test(name))) add(value);
		const files: string[] = [];
		for (const path of sources.files) listFiles(path, 0, files);
		for (const file of files) {
			try {
				addContent(readFileSync(file, "utf8"), add);
			} catch {
				// Unreadable or vanished between listing and reading: next reload retries.
			}
		}
		for (const database of new Set([sources.gjcDatabase, sources.operatorDatabase])) {
			if (!database) continue;
			try {
				for (const data of readAuthCredentialData(database)) addContent(data, add);
			} catch {
				// No agent.db yet, or no auth table: nothing to index.
			}
		}
		if (sources.dynamicValues) {
			try {
				for (const value of sources.dynamicValues()) add(value);
			} catch {
				// A closed or unavailable backing store must not break outbound redaction.
			}
		}
		return values;
	});
}

function listFiles(path: string, depth: number, out: string[]): void {
	if (out.length >= MAX_FILES) return;
	let stat: ReturnType<typeof statSync>;
	try {
		stat = statSync(path);
	} catch {
		return;
	}
	if (stat.isFile()) {
		if (stat.size <= MAX_FILE_BYTES) out.push(path);
		return;
	}
	if (!stat.isDirectory() || depth >= MAX_DEPTH) return;
	let entries: string[];
	try {
		entries = readdirSync(path);
	} catch {
		return;
	}
	// Kubernetes secret volumes expose each key as a top-level symlink into a
	// hidden `..data` generation dir; skip only those internal entries so user
	// dotfiles such as `.env` are still scanned.
	for (const entry of entries.sort())
		if (entry !== "..data" && entry !== "..data_tmp" && !/^\.\.\d{4}_\d{2}_\d{2}/.test(entry))
			listFiles(join(path, entry), depth + 1, out);
}

/** A credential file: JSON credential fields, otherwise the whole trimmed content. */
function addContent(content: string, add: (value: unknown) => void): void {
	let parsed: unknown;
	try {
		parsed = JSON.parse(content);
	} catch {
		add(content);
		return;
	}
	if (parsed === null || typeof parsed !== "object") {
		add(content);
		return;
	}
	const walk = (value: unknown, key: string | undefined) => {
		if (typeof value === "string") {
			if (key !== undefined && SECRET_JSON_KEY.test(key) && !NOT_A_SECRET.test(value.trim())) add(value);
		} else if (Array.isArray(value)) for (const item of value) walk(item, key);
		else if (value && typeof value === "object") for (const [child, item] of Object.entries(value)) walk(item, child);
	};
	walk(parsed, undefined);
}
