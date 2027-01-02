import {
	hasLeadingSilenceMarker,
	isSilenceToken,
	isSilentOutput,
	splitBreakParts,
	WORK_REASON_CODES,
} from "@gajae-gateway/protocol";

/**
 * Splits a worker reply on `[BREAK]` like the chat path and drops every silent
 * part. When the excerpt is clipped, only the final (incomplete) part uses the
 * leading-marker rule so a truncated visible tail is not mistaken for closing
 * silence; complete parts use the full policy. Returns undefined when no
 * speakable part remains; otherwise the original text when nothing was dropped,
 * or the remaining complete/visible parts joined.
 */
export interface WorkOutputShot {
	readonly disposition: "pending" | "available" | "unavailable" | "silent";
	readonly excerpt: string | null;
	readonly proof: { readonly byteLength: number } | null;
	readonly reportedSilence?: true;
}

export function utf8Prefix(text: string, maxBytes = 2048): string {
	let bytes = 0;
	let end = 0;
	for (const scalar of text) {
		const length = Buffer.byteLength(scalar, "utf8");
		if (bytes + length > maxBytes) break;
		bytes += length;
		end += scalar.length;
	}
	return text.slice(0, end);
}

function replyParts(text: string, clipped: boolean): { readonly text: string; readonly complete: boolean }[] {
	const raw = splitBreakParts(text);
	const trailingDelimiter = raw.length > 1 && (raw[raw.length - 1] ?? "").trim().length === 0;
	const parts = raw.map((part) => part.trim()).filter((part) => part.length > 0);
	return parts.map((part, index) => ({
		text: part,
		complete: !clipped || index < parts.length - 1 || trailingDelimiter,
	}));
}

function silentPart(part: string, complete: boolean): boolean {
	return complete ? isSilentOutput(part) : isSilenceToken(part) || hasLeadingSilenceMarker(part);
}

interface VisibleWorkOutputProjection {
	readonly text: string | undefined;
	readonly clipped: boolean;
}

function projectVisibleWorkOutput(text: string, clipped: boolean): VisibleWorkOutputProjection {
	const parts = replyParts(text, clipped);
	if (parts.length === 0) return { text: undefined, clipped: false };
	let dropped = false;
	const kept: Array<{ readonly text: string; readonly complete: boolean }> = [];
	for (const part of parts) {
		if (silentPart(part.text, part.complete)) {
			dropped = true;
			continue;
		}
		kept.push(part);
	}
	if (kept.length === 0) return { text: undefined, clipped: false };
	const last = kept[kept.length - 1]!;
	return {
		text: !dropped && kept.length === parts.length ? text : kept.map((part) => part.text).join("\n[BREAK]\n"),
		clipped: clipped && !last.complete,
	};
}

export function visibleWorkOutput(text: string, clipped = false): string | undefined {
	return projectVisibleWorkOutput(text, clipped).text;
}

/** Complete non-silent parts only; a clipped tail cannot be proven speakable. */
function completeVisibleWorkOutput(text: string, clipped: boolean): string | undefined {
	const parts = replyParts(text, clipped);
	const kept = parts.filter((part) => part.complete && !isSilentOutput(part.text)).map((part) => part.text);
	return kept.length > 0 ? kept.join("\n[BREAK]\n") : undefined;
}

/**
 * Reclassifies a persisted or freshly read excerpt under the current per-part
 * silence policy. Legacy rows may carry stale whole-text classification or a
 * missing silence proof.
 */
export function reclassifyWorkOutput<T extends WorkOutputShot>(output: T): T {
	if (output.excerpt === null) return output;
	const clipped = output.proof !== null && Buffer.byteLength(output.excerpt, "utf8") < output.proof.byteLength;
	// Keep the bounded raw excerpt for durable inspection; reports project visible parts.
	const visible = visibleWorkOutput(output.excerpt, clipped);
	if (output.disposition === "silent") {
		if (output.proof === null) return output;
		// A complete mixed reply can carry earlier visible parts even when the
		// stale whole-text classification was silent; when the excerpt is clipped,
		// replace it with only the complete visible projection so a clipped tail
		// whose closing silence marker fell past the excerpt boundary can never leak.
		const completeVisible = completeVisibleWorkOutput(output.excerpt, clipped);
		if (completeVisible === undefined) return output;
		return {
			...output,
			disposition: "available",
			...(clipped ? { excerpt: utf8Prefix(completeVisible) } : {}),
			knownSilence: null,
		} as T;
	}
	if (output.disposition === "available") {
		if (visible === undefined) {
			if (output.proof === null) return output;
			if (clipped) {
				// A clipped excerpt cannot prove the hidden remainder was silent and
				// must not leak its silent prefix; withhold it instead.
				return { ...output, disposition: "unavailable", excerpt: null } as T;
			}
			return { ...output, disposition: "silent", knownSilence: output.proof } as T;
		}
		return output;
	}
	if (output.disposition === "unavailable") {
		if (visible === undefined) return { ...output, excerpt: null } as T;
		return visible === output.excerpt ? output : ({ ...output, excerpt: utf8Prefix(visible) } as T);
	}
	return output;
}

function reportBodyContentMatches(content: string, output: WorkOutputShot): boolean {
	if (output.excerpt === null) return false;
	const clipped = output.proof !== null && Buffer.byteLength(output.excerpt, "utf8") < output.proof.byteLength;
	const visible = visibleWorkOutput(output.excerpt, clipped);
	const sources = new Set<string>([output.excerpt]);
	if (visible !== undefined) sources.add(visible);
	for (const source of sources) {
		for (const candidate of [source, source.trim()]) {
			if (candidate.length === 0) continue;
			if (content === candidate || content.startsWith(candidate) || candidate.startsWith(content)) return true;
		}
	}
	return false;
}

/**
 * A report reason prefix is generated metadata, not inferred from a leading
 * word: validate it against the source attempt's terminal reason or the raw
 * worker excerpt. Worker prose that happens to begin with a reason-shaped word
 * (for example `refusal: [SILENT] is not a refusal code`) is content, not
 * metadata, and must keep that word for filtering and delivery.
 */
function reportReasonPrefixIsMetadata(
	body: string,
	prefix: string,
	output: WorkOutputShot,
	sourceReason?: string | null,
): boolean {
	if (output.excerpt !== null) {
		const stripped = body.slice(prefix.length);
		const content = splitReportFactsSuffix(body).content;
		const strippedContent = splitReportFactsSuffix(stripped).content;
		if (reportBodyContentMatches(body, output) || reportBodyContentMatches(content, output)) return false;
		if (reportBodyContentMatches(stripped, output) || reportBodyContentMatches(strippedContent, output)) return true;
	}
	const reason = prefix.slice(0, -2);
	return sourceReason !== undefined && sourceReason !== null && sourceReason !== "end_turn" && sourceReason === reason;
}

function reportBodyOffset(text: string, output: WorkOutputShot, sourceReason?: string | null): number | undefined {
	const match = /^\[lane [^\]\n]*\] (?:completed|failed|attempt_ended): /.exec(text);
	if (!match) return undefined;
	let offset = match[0].length;
	const lead = /^([a-z][a-z0-9_]*): /.exec(text.slice(offset));
	if (
		lead &&
		lead[1] !== "end_turn" &&
		WORK_REASON_CODES.has(lead[1]) &&
		reportReasonPrefixIsMetadata(text.slice(offset), lead[0], output, sourceReason)
	)
		offset += lead[0].length;
	return offset;
}

const REPORT_BYTE_LIMIT = 2048;
const REPORT_SHA = "[0-9a-fA-F]{7,40}";
const REPORT_FACT_TOKEN = [
	`head=${REPORT_SHA}`,
	"pushed=(?:true|false|unknown)",
	`remoteHead=${REPORT_SHA}`,
	"pr=\\d+",
	"checks=(?:red\\(.*\\)|green|pending)",
	`prHead=${REPORT_SHA}`,
	"receiptState=(?:absent|present|missing|unknown)",
	"errorCode=[a-z_]+",
	"kind=(?:stopped|success|failure|failed|cancelled|completed)",
	"provenance=(?:client_cancel|runtime|broker|receipt|agent|agent_end|agent_failed|deadline)",
	"code=(?:prompt_failed|prompt_deadline_exceeded)",
	"providerCode=(?:provider_http_\\d+|[a-z_]+)",
	"phase=(?:submission|post_start)",
	"category=(?:provider_transport|provider_rejected|agent_runtime|deadline|unknown)",
].join("|");
const REPORT_FACT_SUFFIX = new RegExp(`(^|\\s)(${REPORT_FACT_TOKEN})$`);
const REPORT_COMPLETION_SUFFIX =
	/(^|\s)(completion_check_(?:untrusted_worktree|waiting|error exit=(?:unknown|\d+)|exhausted retries=\d+|spawn_failed|timeout)(?:_containment_incomplete)?)$/;
const REPORT_NO_TEXT = "lane ended with no text";

function splitReportFactsSuffix(body: string): { readonly content: string; readonly suffix: string } {
	let end = body.length;
	const peel = (pattern: RegExp): boolean => {
		const match = body.slice(0, end).match(pattern);
		if (match?.index === undefined) return false;
		// A suffix token is separated from the report content by whitespace;
		// a token at the very start of the body is content, not a suffix.
		const separator = match[1] ?? "";
		if (separator === "") return false;
		end = match.index;
		return true;
	};
	peel(REPORT_COMPLETION_SUFFIX);
	while (peel(REPORT_FACT_SUFFIX)) {}
	return { content: body.slice(0, end), suffix: body.slice(end) };
}

/**
 * Revalidates a persisted formatted work report (which prefixes the raw
 * excerpt with a lane/status header and appends repo facts/status as a suffix)
 * against the current per-part silence policy. A base-era leading `[SILENT]`
 * result stays hidden behind that header from the generic payload classifier,
 * so replay must inspect the formatted excerpt separately from its facts
 * suffix. Returns undefined when nothing speakable remains.
 */
export function reclassifyLegacyWorkReportText(
	text: string,
	output: WorkOutputShot,
	attemptOwned = true,
	sourceReason?: string | null,
): string | undefined {
	const offset = reportBodyOffset(text, output, sourceReason);
	if (offset === undefined) return text;
	const head = text.slice(0, offset);
	const body = text.slice(offset);
	const bodyBytes = Buffer.byteLength(body, "utf8");
	const textBytes = Buffer.byteLength(text, "utf8");
	const headBytes = Buffer.byteLength(head, "utf8");
	let { content, suffix } = splitReportFactsSuffix(body);
	if (content === REPORT_NO_TEXT) return text;
	const proofBytes = output.proof?.byteLength;
	let contentBytes = Buffer.byteLength(content, "utf8");
	const suffixBytes = Buffer.byteLength(suffix, "utf8");
	const rawBodyBudget = REPORT_BYTE_LIMIT - headBytes - suffixBytes;
	// A clipped body can end 1-3 bytes below the limit when utf8Prefix stops
	// before a multibyte scalar. Only proof of the longer raw response can show
	// the rendered content is a truncated prefix rather than a complete report.
	const proofShortened =
		proofBytes !== undefined &&
		textBytes < REPORT_BYTE_LIMIT &&
		textBytes >= REPORT_BYTE_LIMIT - 3 &&
		contentBytes <= rawBodyBudget &&
		rawBodyBudget - contentBytes <= 3 &&
		proofBytes > rawBodyBudget &&
		proofBytes > contentBytes &&
		// Complete worker prose ending in a fact-shaped token has proof bytes equal
		// to the rendered body; it must not look like a clipped suffix-bearing report.
		proofBytes !== bodyBytes;
	let suffixValidated = false;
	if (suffix !== "" && proofBytes !== undefined && proofBytes === contentBytes) {
		suffixValidated = true;
	}
	if (suffix !== "" && !suffixValidated) {
		const completionMatch = suffix.match(REPORT_COMPLETION_SUFFIX);
		const completionSuffix = completionMatch?.[2] ? ` ${completionMatch[2]}` : "";
		// Without source-byte validation only the fixed completion token is
		// trusted as report metadata; fact-shaped tokens may be raw worker prose.
		// Preserve them as content when they belong to a non-silent part instead of
		// discarding visible output (for example a fact-shaped final `[BREAK]` part).
		const factsSuffix = suffix.slice(0, completionMatch?.index ?? suffix.length);
		const lastPart = (splitBreakParts(content).at(-1) ?? "").trim();
		if (factsSuffix !== "" && !isSilentOutput(lastPart)) {
			content += factsSuffix;
			contentBytes = Buffer.byteLength(content, "utf8");
		}
		suffix = completionSuffix;
	}
	const placeholderReport = (): string | undefined => (suffix !== "" ? `${head}${REPORT_NO_TEXT}${suffix}` : undefined);
	if (attemptOwned && output.reportedSilence === true) return placeholderReport();
	const bodyBudget = REPORT_BYTE_LIMIT - headBytes - Buffer.byteLength(suffix, "utf8");
	let projectedClipped: boolean | undefined;
	if (output.excerpt !== null) {
		const sourceClipped = proofBytes !== undefined && Buffer.byteLength(output.excerpt, "utf8") < proofBytes;
		const projection = projectVisibleWorkOutput(output.excerpt, sourceClipped);
		if (
			projection.clipped &&
			projection.text !== undefined &&
			(content === projection.text || projection.text.startsWith(content))
		)
			projectedClipped = true;
	}
	const clipped =
		projectedClipped ??
		(proofShortened ||
			(proofBytes !== undefined &&
				textBytes === REPORT_BYTE_LIMIT &&
				contentBytes === bodyBudget &&
				proofBytes > contentBytes));
	const filtered = visibleWorkOutput(content, clipped);
	if (output.proof === null) {
		// Without attribution proof, only trust content that needs no filtering;
		// never resurrect mixed output or rewrite a clipped body from a guess.
		if (filtered === content) {
			if (output.excerpt === null || output.excerpt.trim().length === 0) {
				// An unvalidated reason prefix can hide a leading silence marker from
				// the generic classifier. If stripping a reason-shaped lead would
				// filter any part, fail closed instead of leaking that content.
				const lead = /^([a-z][a-z0-9_]*): /.exec(content);
				if (lead && lead[1] !== "end_turn" && WORK_REASON_CODES.has(lead[1])) {
					const stripped = content.slice(lead[0].length);
					if (visibleWorkOutput(stripped, clipped) !== stripped) return placeholderReport();
				}
			}
			return text;
		}
		return filtered === undefined ? placeholderReport() : undefined;
	}
	if (filtered === undefined) {
		// A wholly silent report with completion evidence becomes the normal
		// no-text placeholder plus that suffix instead of dropping the evidence.
		return placeholderReport();
	}
	if (filtered === content) return text;
	return `${head}${filtered}${suffix}`;
}
