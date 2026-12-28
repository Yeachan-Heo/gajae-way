/**
 * Live finding (jip-gajae, 2026-09-02): a message with no attachment was
 * answered by reading an unrelated, months-old image from the workspace and
 * describing it as if the user had just sent it. Attachments are only what
 * the current message's body lists; the model must not go looking on disk.
 *
 * Live finding (sandoh, 2026-10-13): a screenshot posted in one Slack thread
 * was answered with another thread's photo. Both were `image.png`; the other
 * thread's failed turn had already downloaded its file into the shared
 * workspace, and the new turn opened that file instead of fetching its own.
 * A file on disk is the current attachment only when its id matches.
 */
export const ATTACHMENT_SCOPE_NOTICE =
	'Attachments: use native images attached to this turn as the current image input. They may be resized/compressed; do not claim to read fine detail that is no longer visible. Do not fetch another copy merely because an image description also contains a URL or path. Otherwise, a message includes an attachment only when its body lists one (e.g. "[image · name.png · id F0123ABCD · 12 KB · url]", "voice message", a URL). If the current message has neither native images nor an attachment listing, it has no attachment — do not open, search for, or describe files on disk as if the user had attached them, and never treat an older file as part of the current message. When fetching a listed attachment, fetch exactly that attachment by the id or URL in the body. A file already on disk (for example an earlier download in an attachments folder) belongs to the message and conversation it was downloaded for: the same or a generic file name such as image.png does not make it this message\'s attachment unless its id matches the id listed here.';

/**
 * Adapters render attachment metadata in brackets, with or without a URL.
 * Replayed history must not imply native bytes are attached: a fresh session's 24h recap carried
 * those CDN urls verbatim, and the model opened days-old screenshots and talked
 * about them as the current message (live: jip-gajae, 2026-09-01, the
 * "look-at-live-screenshot" incident). History keeps the human-readable part
 * and loses the handle.
 *
 * Attachment names are untrusted message metadata: a name may contain closing
 * brackets, newlines, separators, or URLs. Adapters escape those structural
 * characters when rendering, so the real closing bracket ends the description
 * and any prose after it survives; legacy unescaped records fall back to the
 * metadata tail and fail closed so URLs never leak. URLs are stripped wherever
 * they appear inside the description.
 */
const ATTACHMENT_KIND = "image|video|audio|file|voice message";
const ATTACHMENT_START = new RegExp(`\\[(${ATTACHMENT_KIND})(?= · |\\])`);
const ATTACHMENT_MARKER_AT = new RegExp(`^\\[(?:${ATTACHMENT_KIND})(?= · |\\])`);
const ATTACHMENT_LINE_START = new RegExp(`^\\s*\\[(?:${ATTACHMENT_KIND})(?: · |\\])`);
const ATTACHMENT_SIZE = /\b\d+(?:\.\d+)?\s?(?:B|KB|MB|GB)\b/;
const ATTACHMENT_FIELD_SEPARATOR = " · ";
const ATTACHMENT_SIZE_FIELD = /^\d+(?:\.\d+)?\s?(?:B|KB|MB|GB)$/i;
const ATTACHMENT_DURATION_FIELD = /^\d+(?:\.\d+)?s$/i;
const ATTACHMENT_SLACK_ID_FIELD = /^id F[A-Z0-9]{6,}$/;

function findLineEnd(text: string, start: number): number {
	const newline = text.indexOf("\n", start);
	return newline < 0 ? text.length : newline;
}

function nextLineStart(text: string, lineEnd: number): number {
	return lineEnd < text.length ? lineEnd + 1 : text.length;
}

function findUnescapedClosingBracket(text: string, from: number, end: number): number {
	for (let index = from; index < end; index++) {
		const character = text[index];
		if (character === "\\") {
			index++;
			continue;
		}
		if (character === "]") return index;
	}
	return -1;
}

function startsLegacyContinuation(text: string, closing: number, lineEnd: number): boolean {
	if (closing + 1 >= lineEnd) return false;
	const next = text[closing + 1];
	return next !== undefined && !/\s/.test(next);
}

function isAttachmentMetadataField(field: string): boolean {
	return (
		ATTACHMENT_SIZE_FIELD.test(field) ||
		ATTACHMENT_DURATION_FIELD.test(field) ||
		ATTACHMENT_SLACK_ID_FIELD.test(field) ||
		/^\//.test(field) ||
		field.startsWith("past attachment;") ||
		field.startsWith("not downloaded:") ||
		field === "included as a native image input"
	);
}

/**
 * A closing bracket after a populated metadata tail (`name · size`, a
 * `url`, duration, Slack `id F…`, a local path, or a redacted marker) ends the
 * attachment description. Legacy unescaped names can carry a closing bracket
 * before that tail arrives, so the boundary stays open while the candidate
 * lacks a complete tail. A single URL field does not establish completion: an
 * unescaped filename may contain a URL before its internal bracket, and the
 * URL tail still has to be redacted from the later bracket.
 */
function metadataTailField(details: string): string | undefined {
	const fields = details
		.split(ATTACHMENT_FIELD_SEPARATOR)
		.map((field) => field.trim())
		.filter((field) => field.length > 0);
	if (fields.length < 2) return undefined;
	return fields[fields.length - 1];
}

function hasCompletedMetadataTail(details: string): boolean {
	const tail = metadataTailField(details);
	if (tail === undefined) return false;
	return /^https?:\/\//i.test(tail) || isAttachmentMetadataField(tail);
}

/** A URL tail or already-redacted marker definitively ends the description. */
function hasDefinitiveMetadataEnd(details: string): boolean {
	const tail = metadataTailField(details);
	return tail !== undefined && (/^https?:\/\//i.test(tail) || tail.startsWith("past attachment;"));
}

function looksLikeLegacyMetadataContinuation(between: string, completed: boolean): boolean {
	if (ATTACHMENT_START.test(between)) return false;
	if (between.includes(ATTACHMENT_FIELD_SEPARATOR)) return true;
	const urls = between.match(/https?:\/\/\S+/gi);
	if (!urls) return false;
	if (!completed) return true;
	// After a completed metadata tail, a URL in trailing prose (`docs: https://…
	// [required]`) must not reopen the attachment. A continuation that starts with
	// a metadata field or ends at a URL is still ambiguous with an unescaped legacy
	// filename, so it fails closed and hides the URL.
	if (/^\s*(?:https?:\/\/|\/|id F[A-Z0-9]{6,}\b|not downloaded:|past attachment;)/i.test(between)) return true;
	const lastUrl = urls[urls.length - 1];
	return lastUrl !== undefined && between.trimEnd().endsWith(lastUrl);
}

/**
 * Legacy history has no escape markers. A closing bracket inside a filename
 * can therefore be followed by the rest of the metadata (` · size · url]`) or,
 * when the filename has multiple brackets, another bracket before it. Walk to
 * the later closing bracket that still has metadata evidence between it and
 * the candidate, and never mistake a following `[kind · ...]` marker for part
 * of the current description. When the line keeps going after an internal
 * bracket with no closing bracket left, treat the rest of the line as metadata
 * so a url cannot leak.
 */
function resolveClosingBracketOnLine(text: string, lineEnd: number, from: number): number {
	let closing = findUnescapedClosingBracket(text, from, lineEnd);
	if (closing < 0) return -1;
	for (;;) {
		const immediate =
			startsLegacyContinuation(text, closing, lineEnd) && !ATTACHMENT_MARKER_AT.test(text.slice(closing + 1, lineEnd));
		const completed = hasCompletedMetadataTail(text.slice(from, closing));
		let next = findUnescapedClosingBracket(text, closing + 1, lineEnd);
		let extended = false;
		while (next >= 0) {
			const between = text.slice(closing + 1, next);
			if (immediate || looksLikeLegacyMetadataContinuation(between, completed)) {
				closing = next;
				extended = true;
				break;
			}
			next = findUnescapedClosingBracket(text, next + 1, lineEnd);
		}
		if (!extended) return immediate ? lineEnd : closing;
	}
}

/**
 * The real metadata tail (` · size · url]` or the redacted marker) that closes
 * an attachment description. A filename may contain a closing bracket and a
 * newline that ends the description early; looking for this tail continues the
 * block without mistaking a following prose/transcript line for metadata.
 */
function looksLikeAttachmentTail(line: string): boolean {
	if (findUnescapedClosingBracket(line, 0, line.length) < 0) return false;
	const url = /https?:\/\//i.test(line);
	if (line.includes(ATTACHMENT_FIELD_SEPARATOR)) {
		return (
			url ||
			ATTACHMENT_SIZE.test(line) ||
			/(?:^|\s)\//.test(line) ||
			line.includes("past attachment;") ||
			line.includes("not downloaded:")
		);
	}
	// A newline inside an unescaped legacy filename can leave its metadata tail
	// on the next line without a separator (`https://…]` or `name].pdf https://…]`).
	// Treat only those URL shapes as a tail; ordinary prose lines that merely
	// mention a URL must not extend a complete attachment marker.
	return /^\s*https?:\/\//i.test(line) || /https?:\/\/[^\s\]]+\]/.test(line);
}

interface ContinuationSpan {
	readonly closing: number;
	readonly lineEnd: number;
}

/**
 * A closing bracket inside a filename can end a line before the real metadata
 * tail arrives on a later line. Continue through that tail until the next
 * attachment block; anything in between is still part of the untrusted
 * description and must be redacted.
 */
function findContinuationClosing(text: string, afterLineEnd: number): ContinuationSpan | undefined {
	let start = nextLineStart(text, afterLineEnd);
	while (start < text.length) {
		const lineEnd = findLineEnd(text, start);
		const line = text.slice(start, lineEnd);
		if (ATTACHMENT_LINE_START.test(line)) return undefined;
		if (looksLikeAttachmentTail(line)) {
			const closing = resolveClosingBracketOnLine(text, lineEnd, start);
			if (closing >= 0) return { closing, lineEnd };
		}
		start = nextLineStart(text, lineEnd);
	}
	return undefined;
}

export function redactHistoricalAttachments(body: string): string {
	const output: string[] = [];
	let cursor = 0;
	while (cursor < body.length) {
		const match = body.slice(cursor).match(ATTACHMENT_START);
		if (!match || match.index === undefined) {
			output.push(body.slice(cursor));
			break;
		}
		const markerStart = cursor + match.index;
		const kind = match[1] as string;
		const kindEnd = markerStart + 1 + kind.length;
		const lineStart = markerStart === 0 ? 0 : body.lastIndexOf("\n", markerStart - 1) + 1;
		const lineEnd = findLineEnd(body, markerStart);
		const prefix = body.slice(lineStart, markerStart);
		const bare = body[kindEnd] === "]";
		if (bare && prefix.trim() !== "") {
			// A bare bracketed kind inside a sentence is prose, not an attachment line.
			const end = kindEnd + 1;
			output.push(body.slice(cursor, end));
			cursor = end;
			continue;
		}
		output.push(body.slice(cursor, markerStart));
		const sameLine = resolveClosingBracketOnLine(body, lineEnd, kindEnd);
		const sameLineDefinitive =
			sameLine >= 0 && sameLine < lineEnd && hasDefinitiveMetadataEnd(body.slice(kindEnd, sameLine));
		let closingOffset = sameLine >= 0 && sameLine < lineEnd ? sameLine : -1;
		let spanLineEnd = lineEnd;
		if (!sameLineDefinitive) {
			const continuation = findContinuationClosing(body, lineEnd);
			if (continuation) {
				closingOffset = continuation.closing;
				spanLineEnd = continuation.lineEnd;
			} else if (sameLine === lineEnd) {
				closingOffset = lineEnd;
			}
		}
		if (closingOffset < 0) {
			output.push(body.slice(markerStart, lineEnd));
			cursor = lineEnd;
			continue;
		}
		const details = body.slice(kindEnd, closingOffset);
		const metadata = details
			.split(" · ")
			.map((part) => part.replace(/https?:\/\/\S+/gi, "").trim())
			.filter(
				(part) =>
					part.length > 0 &&
					!part.startsWith("/") &&
					part !== "included as a native image input" &&
					!part.startsWith("past attachment;"),
			);
		const redacted = `[${[kind, ...metadata, "past attachment; not part of this message, do not fetch"].join(" · ")}]`;
		output.push(redacted);
		cursor = closingOffset === spanLineEnd ? spanLineEnd : closingOffset + 1;
	}
	return output.join("");
}
