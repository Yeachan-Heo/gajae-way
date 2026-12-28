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
 * brackets, newlines, separators, or URLs. Redaction therefore follows the
 * whole rendered description to its closing line instead of trusting the first
 * bracket, and strips URLs wherever they appear inside it.
 */
const ATTACHMENT_KIND = "image|video|audio|file|voice message";
const ATTACHMENT_START = new RegExp(`\\[(${ATTACHMENT_KIND})(?= · |\\])`);
const ATTACHMENT_LINE_START = new RegExp(`^\\s*\\[(?:${ATTACHMENT_KIND})(?: · |\\])`);
const ATTACHMENT_SIZE = /\b\d+(?:\.\d+)?\s?(?:B|KB|MB|GB)\b/;

function endsWithClosingBracket(text: string): boolean {
	return text.replace(/\r$/, "").trimEnd().endsWith("]");
}

/**
 * The real metadata tail (` · size · url]` or the redacted marker) that closes
 * an attachment description. A filename may contain a closing bracket and a
 * newline that ends the description early; looking for this tail continues the
 * block without mistaking a following prose/transcript line for metadata.
 */
function looksLikeAttachmentTail(line: string): boolean {
	const trimmed = line.replace(/\r$/, "").trimEnd();
	if (!trimmed.endsWith("]") || !line.includes(" · ")) return false;
	return (
		/https?:\/\//i.test(line) ||
		ATTACHMENT_SIZE.test(line) ||
		/(?:^|\s)\//.test(line) ||
		line.includes("past attachment;") ||
		line.includes("not downloaded:")
	);
}

/**
 * A closing bracket inside a filename can end a line before the real metadata
 * tail arrives on a later line. Continue through that tail until the next
 * attachment block; anything in between is still part of the untrusted
 * description and must be redacted.
 */
function findContinuationEnd(lines: readonly string[], endLineIndex: number): number {
	for (let index = endLineIndex + 1; index < lines.length; index++) {
		const candidate = lines[index] as string;
		if (ATTACHMENT_LINE_START.test(candidate)) return endLineIndex;
		if (looksLikeAttachmentTail(candidate)) return index;
	}
	return endLineIndex;
}

export function redactHistoricalAttachments(body: string): string {
	const lines = body.split("\n");
	const output: string[] = [];
	for (let index = 0; index < lines.length; index++) {
		const line = lines[index] as string;
		const start = line.match(ATTACHMENT_START);
		if (!start || start.index === undefined) {
			output.push(line);
			continue;
		}
		const kind = start[1] as string;
		const markerStart = start.index;
		let endLineIndex = index;
		let block = line.slice(markerStart);
		while (!endsWithClosingBracket(block) && endLineIndex + 1 < lines.length) {
			endLineIndex++;
			block += `\n${lines[endLineIndex]}`;
		}
		if (endsWithClosingBracket(block)) {
			const continued = findContinuationEnd(lines, endLineIndex);
			for (let next = endLineIndex + 1; next <= continued; next++) block += `\n${lines[next]}`;
			endLineIndex = continued;
		}
		const closing = block.lastIndexOf("]");
		if (closing < 0) {
			output.push(line);
			continue;
		}
		const details = block.slice(1 + kind.length, closing);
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
		const suffix = block.slice(closing + 1);
		output.push(`${line.slice(0, markerStart)}${redacted}${suffix}`);
		index = endLineIndex;
	}
	return output.join("\n");
}
