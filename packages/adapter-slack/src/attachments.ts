import { downloadPromptImage, type ImageFetch, preparePromptImages } from "@gajae-gateway/images";
import { escapeAttachmentField, type PromptImage } from "@gajae-gateway/protocol";
import { formatVoiceDuration } from "@gajae-gateway/voice";
import { isSlackVoiceClip } from "./voice";

/** File descriptions preserve attachment-only Slack messages in the text protocol. */
export interface SlackFileLike {
	readonly id?: string | null;
	readonly name?: string | null;
	readonly title?: string | null;
	readonly mimetype?: string | null;
	readonly size?: number | null;
	readonly url_private?: string | null;
	readonly url_private_download?: string | null;
	readonly permalink?: string | null;
	/** `slack_audio` marks a clip recorded in Slack's own voice recorder. */
	readonly subtype?: string | null;
	/** Clip length Slack reports in milliseconds; voice transcription accepts at most five minutes when supplied. */
	readonly duration_ms?: number | null;
}

export type SlackFileCarrier = { readonly text?: string | null; readonly files?: readonly SlackFileLike[] | null };

const SLACK_IMAGE_HOSTS = ["files.slack.com"] as const;
const SLACK_IMAGE_REDIRECT_HOSTS = ["files.slack.com", "files-edge.slack.com"] as const;
const SLACK_IMAGE_LIMIT = 4;

export function isSlackImage(file: SlackFileLike): boolean {
	const name = nonBlank(file.name) ?? nonBlank(file.title) ?? "";
	return (
		(typeof file.mimetype === "string" && file.mimetype.toLowerCase().startsWith("image/")) ||
		/\.(?:avif|bmp|gif|heic|heif|jpe?g|png|svg|tiff?|webp)$/i.test(name)
	);
}

/** PNG and JPEG are the only Slack image formats normalized for native model input. */
export function isSlackNativeImage(file: SlackFileLike): boolean {
	const mime = nonBlank(file.mimetype)?.toLowerCase();
	if (mime) return mime === "image/png" || mime === "image/jpeg";
	const name = nonBlank(file.name) ?? nonBlank(file.title) ?? "";
	return /\.(?:jpe?g|png)$/i.test(name);
}

/** Downloads native images only from Slack's private file URL before normalizing them for chat.send. */
export async function prepareSlackImages(
	files: readonly SlackFileLike[] | null | undefined,
	botToken: string,
	fetchImpl?: ImageFetch,
): Promise<{ readonly images: PromptImage[] }> {
	const images = (files ?? []).filter(isSlackNativeImage);
	if (images.length === 0) return { images: [] };
	if (images.length > SLACK_IMAGE_LIMIT) throw new Error("Slack messages can include at most four images");
	const urls = images.map((file) => {
		const url = nonBlank(file.url_private);
		if (!url) throw new Error("Slack image attachment is missing its private URL");
		return url;
	});
	const downloads = await Promise.allSettled(
		urls.map((url) =>
			downloadPromptImage(url, {
				allowedHosts: SLACK_IMAGE_HOSTS,
				headers: { Authorization: `Bearer ${botToken}` },
				redirectPolicy: { allowedHosts: SLACK_IMAGE_REDIRECT_HOSTS },
				...(fetchImpl ? { fetch: fetchImpl } : {}),
			}),
		),
	);
	const sources = downloads.map((download) => {
		if (download.status === "rejected") throw download.reason;
		return download.value;
	});
	return preparePromptImages(sources);
}

/** Slack file ids: `F` plus upper-case alphanumerics. Anything else is not rendered as an id. */
const SLACK_FILE_ID = /^F[A-Z0-9]{6,}$/;

/**
 * `[kind · name · id F… · size · url]`. The file id is what tells two
 * attachments apart: Slack names every pasted screenshot `image.png`, and a
 * persona that matched by name opened another thread's earlier download as
 * the current message's image (live, sandoh 2026-10-13: F0C8P71RK54 answered
 * for F0C8PPGAV7G). It is also the only handle left when Slack sends a partial
 * file object without `url_private`.
 */
export function describeSlackFile(file: SlackFileLike, options: InboundBodyOptions = {}): string {
	if (options.voiceClips && isSlackVoiceClip(file)) return describeSlackVoiceClip(file);
	const mime = nonBlank(file.mimetype)?.toLowerCase() ?? "";
	const kind = isSlackImage(file)
		? "image"
		: (["video", "audio"].find((kind) => mime.startsWith(`${kind}/`)) ?? "file");
	const nativeImage = isSlackNativeImage(file);
	const id = slackFileId(file);
	const name = nonBlank(file.name) ?? nonBlank(file.title);
	const parts = [
		kind,
		name === undefined ? undefined : escapeAttachmentField(name),
		id,
		formatSize(file.size),
		nativeImage ? undefined : (nonBlank(file.url_private) ?? nonBlank(file.permalink)),
	];
	return `[${parts.filter((part) => part !== undefined).join(" · ")}]`;
}

/**
 * `[voice message · 4.3s · id F… · size · url]`, the same leading label the
 * Discord adapter uses, so the persona dispatches on one convention. The url
 * stays because the transcript that follows it is lossy and the audio is the
 * original.
 */
function describeSlackVoiceClip(file: SlackFileLike): string {
	const duration =
		typeof file.duration_ms === "number" && Number.isFinite(file.duration_ms) && file.duration_ms >= 0
			? formatVoiceDuration(file.duration_ms / 1000)
			: undefined;
	const parts = [
		"voice message",
		duration,
		slackFileId(file),
		formatSize(file.size),
		nonBlank(file.url_private) ?? nonBlank(file.permalink),
	];
	return `[${parts.filter((part) => part !== undefined).join(" · ")}]`;
}

export interface InboundBodyOptions {
	/**
	 * Render audio as a voice message. Set only when voice is configured, so a
	 * deployment without a `voice` section keeps its `[audio · …]` lines.
	 */
	readonly voiceClips?: boolean;
}

export function describeInboundBody(message: SlackFileCarrier, options: InboundBodyOptions = {}): string {
	const text = message.text ?? "";
	const files = message.files ?? [];
	if (files.length === 0) return text;
	const rendered = files.slice(0, 10).map((file) => describeSlackFile(file, options));
	const overflow = files.length - rendered.length;
	if (overflow > 0) rendered.push(`[+${overflow} more attachment${overflow === 1 ? "" : "s"}]`);
	return text.trim() === "" ? rendered.join("\n") : `${text}\n${rendered.join("\n")}`;
}

function slackFileId(file: SlackFileLike): string | undefined {
	return typeof file.id === "string" && file.id.trim() === file.id && SLACK_FILE_ID.test(file.id)
		? `id ${file.id}`
		: undefined;
}

function nonBlank(value: string | null | undefined): string | undefined {
	return typeof value === "string" && value.trim() !== "" ? value : undefined;
}

function formatSize(size: number | null | undefined): string | undefined {
	if (typeof size !== "number" || !Number.isFinite(size) || size < 0) return undefined;
	if (size < 1024) return `${Math.round(size)} B`;
	if (size < 1024 * 1024) return `${Math.round((size / 1024) * 10) / 10} KB`;
	return `${Math.round((size / (1024 * 1024)) * 10) / 10} MB`;
}
