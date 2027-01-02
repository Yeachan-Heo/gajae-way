/**
 * Opt-in intake for the files that are not native model input: documents,
 * archives, logs, recordings, GIF/WebP images. Without it the persona sees a
 * `[file · name · url]` line whose url only the bot token can open.
 *
 * A saved file reaches the persona as an absolute path. Callers must have a
 * positive `chat.preflight` first: nothing is fetched for a message the gateway
 * would not answer. Intake fails open, so a file that cannot be saved is named
 * with its reason and the message still goes through.
 */

import { randomUUID } from "node:crypto";
import { chmod, lstat, mkdir, open, readdir, rename, rm, rmdir, utimes } from "node:fs/promises";
import { join } from "node:path";
import { ImagePreparationBudget, ImagePreparationBudgetError } from "@gajae-gateway/images";
import { isSlackNativeImage, type SlackFileLike } from "./attachments";

export const MAX_INBOUND_FILE_BYTES = 50 * 1024 * 1024;
/** Matches the number of attachments an inbound body describes. */
export const MAX_INBOUND_FILES = 10;
export const INBOUND_FILE_RETENTION_MS = 7 * 24 * 60 * 60 * 1000;
export const INBOUND_FILE_SWEEP_INTERVAL_MS = 24 * 60 * 60 * 1000;
export const MAX_INBOUND_STORE_BYTES = 1024 * 1024 * 1024;
/** One deadline for a whole message, because later messages of the conversation wait behind it. */
const DOWNLOAD_TIMEOUT_MS = 60_000;
const MAX_REDIRECTS = 3;
const MAX_NAME_BYTES = 120;
const REDIRECT_STATUSES = new Set([301, 302, 303, 307, 308]);
const FILE_HOSTS: readonly string[] = ["files.slack.com"];
const REDIRECT_HOSTS: readonly string[] = ["files.slack.com", "files-edge.slack.com"];
/** The id names a directory, so the pattern is also the path-traversal guard. */
const FILE_ID = /^F[A-Z0-9]{6,}$/;

export function slackInboundFilesDir(home: string): string {
	return join(home, "adapters", "slack", "inbound-files");
}

export interface SlackInboundFilesOptions {
	readonly directory: string;
	readonly botToken: string;
	readonly fetch?: (...args: Parameters<typeof fetch>) => ReturnType<typeof fetch>;
	readonly now?: () => number;
	readonly budget?: ImagePreparationBudget;
	readonly log?: (line: string) => void;
	readonly maxFileBytes?: number;
	readonly maxStoreBytes?: number;
	readonly timeoutMs?: number;
}

/** A refusal whose message is fixed text, safe for both the log and the persona. */
class IntakeRefusal extends Error {}

export class SlackInboundFiles {
	readonly #budget: ImagePreparationBudget;
	readonly #maxFileBytes: number;
	readonly #maxStoreBytes: number;
	/** Bytes that downloads in progress may still add to the store. */
	#reserved = 0;

	constructor(private readonly options: SlackInboundFilesOptions) {
		this.#budget = options.budget ?? new ImagePreparationBudget();
		this.#maxFileBytes = options.maxFileBytes ?? MAX_INBOUND_FILE_BYTES;
		this.#maxStoreBytes = options.maxStoreBytes ?? MAX_INBOUND_STORE_BYTES;
	}

	static wants(files: readonly SlackFileLike[] | null | undefined): boolean {
		return selectFiles(files).length > 0;
	}

	/**
	 * Saves the message's files and returns one line per file for its body.
	 * A file already on disk is reused without spending budget, so a retried
	 * message is cheap. `retryBudget` rethrows budget exhaustion to a caller
	 * that will offer the same message again.
	 */
	async save(
		files: readonly SlackFileLike[] | null | undefined,
		options: { readonly retryBudget?: boolean } = {},
	): Promise<string[]> {
		return (await this.saveDetailed(files, options)).lines;
	}

	/**
	 * Saves files and reports which ids this call actually wrote, so a send the
	 * gateway declines can remove only files that no accepted message owns.
	 */
	async saveDetailed(
		files: readonly SlackFileLike[] | null | undefined,
		options: { readonly retryBudget?: boolean } = {},
	): Promise<{ readonly lines: string[]; readonly savedIds: readonly string[] }> {
		const selected = selectFiles(files);
		const lines = new Map<SlackFileLike, string>();
		const savedIds = new Set<string>();
		const missing: SlackFileLike[] = [];
		for (const file of selected) {
			const existing = await this.#existing(file);
			if (existing) lines.set(file, savedLine(file, existing));
			else missing.push(file);
		}
		if (missing.length > 0) {
			await this.sweep();
			try {
				await this.#budget.run(async () => {
					const signal = AbortSignal.timeout(this.options.timeoutMs ?? DOWNLOAD_TIMEOUT_MS);
					// One at a time: ten parallel 50 MB downloads are not worth the seconds saved.
					for (const file of missing) {
						const outcome = await this.#saveOne(file, signal);
						lines.set(file, outcome.line);
						if (outcome.saved && typeof file.id === "string") savedIds.add(file.id);
					}
				});
			} catch (error) {
				if (!(error instanceof ImagePreparationBudgetError) || options.retryBudget) throw error;
				this.options.log?.("Slack inbound files not saved: download budget exhausted");
				for (const file of missing) lines.set(file, refusedLine(file, "too many downloads, send it again in a minute"));
			}
		}
		return { lines: selected.map((file) => lines.get(file) as string), savedIds: [...savedIds] };
	}

	/** Removes files this send newly wrote after the gateway declined admission. */
	async discardSaved(fileIds: readonly string[]): Promise<void> {
		for (const id of new Set(fileIds)) {
			if (!FILE_ID.test(id)) continue;
			await rm(join(this.options.directory, id), { recursive: true, force: true }).catch(() => {});
		}
	}

	/**
	 * Drops files past retention. Nothing younger is ever dropped to make room: a
	 * message that names its path may still be waiting for its turn, which this
	 * process cannot see.
	 */
	async sweep(): Promise<void> {
		try {
			const now = this.#now();
			for (const entry of await this.#entries())
				if (now - entry.at >= INBOUND_FILE_RETENTION_MS)
					await rm(join(this.options.directory, entry.id), { recursive: true, force: true });
		} catch {
			this.options.log?.("Slack inbound file sweep failed; it runs again with the next file");
		}
	}

	#now(): number {
		return (this.options.now ?? Date.now)();
	}

	/** The saved files. Only directories this class names are listed, so nothing else is counted or removed. */
	async #entries(): Promise<{ id: string; at: number; bytes: number }[]> {
		const entries: { id: string; at: number; bytes: number }[] = [];
		const ids = await readdir(this.options.directory).catch((error: NodeJS.ErrnoException) => {
			if (error.code === "ENOENT") return [];
			throw error;
		});
		for (const id of ids) {
			if (!FILE_ID.test(id)) continue;
			const directory = join(this.options.directory, id);
			try {
				const stat = await lstat(directory);
				if (!stat.isDirectory()) continue;
				let bytes = 0;
				for (const name of await readdir(directory)) bytes += (await lstat(join(directory, name))).size;
				entries.push({ id, at: stat.mtimeMs, bytes });
			} catch (error) {
				// A parallel download renamed or dropped its partial file; its reservation covers it.
				if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
			}
		}
		return entries;
	}

	/** Claims room for one download, or refuses it. The claim is taken before measuring, so parallel ones see each other. */
	async #reserve(bytes: number): Promise<() => void> {
		const others = this.#reserved;
		this.#reserved += bytes;
		const release = () => {
			this.#reserved -= bytes;
		};
		try {
			const stored = (await this.#entries()).reduce((sum, entry) => sum + entry.bytes, 0);
			if (stored + others + bytes > this.#maxStoreBytes) throw new IntakeRefusal("the file store is full");
			return release;
		} catch (error) {
			release();
			throw error;
		}
	}

	async #existing(file: SlackFileLike): Promise<string | undefined> {
		const path = this.#path(file);
		try {
			const stat = await lstat(path);
			if (!stat.isFile() || (typeof file.size === "number" && stat.size !== file.size)) return undefined;
			// This message gets the full retention too.
			const now = new Date(this.#now());
			await utimes(join(this.options.directory, file.id as string), now, now);
			return path;
		} catch {
			return undefined;
		}
	}

	#path(file: SlackFileLike): string {
		return join(this.options.directory, file.id as string, safeName(file));
	}

	async #saveOne(
		file: SlackFileLike,
		signal: AbortSignal,
	): Promise<{ readonly line: string; readonly saved: boolean }> {
		let release: (() => void) | undefined;
		try {
			if (typeof file.size === "number" && file.size > this.#maxFileBytes) throw this.#tooLarge();
			release = await this.#reserve(file.size ?? this.#maxFileBytes);
			const response = await this.#fetch(file, signal);
			const path = this.#path(file);
			const directory = join(this.options.directory, file.id as string);
			await mkdir(directory, { recursive: true, mode: 0o700 });
			await chmod(this.options.directory, 0o700);
			// Written aside and renamed, so a path handed to the persona is always a complete file.
			const partial = join(directory, `.partial-${randomUUID()}`);
			try {
				const bytes = await this.#write(response, partial);
				if (typeof file.size === "number" && bytes !== file.size)
					throw new IntakeRefusal("the download was incomplete");
				await rename(partial, path);
			} catch (error) {
				await rm(partial, { force: true });
				// Fails while the directory still holds a copy another message was given.
				await rmdir(directory).catch(() => {});
				throw error;
			}
			return { line: savedLine(file, path), saved: true };
		} catch (error) {
			const reason =
				error instanceof IntakeRefusal
					? error.message
					: signal.aborted
						? "the download timed out"
						: "the download failed";
			this.options.log?.(`Slack inbound file ${file.id} not saved: ${reason}`);
			return { line: refusedLine(file, reason), saved: false };
		} finally {
			release?.();
		}
	}

	#tooLarge(): IntakeRefusal {
		return new IntakeRefusal(`larger than ${Math.floor(this.#maxFileBytes / (1024 * 1024))} MB`);
	}

	/** Redirects are followed by hand so the bot token is only ever sent to `files.slack.com`. */
	async #fetch(file: SlackFileLike, signal: AbortSignal): Promise<Response> {
		const source = file.url_private_download || file.url_private;
		let url = source ? trustedUrl(source, FILE_HOSTS) : undefined;
		if (!url) throw new IntakeRefusal("it has no Slack download url");
		const origin = url.hostname;
		for (let redirects = 0; ; redirects++) {
			const response = await (this.options.fetch ?? fetch)(url, {
				method: "GET",
				headers: url.hostname === origin ? { Authorization: `Bearer ${this.options.botToken}` } : {},
				redirect: "manual",
				signal,
			});
			if (REDIRECT_STATUSES.has(response.status)) {
				await response.body?.cancel().catch(() => {});
				const location = response.headers.get("location");
				url = location && redirects < MAX_REDIRECTS ? trustedUrl(location, REDIRECT_HOSTS, url) : undefined;
				if (!url) throw new IntakeRefusal("the download left Slack");
				continue;
			}
			const refuse = async (error: IntakeRefusal): Promise<never> => {
				await response.body?.cancel().catch(() => {});
				throw error;
			};
			if (!response.ok) return refuse(new IntakeRefusal(`Slack answered ${response.status}`));
			// Without files:read Slack answers 200 with its sign-in page.
			const type = response.headers.get("content-type")?.split(";", 1)[0]?.trim().toLowerCase();
			if (type === "text/html" && !isHtmlFile(file))
				return refuse(new IntakeRefusal("Slack returned a sign-in page, check the files:read scope"));
			if (Number(response.headers.get("content-length")) > this.#maxFileBytes) return refuse(this.#tooLarge());
			return response;
		}
	}

	async #write(response: Response, path: string): Promise<number> {
		const handle = await open(path, "w", 0o600);
		let total = 0;
		try {
			const reader = response.body?.getReader();
			while (reader) {
				const { done, value } = await reader.read();
				if (done) break;
				total += value.byteLength;
				if (total > this.#maxFileBytes) {
					await reader.cancel().catch(() => {});
					throw this.#tooLarge();
				}
				await handle.writeFile(value);
			}
		} finally {
			await handle.close();
		}
		return total;
	}
}

function selectFiles(files: readonly SlackFileLike[] | null | undefined): SlackFileLike[] {
	const seen = new Set<string>();
	return (files ?? []).slice(0, MAX_INBOUND_FILES).filter((file) => {
		if (isSlackNativeImage(file) || typeof file.id !== "string" || !FILE_ID.test(file.id) || seen.has(file.id))
			return false;
		seen.add(file.id);
		return true;
	});
}

function savedLine(file: SlackFileLike, path: string): string {
	return `[file saved · id ${file.id} · ${path}]`;
}

function refusedLine(file: SlackFileLike, reason: string): string {
	return `[file not saved · id ${file.id} · ${reason}]`;
}

/** The sender chose this name: letters, digits, `.`, `_` and `-` survive, and it can neither hide nor climb. */
function safeName(file: SlackFileLike): string {
	const raw = (file.name || file.title || "").normalize("NFC");
	const clean = raw.replace(/[^\p{L}\p{M}\p{N}._-]+/gu, "_").replace(/^[._-]+/, "");
	const dot = clean.lastIndexOf(".");
	const extension = dot > 0 && clean.length - dot <= 16 ? clean.slice(dot) : "";
	let stem = extension ? clean.slice(0, dot) : clean;
	while (Buffer.byteLength(stem + extension) > MAX_NAME_BYTES && stem) stem = [...stem].slice(0, -1).join("");
	return stem + extension || "file";
}

function isHtmlFile(file: SlackFileLike): boolean {
	return file.mimetype?.toLowerCase().startsWith("text/html") === true || /\.x?html?$/i.test(file.name ?? "");
}

function trustedUrl(value: string, hosts: readonly string[], base?: URL): URL | undefined {
	let url: URL;
	try {
		url = new URL(value, base);
	} catch {
		return undefined;
	}
	if (url.protocol !== "https:" || url.username !== "" || url.password !== "" || url.port !== "") return undefined;
	return hosts.includes(url.hostname) ? url : undefined;
}
