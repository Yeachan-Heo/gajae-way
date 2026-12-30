import { readFile } from "node:fs/promises";
import { isAbsolute, join } from "node:path";
import { type FetchLike, redact } from "./setup";

/**
 * `gajaeway slack` and `gajaeway discord`: any platform API method, as the bot.
 *
 * The persona explores channels, joins them, and acts through these. The token
 * is read from the adapter's credential file and only ever sent to the
 * platform's own host; it is never an argument and never printed.
 */

export const SLACK_API_USAGE = "usage: gajaeway slack <method> ['<JSON params>']";
export const DISCORD_API_USAGE = "usage: gajaeway discord GET|POST|PUT|PATCH|DELETE </path> ['<JSON body>']";

const MAX_RATE_LIMIT_RETRIES = 3;
const MAX_RATE_LIMIT_WAIT_MS = 30_000;
const REQUEST_TIMEOUT_MS = 30_000;

export interface PlatformApiOptions {
	readonly home: string;
	readonly fetch?: FetchLike;
	readonly sleep?: (ms: number) => Promise<void>;
}

export interface PlatformApiResult {
	readonly ok: boolean;
	/** The platform's response body, with the token scrubbed. */
	readonly output: string;
}

async function readToken(home: string, platform: "slack" | "discord", field: string): Promise<string> {
	const configPath = join(home, `adapter-${platform}.json`);
	let config: Record<string, unknown>;
	try {
		config = JSON.parse(await readFile(configPath, "utf8")) as Record<string, unknown>;
	} catch {
		throw new Error(`${platform} is not set up: cannot read ${configPath}; run gajaeway setup --adapters ${platform}`);
	}
	const file = config[field];
	if (typeof file !== "string" || file === "") throw new Error(`${configPath} has no ${field}`);
	const path = isAbsolute(file) ? file : join(home, file);
	const token = await readFile(path, "utf8").then(
		(text) => text.trim(),
		() => "",
	);
	if (!token) throw new Error(`cannot read a token from ${path}`);
	return token;
}

function parseJsonObject(raw: string | undefined, usage: string): Record<string, unknown> | undefined {
	if (raw === undefined) return undefined;
	let parsed: unknown;
	try {
		parsed = JSON.parse(raw);
	} catch {
		throw new Error(`parameters must be valid JSON\n${usage}`);
	}
	if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed))
		throw new Error(`parameters must be a JSON object\n${usage}`);
	return parsed as Record<string, unknown>;
}

/** One request, repeated only when the platform refused it for rate and named a wait. */
async function send(
	url: string,
	init: RequestInit,
	token: string,
	options: PlatformApiOptions,
): Promise<{ readonly response: Response; readonly body: string }> {
	const fetcher = options.fetch ?? ((input, request) => fetch(input, request));
	const sleep = options.sleep ?? ((ms: number) => Bun.sleep(ms));
	for (let attempt = 0; ; attempt++) {
		let response: Response;
		try {
			response = await fetcher(url, { ...init, signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS) });
		} catch (error) {
			throw new Error(redact(error instanceof Error ? error.message : String(error), [token]));
		}
		const body = redact(await response.text(), [token]);
		const waitMs = Number(response.headers.get("retry-after") ?? "1") * 1_000;
		if (response.status !== 429 || attempt >= MAX_RATE_LIMIT_RETRIES || !(waitMs <= MAX_RATE_LIMIT_WAIT_MS))
			return { response, body };
		await sleep(waitMs);
	}
}

export async function callSlackApi(args: readonly string[], options: PlatformApiOptions): Promise<PlatformApiResult> {
	const [method, raw, ...extra] = args;
	if (!method || !/^[a-zA-Z]+(\.[a-zA-Z]+)+$/.test(method) || extra.length > 0) throw new Error(SLACK_API_USAGE);
	const params = parseJsonObject(raw, SLACK_API_USAGE) ?? {};
	const token = await readToken(options.home, "slack", "botTokenFile");
	// Slack's read methods ignore JSON bodies; form encoding works for every method.
	const form = new URLSearchParams();
	for (const [key, value] of Object.entries(params))
		if (value !== undefined && value !== null)
			form.set(key, typeof value === "object" ? JSON.stringify(value) : String(value));
	const { response, body } = await send(
		`https://slack.com/api/${method}`,
		{
			method: "POST",
			headers: {
				authorization: `Bearer ${token}`,
				"content-type": "application/x-www-form-urlencoded; charset=utf-8",
			},
			body: form.toString(),
		},
		token,
		options,
	);
	let accepted = false;
	try {
		accepted = (JSON.parse(body) as { ok?: unknown }).ok === true;
	} catch {
		// A non-JSON body is a failed call; its text is still returned.
	}
	return { ok: response.ok && accepted, output: body };
}

export async function callDiscordApi(args: readonly string[], options: PlatformApiOptions): Promise<PlatformApiResult> {
	const [method, path, raw, ...extra] = args;
	if (!method || !["GET", "POST", "PUT", "PATCH", "DELETE"].includes(method) || !path || extra.length > 0)
		throw new Error(DISCORD_API_USAGE);
	const base = "https://discord.com/api/v10";
	const url = path.startsWith("/") ? new URL(`${base}${path}`) : undefined;
	if (!url?.href.startsWith(`${base}/`)) throw new Error(DISCORD_API_USAGE);
	const params = parseJsonObject(raw, DISCORD_API_USAGE);
	const token = await readToken(options.home, "discord", "tokenFile");
	const { response, body } = await send(
		url.href,
		{
			method,
			headers: {
				authorization: `Bot ${token}`,
				...(params === undefined ? {} : { "content-type": "application/json" }),
			},
			...(params === undefined ? {} : { body: JSON.stringify(params) }),
		},
		token,
		options,
	);
	return { ok: response.ok, output: body || `HTTP ${response.status}` };
}
