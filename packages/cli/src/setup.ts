import { randomUUID } from "node:crypto";
import { constants as fsConstants, readFileSync } from "node:fs";
import { access, chmod, mkdir, readFile, realpath, rename, rm, stat, writeFile } from "node:fs/promises";
import { homedir } from "node:os";
import { basename, dirname, isAbsolute, join } from "node:path";
import { homeLayout } from "@gajae-gateway/home";
import {
	type AgyProbeOutcome,
	CLI_ENGINE_SPECS,
	type CliEngine,
	cliModelSelectorError,
	isCliEngine,
	parseConfigFile,
	RUNTIME_ENGINES,
	type RuntimeEngine,
	resolveGjcProfileForCliEngine,
	verifyCliEngineExecutable,
} from "@gajae-gateway/protocol";
import { type BrowserOpener, openBrowserUrl } from "./browser";
import { printDiscordBotReady, printDiscordSetupGuide } from "./discord-setup";
import { buildSlackAppManifest, generateSlackManifestUrl, printSlackSetupGuide } from "./slack-setup";

/**
 * `gajaeway setup`: guided credential setup for the platform adapters.
 *
 * Invariants, each pinned by tests:
 * - a token is validated against its platform API before anything is written;
 *   one rejected token writes nothing at all, so a half-configured home never
 *   exists;
 * - tokens are only ever read from the environment or a no-echo prompt, never
 *   from argv (argv is visible in `ps` and shell history);
 * - secret files are written 0600 inside a 0700 `secrets/` directory, atomically;
 * - no message this module produces contains a token: every error passes
 *   through `redact` with every secret collected so far.
 */

export const SETUP_PLATFORMS = ["discord", "slack", "telegram"] as const;
export type SetupPlatform = (typeof SETUP_PLATFORMS)[number];
export const SETUP_ENGINES = RUNTIME_ENGINES;
export type SetupEngine = RuntimeEngine;
/**
 * Service tiers the gateway's CLI engines accept as no-ops. Every other tier
 * is rejected by the gateway config parser, so setup must refuse to persist it.
 */
const CLI_ENGINE_SERVICE_TIERS = ["none", "auto", "default"] as const;

/** Environment variables `--from-env` reads. Tokens have no flag spelling on purpose. */
export const SETUP_ENV = {
	discordToken: "GAJAEWAY_DISCORD_TOKEN",
	discordAppId: "GAJAEWAY_DISCORD_APP_ID",
	slackBotToken: "GAJAEWAY_SLACK_BOT_TOKEN",
	slackAppToken: "GAJAEWAY_SLACK_APP_TOKEN",
	telegramToken: "GAJAEWAY_TELEGRAM_TOKEN",
	ownerIds: "GAJAEWAY_OWNER_IDS",
} as const;

export const SETUP_USAGE =
	"usage: gajaeway setup [--from-env] [--engine gjc|agy|claude|codex] [--adapters discord,slack,telegram] [--owner ID[,ID...]] [--discord-app-id ID] [--open] | setup --slack-manifest [--name NAME] [--relay-url URL] [--json] [--open] | setup --status | setup --broker-agent [--from DIR]";

/** Secret file names under `$GAJAEWAY_HOME/secrets`, matching docs/deployment.md. */
export const SECRET_FILES = {
	discord: "discord-token",
	slackBot: "slack-bot-token",
	slackApp: "slack-app-token",
	telegram: "telegram-token",
} as const;

export type FetchLike = (input: string, init?: RequestInit) => Promise<Response>;

export class SetupError extends Error {
	constructor(message: string) {
		super(message);
		this.name = "SetupError";
	}
}

function assertValidSetupConfig(config: Record<string, unknown>, configPath: string): void {
	try {
		parseConfigFile(config);
	} catch (error) {
		const detail = error instanceof Error ? error.message : String(error);
		throw new SetupError(`refusing to write invalid configuration to ${configPath}: ${detail}`);
	}
}

export const REDACTED = "[redacted]";

/** Replaces every occurrence of every secret. Short strings are skipped so a stray "a" cannot shred output. */
export function redact(text: string, secrets: Iterable<string>): string {
	let out = text;
	for (const secret of secrets) if (secret.length >= 8) out = out.split(secret).join(REDACTED);
	return out;
}

export interface ParsedSetupArgs {
	readonly mode: "setup" | "status" | "broker-agent" | "slack-manifest";
	readonly fromEnv: boolean;
	readonly openBrowser?: boolean;
	readonly json?: boolean;
	readonly appName?: string;
	readonly relayUrl?: string;
	readonly engine?: SetupEngine;
	readonly adapters?: readonly SetupPlatform[];
	readonly owners: readonly string[];
	readonly discordAppId?: string;
	readonly from?: string;
}

export function parseSetupArgs(args: readonly string[]): ParsedSetupArgs {
	let fromEnv = false;
	let status = false;
	let brokerAgent = false;
	let slackManifest = false;
	let openBrowser = false;
	let json = false;
	let appName: string | undefined;
	let relayUrl: string | undefined;
	let from: string | undefined;
	let engine: SetupEngine | undefined;
	let adapters: SetupPlatform[] | undefined;
	const owners: string[] = [];
	let discordAppId: string | undefined;
	for (let i = 0; i < args.length; i++) {
		const flag = args[i] as string;
		if (flag === "--from-env") fromEnv = true;
		else if (flag === "--status") status = true;
		else if (flag === "--broker-agent") brokerAgent = true;
		else if (flag === "--slack-manifest") slackManifest = true;
		else if (flag === "--open") openBrowser = true;
		else if (flag === "--json") json = true;
		else if (flag === "--name" || flag === "--relay-url") {
			const value = args[++i];
			if (value === undefined || value.trim() === "" || value.startsWith("--"))
				throw new SetupError(`${flag} expects a value\n${SETUP_USAGE}`);
			if (flag === "--name") appName = value.trim();
			else relayUrl = value.trim();
		} else if (flag === "--from") {
			const value = args[++i];
			if (value === undefined || value.trim() === "" || value.startsWith("--"))
				throw new SetupError(`${flag} expects a value\n${SETUP_USAGE}`);
			from = value;
		} else if (flag === "--engine") {
			const value = args[++i]?.trim();
			if (!value || !(SETUP_ENGINES as readonly string[]).includes(value))
				throw new SetupError(`--engine expects one of ${SETUP_ENGINES.join(", ")}\n${SETUP_USAGE}`);
			engine = value as SetupEngine;
		} else if (flag === "--adapters" || flag === "--owner" || flag === "--discord-app-id") {
			const value = args[++i];
			if (value === undefined || value.trim() === "" || value.startsWith("--"))
				throw new SetupError(`${flag} expects a value\n${SETUP_USAGE}`);
			if (flag === "--adapters") adapters = parseAdapterList(value);
			else if (flag === "--owner") owners.push(...splitList(value));
			else discordAppId = value.trim();
		} else if (/token/i.test(flag)) {
			throw new SetupError(
				`${flag.split("=")[0]}: tokens are never accepted as arguments (argv is visible to every local user); export ${SETUP_ENV.discordToken}/${SETUP_ENV.slackBotToken}/${SETUP_ENV.slackAppToken}/${SETUP_ENV.telegramToken} and pass --from-env, or run setup interactively`,
			);
		} else throw new SetupError(`unknown option: ${flag.split("=")[0]}\n${SETUP_USAGE}`);
	}
	if (
		status &&
		(fromEnv ||
			brokerAgent ||
			slackManifest ||
			openBrowser ||
			json ||
			appName !== undefined ||
			relayUrl !== undefined ||
			from !== undefined ||
			engine ||
			adapters ||
			owners.length > 0 ||
			discordAppId)
	)
		throw new SetupError(`--status takes no other options\n${SETUP_USAGE}`);
	if (
		brokerAgent &&
		(fromEnv ||
			slackManifest ||
			openBrowser ||
			json ||
			appName !== undefined ||
			relayUrl !== undefined ||
			engine ||
			adapters ||
			owners.length > 0 ||
			discordAppId)
	)
		throw new SetupError(
			`--broker-agent is standalone and cannot be combined with adapter setup options\n${SETUP_USAGE}`,
		);
	if (slackManifest && (fromEnv || engine || adapters || owners.length > 0 || discordAppId || from !== undefined))
		throw new SetupError(
			`--slack-manifest is standalone and cannot be combined with adapter setup options\n${SETUP_USAGE}`,
		);
	if (!slackManifest && (json || appName !== undefined || relayUrl !== undefined))
		throw new SetupError(`--json, --name, and --relay-url require --slack-manifest\n${SETUP_USAGE}`);
	if (from !== undefined && !brokerAgent) throw new SetupError(`--from requires --broker-agent\n${SETUP_USAGE}`);
	return {
		mode: status ? "status" : brokerAgent ? "broker-agent" : slackManifest ? "slack-manifest" : "setup",
		fromEnv,
		...(openBrowser ? { openBrowser } : {}),
		...(json ? { json } : {}),
		...(appName ? { appName } : {}),
		...(relayUrl ? { relayUrl } : {}),
		...(engine ? { engine } : {}),
		...(adapters ? { adapters } : {}),
		owners,
		...(discordAppId ? { discordAppId } : {}),
		...(from === undefined ? {} : { from }),
	};
}

function splitList(value: string): string[] {
	return value
		.split(",")
		.map((part) => part.trim())
		.filter((part) => part.length > 0);
}

export function parseAdapterList(value: string): SetupPlatform[] {
	const list = splitList(value);
	if (list.length === 0) throw new SetupError("--adapters expects at least one of discord, slack, telegram");
	for (const name of list)
		if (!(SETUP_PLATFORMS as readonly string[]).includes(name))
			throw new SetupError(`unknown adapter: ${name} (expected discord, slack, or telegram)`);
	return [...new Set(list)] as SetupPlatform[];
}

/** Tokens collected for the adapters being (re)configured. */
export interface SetupTokens {
	readonly discord?: { readonly token: string; readonly appId?: string };
	readonly slack?: { readonly botToken: string; readonly appToken: string };
	readonly telegram?: { readonly token: string };
}

function nonEmpty(value: string | undefined): string | undefined {
	const trimmed = value?.trim();
	return trimmed ? trimmed : undefined;
}

/**
 * The `--from-env` token set. With `--adapters`, every named adapter must be
 * fully present; without it, every adapter whose variables are present is
 * enabled, and a half-present Slack pair is an error rather than a skip.
 */
export function tokensFromEnv(
	env: NodeJS.ProcessEnv,
	adapters: readonly SetupPlatform[] | undefined,
	discordAppId: string | undefined,
): SetupTokens {
	const discord = nonEmpty(env[SETUP_ENV.discordToken]);
	const slackBot = nonEmpty(env[SETUP_ENV.slackBotToken]);
	const slackApp = nonEmpty(env[SETUP_ENV.slackAppToken]);
	const telegram = nonEmpty(env[SETUP_ENV.telegramToken]);
	const appId = discordAppId ?? nonEmpty(env[SETUP_ENV.discordAppId]);
	const wanted = adapters ?? SETUP_PLATFORMS.filter((platform) => presentFor(platform));
	function presentFor(platform: SetupPlatform): boolean {
		if (platform === "discord") return discord !== undefined;
		if (platform === "telegram") return telegram !== undefined;
		return slackBot !== undefined || slackApp !== undefined;
	}
	if (wanted.length === 0)
		throw new SetupError(
			`--from-env found no adapter tokens; set ${SETUP_ENV.discordToken}, ${SETUP_ENV.slackBotToken} and ${SETUP_ENV.slackAppToken}, or ${SETUP_ENV.telegramToken}`,
		);
	const tokens: { -readonly [K in keyof SetupTokens]: SetupTokens[K] } = {};
	for (const platform of wanted) {
		if (platform === "discord") {
			if (!discord) throw new SetupError(`discord: ${SETUP_ENV.discordToken} is not set`);
			tokens.discord = { token: discord, ...(appId ? { appId } : {}) };
		} else if (platform === "slack") {
			if (!slackBot) throw new SetupError(`slack: ${SETUP_ENV.slackBotToken} is not set`);
			if (!slackApp) throw new SetupError(`slack: ${SETUP_ENV.slackAppToken} is not set (Socket Mode app-level token)`);
			tokens.slack = { botToken: slackBot, appToken: slackApp };
		} else {
			if (!telegram) throw new SetupError(`telegram: ${SETUP_ENV.telegramToken} is not set`);
			tokens.telegram = { token: telegram };
		}
	}
	return tokens;
}

export function secretsOf(tokens: SetupTokens): string[] {
	return [tokens.discord?.token, tokens.slack?.botToken, tokens.slack?.appToken, tokens.telegram?.token].filter(
		(value): value is string => value !== undefined,
	);
}

/** What each platform said about the credentials; never contains a token. */
export interface ValidatedIdentity {
	readonly platform: SetupPlatform;
	readonly summary: string;
	/** A user id the platform names as the app owner, when it names one. */
	readonly ownerId?: string;
	/** Every owner id the platform resolved for the application (#862). */
	readonly ownerIds?: readonly string[];
	/** Application ID (Discord only). */
	readonly appId?: string;
}

async function requestJson(
	fetcher: FetchLike,
	platform: string,
	url: string,
	init: RequestInit,
	secrets: readonly string[],
): Promise<{ status: number; body: Record<string, unknown> }> {
	let response: Response;
	try {
		response = await fetcher(url, { ...init, signal: AbortSignal.timeout(15_000) });
	} catch (error) {
		const message = error instanceof Error ? error.message : String(error);
		throw new SetupError(`${platform}: could not reach the platform API (${redact(message, secrets)})`);
	}
	let body: unknown;
	try {
		body = await response.json();
	} catch {
		body = {};
	}
	return {
		status: response.status,
		body: typeof body === "object" && body !== null && !Array.isArray(body) ? (body as Record<string, unknown>) : {},
	};
}

/** Discord: the bot token must authenticate `/users/@me` as a bot and, when given, belong to the expected application. */
export async function validateDiscord(
	credentials: NonNullable<SetupTokens["discord"]>,
	fetcher: FetchLike,
): Promise<ValidatedIdentity> {
	const secrets = [credentials.token];
	const headers = { authorization: `Bot ${credentials.token}` };
	const me = await requestJson(fetcher, "discord", "https://discord.com/api/v10/users/@me", { headers }, secrets);
	if (me.status === 401)
		throw new SetupError(
			"discord: the platform rejected the bot token (HTTP 401); copy a fresh token from the Bot page",
		);
	if (me.status !== 200) throw new SetupError(`discord: token check failed with HTTP ${me.status}`);
	if (me.body.bot !== true)
		throw new SetupError("discord: the token authenticates a user account, not a bot; use the Bot page token");
	const app = await requestJson(
		fetcher,
		"discord",
		"https://discord.com/api/v10/applications/@me",
		{ headers },
		secrets,
	);
	if (app.status !== 200) throw new SetupError(`discord: application lookup failed with HTTP ${app.status}`);
	const appId = String(app.body.id ?? "");
	if (credentials.appId !== undefined && appId !== credentials.appId)
		throw new SetupError(`discord: the token belongs to application ${appId}, not ${credentials.appId}`);
	const owner = app.body.owner as { id?: unknown } | undefined;
	const team = app.body.team as { members?: unknown; owner_user_id?: unknown } | undefined;
	// Accepted team members carry the app alongside the owner (discord
	// membership_state 2); invited-only members do not (#862). Only accepted
	// members with an admin or developer role count — a read_only member must
	// never gate owner-only verbs (finding 1) — and the team owner
	// (`owner_user_id`) is added explicitly because the API may report no
	// "admin" role for them.
	const teamMemberIds = Array.isArray(team?.members)
		? team.members
				.map((member) => member as { membership_state?: unknown; role?: unknown; user?: { id?: unknown } })
				.filter(
					(member) =>
						member.membership_state === 2 &&
						(member.role === "admin" || member.role === "developer") &&
						typeof member.user?.id === "string",
				)
				.map((member) => member.user?.id as string)
		: [];
	if (typeof team?.owner_user_id === "string") teamMemberIds.push(team.owner_user_id);
	const hasTeam = team !== null && team !== undefined;
	const ownerId = !hasTeam && typeof owner?.id === "string" ? owner.id : undefined;
	const ownerIds = hasTeam ? [...new Set(teamMemberIds)] : ownerId ? [ownerId] : [];
	return {
		platform: "discord",
		summary: `bot named ${String(me.body.username ?? "?")} (${String(me.body.id ?? "?")}) of application ${appId}`,
		appId,
		...(ownerId ? { ownerId } : {}),
		...(ownerIds.length > 0 ? { ownerIds } : {}),
	};
}

/**
 * Slack: the bot token must pass `auth.test` as a bot, and the app-level token
 * must be able to open a Socket Mode connection (`apps.connections.open`) —
 * the exact call the adapter makes at startup. The returned URL is discarded.
 */
export async function validateSlack(
	credentials: NonNullable<SetupTokens["slack"]>,
	fetcher: FetchLike,
): Promise<ValidatedIdentity> {
	if (!credentials.botToken.startsWith("xoxb-"))
		throw new SetupError("slack: the bot token must start with xoxb- (OAuth & Permissions > Bot User OAuth Token)");
	if (!credentials.appToken.startsWith("xapp-"))
		throw new SetupError(
			"slack: the app-level token must start with xapp- (Basic Information > App-Level Tokens, scope connections:write)",
		);
	const secrets = [credentials.botToken, credentials.appToken];
	const call = (method: string, token: string) =>
		requestJson(
			fetcher,
			"slack",
			`https://slack.com/api/${method}`,
			{ method: "POST", headers: { authorization: `Bearer ${token}` } },
			secrets,
		);
	const auth = await call("auth.test", credentials.botToken);
	if (auth.body.ok !== true)
		throw new SetupError(`slack: the platform rejected the bot token (${slackError(auth.body, auth.status)})`);
	if (typeof auth.body.bot_id !== "string")
		throw new SetupError("slack: the bot token does not authenticate a bot user");
	const socket = await call("apps.connections.open", credentials.appToken);
	if (socket.body.ok !== true)
		throw new SetupError(
			`slack: the app-level token cannot open a Socket Mode connection (${slackError(socket.body, socket.status)}); enable Socket Mode and grant connections:write`,
		);
	return {
		platform: "slack",
		summary: `bot ${String(auth.body.user ?? "?")} (${String(auth.body.user_id ?? "?")}) in workspace ${String(auth.body.team ?? "?")}`,
	};
}

function slackError(body: Record<string, unknown>, status: number): string {
	// Slack error codes are fixed identifiers such as invalid_auth; still bounded to that shape.
	const code = typeof body.error === "string" && /^[a-z_]{1,64}$/.test(body.error) ? body.error : `HTTP ${status}`;
	return code;
}

/** Telegram: `getMe` with the token. The token is part of the URL, so fetch errors are redacted. */
export async function validateTelegram(
	credentials: NonNullable<SetupTokens["telegram"]>,
	fetcher: FetchLike,
): Promise<ValidatedIdentity> {
	const me = await requestJson(fetcher, "telegram", `https://api.telegram.org/bot${credentials.token}/getMe`, {}, [
		credentials.token,
	]);
	const result = me.body.result as { username?: unknown; id?: unknown } | undefined;
	if (me.body.ok !== true || !result)
		throw new SetupError(`telegram: the platform rejected the bot token (HTTP ${me.status})`);
	return { platform: "telegram", summary: `bot @${String(result.username ?? "?")} (${String(result.id ?? "?")})` };
}

export async function validateAll(tokens: SetupTokens, fetcher: FetchLike): Promise<ValidatedIdentity[]> {
	const secrets = secretsOf(tokens);
	const identities: ValidatedIdentity[] = [];
	try {
		if (tokens.discord) identities.push(await validateDiscord(tokens.discord, fetcher));
		if (tokens.slack) identities.push(await validateSlack(tokens.slack, fetcher));
		if (tokens.telegram) identities.push(await validateTelegram(tokens.telegram, fetcher));
	} catch (error) {
		// Last line of defence: whatever escaped a validator is scrubbed of every token.
		const message = error instanceof Error ? error.message : String(error);
		throw new SetupError(redact(message, secrets));
	}
	return identities;
}

/** Atomic 0600 write: a temp file created 0600, then renamed over the target. */
export async function writePrivateFile(path: string, contents: string): Promise<void> {
	const temporary = `${path}.${randomUUID()}.tmp`;
	try {
		await writeFile(temporary, contents, { flag: "wx", mode: 0o600 });
		await chmod(temporary, 0o600);
		await rename(temporary, path);
	} finally {
		await rm(temporary, { force: true });
	}
}

export async function readJsonObject(path: string): Promise<Record<string, unknown> | undefined> {
	let text: string;
	try {
		text = await readFile(path, "utf8");
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
		throw new SetupError(`cannot read ${path}: ${(error as NodeJS.ErrnoException).code ?? "unreadable"}`);
	}
	let parsed: unknown;
	try {
		parsed = JSON.parse(text);
	} catch {
		throw new SetupError(`${path} is not valid JSON; fix or remove it, then run setup again`);
	}
	if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed))
		throw new SetupError(`${path} must contain a JSON object`);
	return parsed as Record<string, unknown>;
}

function asSetupRecord(value: unknown): Record<string, unknown> | undefined {
	return value !== null && typeof value === "object" && !Array.isArray(value)
		? (value as Record<string, unknown>)
		: undefined;
}

async function cliExecutableFile(path: string): Promise<string | undefined> {
	if (!path || !isAbsolute(path)) return undefined;
	try {
		const info = await stat(path);
		if (!info.isFile()) return undefined;
		await access(path, fsConstants.X_OK);
		return path;
	} catch {
		return undefined;
	}
}

const SETUP_PROJECT_ENV_FILES = [
	".env",
	".env.local",
	".env.development",
	".env.production",
	".env.test",
	".env.development.local",
	".env.production.local",
	".env.test.local",
];
/**
 * Fail closed when a project dotenv could feed the executable selector, before
 * setup consults the engine's executable variable or PATH or probes any candidate. Mirrors the
 * runtime resolution guard so setup never executes a project-selected binary.
 */
function assertTrustedCliSetupEnvironment(executableEnv: string, env: NodeJS.ProcessEnv): void {
	const selectorEnv = new Set([executableEnv, "HOME", "USERPROFILE", "PATH"]);
	const roots = new Set<string>([process.cwd()]);
	if (env.PWD) roots.add(env.PWD);
	for (const root of roots) {
		for (const file of SETUP_PROJECT_ENV_FILES) {
			let text: string;
			try {
				text = readFileSync(join(root, file), "utf8");
			} catch (error) {
				if ((error as NodeJS.ErrnoException).code === "ENOENT") continue;
				throw error;
			}
			for (const match of text.matchAll(/^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=/gm)) {
				const name = match[1];
				if (name === undefined) continue;
				const key = process.platform === "win32" ? name.toUpperCase() : name;
				if (selectorEnv.has(key) && env[key] !== undefined) {
					throw new Error(`Cannot trust project-declared ${key}; launch from a clean service directory`);
				}
			}
		}
	}
}

const SETUP_CLI_PROBE_TIMEOUT_MS = 2_000;

/**
 * Bounded probe for one engine CLI command. Setup runs this only after
 * `assertTrustedAgySetupEnvironment` has passed.
 */
async function probeCliSetupCommand(
	path: string,
	args: readonly string[],
	env: NodeJS.ProcessEnv,
	timeoutMs: number,
): Promise<AgyProbeOutcome> {
	let child: ReturnType<typeof Bun.spawn>;
	try {
		child = Bun.spawn([path, ...args], {
			cwd: env.PWD,
			env,
			stdin: "ignore",
			stdout: "pipe",
			stderr: "pipe",
			detached: true,
		});
	} catch (error) {
		return { state: "error", detail: error instanceof Error ? error.message : String(error) };
	}
	const killChild = () => {
		try {
			process.kill(-child.pid, "SIGKILL");
		} catch {
			/* not a group leader or already exited */
		}
		try {
			child.kill("SIGKILL");
		} catch {
			/* already exited */
		}
	};
	let timer: ReturnType<typeof setTimeout> | undefined;
	try {
		const timeout = new Promise<"timeout">((resolve) => {
			timer = setTimeout(() => {
				killChild();
				resolve("timeout");
			}, timeoutMs);
			timer.unref?.();
		});
		const result = await Promise.race([
			(async () => {
				const [stdout, stderr, exitCode] = await Promise.all([
					child.stdout instanceof ReadableStream ? new Response(child.stdout).text() : Promise.resolve(""),
					child.stderr instanceof ReadableStream ? new Response(child.stderr).text() : Promise.resolve(""),
					child.exited,
				]);
				return { stdout, stderr, exitCode };
			})(),
			timeout,
		]);
		if (result === "timeout") return { state: "timeout" };
		return { state: "answered", exitCode: result.exitCode, stdout: result.stdout, stderr: result.stderr };
	} catch (error) {
		killChild();
		return { state: "error", detail: error instanceof Error ? error.message : String(error) };
	} finally {
		if (timer !== undefined) clearTimeout(timer);
	}
}

/**
 * Bounded engine executable check using the same parser and identity confirmation
 * as the gateway's runtime preflight so setup never persists a config boot will reject.
 */
async function cliSetupVersionError(
	engine: CliEngine,
	path: string,
	env: NodeJS.ProcessEnv,
): Promise<string | undefined> {
	const { productName, minVersion, executableEnv } = CLI_ENGINE_SPECS[engine];
	const result = await verifyCliEngineExecutable(
		engine,
		(args, timeoutMs) => probeCliSetupCommand(path, args, env, timeoutMs),
		{ timeoutMs: SETUP_CLI_PROBE_TIMEOUT_MS },
	);
	if (result.ok) return undefined;
	const problem = `cannot configure engine "${engine}": ${path}`;
	const fix = `install ${productName} (>= ${minVersion}) or fix config.${engine}.executable, then rerun setup`;
	if (result.reason === "timeout")
		return `${problem} ${result.probe} timed out after ${SETUP_CLI_PROBE_TIMEOUT_MS}ms; ${fix}`;
	if (result.reason === "error") return `${problem} ${result.error}; ${fix}`;
	if (result.reason === "below-minimum")
		return `${problem} ${result.error}; upgrade ${productName} (>= ${minVersion}), set ${executableEnv}, or fix config.${engine}.executable, then rerun setup`;
	return `${problem} is not ${engine === "agy" ? "an" : "a"} ${engine} executable (${result.probe} exited without a valid ${engine} version); ${fix}`;
}

/** Result of resolving the engine executable setup must persist for managed services. */
interface CliSetupExecutableResolution {
	readonly error?: string;
	readonly executable?: string;
	/** True when setup resolved an executable itself and must write it to `config.<engine>.executable`. */
	readonly persist?: boolean;
}

/**
 * Resolves the engine executable boot will use. An existing configured path is
 * validated and preserved; otherwise the first executable candidate found
 * (environment, PATH, standard user locations) is returned so setup can persist
 * it for LaunchAgent/systemd services, which receive only GAJAEWAY_HOME and
 * their own PATH.
 */
async function resolveCliSetupExecutable(
	engine: CliEngine,
	existingConfig: Record<string, unknown> | undefined,
	env: NodeJS.ProcessEnv,
): Promise<CliSetupExecutableResolution> {
	const { binary, executableEnv, productName, minVersion } = CLI_ENGINE_SPECS[engine];
	try {
		assertTrustedCliSetupEnvironment(executableEnv, env);
	} catch (error) {
		const detail = error instanceof Error ? error.message : String(error);
		return { error: `cannot configure engine "${engine}": ${detail}` };
	}
	const section = asSetupRecord(existingConfig?.[engine]);
	const rawConfigured = typeof section?.executable === "string" ? section.executable : "";
	const configured = rawConfigured.trim();
	if (configured) {
		if (!isAbsolute(configured))
			return {
				error: `cannot configure engine "${engine}": config.${engine}.executable must be an absolute path to the ${engine} executable; fix ${configured}, then rerun setup`,
			};
		if (!(await cliExecutableFile(configured)))
			return {
				error: `cannot configure engine "${engine}": config.${engine}.executable is not an executable ${engine} file: ${configured}; install ${productName} (>= ${minVersion}) or fix the path, then rerun setup`,
			};
		const versionError = await cliSetupVersionError(engine, configured, env);
		if (versionError !== undefined) return { error: versionError };
		return {
			executable: configured,
			...(configured === rawConfigured ? {} : { persist: true }),
		};
	}
	const explicit = env[executableEnv];
	const candidates: string[] = [];
	if (explicit) candidates.push(explicit);
	const fromPath = env.PATH !== undefined ? Bun.which(binary, { PATH: env.PATH }) : Bun.which(binary);
	if (fromPath) candidates.push(fromPath);
	const home = env.HOME || homedir();
	candidates.push(join(home, ".local", "bin", binary), `/usr/local/bin/${binary}`, `/opt/homebrew/bin/${binary}`);
	let versionError: string | undefined;
	for (const candidate of candidates) {
		const resolved = await cliExecutableFile(candidate);
		if (!resolved) continue;
		const candidateVersionError = await cliSetupVersionError(engine, resolved, env);
		if (candidateVersionError === undefined) return { executable: resolved, persist: true };
		if (explicit !== undefined && candidate === explicit) return { error: candidateVersionError };
		versionError ??= candidateVersionError;
	}
	if (versionError !== undefined) return { error: versionError };
	return {
		error: `cannot configure engine "${engine}": no ${engine} executable is available in this environment (the stock Compose image installs GJC only and does not wire a ${engine} CLI); install ${productName} (>= ${minVersion}), set ${executableEnv}, or set config.${engine}.executable, then rerun setup`,
	};
}

/**
 * Validates the model a setup engine switch would preserve against the same
 * engine ingress rules the gateway applies at boot. Rejects an incompatible GJC
 * selector before any file is modified instead of leaving an unbootable config.
 */
async function cliSetupModelError(engine: CliEngine, model: unknown, agentDir: string): Promise<string | undefined> {
	if (typeof model === "string") return cliModelSelectorError(engine, model);
	const record = asSetupRecord(model);
	if (!record || Object.keys(record).length !== 1 || typeof record.preset !== "string" || record.preset.trim() === "")
		return "model must be a non-empty selector string or contain only preset";
	const preset = record.preset.trim();
	let profiles = new Map<string, unknown>();
	try {
		const parsed = Bun.YAML.parse(await readFile(join(agentDir, "models.yml"), "utf8")) as unknown;
		const map = asSetupRecord(asSetupRecord(parsed)?.profiles);
		if (map) profiles = new Map(Object.entries(map));
	} catch {
		// Missing or malformed models.yml: there are no GJC profiles to resolve.
	}
	if (profiles.has(preset)) {
		const resolved = resolveGjcProfileForCliEngine(engine, profiles.get(preset));
		if (!resolved.ok) return `GJC profile "${preset}" is not supported by the ${engine} engine (${resolved.error})`;
		return undefined;
	}
	return cliModelSelectorError(engine, preset);
}

export interface ApplySetupOptions {
	/** The manager's DM, opened with the new bot; an owner target that already exists wins. */
	readonly managerDm?: ManagerDm;
	readonly home: string;
	readonly tokens: SetupTokens;
	readonly owners: readonly string[];
	readonly engine?: SetupEngine;
	readonly env?: NodeJS.ProcessEnv;
	/**
	 * Retained so a call site can hand setup the ids it resolved (#862), but
	 * deliberately unused for authorization: membership- or lookup-derived ids
	 * never persist into `mentionAllowlist` — the adapter reports them at
	 * runtime, where they stay revocable (finding 3).
	 */
	readonly appOwnerIds?: readonly string[];
}

export interface AppliedSetup {
	readonly written: readonly string[];
	readonly owners: readonly string[];
}

/**
 * Validates that preserving `existingConfig` under the effective engine
 * produces a bootable gateway configuration before any files are modified.
 * Returns the validated engine config section when a resolved executable must be persisted.
 */
export async function validateEngineConfigTransition(input: {
	readonly home: string;
	readonly configPath: string;
	readonly existingConfig: Record<string, unknown> | undefined;
	readonly engine?: SetupEngine;
	readonly env?: NodeJS.ProcessEnv;
}): Promise<{ readonly engineSection?: Record<string, unknown> }> {
	const { home, configPath, existingConfig } = input;
	const mergedEngine = input.engine ?? existingConfig?.engine ?? "gjc";
	const existingServiceTier = existingConfig?.serviceTier;
	if (
		isCliEngine(mergedEngine) &&
		existingServiceTier !== undefined &&
		!(
			typeof existingServiceTier === "string" &&
			(CLI_ENGINE_SERVICE_TIERS as readonly string[]).includes(existingServiceTier)
		)
	) {
		throw new SetupError(
			`cannot configure engine "${mergedEngine}" with serviceTier ${JSON.stringify(existingServiceTier)}: the ${mergedEngine} engine has no processing-tier control and only accepts ${CLI_ENGINE_SERVICE_TIERS.join(", ")}; remove serviceTier or set it to one of those in ${configPath}, then rerun setup`,
		);
	}
	if (isCliEngine(mergedEngine) && existingConfig?.model !== undefined) {
		const existingGjc = asSetupRecord(existingConfig.gjc);
		const agentDir =
			typeof existingGjc?.agentDir === "string" && existingGjc.agentDir.trim() !== ""
				? existingGjc.agentDir
				: homeLayout(home).brokerAgentDir;
		const modelError = await cliSetupModelError(mergedEngine, existingConfig.model, agentDir);
		if (modelError !== undefined) {
			throw new SetupError(
				`cannot configure engine "${mergedEngine}" with model ${JSON.stringify(existingConfig.model)}: ${modelError}; replace model in ${configPath} with a ${mergedEngine}-compatible selector or remove it, then rerun setup`,
			);
		}
	}
	let engineSection: Record<string, unknown> | undefined;
	if (isCliEngine(mergedEngine)) {
		const executable = await resolveCliSetupExecutable(mergedEngine, existingConfig, input.env ?? process.env);
		if (executable.error !== undefined) throw new SetupError(executable.error);
		if (executable.persist)
			engineSection = {
				[mergedEngine]: { ...asSetupRecord(existingConfig?.[mergedEngine]), executable: executable.executable },
			};
	}
	return engineSection === undefined ? {} : { engineSection };
}

/**
 * Writes secrets, adapter configs, and the gateway config. Existing files are
 * merged, not replaced: re-running setup for one adapter (token rotation)
 * leaves the other adapters and every unrelated config field untouched.
 * All inputs are read and parsed before the first write.
 */
export async function applySetup(options: ApplySetupOptions): Promise<AppliedSetup> {
	const { home, tokens } = options;
	const secretsDir = join(home, "secrets");
	const configPath = join(home, "config.json");
	const adapterPath = (platform: SetupPlatform) => join(home, `adapter-${platform}.json`);
	const existingConfig = await readJsonObject(configPath);
	const { engineSection } = await validateEngineConfigTransition({
		home,
		configPath,
		existingConfig,
		engine: options.engine,
		env: options.env,
	});
	const existingAdapters = new Map<SetupPlatform, Record<string, unknown> | undefined>();
	for (const platform of SETUP_PLATFORMS)
		if (tokens[platform]) existingAdapters.set(platform, await readJsonObject(adapterPath(platform)));

	// Build the exact merged config before the first filesystem write so the
	// gateway parser, not a later boot, decides whether every retained engine
	// field under the selected engine is valid.
	const credentials: Record<string, { credentialFile: string }> = {};
	const adapterConfigs: [SetupPlatform, Record<string, unknown>][] = [];
	if (tokens.discord) {
		credentials.discord = { credentialFile: join(secretsDir, SECRET_FILES.discord) };
		adapterConfigs.push(["discord", { tokenFile: `secrets/${SECRET_FILES.discord}` }]);
	}
	if (tokens.slack) {
		credentials["slack-bot"] = { credentialFile: join(secretsDir, SECRET_FILES.slackBot) };
		credentials["slack-app"] = { credentialFile: join(secretsDir, SECRET_FILES.slackApp) };
		adapterConfigs.push([
			"slack",
			{ botTokenFile: `secrets/${SECRET_FILES.slackBot}`, appTokenFile: `secrets/${SECRET_FILES.slackApp}` },
		]);
	}
	if (tokens.telegram) {
		credentials.telegram = { credentialFile: join(secretsDir, SECRET_FILES.telegram) };
		adapterConfigs.push(["telegram", { tokenFile: `secrets/${SECRET_FILES.telegram}` }]);
	}
	const mergedAdapters = adapterConfigs.map(([platform, references]) => {
		const existingAdapter = existingAdapters.get(platform);
		// Switching Slack back to direct Socket Mode (appTokenFile) must remove any
		// prior hosted relay section because the two transport modes are mutually exclusive.
		const mergedAdapter =
			platform === "slack" && existingAdapter
				? (({ relay: _dropRelay, ...rest }) => ({ ...rest, ...references }))(existingAdapter)
				: { ...existingAdapter, ...references };
		return [platform, mergedAdapter] as const;
	});

	const base = existingConfig ?? { schemaVersion: 1 };
	const rawPreviousCredentials =
		typeof base.credentials === "object" && base.credentials !== null && !Array.isArray(base.credentials)
			? (base.credentials as Record<string, unknown>)
			: {};
	const previousCredentials = tokens.slack
		? (({ "slack-relay": _dropSlackRelay, ...rest }) => rest)(rawPreviousCredentials)
		: rawPreviousCredentials;
	const previousAllowlist = Array.isArray(base.mentionAllowlist)
		? base.mentionAllowlist.filter((id): id is string => typeof id === "string")
		: [];
	// Discord application owners (#862) are authorized at runtime via
	// adapter-reported adapterOwnerIds, refreshed by the adapter so a removed
	// Team member is revoked without waiting for a restart (finding 3). They are
	// deliberately NOT written into the persistent mentionAllowlist: that list
	// holds only user-managed grants (`--owner`, kept across reruns), so rerun
	// setup cannot resurrect a membership-derived id the adapter has revoked.
	// ownerTarget is never synthesized from team members (finding 4).
	const owners = [...new Set([...previousAllowlist, ...options.owners])];
	const existingOwnerTarget =
		typeof base.ownerTarget === "object" && base.ownerTarget !== null && !Array.isArray(base.ownerTarget)
			? (base.ownerTarget as Record<string, unknown>)
			: undefined;
	const ownerTarget = existingOwnerTarget ?? (options.managerDm ? { origin: options.managerDm } : undefined);
	const config = {
		...base,
		...(options.engine ? { engine: options.engine } : {}),
		...engineSection,
		credentials: { ...previousCredentials, ...credentials },
		...(owners.length > 0 ? { mentionAllowlist: owners } : {}),
		...(ownerTarget ? { ownerTarget } : {}),
	};
	assertValidSetupConfig(config, configPath);

	await mkdir(home, { recursive: true, mode: 0o700 });
	await chmod(home, 0o700);
	await mkdir(secretsDir, { recursive: true, mode: 0o700 });
	await chmod(secretsDir, 0o700);

	const written: string[] = [];
	const secret = async (name: string, value: string) => {
		const path = join(secretsDir, name);
		await writePrivateFile(path, `${value}\n`);
		written.push(path);
		return path;
	};
	if (tokens.discord) await secret(SECRET_FILES.discord, tokens.discord.token);
	if (tokens.slack) {
		await secret(SECRET_FILES.slackBot, tokens.slack.botToken);
		await secret(SECRET_FILES.slackApp, tokens.slack.appToken);
	}
	if (tokens.telegram) await secret(SECRET_FILES.telegram, tokens.telegram.token);
	for (const [platform, mergedAdapter] of mergedAdapters) {
		const path = adapterPath(platform);
		await writePrivateFile(path, `${JSON.stringify(mergedAdapter, null, "\t")}\n`);
		written.push(path);
	}
	await writePrivateFile(configPath, `${JSON.stringify(config, null, "\t")}\n`);
	written.push(configPath);
	return {
		written,
		owners,
	};
}

/** Adapters with a config file in `home`, in canonical order: the compose profiles to run. */
export async function enabledAdapters(home: string): Promise<SetupPlatform[]> {
	const enabled: SetupPlatform[] = [];
	for (const platform of SETUP_PLATFORMS) {
		if (await Bun.file(join(home, `adapter-${platform}.json`)).exists()) enabled.push(platform);
	}
	return enabled;
}

export interface Prompter {
	ask(question: string): Promise<string>;
	/** Reads a line without echoing it. */
	askSecret(question: string): Promise<string>;
	close(): void;
}

async function askYes(prompter: Prompter, question: string): Promise<boolean> {
	for (;;) {
		const answer = (await prompter.ask(`${question} [y/N] `)).trim().toLowerCase();
		if (answer === "" || answer === "n" || answer === "no") return false;
		if (answer === "y" || answer === "yes") return true;
	}
}

async function askRequiredSecret(prompter: Prompter, question: string): Promise<string> {
	for (;;) {
		const answer = (await prompter.askSecret(question)).trim();
		if (answer) return answer;
	}
}

/** Interactive collection. Tokens are read without echo and never repeated back. */
export async function tokensFromPrompts(
	prompter: Prompter,
	parsed: ParsedSetupArgs,
	log?: (line: string) => void,
	openUrl?: BrowserOpener,
): Promise<{ tokens: SetupTokens; owners: string[] }> {
	const wanted = parsed.adapters ?? [];
	const enable = async (platform: SetupPlatform, label: string) =>
		parsed.adapters ? wanted.includes(platform) : await askYes(prompter, `Enable ${label}?`);
	const tokens: { -readonly [K in keyof SetupTokens]: SetupTokens[K] } = {};
	if (await enable("discord", "Discord")) {
		const logger = log ?? (() => {});
		printDiscordSetupGuide(logger);
		if (parsed.openBrowser && openUrl) await openUrl("https://discord.com/developers/applications");
		const token = await askRequiredSecret(prompter, "Paste your Discord bot token here (input hidden): ");
		const appId = parsed.discordAppId ?? (await prompter.ask("Discord application id (optional): ")).trim();
		tokens.discord = { token, ...(appId ? { appId } : {}) };
	}
	if (await enable("slack", "Slack (Socket Mode)")) {
		const logger = log ?? (() => {});
		const manifestUrl = printSlackSetupGuide(logger);
		if (parsed.openBrowser && openUrl) await openUrl(manifestUrl);
		const botToken = await askRequiredSecret(prompter, "Slack bot token xoxb-… (input hidden): ");
		const appToken = await askRequiredSecret(prompter, "Slack app-level token xapp-… (input hidden): ");
		tokens.slack = { botToken, appToken };
	}
	if (await enable("telegram", "Telegram")) {
		tokens.telegram = { token: await askRequiredSecret(prompter, "Telegram bot token (input hidden): ") };
	}
	if (!tokens.discord && !tokens.slack && !tokens.telegram) throw new SetupError("no adapter selected; nothing to do");
	const owners =
		parsed.owners.length > 0
			? [...parsed.owners]
			: splitList(
					await prompter.ask(
						"Your platform user id(s), comma-separated, allowed to DM the bot (blank: Discord app owner only): ",
					),
				);
	return { tokens, owners };
}

/** Terminal prompter: raw-mode, no-echo secret entry. Requires a TTY. */
export function terminalPrompter(): Prompter {
	const stdin = process.stdin;
	if (!stdin.isTTY)
		throw new SetupError(
			"interactive setup needs a terminal; run it with a TTY (docker compose run -it …) or use --from-env",
		);
	const readLine = (question: string, echo: boolean): Promise<string> =>
		new Promise((resolve, reject) => {
			process.stdout.write(question);
			let line = "";
			stdin.setRawMode(true);
			stdin.resume();
			const onData = (chunk: Buffer) => {
				for (const char of chunk.toString("utf8")) {
					if (char === "\u0003") {
						finish();
						process.stdout.write("\n");
						reject(new SetupError("setup cancelled"));
						return;
					}
					if (char === "\r" || char === "\n") {
						finish();
						process.stdout.write("\n");
						resolve(line);
						return;
					}
					if (char === "\u007f" || char === "\b") {
						if (line.length > 0) {
							line = line.slice(0, -1);
							if (echo) process.stdout.write("\b \b");
						}
						continue;
					}
					line += char;
					if (echo) process.stdout.write(char);
				}
			};
			const finish = () => {
				stdin.off("data", onData);
				stdin.setRawMode(false);
				stdin.pause();
			};
			stdin.on("data", onData);
		});
	return {
		ask: (question) => readLine(question, true),
		askSecret: (question) => readLine(question, false),
		close: () => stdin.pause(),
	};
}

export interface BrokerAgentRunResult {
	readonly exitCode: number;
	readonly stdout: string;
	readonly stderr: string;
}

export type BrokerAgentRunner = (command: readonly string[]) => Promise<BrokerAgentRunResult>;

async function defaultBrokerAgentRunner(command: readonly string[]): Promise<BrokerAgentRunResult> {
	const child = Bun.spawn([...command], { stdin: "ignore", stdout: "pipe", stderr: "pipe" });
	const [stdout, stderr, exitCode] = await Promise.all([
		new Response(child.stdout).text(),
		new Response(child.stderr).text(),
		child.exited,
	]);
	return { exitCode, stdout, stderr };
}

async function setupBinDir(options: RunSetupOptions): Promise<string> {
	if (options.binDir !== undefined) return options.binDir;
	const env = options.env ?? process.env;
	if (env.GAJAEWAY_BIN_DIR) return env.GAJAEWAY_BIN_DIR;
	const executable = await realpath(process.execPath).catch(() => undefined);
	if (executable !== undefined && basename(executable).startsWith("gajaeway")) return dirname(executable);
	throw new SetupError("setup --broker-agent requires the installed gajaeway binary or an explicit bin directory");
}
export interface RunSetupOptions {
	readonly home: string;
	readonly binDir?: string;
	readonly env?: NodeJS.ProcessEnv;
	readonly fetch?: FetchLike;
	readonly prompter?: () => Prompter;
	readonly log?: (line: string) => void;
	readonly runBrokerAgent?: BrokerAgentRunner;
	readonly openUrl?: BrowserOpener;
}

export interface ManagerDm {
	readonly platform: "slack" | "discord";
	readonly kind: "dm";
	readonly conversationId: string;
	readonly peerId: string;
}

/**
 * Opens the DM between the bot and its manager, so the gateway can reach them
 * when the model cannot answer. Best effort: each configured platform is tried,
 * and without it only those alerts are missing.
 */
export async function openManagerDm(
	tokens: SetupTokens,
	owners: readonly string[],
	fetcher: FetchLike,
	log: (line: string) => void,
): Promise<ManagerDm | undefined> {
	const slackOwner = owners.find((id) => /^[UW][A-Z0-9]+$/.test(id));
	const discordOwner = owners.find((id) => /^\d{15,20}$/.test(id));
	const warn = (platform: string, error: unknown) =>
		log(
			`warning: could not open a DM with the manager on ${platform} (${error instanceof Error ? error.message : String(error)}); set ownerTarget in config.json to receive account alerts`,
		);
	if (tokens.slack && slackOwner) {
		try {
			const { body, status } = await requestJson(
				fetcher,
				"slack",
				"https://slack.com/api/conversations.open",
				{
					method: "POST",
					headers: {
						authorization: `Bearer ${tokens.slack.botToken}`,
						"content-type": "application/x-www-form-urlencoded",
					},
					body: new URLSearchParams({ users: slackOwner }).toString(),
				},
				[tokens.slack.botToken],
			);
			const id = (body.channel as { id?: unknown } | undefined)?.id;
			if (body.ok !== true || typeof id !== "string") throw new Error(`slack: ${slackError(body, status)}`);
			return { platform: "slack", kind: "dm", conversationId: id, peerId: slackOwner };
		} catch (error) {
			warn("slack", error);
		}
	}
	if (tokens.discord && discordOwner) {
		try {
			const { body, status } = await requestJson(
				fetcher,
				"discord",
				"https://discord.com/api/v10/users/@me/channels",
				{
					method: "POST",
					headers: { authorization: `Bot ${tokens.discord.token}`, "content-type": "application/json" },
					body: JSON.stringify({ recipient_id: discordOwner }),
				},
				[tokens.discord.token],
			);
			if (typeof body.id !== "string") throw new Error(`discord: HTTP ${status}`);
			return { platform: "discord", kind: "dm", conversationId: body.id, peerId: discordOwner };
		} catch (error) {
			warn("discord", error);
		}
	}
	return undefined;
}

/** The whole command. Returns the lines it printed so tests can assert nothing secret escaped. */
export async function runSetup(args: readonly string[], options: RunSetupOptions): Promise<void> {
	const log = options.log ?? ((line: string) => console.log(line));
	const openUrl = options.openUrl ?? openBrowserUrl;
	const parsed = parseSetupArgs(args);
	if (parsed.mode === "status") {
		log((await enabledAdapters(options.home)).join(","));
		return;
	}
	if (parsed.mode === "slack-manifest") {
		const manifestOptions = {
			...(parsed.appName ? { appName: parsed.appName } : {}),
			...(parsed.relayUrl ? { relayBaseUrl: parsed.relayUrl } : {}),
		};
		if (parsed.json) {
			log(JSON.stringify(buildSlackAppManifest(manifestOptions), null, 2));
			return;
		}
		const url = generateSlackManifestUrl(manifestOptions);
		printSlackSetupGuide(log, manifestOptions);
		if (parsed.openBrowser) await openUrl(url);
		return;
	}
	if (parsed.mode === "broker-agent") {
		const command = [
			join(await setupBinDir(options), "gajaeway-gateway"),
			"broker-agent",
			"provision",
			"--mode",
			"force",
			...(parsed.from === undefined ? [] : ["--from", parsed.from]),
		];
		const result = await (options.runBrokerAgent ?? defaultBrokerAgentRunner)(command);
		if (result.stdout.length > 0) process.stdout.write(result.stdout);
		if (result.stderr.length > 0) process.stderr.write(result.stderr);
		if (result.exitCode === 1 && /lease_held name=broker/.test(`${result.stdout}\n${result.stderr}`))
			log("broker lease is held; stop it with: systemctl --user stop gajaeway-broker");
		process.exitCode = result.exitCode;
		return;
	}
	let tokens: SetupTokens;
	let owners: string[];
	if (parsed.fromEnv) {
		tokens = tokensFromEnv(options.env ?? process.env, parsed.adapters, parsed.discordAppId);
		owners = [...parsed.owners, ...splitList((options.env ?? process.env)[SETUP_ENV.ownerIds] ?? "")];
	} else {
		const prompter = (options.prompter ?? terminalPrompter)();
		try {
			({ tokens, owners } = await tokensFromPrompts(prompter, parsed, log, openUrl));
		} finally {
			prompter.close();
		}
	}
	const secrets = secretsOf(tokens);
	try {
		const identities = await validateAll(tokens, options.fetch ?? ((input, init) => fetch(input, init)));
		for (const identity of identities) log(`${identity.platform}: token valid — ${identity.summary}`);

		// Print Discord invite URL after successful validation
		const discordIdentity = identities.find((i) => i.platform === "discord");
		if (discordIdentity && tokens.discord && discordIdentity.appId) {
			const botName = (discordIdentity.summary.match(/named (\S+)/) ?? [])[1];
			printDiscordBotReady(log, discordIdentity.appId, botName);
		}

		// dev behavior restored (#862, finding D): when the user named no owner,
		// a USER-owned application's owner is allowed to DM the bot. That id is
		// not membership-derived — a Team's members are never allowlisted here;
		// team-owned apps authorize their members at runtime via the adapter's
		// revocable adapterOwnerIds (finding 3) instead of a persistent list.
		for (const identity of identities)
			if (identity.ownerId && owners.length === 0) {
				owners.push(identity.ownerId);
				log(`${identity.platform}: allowing DMs from the application owner ${identity.ownerId}`);
			}
		// Only a new home: an owner target changes who may use owner-only commands.
		const managerDm =
			(await readJsonObject(join(options.home, "config.json"))) === undefined
				? await openManagerDm(tokens, owners, options.fetch ?? ((input, init) => fetch(input, init)), log)
				: undefined;
		const applied = await applySetup({
			home: options.home,
			...(managerDm ? { managerDm } : {}),
			tokens,
			owners,
			...(parsed.engine ? { engine: parsed.engine } : {}),
			...(options.env ? { env: options.env } : {}),
			...(discordIdentity?.ownerIds ? { appOwnerIds: discordIdentity.ownerIds } : {}),
		});
		for (const path of applied.written) log(`wrote ${path}`);
		if (applied.owners.length === 0)
			log(
				"warning: no owner id configured; the gateway declines every DM until config.json mentionAllowlist names you (rerun setup with --owner ID)",
			);
		log(`enabled adapters: ${(await enabledAdapters(options.home)).join(",")}`);
	} catch (error) {
		const message = error instanceof Error ? error.message : String(error);
		throw new SetupError(redact(message, secrets));
	}
}
