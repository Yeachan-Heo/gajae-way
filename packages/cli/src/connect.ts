import { randomUUID } from "node:crypto";
import { chmod, mkdir, rename, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { parseConfigFile } from "@gajae-gateway/protocol";
import { type BrowserOpener, isSafeBrowserUrl, openBrowserUrl } from "./browser";
import {
	type FetchLike,
	readJsonObject,
	redact,
	SETUP_ENGINES,
	type SetupEngine,
	SetupError,
	validateEngineConfigTransition,
} from "./setup";

export const CONNECT_PLATFORMS = ["slack"] as const;
export type ConnectPlatform = (typeof CONNECT_PLATFORMS)[number];

export const CONNECT_ENV = {
	relayUrl: "GAJAEWAY_RELAY_URL",
} as const;

export const CONNECT_USAGE =
	"usage: gajaeway connect slack [--relay-url URL] [--engine gjc|agy] [--owner ID[,ID...]] [--no-browser] [--timeout-ms N]";

export interface ParsedConnectArgs {
	readonly platform: ConnectPlatform;
	readonly relayUrl?: string;
	readonly engine?: SetupEngine;
	readonly owners: readonly string[];
	readonly noBrowser: boolean;
	readonly timeoutMs: number;
}

const DEFAULT_CONNECT_TIMEOUT_MS = 5 * 60_000;
const DEFAULT_POLL_INTERVAL_MS = 1_500;
const ACK_TIMEOUT_MS = 5_000;

export function parseConnectArgs(args: readonly string[]): ParsedConnectArgs {
	const [platformRaw, ...rest] = args;
	if (platformRaw === "discord") {
		throw new SetupError(
			"connect discord is not yet supported because gajaeway-discord currently connects directly to Discord Gateway with a bot token; run `gajaeway setup --adapters discord --open` instead.",
		);
	}
	if (!platformRaw || !(CONNECT_PLATFORMS as readonly string[]).includes(platformRaw)) {
		throw new SetupError(`connect expects one of ${CONNECT_PLATFORMS.join(", ")}\n${CONNECT_USAGE}`);
	}
	let relayUrl: string | undefined;
	let engine: SetupEngine | undefined;
	const owners: string[] = [];
	let noBrowser = false;
	let timeoutMs = DEFAULT_CONNECT_TIMEOUT_MS;
	for (let i = 0; i < rest.length; i++) {
		const flag = rest[i] as string;
		if (flag === "--no-browser") {
			noBrowser = true;
		} else if (flag === "--relay-url") {
			const value = rest[++i]?.trim();
			if (!value || value.startsWith("--")) throw new SetupError(`--relay-url expects a URL\n${CONNECT_USAGE}`);
			relayUrl = value;
		} else if (flag === "--engine") {
			const value = rest[++i]?.trim();
			if (!value || !(SETUP_ENGINES as readonly string[]).includes(value)) {
				throw new SetupError(`--engine expects one of ${SETUP_ENGINES.join(", ")}\n${CONNECT_USAGE}`);
			}
			engine = value as SetupEngine;
		} else if (flag === "--owner") {
			const value = rest[++i]?.trim();
			if (!value || value.startsWith("--")) throw new SetupError(`--owner expects an ID\n${CONNECT_USAGE}`);
			owners.push(
				...value
					.split(",")
					.map((part) => part.trim())
					.filter((part) => part.length > 0),
			);
		} else if (flag === "--timeout-ms") {
			const value = Number.parseInt(rest[++i] ?? "", 10);
			if (!Number.isInteger(value) || value < 1_000) {
				throw new SetupError(`--timeout-ms expects an integer >= 1000\n${CONNECT_USAGE}`);
			}
			timeoutMs = value;
		} else {
			throw new SetupError(`unknown option: ${flag.split("=")[0]}\n${CONNECT_USAGE}`);
		}
	}
	return {
		platform: platformRaw as ConnectPlatform,
		...(relayUrl ? { relayUrl } : {}),
		...(engine ? { engine } : {}),
		owners,
		noBrowser,
		timeoutMs,
	};
}

function normalizeRelayUrl(raw: string): string {
	const trimmed = raw.trim().replace(/\/+$/, "");
	if (!isSafeBrowserUrl(trimmed)) {
		throw new SetupError(
			`--relay-url must use https:// (plaintext http:// is permitted only for loopback hosts): ${raw}`,
		);
	}
	return trimmed;
}

async function writePrivateFile(path: string, content: string): Promise<void> {
	const tmp = `${path}.tmp-${process.pid}-${randomUUID()}`;
	await writeFile(tmp, content, { mode: 0o600 });
	await chmod(tmp, 0o600);
	await rename(tmp, path);
}

export interface RunConnectOptions {
	readonly home: string;
	readonly env?: NodeJS.ProcessEnv;
	readonly fetch?: FetchLike;
	readonly openUrl?: BrowserOpener;
	readonly sleep?: (ms: number) => Promise<void>;
	readonly pollIntervalMs?: number;
	readonly log?: (line: string) => void;
}

export interface ConnectResult {
	readonly platform: ConnectPlatform;
	readonly relayUrl: string;
	readonly workspaceId: string;
	readonly ownerUserId?: string;
	readonly written: readonly string[];
}

function assertValidGatewayConfig(config: Record<string, unknown>, configPath: string): void {
	try {
		parseConfigFile(config);
	} catch (error) {
		const detail = error instanceof Error ? error.message : String(error);
		throw new SetupError(`refusing to write invalid configuration to ${configPath}: ${detail}`);
	}
}

export async function runConnect(args: readonly string[], options: RunConnectOptions): Promise<ConnectResult> {
	const parsed = parseConnectArgs(args);
	const env = options.env ?? process.env;
	const rawRelayUrl = parsed.relayUrl ?? env[CONNECT_ENV.relayUrl]?.trim();
	if (!rawRelayUrl) {
		throw new SetupError(
			`no relay URL configured. Pass --relay-url https://<your-relay> or set ${CONNECT_ENV.relayUrl}.\n` +
				`Tip: for zero-server self-hosted Slack setup, run \`gajaeway setup --slack-manifest --open\`.`,
		);
	}
	const relayUrl = normalizeRelayUrl(rawRelayUrl);
	const configPath = join(options.home, "config.json");
	const adapterPath = join(options.home, "adapter-slack.json");

	// Fail closed BEFORE initiating OAuth if existing config/adapter files are unreadable,
	// malformed, or incompatible with the requested engine transition.
	const existingConfig = await readJsonObject(configPath);
	const existingAdapter = await readJsonObject(adapterPath);
	const { agyExecutableToPersist } = await validateEngineConfigTransition({
		home: options.home,
		configPath,
		existingConfig,
		engine: parsed.engine,
		env,
	});
	const previewConfig: Record<string, unknown> = {
		...(existingConfig ?? { schemaVersion: 1 }),
		schemaVersion: 1,
		...(parsed.engine ? { engine: parsed.engine } : {}),
	};
	assertValidGatewayConfig(previewConfig, configPath);

	const fetcher = options.fetch ?? ((input, init) => fetch(input, init));
	const openUrl = options.openUrl ?? openBrowserUrl;
	const sleep = options.sleep ?? ((ms) => new Promise((resolve) => setTimeout(resolve, ms)));
	const pollIntervalMs = options.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;
	const log = options.log ?? ((line: string) => console.log(line));

	const secrets: string[] = [];
	try {
		const deadline = Date.now() + parsed.timeoutMs;
		const createController = new AbortController();
		const createAbortTimer = setTimeout(() => createController.abort(), Math.max(0, deadline - Date.now()));
		let createRes: Response;
		let created: Record<string, unknown>;
		try {
			createRes = await fetcher(`${relayUrl}/v1/connect/sessions`, {
				method: "POST",
				headers: { "content-type": "application/json" },
				body: JSON.stringify({ platform: parsed.platform }),
				signal: createController.signal,
			});
			created = (await createRes.json().catch(() => ({}))) as Record<string, unknown>;
		} catch (err) {
			if (createController.signal.aborted) {
				throw new SetupError(`timed out waiting for ${parsed.platform} OAuth authorization`);
			}
			throw err;
		} finally {
			clearTimeout(createAbortTimer);
		}
		if (createController.signal.aborted) {
			throw new SetupError(`timed out waiting for ${parsed.platform} OAuth authorization`);
		}
		if (
			!createRes.ok ||
			typeof created.sessionId !== "string" ||
			typeof created.pollSecret !== "string" ||
			typeof created.userCode !== "string" ||
			typeof created.verificationUrl !== "string"
		) {
			const detail = typeof created.error === "string" ? created.error : `http_${createRes.status}`;
			throw new SetupError(`relay could not start ${parsed.platform} connect session (${detail})`);
		}
		let verifyOrigin: string;
		try {
			verifyOrigin = new URL(created.verificationUrl).origin;
		} catch {
			throw new SetupError("relay returned an invalid verificationUrl");
		}
		if (verifyOrigin !== new URL(relayUrl).origin) {
			throw new SetupError("relay returned a verificationUrl on an unexpected origin");
		}
		secrets.push(created.pollSecret);

		log("");
		log(`1. Open this link to connect ${parsed.platform}:`);
		log(`   ${created.verificationUrl}`);
		log(`2. Enter this one-time verification code from your terminal: ${created.userCode}`);
		log("   Never enter a code sent to you by someone else.");
		log("");
		if (!parsed.noBrowser) {
			const opened = await openUrl(created.verificationUrl);
			if (opened) log("Opened in your browser. Waiting for authorization...");
		}

		const sessionUrl = `${relayUrl}/v1/connect/sessions/${encodeURIComponent(created.sessionId)}`;
		let credentials: Record<string, unknown> | undefined;
		let lastPollError: string | undefined;
		while (Date.now() < deadline) {
			const remainingMs = deadline - Date.now();
			if (remainingMs <= 0) break;
			const controller = new AbortController();
			const abortTimer = setTimeout(() => controller.abort(), remainingMs);
			let pollRes: Response;
			let polled: Record<string, unknown>;
			try {
				pollRes = await fetcher(sessionUrl, {
					headers: { authorization: `Bearer ${created.pollSecret}` },
					signal: controller.signal,
				});
				polled = (await pollRes.json().catch(() => ({}))) as Record<string, unknown>;
			} catch (err) {
				if (controller.signal.aborted) break;
				// The relay keeps the result until it is acknowledged, so a dropped poll is retryable
				// while this run continues polling.
				lastPollError = err instanceof Error ? err.message : String(err);
				await sleep(Math.min(pollIntervalMs, Math.max(0, deadline - Date.now())));
				continue;
			} finally {
				clearTimeout(abortTimer);
			}
			if (controller.signal.aborted) break;
			if (!pollRes.ok) {
				const detail = typeof polled.error === "string" ? polled.error : `http_${pollRes.status}`;
				throw new SetupError(`relay pairing failed (${detail})`);
			}
			if (polled.status === "failed") {
				throw new SetupError(`authorization failed (${String(polled.error ?? "unknown")})`);
			}
			if (polled.status === "completed" && polled.credentials && typeof polled.credentials === "object") {
				credentials = polled.credentials as Record<string, unknown>;
				break;
			}
			const waitMs = Math.min(pollIntervalMs, Math.max(0, deadline - Date.now()));
			if (waitMs <= 0) break;
			await sleep(waitMs);
		}
		if (!credentials) {
			throw new SetupError(
				`timed out waiting for ${parsed.platform} OAuth authorization${lastPollError ? ` (last connection error: ${lastPollError})` : ""}`,
			);
		}

		const relayToken = typeof credentials.relayToken === "string" ? credentials.relayToken : undefined;
		const botToken = typeof credentials.botToken === "string" ? credentials.botToken : undefined;
		const workspaceId = typeof credentials.workspaceId === "string" ? credentials.workspaceId : "";
		if (!relayToken || !botToken || !workspaceId) {
			throw new SetupError("relay returned incomplete Slack credentials");
		}
		secrets.push(relayToken, botToken);

		const ownerUserId = typeof credentials.ownerUserId === "string" ? credentials.ownerUserId : undefined;
		const base = existingConfig ?? { schemaVersion: 1 };
		const rawExistingCredentials =
			base.credentials && typeof base.credentials === "object" && !Array.isArray(base.credentials)
				? (base.credentials as Record<string, unknown>)
				: {};
		const { "slack-app": _dropSlackApp, ...existingCredentials } = rawExistingCredentials;
		const existingAllowlist = Array.isArray(base.mentionAllowlist)
			? base.mentionAllowlist.filter((id): id is string => typeof id === "string")
			: [];
		const mergedOwners = [...new Set([...existingAllowlist, ...parsed.owners, ...(ownerUserId ? [ownerUserId] : [])])];
		const existingAgy =
			base.agy && typeof base.agy === "object" && !Array.isArray(base.agy)
				? (base.agy as Record<string, unknown>)
				: undefined;
		const agy =
			agyExecutableToPersist === undefined ? undefined : { ...(existingAgy ?? {}), executable: agyExecutableToPersist };
		const nextConfig: Record<string, unknown> = {
			...base,
			schemaVersion: 1,
			...(parsed.engine ? { engine: parsed.engine } : {}),
			...(agy ? { agy } : {}),
			credentials: {
				...existingCredentials,
				"slack-bot": { credentialFile: "secrets/slack-bot-token" },
				"slack-relay": { credentialFile: "secrets/slack-relay-token" },
			},
			...(mergedOwners.length > 0 ? { mentionAllowlist: mergedOwners } : {}),
		};
		// Validate the complete prospective configuration with the real gateway
		// parser before creating directories, credential files, or adapter config.
		assertValidGatewayConfig(nextConfig, configPath);

		const secretsDir = join(options.home, "secrets");
		await mkdir(options.home, { recursive: true, mode: 0o700 });
		await chmod(options.home, 0o700);
		await mkdir(secretsDir, { recursive: true, mode: 0o700 });
		await chmod(secretsDir, 0o700);

		const written: string[] = [];
		const botTokenPath = join(secretsDir, "slack-bot-token");
		const relayTokenPath = join(secretsDir, "slack-relay-token");
		await writePrivateFile(botTokenPath, `${botToken}\n`);
		await writePrivateFile(relayTokenPath, `${relayToken}\n`);
		written.push(botTokenPath, relayTokenPath);

		const { appTokenFile: _dropAppToken, ...preservedAdapter } = existingAdapter ?? {};
		await writePrivateFile(
			adapterPath,
			`${JSON.stringify(
				{
					...preservedAdapter,
					botTokenFile: "secrets/slack-bot-token",
					relay: {
						url: relayUrl,
						tokenFile: "secrets/slack-relay-token",
					},
				},
				null,
				"\t",
			)}\n`,
		);
		written.push(adapterPath);

		await writePrivateFile(configPath, `${JSON.stringify(nextConfig, null, "\t")}\n`);
		written.push(configPath);

		// Everything is on disk: tell the relay to erase its copy. If this fails, the
		// relay erases it when the pairing session expires.
		await fetcher(sessionUrl, {
			method: "DELETE",
			headers: { authorization: `Bearer ${created.pollSecret}` },
			signal: AbortSignal.timeout(ACK_TIMEOUT_MS),
		}).catch(() => undefined);

		log(`✓ Connected ${parsed.platform} (${workspaceId})`);
		if (ownerUserId) log(`  Allowlisted owner user: ${ownerUserId}`);
		for (const file of written) log(`  wrote ${file}`);
		return {
			platform: parsed.platform,
			relayUrl,
			workspaceId,
			...(ownerUserId ? { ownerUserId } : {}),
			written,
		};
	} catch (error) {
		const message = error instanceof Error ? error.message : String(error);
		throw new SetupError(redact(message, secrets));
	}
}
