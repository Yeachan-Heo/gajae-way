import { randomUUID } from "node:crypto";
import { chmod, mkdir, readFile, rename, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { type BrowserOpener, openBrowserUrl } from "./browser";
import { type FetchLike, redact, SETUP_ENGINES, type SetupEngine, SetupError } from "./setup";

export const CONNECT_PLATFORMS = ["slack", "discord"] as const;
export type ConnectPlatform = (typeof CONNECT_PLATFORMS)[number];

export const CONNECT_ENV = {
	relayUrl: "GAJAEWAY_RELAY_URL",
} as const;

export const CONNECT_USAGE =
	"usage: gajaeway connect <slack|discord> [--relay-url URL] [--engine gjc|agy] [--owner ID[,ID...]] [--no-browser] [--timeout-ms N]";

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

export function parseConnectArgs(args: readonly string[]): ParsedConnectArgs {
	const [platformRaw, ...rest] = args;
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
	let parsed: URL;
	try {
		parsed = new URL(trimmed);
	} catch {
		throw new SetupError(`invalid --relay-url: ${raw}`);
	}
	if (parsed.protocol !== "https:" && parsed.protocol !== "http:") {
		throw new SetupError(`--relay-url must use https:// or http://: ${raw}`);
	}
	return trimmed;
}

async function writePrivateFile(path: string, content: string): Promise<void> {
	const tmp = `${path}.tmp-${process.pid}-${randomUUID()}`;
	await writeFile(tmp, content, { mode: 0o600 });
	await chmod(tmp, 0o600);
	await rename(tmp, path);
}

async function readExistingJson(path: string): Promise<Record<string, unknown>> {
	try {
		const parsed = JSON.parse(await readFile(path, "utf8"));
		return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? (parsed as Record<string, unknown>) : {};
	} catch {
		return {};
	}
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
	const fetcher = options.fetch ?? ((input, init) => fetch(input, init));
	const openUrl = options.openUrl ?? openBrowserUrl;
	const sleep = options.sleep ?? ((ms) => new Promise((resolve) => setTimeout(resolve, ms)));
	const pollIntervalMs = options.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;
	const log = options.log ?? ((line: string) => console.log(line));

	const secrets: string[] = [];
	try {
		const createRes = await fetcher(`${relayUrl}/v1/connect/sessions`, {
			method: "POST",
			headers: { "content-type": "application/json" },
			body: JSON.stringify({ platform: parsed.platform }),
		});
		const created = (await createRes.json().catch(() => ({}))) as Record<string, unknown>;
		if (
			!createRes.ok ||
			typeof created.sessionId !== "string" ||
			typeof created.pollSecret !== "string" ||
			typeof created.authorizeUrl !== "string"
		) {
			const detail = typeof created.error === "string" ? created.error : `http_${createRes.status}`;
			throw new SetupError(`relay could not start ${parsed.platform} connect session (${detail})`);
		}
		secrets.push(created.pollSecret);

		log("");
		log(`Open this link to connect ${parsed.platform} (1-click OAuth):`);
		log(`  ${created.authorizeUrl}`);
		log("");
		if (!parsed.noBrowser) {
			const opened = await openUrl(created.authorizeUrl);
			if (opened) log("Opened in your browser. Waiting for authorization...");
		}

		const deadline = Date.now() + parsed.timeoutMs;
		let credentials: Record<string, unknown> | undefined;
		while (Date.now() < deadline) {
			const pollRes = await fetcher(`${relayUrl}/v1/connect/sessions/${encodeURIComponent(created.sessionId)}`, {
				headers: { authorization: `Bearer ${created.pollSecret}` },
			});
			const polled = (await pollRes.json().catch(() => ({}))) as Record<string, unknown>;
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
			await sleep(pollIntervalMs);
		}
		if (!credentials) {
			throw new SetupError(`timed out waiting for ${parsed.platform} OAuth authorization`);
		}

		const relayToken = typeof credentials.relayToken === "string" ? credentials.relayToken : undefined;
		if (!relayToken) throw new SetupError("relay did not return a relay token");
		secrets.push(relayToken);

		const secretsDir = join(options.home, "secrets");
		await mkdir(options.home, { recursive: true, mode: 0o700 });
		await chmod(options.home, 0o700);
		await mkdir(secretsDir, { recursive: true, mode: 0o700 });
		await chmod(secretsDir, 0o700);

		const written: string[] = [];
		const ownerUserId = typeof credentials.ownerUserId === "string" ? credentials.ownerUserId : undefined;
		const configPath = join(options.home, "config.json");
		const existingConfig = await readExistingJson(configPath);
		const existingCredentials =
			existingConfig.credentials && typeof existingConfig.credentials === "object"
				? { ...(existingConfig.credentials as Record<string, unknown>) }
				: {};
		const existingAllowlist = Array.isArray(existingConfig.mentionAllowlist)
			? existingConfig.mentionAllowlist.filter((id): id is string => typeof id === "string")
			: [];
		const mergedOwners = [...new Set([...existingAllowlist, ...parsed.owners, ...(ownerUserId ? [ownerUserId] : [])])];

		let workspaceId: string;
		if (parsed.platform === "slack") {
			const botToken = typeof credentials.botToken === "string" ? credentials.botToken : undefined;
			workspaceId = typeof credentials.workspaceId === "string" ? credentials.workspaceId : "";
			if (!botToken || !workspaceId) {
				throw new SetupError("relay returned incomplete Slack credentials");
			}
			secrets.push(botToken);
			const botTokenPath = join(secretsDir, "slack-bot-token");
			const relayTokenPath = join(secretsDir, "slack-relay-token");
			await writePrivateFile(botTokenPath, `${botToken}\n`);
			await writePrivateFile(relayTokenPath, `${relayToken}\n`);
			written.push(botTokenPath, relayTokenPath);

			const adapterPath = join(options.home, "adapter-slack.json");
			const existingAdapter = await readExistingJson(adapterPath);
			const { appTokenFile: _dropAppToken, ...preservedAdapter } = existingAdapter;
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
			existingCredentials["slack-bot"] = { credentialFile: "secrets/slack-bot-token" };
			existingCredentials["slack-relay"] = { credentialFile: "secrets/slack-relay-token" };
		} else {
			workspaceId = typeof credentials.guildId === "string" ? credentials.guildId : "";
			if (!workspaceId) throw new SetupError("relay returned incomplete Discord credentials");
			const relayTokenPath = join(secretsDir, "discord-relay-token");
			await writePrivateFile(relayTokenPath, `${relayToken}\n`);
			written.push(relayTokenPath);

			const relayMetaPath = join(options.home, "adapter-discord-relay.json");
			await writePrivateFile(
				relayMetaPath,
				`${JSON.stringify(
					{
						guildId: workspaceId,
						relay: {
							url: relayUrl,
							tokenFile: "secrets/discord-relay-token",
						},
					},
					null,
					"\t",
				)}\n`,
			);
			written.push(relayMetaPath);
			existingCredentials["discord-relay"] = { credentialFile: "secrets/discord-relay-token" };
		}

		const nextConfig: Record<string, unknown> = {
			...existingConfig,
			schemaVersion: 1,
			...(parsed.engine ? { engine: parsed.engine } : {}),
			credentials: existingCredentials,
			...(mergedOwners.length > 0 ? { mentionAllowlist: mergedOwners } : {}),
		};
		await writePrivateFile(configPath, `${JSON.stringify(nextConfig, null, "\t")}\n`);
		written.push(configPath);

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
