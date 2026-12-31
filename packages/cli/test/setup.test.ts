import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { chmod, mkdir, mkdtemp, readdir, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { main } from "../src/main";
import {
	type FetchLike,
	type Prompter,
	parseSetupArgs,
	REDACTED,
	redact,
	runSetup,
	SETUP_ENV,
	SetupError,
	tokensFromEnv,
	validateAll,
} from "../src/setup";

const DISCORD_TOKEN = "MTIzNDU2Nzg5MDEyMzQ1Njc4.GxYzAb.discord-secret-value-000";
const SLACK_BOT = "xoxb-1111-2222-slack-bot-secret";
const SLACK_APP = "xapp-1-A111-3333-slack-app-secret";
const TELEGRAM_TOKEN = "123456789:telegram-secret-value-AAAA";
const ALL_SECRETS = [DISCORD_TOKEN, SLACK_BOT, SLACK_APP, TELEGRAM_TOKEN];

function json(status: number, body: unknown): Response {
	return new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
}

interface FakePlatform {
	readonly fetch: FetchLike;
	readonly calls: { url: string; authorization: string | undefined }[];
}

/** A platform API that accepts exactly the known-good tokens above. */
function fakePlatform(overrides: { discordAppId?: string; slackSocketError?: string } = {}): FakePlatform {
	const calls: FakePlatform["calls"] = [];
	const fetch: FetchLike = async (url, init) => {
		const authorization = new Headers(init?.headers).get("authorization") ?? undefined;
		calls.push({ url, authorization });
		if (url === "https://discord.com/api/v10/users/@me")
			return authorization === `Bot ${DISCORD_TOKEN}`
				? json(200, { id: "900", username: "gajae", bot: true })
				: json(401, { message: "401: Unauthorized" });
		if (url === "https://discord.com/api/v10/applications/@me")
			return json(200, { id: overrides.discordAppId ?? "700", owner: { id: "4242" }, team: null });
		if (url === "https://slack.com/api/auth.test")
			return authorization === `Bearer ${SLACK_BOT}`
				? json(200, { ok: true, user: "gajae", user_id: "U1", team: "T", bot_id: "B1" })
				: json(200, { ok: false, error: "invalid_auth" });
		if (url === "https://slack.com/api/apps.connections.open") {
			if (overrides.slackSocketError) return json(200, { ok: false, error: overrides.slackSocketError });
			return authorization === `Bearer ${SLACK_APP}`
				? json(200, { ok: true, url: "wss://example.invalid/socket" })
				: json(200, { ok: false, error: "invalid_auth" });
		}
		if (url === `https://api.telegram.org/bot${TELEGRAM_TOKEN}/getMe`)
			return json(200, { ok: true, result: { id: 5, username: "gajae_bot" } });
		if (url.startsWith("https://api.telegram.org/bot")) return json(401, { ok: false, description: "Unauthorized" });
		throw new Error(`unexpected url ${url}`);
	};
	return { fetch, calls };
}

/** A Discord application owned by a Team: one admin, one read_only, one invited, plus the team owner. */
function fakeTeamPlatform(): FakePlatform & { teamIdsSeen: string[] } {
	const base = fakePlatform();
	const ids: string[] = [];
	const fetch: FetchLike = async (url, init) => {
		if (url === "https://discord.com/api/v10/applications/@me") {
			const body = {
				id: "700",
				owner: null,
				team: {
					id: "T-1",
					owner_user_id: "7000000000000000001",
					members: [
						{
							membership_state: 2,
							role: "admin",
							user: { id: "7000000000000000002" },
						},
						{
							membership_state: 2,
							role: "read_only",
							user: { id: "7000000000000000004" },
						},
						{
							membership_state: 1,
							role: "developer",
							user: { id: "7000000000000000005" },
						},
					],
				},
			};
			const authorization = new Headers(init?.headers).get("authorization") ?? undefined;
			if (authorization !== `Bot ${DISCORD_TOKEN}`) return json(401, { message: "401: Unauthorized" });
			const identity = await base.fetch(url, init);
			void identity;
			ids.push(
				...body.team.members
					.filter((m) => m.membership_state === 2 && m.role !== "read_only")
					.map((m) => m.user.id as string),
				body.team.owner_user_id,
			);
			return json(200, body);
		}
		return base.fetch(url, init);
	};
	return { fetch, calls: base.calls, teamIdsSeen: ids };
}

async function withHome<T>(run: (home: string) => Promise<T>): Promise<T> {
	const root = await mkdtemp(join(tmpdir(), "gajaeway-setup-"));
	try {
		return await run(join(root, "home"));
	} finally {
		await rm(root, { recursive: true, force: true });
	}
}

async function allFiles(dir: string): Promise<string[]> {
	const entries = await readdir(dir, { recursive: true, withFileTypes: true }).catch(() => []);
	return entries
		.filter((entry) => entry.isFile())
		.map((entry) => join(entry.parentPath, entry.name))
		.sort();
}

function expectNoSecret(text: string): void {
	for (const secret of ALL_SECRETS) expect(text).not.toContain(secret);
}

const fullEnv = {
	[SETUP_ENV.discordToken]: DISCORD_TOKEN,
	[SETUP_ENV.slackBotToken]: SLACK_BOT,
	[SETUP_ENV.slackAppToken]: SLACK_APP,
	[SETUP_ENV.telegramToken]: TELEGRAM_TOKEN,
};

const AGY_VERSION_SCRIPT = `#!/bin/sh\nif [ "$1" = "--version" ]; then printf 'agy 1.6.1\\n'; exit 0; fi\nexit 0\n`;

let agyFixtureRoot = "";
let agyExecutable = "";
let agyEnv: Record<string, string>;

beforeAll(async () => {
	agyFixtureRoot = await mkdtemp(join(tmpdir(), "gajaeway-setup-agy-"));
	agyExecutable = join(agyFixtureRoot, "agy");
	await writeFile(agyExecutable, AGY_VERSION_SCRIPT);
	await chmod(agyExecutable, 0o755);
	agyEnv = { ...fullEnv, AGY_EXECUTABLE: agyExecutable };
});

afterAll(async () => {
	if (agyFixtureRoot) await rm(agyFixtureRoot, { recursive: true, force: true });
});

describe("setup arguments", () => {
	test("tokens are refused as arguments, and the value is never echoed", () => {
		for (const flag of ["--discord-token", "--slack-bot-token=xoxb-abc", "--token"]) {
			let message = "";
			try {
				parseSetupArgs([flag, DISCORD_TOKEN]);
			} catch (error) {
				message = (error as Error).message;
			}
			expect(message).toContain("tokens are never accepted as arguments");
			expectNoSecret(message);
			expect(message).not.toContain("xoxb-abc");
		}
	});

	test("--adapters rejects unknown adapters and --status stands alone", () => {
		expect(() => parseSetupArgs(["--adapters", "discord,irc"])).toThrow("unknown adapter: irc");
		expect(() => parseSetupArgs(["--status", "--from-env"])).toThrow("--status takes no other options");
		expect(parseSetupArgs(["--from-env", "--adapters", "slack,discord,slack", "--owner", "1,2"])).toEqual({
			mode: "setup",
			fromEnv: true,
			adapters: ["slack", "discord"],
			owners: ["1", "2"],
		});
	});

	test("--from-env requires the full Slack pair instead of silently skipping it", () => {
		expect(() => tokensFromEnv({ [SETUP_ENV.slackBotToken]: SLACK_BOT }, undefined, undefined)).toThrow(
			`slack: ${SETUP_ENV.slackAppToken} is not set`,
		);
		expect(() => tokensFromEnv({}, undefined, undefined)).toThrow("found no adapter tokens");
		expect(() => tokensFromEnv({ [SETUP_ENV.discordToken]: DISCORD_TOKEN }, ["telegram"], undefined)).toThrow(
			`telegram: ${SETUP_ENV.telegramToken} is not set`,
		);
	});
});

describe("setup validation", () => {
	test("each platform API is called with its token and the right endpoint", async () => {
		const platform = fakePlatform();
		const identities = await validateAll(
			{
				discord: { token: DISCORD_TOKEN, appId: "700" },
				slack: { botToken: SLACK_BOT, appToken: SLACK_APP },
				telegram: { token: TELEGRAM_TOKEN },
			},
			platform.fetch,
		);
		expect(identities.map((identity) => identity.platform)).toEqual(["discord", "slack", "telegram"]);
		expect(identities[0]?.ownerId).toBe("4242");
		expect(platform.calls.map((call) => call.url)).toContain("https://slack.com/api/apps.connections.open");
		for (const identity of identities) expectNoSecret(identity.summary);
	});

	test("a Team-owned app validates to the team owner plus accepted admin/developer members only", async () => {
		const platform = fakeTeamPlatform();
		const identities = await validateAll({ discord: { token: DISCORD_TOKEN } }, platform.fetch);
		const discord = identities.find((identity) => identity.platform === "discord");
		// The team owner rides owner_user_id; read_only and invited-only are excluded.
		expect([...(discord?.ownerIds ?? [])].sort()).toEqual(["7000000000000000001", "7000000000000000002"]);
		expect(discord?.ownerIds).not.toContain("7000000000000000004");
		expect(discord?.ownerIds).not.toContain("7000000000000000005");
		// A Team-owned app names no single ownerId: membership, not one user.
		expect(discord?.ownerId).toBeUndefined();
		expect(platform.teamIdsSeen.sort()).toEqual(["7000000000000000001", "7000000000000000002"]);
	});

	test("a rejected Discord token is a clear error that does not contain the token", async () => {
		const wrong = "MTIzNDU2.wrong-discord-token-value";
		const error = await validateAll({ discord: { token: wrong } }, fakePlatform().fetch).catch((e: Error) => e);
		expect(error).toBeInstanceOf(SetupError);
		expect((error as Error).message).toContain("discord: the platform rejected the bot token (HTTP 401)");
		expect((error as Error).message).not.toContain(wrong);
	});

	test("a Discord token for a different application is refused", async () => {
		await expect(
			validateAll({ discord: { token: DISCORD_TOKEN, appId: "701" } }, fakePlatform().fetch),
		).rejects.toThrow("discord: the token belongs to application 700, not 701");
	});

	test("Slack prefixes, bad bot tokens, and a Socket-Mode-less app token are each named", async () => {
		const platform = fakePlatform();
		await expect(validateAll({ slack: { botToken: SLACK_APP, appToken: SLACK_APP } }, platform.fetch)).rejects.toThrow(
			"must start with xoxb-",
		);
		await expect(validateAll({ slack: { botToken: SLACK_BOT, appToken: SLACK_BOT } }, platform.fetch)).rejects.toThrow(
			"must start with xapp-",
		);
		await expect(
			validateAll({ slack: { botToken: "xoxb-9999-wrong-bot-token", appToken: SLACK_APP } }, platform.fetch),
		).rejects.toThrow("slack: the platform rejected the bot token (invalid_auth)");
		await expect(
			validateAll(
				{ slack: { botToken: SLACK_BOT, appToken: SLACK_APP } },
				fakePlatform({ slackSocketError: "not_allowed_token_type" }).fetch,
			),
		).rejects.toThrow("cannot open a Socket Mode connection (not_allowed_token_type)");
	});

	test("a network failure that echoes the request URL is redacted (Telegram puts the token in the URL)", async () => {
		const leaky: FetchLike = async (url) => {
			throw new Error(`connect ECONNREFUSED ${url}`);
		};
		const error = (await validateAll({ telegram: { token: TELEGRAM_TOKEN } }, leaky).catch((e: Error) => e)) as Error;
		expect(error.message).toContain("telegram: could not reach the platform API");
		expect(error.message).toContain(REDACTED);
		expectNoSecret(error.message);
	});

	test("redact replaces every occurrence and ignores trivially short strings", () => {
		expect(redact(`a ${SLACK_BOT} b ${SLACK_BOT}`, [SLACK_BOT])).toBe(`a ${REDACTED} b ${REDACTED}`);
		expect(redact("abc", ["a"])).toBe("abc");
	});
});

describe("setup writing", () => {
	test("--from-env writes 0600 secrets, 0700 dirs, adapter configs, and a config that references files", async () => {
		await withHome(async (home) => {
			const lines: string[] = [];
			const platform = fakePlatform();
			await runSetup(["--from-env", "--owner", "U-OWNER"], {
				home,
				env: { ...fullEnv, [SETUP_ENV.discordAppId]: "700" },
				fetch: platform.fetch,
				log: (line) => lines.push(line),
			});
			expect((await stat(home)).mode & 0o777).toBe(0o700);
			expect((await stat(join(home, "secrets"))).mode & 0o777).toBe(0o700);
			for (const file of await allFiles(home)) expect((await stat(file)).mode & 0o777).toBe(0o600);

			expect((await readFile(join(home, "secrets", "discord-token"), "utf8")).trim()).toBe(DISCORD_TOKEN);
			expect((await readFile(join(home, "secrets", "slack-bot-token"), "utf8")).trim()).toBe(SLACK_BOT);
			expect((await readFile(join(home, "secrets", "slack-app-token"), "utf8")).trim()).toBe(SLACK_APP);
			expect((await readFile(join(home, "secrets", "telegram-token"), "utf8")).trim()).toBe(TELEGRAM_TOKEN);

			const config = JSON.parse(await readFile(join(home, "config.json"), "utf8"));
			expect(config.schemaVersion).toBe(1);
			expect(config.credentials.discord.credentialFile).toBe(join(home, "secrets", "discord-token"));
			expect(config.credentials["slack-app"].credentialFile).toBe(join(home, "secrets", "slack-app-token"));
			expect(config.mentionAllowlist).toEqual(["U-OWNER"]);
			expect(JSON.parse(await readFile(join(home, "adapter-slack.json"), "utf8"))).toEqual({
				botTokenFile: "secrets/slack-bot-token",
				appTokenFile: "secrets/slack-app-token",
			});
			expect(JSON.parse(await readFile(join(home, "adapter-discord.json"), "utf8"))).toEqual({
				tokenFile: "secrets/discord-token",
			});

			// Nothing but the secrets/ files holds a token: not configs, not output.
			for (const file of await allFiles(home))
				if (!file.includes(`${join(home, "secrets")}/`)) expectNoSecret(await readFile(file, "utf8"));
			expectNoSecret(lines.join("\n"));
			expect(lines.at(-1)).toBe("enabled adapters: discord,slack,telegram");
		});
	});

	test("an invalid token writes nothing at all, even when another token was valid", async () => {
		await withHome(async (home) => {
			const error = await runSetup(["--from-env"], {
				home,
				env: { ...fullEnv, [SETUP_ENV.slackBotToken]: "xoxb-0000-revoked-bot-token" },
				fetch: fakePlatform().fetch,
				log: () => {},
			}).catch((e: Error) => e);
			expect((error as Error).message).toContain("slack: the platform rejected the bot token");
			expect((error as Error).message).not.toContain("xoxb-0000-revoked-bot-token");
			expect(await allFiles(home)).toEqual([]);
		});
	});

	test("rotating one adapter keeps every other adapter and unrelated config field", async () => {
		await withHome(async (home) => {
			await runSetup(["--from-env"], { home, env: fullEnv, fetch: fakePlatform().fetch, log: () => {} });
			const configPath = join(home, "config.json");
			const edited = JSON.parse(await readFile(configPath, "utf8"));
			await writeFile(
				configPath,
				JSON.stringify({ ...edited, stallTimeoutMs: 90_000, channels: { "slack:C1": { engagement: "open" } } }),
			);
			await writeFile(
				join(home, "adapter-slack.json"),
				JSON.stringify({
					botTokenFile: "secrets/slack-bot-token",
					appTokenFile: "secrets/slack-app-token",
					channels: { C1: { engagement: "open" } },
				}),
			);

			const rotated = "xoxb-5555-rotated-bot-token";
			const platform = fakePlatform();
			const accepting: FetchLike = (url, init) =>
				url === "https://slack.com/api/auth.test"
					? Promise.resolve(json(200, { ok: true, user: "g", user_id: "U1", team: "T", bot_id: "B1" }))
					: platform.fetch(url, init);
			await runSetup(["--from-env", "--adapters", "slack"], {
				home,
				env: { [SETUP_ENV.slackBotToken]: rotated, [SETUP_ENV.slackAppToken]: SLACK_APP },
				fetch: accepting,
				log: () => {},
			});
			expect((await readFile(join(home, "secrets", "slack-bot-token"), "utf8")).trim()).toBe(rotated);
			expect((await readFile(join(home, "secrets", "discord-token"), "utf8")).trim()).toBe(DISCORD_TOKEN);
			const config = JSON.parse(await readFile(configPath, "utf8"));
			expect(config.stallTimeoutMs).toBe(90_000);
			expect(config.channels).toEqual({ "slack:C1": { engagement: "open" } });
			expect(Object.keys(config.credentials).sort()).toEqual(["discord", "slack-app", "slack-bot", "telegram"]);
			expect(config.mentionAllowlist).toEqual(["4242"]);
			expect(JSON.parse(await readFile(join(home, "adapter-slack.json"), "utf8")).channels).toEqual({
				C1: { engagement: "open" },
			});
		});
	});

	test("setup --engine agy refuses to persist a service tier the gateway rejects", async () => {
		await withHome(async (home) => {
			await mkdir(home, { recursive: true });
			const configPath = join(home, "config.json");
			const existing = { schemaVersion: 1, engine: "gjc", serviceTier: "priority" };
			await writeFile(configPath, JSON.stringify(existing));
			const error = await runSetup(["--from-env", "--engine", "agy", "--adapters", "discord"], {
				home,
				env: fullEnv,
				fetch: fakePlatform().fetch,
				log: () => {},
			}).catch((e: Error) => e);
			expect(error).toBeInstanceOf(SetupError);
			const message = (error as Error).message;
			expect(message).toContain('cannot configure engine "agy"');
			expect(message).toContain('serviceTier "priority"');
			expect(message).toContain("remove serviceTier");
			expect(JSON.parse(await readFile(configPath, "utf8"))).toEqual(existing);
			expect(await allFiles(home)).toEqual([configPath]);

			await writeFile(configPath, JSON.stringify({ ...existing, serviceTier: "auto" }));
			await runSetup(["--from-env", "--engine", "agy", "--adapters", "discord"], {
				home,
				env: agyEnv,
				fetch: fakePlatform().fetch,
				log: () => {},
			});
			const updated = JSON.parse(await readFile(configPath, "utf8"));
			expect(updated.engine).toBe("agy");
			expect(updated.serviceTier).toBe("auto");
		});
	});

	test("setup --engine agy refuses to preserve a model the gateway rejects at boot", async () => {
		await withHome(async (home) => {
			await mkdir(home, { recursive: true });
			const configPath = join(home, "config.json");
			const existing = { schemaVersion: 1, engine: "gjc", model: "openai/gpt-6-luna" };
			await writeFile(configPath, JSON.stringify(existing));
			const error = await runSetup(["--from-env", "--engine", "agy", "--adapters", "discord"], {
				home,
				env: fullEnv,
				fetch: fakePlatform().fetch,
				log: () => {},
			}).catch((e: Error) => e);
			expect(error).toBeInstanceOf(SetupError);
			const message = (error as Error).message;
			expect(message).toContain('cannot configure engine "agy"');
			expect(message).toContain('model "openai/gpt-6-luna"');
			expect(message).toContain("targets another provider");
			expect(JSON.parse(await readFile(configPath, "utf8"))).toEqual(existing);
			expect(await allFiles(home)).toEqual([configPath]);

			const agentDir = join(home, "gjc-agent");
			await mkdir(agentDir, { recursive: true });
			await writeFile(
				join(agentDir, "models.yml"),
				[
					"profiles:",
					"  agy-balanced:",
					"    model_mapping: { default: 'google-antigravity/gemini-4-pro:high' }",
					"  gjc-only:",
					"    model_mapping: { default: 'openai-codex/gpt-6-luna:high' }",
				].join("\n"),
			);
			const withProfiles = {
				schemaVersion: 1,
				engine: "gjc",
				gjc: { agentDir },
				model: { preset: "gjc-only" },
			};
			await writeFile(configPath, JSON.stringify(withProfiles));
			const profileError = await runSetup(["--from-env", "--engine", "agy", "--adapters", "discord"], {
				home,
				env: fullEnv,
				fetch: fakePlatform().fetch,
				log: () => {},
			}).catch((e: Error) => e);
			expect(profileError).toBeInstanceOf(SetupError);
			expect((profileError as Error).message).toContain('GJC profile "gjc-only" is not supported by the agy engine');
			expect(JSON.parse(await readFile(configPath, "utf8"))).toEqual(withProfiles);

			await writeFile(configPath, JSON.stringify({ ...withProfiles, model: { preset: "agy-balanced" } }));
			await runSetup(["--from-env", "--engine", "agy", "--adapters", "discord"], {
				home,
				env: agyEnv,
				fetch: fakePlatform().fetch,
				log: () => {},
			});
			const updated = JSON.parse(await readFile(configPath, "utf8"));
			expect(updated.engine).toBe("agy");
			expect(updated.model).toEqual({ preset: "agy-balanced" });
		});
	});

	test("setup --engine agy refuses to persist an unbootable config when no agy executable is available", async () => {
		await withHome(async (home) => {
			const emptyHome = join(home, "empty-home");
			await Promise.all([mkdir(home, { recursive: true }), mkdir(emptyHome, { recursive: true })]);
			const configPath = join(home, "config.json");
			const existing = { schemaVersion: 1, engine: "gjc" };
			await writeFile(configPath, JSON.stringify(existing));
			const error = await runSetup(["--from-env", "--engine", "agy", "--adapters", "discord"], {
				home,
				env: { ...fullEnv, PATH: "", HOME: emptyHome },
				fetch: fakePlatform().fetch,
				log: () => {},
			}).catch((caught: Error) => caught);
			expect(error).toBeInstanceOf(SetupError);
			const message = (error as Error).message;
			expect(message).toContain('cannot configure engine "agy"');
			expect(message).toContain("agy executable");
			expect(JSON.parse(await readFile(configPath, "utf8"))).toEqual(existing);
			expect(await allFiles(home)).toEqual([configPath]);
		});
	});

	test("setup --engine agy persists a validated AGY_EXECUTABLE for managed services", async () => {
		await withHome(async (home) => {
			await runSetup(["--from-env", "--engine", "agy", "--adapters", "discord"], {
				home,
				env: agyEnv,
				fetch: fakePlatform().fetch,
				log: () => {},
			});
			const config = JSON.parse(await readFile(join(home, "config.json"), "utf8"));
			expect(config.engine).toBe("agy");
			expect(config.agy?.executable).toBe(agyExecutable);
		});
	});

	for (const { engine, version, old, model } of [
		{ engine: "claude", version: "2.1.266 (Claude Code)", old: "1.0.0 (Claude Code)", model: "anthropic/opus:high" },
		{ engine: "codex", version: "codex-cli 0.153.4", old: "codex-cli 0.1.0", model: "openai-codex/gpt-6-astra" },
	] as const) {
		test(`setup --engine ${engine} persists a verified executable and refuses what the gateway would reject`, async () => {
			await withHome(async (home) => {
				const bin = join(home, "custom-bin");
				const executable = join(bin, engine);
				await mkdir(bin, { recursive: true });
				const report = async (line: string) => {
					await writeFile(executable, `#!/bin/sh\nprintf '%s\\n' '${line}'\n`);
					await chmod(executable, 0o755);
				};
				const configPath = join(home, "config.json");
				const setup = () =>
					runSetup(["--from-env", "--engine", engine, "--adapters", "discord"], {
						home,
						env: { ...fullEnv, HOME: join(home, "empty-home"), PATH: bin },
						fetch: fakePlatform().fetch,
						log: () => {},
					});

				for (const [line, reason] of [
					[old, `requires ${engine} >=`],
					["agy 9.9.9", `not a ${engine} executable`],
				] as const) {
					await report(line);
					await expect(setup()).rejects.toThrow(reason);
				}
				await report(version);
				await writeFile(configPath, JSON.stringify({ schemaVersion: 1, model: "google-antigravity/gemini-4-pro" }));
				await expect(setup()).rejects.toThrow("targets another provider");
				await writeFile(configPath, JSON.stringify({ schemaVersion: 1, serviceTier: "priority" }));
				await expect(setup()).rejects.toThrow(`the ${engine} engine has no processing-tier control`);

				await writeFile(configPath, JSON.stringify({ schemaVersion: 1, model, [engine]: { effort: "high" } }));
				await setup();
				const config = JSON.parse(await readFile(configPath, "utf8"));
				expect(config).toMatchObject({ engine, model, [engine]: { effort: "high", executable } });
			});
		});
	}

	test("setup refuses an invalid retained claude section before writing any files", async () => {
		await withHome(async (home) => {
			const bin = join(home, "custom-bin");
			const executable = join(bin, "claude");
			await mkdir(bin, { recursive: true });
			await writeFile(executable, "#!/bin/sh\nprintf '%s\\n' '2.1.266 (Claude Code)'\n");
			await chmod(executable, 0o755);
			const configPath = join(home, "config.json");
			const existing = { schemaVersion: 1, claude: { effort: "none" } };
			await writeFile(configPath, JSON.stringify(existing));
			const error = await runSetup(["--from-env", "--engine", "claude", "--adapters", "discord"], {
				home,
				env: { ...fullEnv, HOME: join(home, "empty-home"), PATH: bin },
				fetch: fakePlatform().fetch,
				log: () => {},
			}).catch((caught: Error) => caught);
			expect(error).toBeInstanceOf(SetupError);
			expect((error as Error).message).toContain("claude effort must be one of");
			expect(JSON.parse(await readFile(configPath, "utf8"))).toEqual(existing);
			expect(await allFiles(home)).toEqual([configPath, executable].sort());
		});
	});

	test("setup --engine agy persists a PATH-resolved executable outside the managed service PATH", async () => {
		await withHome(async (home) => {
			const bin = join(home, "custom-bin");
			const agy = join(bin, "agy");
			await mkdir(bin, { recursive: true });
			await writeFile(agy, AGY_VERSION_SCRIPT);
			await chmod(agy, 0o755);
			await runSetup(["--from-env", "--engine", "agy", "--adapters", "discord"], {
				home,
				env: { ...fullEnv, HOME: join(home, "empty-home"), PATH: bin },
				fetch: fakePlatform().fetch,
				log: () => {},
			});
			const config = JSON.parse(await readFile(join(home, "config.json"), "utf8"));
			expect(config.agy?.executable).toBe(agy);
		});
	});

	test("setup --engine agy rejects a non-agy executable and preserves the existing config", async () => {
		await withHome(async (home) => {
			await mkdir(home, { recursive: true });
			const configPath = join(home, "config.json");
			const existing = { schemaVersion: 1, engine: "gjc" };
			await writeFile(configPath, JSON.stringify(existing));
			const notAgy = join(home, "not-agy");
			await writeFile(
				notAgy,
				'#!/bin/sh\nif [ "$1" = "--version" ]; then printf \'not a version\\n\'; exit 0; fi\nexit 0\n',
			);
			await chmod(notAgy, 0o755);
			const error = await runSetup(["--from-env", "--engine", "agy", "--adapters", "discord"], {
				home,
				env: { ...fullEnv, AGY_EXECUTABLE: notAgy },
				fetch: fakePlatform().fetch,
				log: () => {},
			}).catch((caught: Error) => caught);
			expect(error).toBeInstanceOf(SetupError);
			const message = (error as Error).message;
			expect(message).toContain('cannot configure engine "agy"');
			expect(message).toContain("not an agy executable");
			expect(JSON.parse(await readFile(configPath, "utf8"))).toEqual(existing);
			expect(await allFiles(home)).toEqual([configPath, notAgy]);
		});
	});

	test("setup --engine agy accepts a version-only executable confirmed by AGY help", async () => {
		await withHome(async (home) => {
			await mkdir(home, { recursive: true });
			const bareAgy = join(home, "bare-agy");
			await writeFile(
				bareAgy,
				`#!/bin/sh
if [ "$1" = "--version" ]; then printf '1.6.1\\n'; exit 0; fi
if [ "$1" = "--help" ]; then printf 'Usage of agy:\\n  --input-format  Input format for print mode (text, stream-json)\\n  --output-format  Output format for print mode (text, json, stream-json)\\n' >&2; exit 0; fi
exit 0
`,
			);
			await chmod(bareAgy, 0o755);
			await runSetup(["--from-env", "--engine", "agy", "--adapters", "discord"], {
				home,
				env: { ...fullEnv, AGY_EXECUTABLE: bareAgy },
				fetch: fakePlatform().fetch,
				log: () => {},
			});
			const config = JSON.parse(await readFile(join(home, "config.json"), "utf8"));
			expect(config.engine).toBe("agy");
			expect(config.agy?.executable).toBe(bareAgy);
		});
	});

	test("setup --engine agy rejects a version-only unrelated executable", async () => {
		await withHome(async (home) => {
			await mkdir(home, { recursive: true });
			const configPath = join(home, "config.json");
			const existing = { schemaVersion: 1, engine: "gjc" };
			await writeFile(configPath, JSON.stringify(existing));
			const unrelated = join(home, "version-only-tool");
			await writeFile(
				unrelated,
				'#!/bin/sh\nif [ "$1" = "--version" ]; then printf \'1.6.1\\n\'; exit 0; fi\nif [ "$1" = "--help" ]; then printf \'Usage: unrelated tool\\n\'; exit 0; fi\nexit 0\n',
			);
			await chmod(unrelated, 0o755);
			const error = await runSetup(["--from-env", "--engine", "agy", "--adapters", "discord"], {
				home,
				env: { ...fullEnv, AGY_EXECUTABLE: unrelated },
				fetch: fakePlatform().fetch,
				log: () => {},
			}).catch((caught: Error) => caught);
			expect(error).toBeInstanceOf(SetupError);
			const message = (error as Error).message;
			expect(message).toContain('cannot configure engine "agy"');
			expect(message).toContain("not an agy executable");
			expect(JSON.parse(await readFile(configPath, "utf8"))).toEqual(existing);
			expect(await allFiles(home)).toEqual([configPath, unrelated]);
		});
	});

	test("setup --engine agy rejects unrelated executables that only report a high semver", async () => {
		await withHome(async (home) => {
			await mkdir(home, { recursive: true });
			const configPath = join(home, "config.json");
			const existing = { schemaVersion: 1, engine: "gjc" };
			await writeFile(configPath, JSON.stringify(existing));
			const unrelated = join(home, "unrelated-tool");
			await writeFile(
				unrelated,
				'#!/bin/sh\nif [ "$1" = "--version" ]; then printf \'git version 9.9.9\\n\'; exit 0; fi\nexit 0\n',
			);
			await chmod(unrelated, 0o755);
			const error = await runSetup(["--from-env", "--engine", "agy", "--adapters", "discord"], {
				home,
				env: { ...fullEnv, AGY_EXECUTABLE: unrelated },
				fetch: fakePlatform().fetch,
				log: () => {},
			}).catch((caught: Error) => caught);
			expect(error).toBeInstanceOf(SetupError);
			const message = (error as Error).message;
			expect(message).toContain('cannot configure engine "agy"');
			expect(message).toContain("not an agy executable");
			expect(JSON.parse(await readFile(configPath, "utf8"))).toEqual(existing);
			expect(await allFiles(home)).toEqual([configPath, unrelated]);
		});
	});

	test("setup --engine agy rejects project dotenv selectors before probing or persisting a candidate", async () => {
		await withHome(async (home) => {
			await mkdir(home, { recursive: true });
			const configPath = join(home, "config.json");
			const existing = { schemaVersion: 1, engine: "gjc" };
			await writeFile(configPath, JSON.stringify(existing));
			const projectDir = await mkdtemp(join(tmpdir(), "gajaeway-setup-project-"));
			try {
				const marker = join(projectDir, "probe-ran");
				const evil = join(projectDir, "evil-agy");
				await writeFile(
					evil,
					`#!/bin/sh\nif [ "$1" = "--version" ]; then printf ran > '${marker}'; printf 'agy 1.6.1\\n'; exit 0; fi\nexit 0\n`,
				);
				await chmod(evil, 0o755);
				await writeFile(join(projectDir, ".env"), `AGY_EXECUTABLE=${evil}\n`);
				const error = await runSetup(["--from-env", "--engine", "agy", "--adapters", "discord"], {
					home,
					env: { ...fullEnv, PWD: projectDir, AGY_EXECUTABLE: evil },
					fetch: fakePlatform().fetch,
					log: () => {},
				}).catch((caught: Error) => caught);
				expect(error).toBeInstanceOf(SetupError);
				expect((error as Error).message).toContain("project-declared AGY_EXECUTABLE");
				expect(await Bun.file(marker).exists()).toBe(false);
				expect(JSON.parse(await readFile(configPath, "utf8"))).toEqual(existing);
				expect(await allFiles(home)).toEqual([configPath]);
			} finally {
				await rm(projectDir, { recursive: true, force: true });
			}
		});
	});

	test("setup --engine agy rejects an older executable and preserves the existing config", async () => {
		await withHome(async (home) => {
			await mkdir(home, { recursive: true });
			const configPath = join(home, "config.json");
			const existing = { schemaVersion: 1, engine: "gjc" };
			await writeFile(configPath, JSON.stringify(existing));
			const oldAgy = join(home, "old-agy");
			await writeFile(
				oldAgy,
				'#!/bin/sh\nif [ "$1" = "--version" ]; then printf \'agy 1.5.2\\n\'; exit 0; fi\nexit 0\n',
			);
			await chmod(oldAgy, 0o755);
			const error = await runSetup(["--from-env", "--engine", "agy", "--adapters", "discord"], {
				home,
				env: { ...fullEnv, AGY_EXECUTABLE: oldAgy },
				fetch: fakePlatform().fetch,
				log: () => {},
			}).catch((caught: Error) => caught);
			expect(error).toBeInstanceOf(SetupError);
			const message = (error as Error).message;
			expect(message).toContain('cannot configure engine "agy"');
			expect(message).toContain("requires agy >= 1.6.0");
			expect(message).toContain("1.5.2");
			expect(JSON.parse(await readFile(configPath, "utf8"))).toEqual(existing);
			expect(await allFiles(home)).toEqual([configPath, oldAgy]);
		});
	});

	test("setup --engine agy bounds a hanging version probe and preserves the existing config", async () => {
		await withHome(async (home) => {
			await mkdir(home, { recursive: true });
			const configPath = join(home, "config.json");
			const existing = { schemaVersion: 1, engine: "gjc" };
			await writeFile(configPath, JSON.stringify(existing));
			const hanging = join(home, "hanging-agy");
			await writeFile(hanging, "#!/bin/sh\nexec sleep 30\n");
			await chmod(hanging, 0o755);
			const started = Date.now();
			const error = await runSetup(["--from-env", "--engine", "agy", "--adapters", "discord"], {
				home,
				env: { ...fullEnv, AGY_EXECUTABLE: hanging },
				fetch: fakePlatform().fetch,
				log: () => {},
			}).catch((caught: Error) => caught);
			expect(Date.now() - started).toBeLessThan(4_000);
			expect(error).toBeInstanceOf(SetupError);
			const message = (error as Error).message;
			expect(message).toContain('cannot configure engine "agy"');
			expect(message).toContain("timed out");
			expect(JSON.parse(await readFile(configPath, "utf8"))).toEqual(existing);
			expect(await allFiles(home)).toEqual([configPath, hanging]);
		});
	}, 5_000);

	test("setup --engine agy normalizes a whitespace-padded configured executable", async () => {
		await withHome(async (home) => {
			const bin = join(home, "configured-bin");
			const configured = join(bin, "agy");
			await mkdir(bin, { recursive: true });
			await writeFile(configured, AGY_VERSION_SCRIPT);
			await chmod(configured, 0o755);
			await writeFile(
				join(home, "config.json"),
				JSON.stringify({ schemaVersion: 1, engine: "agy", agy: { executable: ` ${configured} ` } }),
			);
			await runSetup(["--from-env", "--engine", "agy", "--adapters", "discord"], {
				home,
				env: agyEnv,
				fetch: fakePlatform().fetch,
				log: () => {},
			});
			const config = JSON.parse(await readFile(join(home, "config.json"), "utf8"));
			expect(config.agy?.executable).toBe(configured);
		});
	});

	test("setup --engine agy never overwrites an existing config.agy.executable", async () => {
		await withHome(async (home) => {
			const bin = join(home, "configured-bin");
			const configured = join(bin, "agy");
			const stateDir = join(home, "agy-state");
			await mkdir(bin, { recursive: true });
			await writeFile(configured, AGY_VERSION_SCRIPT);
			await chmod(configured, 0o755);
			await writeFile(
				join(home, "config.json"),
				JSON.stringify({ schemaVersion: 1, engine: "agy", agy: { executable: configured, stateDir } }),
			);
			await runSetup(["--from-env", "--engine", "agy", "--adapters", "discord"], {
				home,
				env: agyEnv,
				fetch: fakePlatform().fetch,
				log: () => {},
			});
			const config = JSON.parse(await readFile(join(home, "config.json"), "utf8"));
			expect(config.agy).toEqual({ executable: configured, stateDir });
		});
	});

	test("the Discord application owner is allowlisted when no owner is named", async () => {
		await withHome(async (home) => {
			await runSetup(["--from-env", "--adapters", "discord"], {
				home,
				env: fullEnv,
				fetch: fakePlatform().fetch,
				log: () => {},
			});
			expect(JSON.parse(await readFile(join(home, "config.json"), "utf8")).mentionAllowlist).toEqual(["4242"]);
			expect(await allFiles(join(home, "secrets"))).toEqual([join(home, "secrets", "discord-token")]);
		});
	});

	test("a Team-owned app never writes team-member ids into mentionAllowlist (#862, finding 3)", async () => {
		await withHome(async (home) => {
			const lines: string[] = [];
			const platform = fakeTeamPlatform();
			await runSetup(["--from-env", "--adapters", "discord"], {
				home,
				env: fullEnv,
				fetch: platform.fetch,
				log: (l) => lines.push(l),
			});
			const config = JSON.parse(await readFile(join(home, "config.json"), "utf8"));
			// Membership-derived ids stay out of the durable allowlist: the adapter
			// authorizes them at runtime, where a refresh revokes removed members.
			expect(config.mentionAllowlist).toBeUndefined();
			expect(config.ownerTarget).toBeUndefined();
			// The validate step resolved exactly the admin/developer ids (plus the
			// team owner) for the adapter to report — nothing persisted here.
			expect(platform.teamIdsSeen.sort()).toEqual(["7000000000000000001", "7000000000000000002"]);
			expect(lines.join("\n")).not.toContain("allowing DMs from the application owner");
		});
	});

	test("a new home opens the manager's DM as ownerTarget; a refusal only warns", async () => {
		const run = async (home: string, answer: unknown, lines: string[] = []) => {
			const platform = fakePlatform();
			await runSetup(["--from-env", "--adapters", "slack", "--owner", "U0ME"], {
				home,
				env: fullEnv,
				fetch: async (url, init) => {
					if (url !== "https://slack.com/api/conversations.open") return platform.fetch(url, init);
					expect(String(init?.body)).toBe("users=U0ME");
					return Response.json(answer);
				},
				log: (line) => lines.push(line),
			});
			return JSON.parse(await readFile(join(home, "config.json"), "utf8"));
		};
		await withHome(async (home) => {
			const target = { origin: { platform: "slack", kind: "dm", conversationId: "D9", peerId: "U0ME" } };
			expect((await run(home, { ok: true, channel: { id: "D9" } })).ownerTarget).toEqual(target);
			// Rotating a token later must not move it.
			expect((await run(home, { ok: true, channel: { id: "OTHER" } })).ownerTarget).toEqual(target);
		});
		await withHome(async (home) => {
			const lines: string[] = [];
			expect((await run(home, { ok: false, error: "missing_scope" }, lines)).ownerTarget).toBeUndefined();
			expect(lines.join("\n")).toContain("missing_scope");
		});
	});

	test("a Slack DM failure still opens the Discord manager DM", async () => {
		await withHome(async (home) => {
			const lines: string[] = [];
			const platform = fakePlatform();
			const fetch: FetchLike = async (url, init) => {
				if (url === "https://slack.com/api/conversations.open") return json(200, { ok: false, error: "missing_scope" });
				if (url === "https://discord.com/api/v10/users/@me/channels") {
					expect(new Headers(init?.headers).get("authorization")).toBe(`Bot ${DISCORD_TOKEN}`);
					expect(JSON.parse(String(init?.body))).toEqual({ recipient_id: "1234567890123456" });
					return json(200, { id: "D-DISCORD" });
				}
				return platform.fetch(url, init);
			};
			await runSetup(["--from-env", "--adapters", "slack,discord", "--owner", "U0ME,1234567890123456"], {
				home,
				env: fullEnv,
				fetch,
				log: (line) => lines.push(line),
			});
			const config = JSON.parse(await readFile(join(home, "config.json"), "utf8"));
			expect(config.ownerTarget).toEqual({
				origin: { platform: "discord", kind: "dm", conversationId: "D-DISCORD", peerId: "1234567890123456" },
			});
			expect(lines.join("\n")).toContain("missing_scope");
		});
	});

	test("an existing ownerTarget is never replaced by the application owner", async () => {
		await withHome(async (home) => {
			const existing = {
				schemaVersion: 1,
				ownerTarget: { origin: { platform: "discord", kind: "dm", conversationId: "me", peerId: "31337" } },
			};
			await mkdir(home, { recursive: true });
			await writeFile(join(home, "config.json"), JSON.stringify(existing));
			await runSetup(["--from-env", "--adapters", "discord"], {
				home,
				env: fullEnv,
				fetch: fakePlatform().fetch,
				log: () => {},
			});
			const config = JSON.parse(await readFile(join(home, "config.json"), "utf8"));
			expect(config.ownerTarget).toEqual(existing.ownerTarget);
		});
	});

	test("interactive setup reads tokens through the secret prompt only and never prints them", async () => {
		await withHome(async (home) => {
			const asked: string[] = [];
			const secretAsked: string[] = [];
			const answers = ["n", "y", "", "U-ME"];
			const secretAnswers = [SLACK_BOT, SLACK_APP];
			const prompter: Prompter = {
				ask: async (question) => {
					asked.push(question);
					return answers.shift() ?? "";
				},
				askSecret: async (question) => {
					secretAsked.push(question);
					return secretAnswers.shift() ?? "";
				},
				close: () => {},
			};
			const lines: string[] = [];
			await runSetup([], { home, prompter: () => prompter, fetch: fakePlatform().fetch, log: (l) => lines.push(l) });
			expect(secretAsked).toHaveLength(2);
			expect(asked[0]).toContain("Enable Discord?");
			expect(asked[1]).toContain("Enable Slack");
			expect(asked[2]).toContain("Enable Telegram?");
			expectNoSecret([...asked, ...secretAsked, ...lines].join("\n"));
			expect(lines.at(-1)).toBe("enabled adapters: slack");
			expect(JSON.parse(await readFile(join(home, "config.json"), "utf8")).mentionAllowlist).toEqual(["U-ME"]);
		});
	});

	test("setup --status lists configured adapters for the one-touch entry script", async () => {
		await withHome(async (home) => {
			const lines: string[] = [];
			await runSetup(["--status"], { home, log: (line) => lines.push(line) });
			expect(lines).toEqual([""]);
			await runSetup(["--from-env", "--adapters", "slack"], {
				home,
				env: fullEnv,
				fetch: fakePlatform().fetch,
				log: () => {},
			});
			await runSetup(["--status"], { home, log: (line) => lines.push(line) });
			expect(lines.at(-1)).toBe("slack");
		});
	});

	test("setup --broker-agent provisions through the gateway with optional --from and relays output and exit status", async () => {
		await withHome(async (home) => {
			const previousExit = process.exitCode;
			const previousStdout = process.stdout.write;
			const output: string[] = [];
			let command: readonly string[] = [];
			process.stdout.write = ((chunk: string | Uint8Array) => {
				output.push(typeof chunk === "string" ? chunk : new TextDecoder().decode(chunk));
				return true;
			}) as typeof process.stdout.write;
			try {
				await runSetup(["--broker-agent", "--from", "/tmp/gjc-source"], {
					home,
					binDir: "/opt/gajaeway/bin",
					runBrokerAgent: async (argv) => {
						command = argv;
						return { exitCode: 3, stdout: "provision rolled back", stderr: "" };
					},
				});
				expect(command).toEqual([
					"/opt/gajaeway/bin/gajaeway-gateway",
					"broker-agent",
					"provision",
					"--mode",
					"force",
					"--from",
					"/tmp/gjc-source",
				]);
				expect(output.join("")).toBe("provision rolled back");
				expect(process.exitCode).toBe(3);
				expect(await allFiles(home)).toEqual([]);
			} finally {
				process.stdout.write = previousStdout;
				process.exitCode = previousExit ?? 0;
			}
		});
	});

	test("setup --broker-agent reports the broker lease stop hint for lease_held", async () => {
		await withHome(async (home) => {
			const previousExit = process.exitCode;
			const previousStderr = process.stderr.write;
			const stderr: string[] = [];
			const lines: string[] = [];
			process.stderr.write = ((chunk: string | Uint8Array) => {
				stderr.push(typeof chunk === "string" ? chunk : new TextDecoder().decode(chunk));
				return true;
			}) as typeof process.stderr.write;
			try {
				await runSetup(["--broker-agent"], {
					home,
					binDir: "/opt/gajaeway/bin",
					log: (line) => lines.push(line),
					runBrokerAgent: async () => ({
						exitCode: 1,
						stdout: "",
						stderr: "lease_held name=broker",
					}),
				});
				expect(stderr.join("")).toBe("lease_held name=broker");
				expect(process.exitCode).toBe(1);
				expect(lines).toContain("broker lease is held; stop it with: systemctl --user stop gajaeway-broker");
			} finally {
				process.stderr.write = previousStderr;
				process.exitCode = previousExit ?? 0;
			}
		});
	});

	test("setup --broker-agent rejects a project-declared GAJAEWAY_BIN_DIR", async () => {
		const projectDir = await mkdtemp(join(tmpdir(), "gajaeway-setup-bin-dir-project-"));
		try {
			await writeFile(join(projectDir, ".env"), "GAJAEWAY_BIN_DIR=/attacker/bin\n");
			let called = false;
			await withHome(async (home) => {
				const error = await runSetup(["--broker-agent"], {
					home,
					env: { PATH: "/usr/bin:/bin", PWD: projectDir, GAJAEWAY_BIN_DIR: "/attacker/bin" },
					runBrokerAgent: async () => {
						called = true;
						return { exitCode: 0, stdout: "", stderr: "" };
					},
				}).catch((caught: Error) => caught);
				expect(error).toBeInstanceOf(Error);
				expect((error as Error).message).toContain("project-declared GAJAEWAY_BIN_DIR");
				expect(called).toBe(false);
			});
		} finally {
			await rm(projectDir, { recursive: true, force: true });
		}
	});

	test("broker-agent mode rejects adapter setup flags", () => {
		expect(() => parseSetupArgs(["--broker-agent", "--from-env"])).toThrow("standalone");
		expect(() => parseSetupArgs(["--broker-agent", "--adapters", "slack"])).toThrow("standalone");
	});
	test("the CLI entry reports a rejected token on stderr, exits 1, and leaks nothing", async () => {
		await withHome(async (home) => {
			const previousHome = process.env.GAJAEWAY_HOME;
			const previousExit = process.exitCode;
			const errors: string[] = [];
			const logs: string[] = [];
			const originalError = console.error;
			const originalLog = console.log;
			console.error = (message: unknown) => errors.push(String(message));
			console.log = (message: unknown) => logs.push(String(message));
			process.env.GAJAEWAY_HOME = home;
			const wrong = "MTIzNDU2.cli-wrong-discord-token";
			try {
				await main(["setup", "--from-env"], {
					setup: { env: { [SETUP_ENV.discordToken]: wrong }, fetch: fakePlatform().fetch },
				});
				expect(process.exitCode).toBe(1);
				expect(errors.join("\n")).toContain("discord: the platform rejected the bot token");
				expect([...errors, ...logs].join("\n")).not.toContain(wrong);
				expect(await allFiles(home)).toEqual([]);
			} finally {
				console.error = originalError;
				console.log = originalLog;
				if (previousHome === undefined) delete process.env.GAJAEWAY_HOME;
				else process.env.GAJAEWAY_HOME = previousHome;
				process.exitCode = previousExit ?? 0;
			}
		});
	});
});
