import { afterEach, describe, expect, test } from "bun:test";
import { chmod, mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { loadSlackAdapterConfig, SlackAdapterStartupError } from "../../adapter-slack/src/config";
import { SlackSocketMode } from "../../adapter-slack/src/socket";
import { parseConnectArgs, runConnect } from "../../cli/src/connect";
import { applySetup, SetupError } from "../../cli/src/setup";
import { SLACK_BOT_SCOPES } from "../../cli/src/slack-setup";
import { computeSlackSignature, signRelayToken, verifyRelayToken, verifySlackSignature } from "../src/security";
import { DEFAULT_SLACK_SCOPES, type RunningRelayServer, startRelayServer } from "../src/server";

const SLACK_SIGNING_SECRET = "slack-signing-secret-test-value";
const RELAY_TOKEN_SECRET = "relay-token-secret-test-value-independent";
const SLACK_BOT_TOKEN = "xoxb-relay-test-token-1234567890";
const SLACK_APP_TOKEN = "xapp-1-A111-3333-slack-app-secret";

async function waitForCondition(predicate: () => boolean, timeoutMs = 2_000): Promise<void> {
	const deadline = Date.now() + timeoutMs;
	while (!predicate()) {
		if (Date.now() >= deadline) throw new Error("timed out waiting for condition");
		await Bun.sleep(10);
	}
}

function makeSlackRelay(extraFetch?: (url: string, init?: RequestInit) => Promise<Response>): RunningRelayServer {
	return startRelayServer({
		slack: {
			clientId: "slack-client-id",
			clientSecret: "slack-client-secret",
			signingSecret: SLACK_SIGNING_SECRET,
		},
		tokenSecret: RELAY_TOKEN_SECRET,
		fetch:
			extraFetch ??
			(async (url) => {
				if (url === "https://slack.com/api/oauth.v2.access") {
					return new Response(
						JSON.stringify({
							ok: true,
							access_token: SLACK_BOT_TOKEN,
							bot_user_id: "U_BOT_1",
							team: { id: "T_ACME", name: "Acme Team" },
							authed_user: { id: "U_OWNER_1" },
						}),
						{ status: 200, headers: { "content-type": "application/json" } },
					);
				}
				throw new Error(`unexpected upstream fetch: ${url}`);
			}),
	});
}

async function simulateSlackDeviceCodeAllow(
	relayBaseUrl: string,
	verificationUrl: string,
	userCode: string,
): Promise<boolean> {
	const formRes = await fetch(verificationUrl, {
		method: "POST",
		headers: {
			"content-type": "application/x-www-form-urlencoded",
			origin: new URL(relayBaseUrl).origin,
		},
		body: new URLSearchParams({ user_code: userCode }).toString(),
		redirect: "manual",
	});
	expect(formRes.status).toBe(302);
	const setCookie = formRes.headers.get("set-cookie");
	expect(setCookie).toBeTruthy();
	const cookie = (setCookie as string).split(";")[0] as string;
	const location = new URL(formRes.headers.get("location") as string);
	expect(location.origin).toBe("https://slack.com");
	const state = location.searchParams.get("state") as string;
	const cbRes = await fetch(
		`${relayBaseUrl}/v1/oauth/slack/callback?code=oauth-code-123&state=${encodeURIComponent(state)}`,
		{ headers: { cookie } },
	);
	expect(cbRes.status).toBe(200);
	return true;
}

describe("relay security", () => {
	test("verifies valid Slack HMAC-SHA256 signatures and rejects tampered or stale requests", () => {
		const ts = "1700000000";
		const body = JSON.stringify({ type: "url_verification", challenge: "abc" });
		const sig = computeSlackSignature(SLACK_SIGNING_SECRET, ts, body);

		expect(
			verifySlackSignature({
				signingSecret: SLACK_SIGNING_SECRET,
				timestamp: ts,
				signature: sig,
				rawBody: body,
				nowSeconds: 1700000010,
			}),
		).toBe(true);

		expect(
			verifySlackSignature({
				signingSecret: SLACK_SIGNING_SECRET,
				timestamp: ts,
				signature: `${sig.slice(0, -1)}${sig.endsWith("0") ? "1" : "0"}`,
				rawBody: body,
				nowSeconds: 1700000010,
			}),
		).toBe(false);

		expect(
			verifySlackSignature({
				signingSecret: SLACK_SIGNING_SECRET,
				timestamp: ts,
				signature: sig,
				rawBody: body,
				nowSeconds: 1700000500,
			}),
		).toBe(false);
	});

	test("signs and verifies stateless HMAC relay tokens across restarts and rejects tampering", () => {
		const token = signRelayToken({ platform: "slack", workspaceId: "T_ACME", iat: 1700000000 }, RELAY_TOKEN_SECRET);
		expect(token).toStartWith("gwrelay_v1.");
		expect(verifyRelayToken(token, RELAY_TOKEN_SECRET)).toEqual({
			platform: "slack",
			workspaceId: "T_ACME",
			iat: 1700000000,
		});
		expect(verifyRelayToken(token, SLACK_SIGNING_SECRET)).toBeUndefined();
		expect(verifyRelayToken(token, "wrong-secret")).toBeUndefined();
		expect(verifyRelayToken(`${token}x`, RELAY_TOKEN_SECRET)).toBeUndefined();
	});
});

describe("hosted OAuth relay + gajaeway connect end-to-end", () => {
	const runningServers: RunningRelayServer[] = [];
	const tempHomes: string[] = [];

	afterEach(async () => {
		while (runningServers.length > 0) runningServers.pop()?.stop();
		while (tempHomes.length > 0) {
			const dir = tempHomes.pop();
			if (dir) await rm(dir, { recursive: true, force: true });
		}
	});

	test("parses connect CLI flags, rejects unsupported discord/telegram, and requires https for non-loopback relays", async () => {
		expect(parseConnectArgs(["slack", "--relay-url", "https://relay.example.com", "--engine", "agy"])).toEqual({
			platform: "slack",
			relayUrl: "https://relay.example.com",
			engine: "agy",
			owners: [],
			noBrowser: false,
			timeoutMs: 300_000,
		});
		expect(() => parseConnectArgs(["discord"])).toThrow("gajaeway setup --adapters discord --open");
		expect(() => parseConnectArgs(["telegram"])).toThrow(SetupError);
		expect(() => parseConnectArgs([])).toThrow(SetupError);

		const home = await mkdtemp(join(tmpdir(), "gajaeway-connect-http-"));
		tempHomes.push(home);
		await expect(runConnect(["slack", "--relay-url", "http://relay.example.com"], { home })).rejects.toThrow(
			"must use https://",
		);
	});

	test("adapter-slack config rejects remote plaintext http:// relay URLs and accepts loopback http://", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-adapter-relay-http-"));
		tempHomes.push(home);
		await mkdir(join(home, "secrets"), { recursive: true, mode: 0o700 });
		await writeFile(join(home, "secrets/slack-bot-token"), `${SLACK_BOT_TOKEN}\n`, { mode: 0o600 });
		await writeFile(join(home, "secrets/slack-relay-token"), "gwrelay_v1.test.sig\n", { mode: 0o600 });
		await writeFile(
			join(home, "adapter-slack.json"),
			JSON.stringify({
				botTokenFile: "secrets/slack-bot-token",
				relay: { url: "http://relay.example.com", tokenFile: "secrets/slack-relay-token" },
			}),
		);
		await expect(loadSlackAdapterConfig({ GAJAEWAY_HOME: home })).rejects.toThrow(SlackAdapterStartupError);
	});

	test("fails closed on malformed existing config.json or incompatible engine settings without overwriting", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-connect-failclosed-"));
		tempHomes.push(home);
		const configPath = join(home, "config.json");

		// 1. Malformed JSON must fail closed before OAuth and leave file untouched
		await writeFile(configPath, "{broken-json");
		await expect(runConnect(["slack", "--relay-url", "http://127.0.0.1:9999"], { home })).rejects.toThrow(SetupError);
		expect(await readFile(configPath, "utf8")).toBe("{broken-json");

		// 2. Incompatible preserved serviceTier for --engine agy must fail closed before OAuth
		const gjcConfig = JSON.stringify({ schemaVersion: 1, serviceTier: "priority" });
		await writeFile(configPath, gjcConfig);
		await expect(
			runConnect(["slack", "--relay-url", "http://127.0.0.1:9999", "--engine", "agy"], { home }),
		).rejects.toThrow("serviceTier");
		expect(await readFile(configPath, "utf8")).toBe(gjcConfig);
	});

	test("full Slack flow, restart-safe token reconnect, 503 when disconnected, and switching back to direct Socket Mode", async () => {
		const relay1 = makeSlackRelay();
		runningServers.push(relay1);

		const home = await mkdtemp(join(tmpdir(), "gajaeway-connect-slack-"));
		tempHomes.push(home);

		const logs: string[] = [];
		const result = await runConnect(["slack", "--relay-url", relay1.baseUrl], {
			home,
			pollIntervalMs: 10,
			log: (line) => logs.push(line),
			openUrl: async (verificationUrl) => {
				const codeMatch = logs.join("\n").match(/verification code from your terminal: ([A-Z0-9]{4}-[A-Z0-9]{4})/);
				expect(codeMatch?.[1]).toBeTruthy();
				return simulateSlackDeviceCodeAllow(relay1.baseUrl, verificationUrl, codeMatch?.[1] as string);
			},
		});

		expect(result.platform).toBe("slack");
		expect(result.workspaceId).toBe("T_ACME");
		expect(result.ownerUserId).toBe("U_OWNER_1");

		const joinedLogs = logs.join("\n");
		expect(joinedLogs).not.toContain(SLACK_BOT_TOKEN);
		expect(joinedLogs).not.toContain("gwrelay_");
		expect((await stat(join(home, "secrets/slack-bot-token"))).mode & 0o777).toBe(0o600);
		expect((await stat(join(home, "secrets/slack-relay-token"))).mode & 0o777).toBe(0o600);

		const loaded = await loadSlackAdapterConfig({ GAJAEWAY_HOME: home });
		expect(loaded.botToken).toBe(SLACK_BOT_TOKEN);
		expect(loaded.appToken).toBeUndefined();
		expect(loaded.relay?.token).toStartWith("gwrelay_v1.");

		// Verify disconnected webhooks fail with 503 instead of silently dropping events/commands
		const nowTs = String(Math.floor(Date.now() / 1000));
		const disconnectedEvent = JSON.stringify({
			type: "event_callback",
			team_id: "T_ACME",
			event_id: "Ev_0",
			event: { type: "message", channel: "C123", user: "U_OWNER_1", text: "offline?", ts: "1700000000.000100" },
		});
		const offlineRes = await fetch(`${relay1.baseUrl}/v1/webhooks/slack/events`, {
			method: "POST",
			headers: {
				"content-type": "application/json",
				"x-slack-request-timestamp": nowTs,
				"x-slack-signature": computeSlackSignature(SLACK_SIGNING_SECRET, nowTs, disconnectedEvent),
			},
			body: disconnectedEvent,
		});
		expect(offlineRes.status).toBe(503);

		// Stop relay #1 and start a brand-new relay #2 with the same signing secret:
		// the pre-restart token MUST remain valid without repeating OAuth!
		relay1.stop();
		runningServers.pop();
		const relay2 = makeSlackRelay();
		runningServers.push(relay2);

		const receivedEvents: Record<string, unknown>[] = [];
		const receivedCommands: string[] = [];
		const socketMode = new SlackSocketMode(
			async (signal) => {
				const res = await fetch(`${relay2.baseUrl}/v1/connections/open`, {
					method: "POST",
					headers: { authorization: `Bearer ${loaded.relay?.token}` },
					signal,
				});
				const body = (await res.json()) as { ok: boolean; url: string };
				expect(res.status).toBe(200);
				expect(body.ok).toBe(true);
				return { url: body.url };
			},
			{
				onEvent: (event) => {
					receivedEvents.push(event);
				},
				onSlashCommand: (cmd) => {
					receivedCommands.push(`${cmd.command} ${cmd.text}`.trim());
				},
			},
			{ log: { log: () => {}, error: () => {} } },
		);

		try {
			await socketMode.start();
			await waitForCondition(() => socketMode.connected);
			expect(socketMode.connected).toBe(true);
			expect(relay2.connectedCount()).toBe(1);

			// 1. Slack URL verification challenge
			const challengeBody = JSON.stringify({ type: "url_verification", challenge: "chal-999" });
			const challengeRes = await fetch(`${relay2.baseUrl}/v1/webhooks/slack/events`, {
				method: "POST",
				headers: {
					"content-type": "application/json",
					"x-slack-request-timestamp": nowTs,
					"x-slack-signature": computeSlackSignature(SLACK_SIGNING_SECRET, nowTs, challengeBody),
				},
				body: challengeBody,
			});
			expect(challengeRes.status).toBe(200);
			expect(await challengeRes.json()).toEqual({ challenge: "chal-999" });

			// 2. Reject unsigned event
			const badSigRes = await fetch(`${relay2.baseUrl}/v1/webhooks/slack/events`, {
				method: "POST",
				headers: {
					"content-type": "application/json",
					"x-slack-request-timestamp": nowTs,
					"x-slack-signature": "v0=deadbeef",
				},
				body: challengeBody,
			});
			expect(badSigRes.status).toBe(401);

			// 3. Deliver signed event + slash command through restarted relay #2
			const eventBody = JSON.stringify({
				type: "event_callback",
				team_id: "T_ACME",
				event_id: "Ev_1",
				event: { type: "message", channel: "C123", user: "U_OWNER_1", text: "ship it!", ts: "1700000001.000100" },
			});
			expect(
				(
					await fetch(`${relay2.baseUrl}/v1/webhooks/slack/events`, {
						method: "POST",
						headers: {
							"content-type": "application/json",
							"x-slack-request-timestamp": nowTs,
							"x-slack-signature": computeSlackSignature(SLACK_SIGNING_SECRET, nowTs, eventBody),
						},
						body: eventBody,
					})
				).status,
			).toBe(200);

			const cmdBody = new URLSearchParams({
				team_id: "T_ACME",
				channel_id: "C123",
				user_id: "U_OWNER_1",
				command: "/model",
				text: "gemini-4-neon-high",
				trigger_id: "trig-1",
				response_url: "https://hooks.slack.com/commands/T/1/2",
			}).toString();
			expect(
				(
					await fetch(`${relay2.baseUrl}/v1/webhooks/slack/commands`, {
						method: "POST",
						headers: {
							"content-type": "application/x-www-form-urlencoded",
							"x-slack-request-timestamp": nowTs,
							"x-slack-signature": computeSlackSignature(SLACK_SIGNING_SECRET, nowTs, cmdBody),
						},
						body: cmdBody,
					})
				).status,
			).toBe(200);

			const waitUntil = Date.now() + 2_000;
			while (
				(receivedEvents.length < 1 || receivedCommands.length < 1 || relay2.acknowledgedEnvelopes().length < 2) &&
				Date.now() < waitUntil
			) {
				await Bun.sleep(20);
			}
			expect(receivedEvents).toHaveLength(1);
			expect(receivedEvents[0]?.text).toBe("ship it!");
			expect(receivedCommands).toEqual(["/model gemini-4-neon-high"]);
			expect(relay2.acknowledgedEnvelopes().length).toBeGreaterThanOrEqual(2);
		} finally {
			socketMode.stop();
		}

		// Verify switching back from relay mode to direct Socket Mode via applySetup clears `relay`
		// so loadSlackAdapterConfig succeeds cleanly instead of failing mutual exclusion.
		await applySetup({
			home,
			tokens: { slack: { botToken: SLACK_BOT_TOKEN, appToken: SLACK_APP_TOKEN } },
			owners: ["U_OWNER_1"],
		});
		const directLoaded = await loadSlackAdapterConfig({ GAJAEWAY_HOME: home });
		expect(directLoaded.appToken).toBe(SLACK_APP_TOKEN);
		expect(directLoaded.relay).toBeUndefined();
		const updatedGatewayConfig = JSON.parse(await readFile(join(home, "config.json"), "utf8"));
		expect(updatedGatewayConfig.credentials["slack-relay"]).toBeUndefined();
		expect(updatedGatewayConfig.credentials["slack-app"]).toBeDefined();
	});

	test("keeps credentials retrievable until the CLI has saved them, then erases the relay copy", async () => {
		const relay = makeSlackRelay();
		runningServers.push(relay);
		const home = await mkdtemp(join(tmpdir(), "gajaeway-connect-ack-"));
		tempHomes.push(home);

		const logs: string[] = [];
		let droppedResponses = 0;
		let sessionUrl = "";
		let pollAuthorization = "";
		let savedBeforeDelete = false;
		await runConnect(["slack", "--relay-url", relay.baseUrl], {
			home,
			pollIntervalMs: 10,
			log: (line) => logs.push(line),
			openUrl: async (verificationUrl) => {
				const codeMatch = logs.join("\n").match(/verification code from your terminal: ([A-Z0-9]{4}-[A-Z0-9]{4})/);
				return simulateSlackDeviceCodeAllow(relay.baseUrl, verificationUrl, codeMatch?.[1] as string);
			},
			fetch: async (input, init) => {
				const url = String(input);
				if (init?.method === "DELETE") {
					savedBeforeDelete =
						(await readFile(join(home, "secrets/slack-bot-token"), "utf8")).trim() === SLACK_BOT_TOKEN &&
						(await readFile(join(home, "config.json"), "utf8")).includes("slack-relay");
					const denied = await fetch(url, { method: "DELETE", headers: { authorization: "Bearer wrong" } });
					expect(denied.status).toBe(401);
					expect((await fetch(url, { headers: { authorization: pollAuthorization } })).status).toBe(200);
				}
				const response = await fetch(url, init as RequestInit);
				if (init?.method === undefined && droppedResponses === 0) {
					sessionUrl = url;
					pollAuthorization = new Headers(init?.headers as Record<string, string>).get("authorization") ?? "";
					const body = (await response.clone().json()) as { status?: string };
					if (body.status === "completed") {
						droppedResponses += 1;
						throw new Error("connection reset");
					}
				}
				return response;
			},
		});

		expect(droppedResponses).toBe(1);
		expect(savedBeforeDelete).toBe(true);
		expect((await fetch(sessionUrl, { headers: { authorization: pollAuthorization } })).status).toBe(404);
	});

	test("preserves existing config permissions check on unreadable file", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-connect-unreadable-"));
		tempHomes.push(home);
		const configPath = join(home, "config.json");
		await writeFile(configPath, JSON.stringify({ schemaVersion: 1 }));
		await chmod(configPath, 0o000);
		try {
			await expect(runConnect(["slack", "--relay-url", "http://127.0.0.1:9999"], { home })).rejects.toThrow(SetupError);
		} finally {
			await chmod(configPath, 0o600);
		}
	});

	test("relay default Slack scopes match the CLI app manifest scopes", () => {
		expect([...DEFAULT_SLACK_SCOPES] as string[]).toEqual([...SLACK_BOT_SCOPES]);
	});
});
