import { afterEach, describe, expect, test } from "bun:test";
import { mkdtemp, readFile, rm, stat } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { loadSlackAdapterConfig } from "../../adapter-slack/src/config";
import { SlackSocketMode } from "../../adapter-slack/src/socket";
import { parseConnectArgs, runConnect } from "../../cli/src/connect";
import { SetupError } from "../../cli/src/setup";
import { computeSlackSignature, verifySlackSignature } from "../src/security";
import { type RunningRelayServer, startRelayServer } from "../src/server";

const SLACK_SIGNING_SECRET = "slack-signing-secret-test-value";
const SLACK_BOT_TOKEN = "xoxb-relay-test-token-1234567890";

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
				nowSeconds: 1700000500, // > 300s stale
			}),
		).toBe(false);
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

	test("parses connect CLI flags and rejects missing/invalid arguments", () => {
		expect(parseConnectArgs(["slack", "--relay-url", "https://relay.example.com", "--engine", "agy"])).toEqual({
			platform: "slack",
			relayUrl: "https://relay.example.com",
			engine: "agy",
			owners: [],
			noBrowser: false,
			timeoutMs: 300_000,
		});
		expect(() => parseConnectArgs(["telegram"])).toThrow(SetupError);
		expect(() => parseConnectArgs([])).toThrow(SetupError);
	});

	test("full Slack flow: OAuth pairing -> gajaeway connect -> adapter-slack config -> SlackSocketMode receives relayed events & slash commands", async () => {
		const relay = startRelayServer({
			slack: {
				clientId: "slack-client-id",
				clientSecret: "slack-client-secret",
				signingSecret: SLACK_SIGNING_SECRET,
			},
			fetch: async (url) => {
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
			},
		});
		runningServers.push(relay);

		const home = await mkdtemp(join(tmpdir(), "gajaeway-connect-slack-"));
		tempHomes.push(home);

		const logs: string[] = [];
		const result = await runConnect(["slack", "--relay-url", relay.baseUrl, "--engine", "agy"], {
			home,
			pollIntervalMs: 10,
			log: (line) => logs.push(line),
			openUrl: async (authorizeUrl) => {
				// Simulate the user clicking Allow in their browser:
				// 1. Follow /v1/oauth/slack/start -> Slack redirect carrying state=sessionId
				const startRes = await fetch(authorizeUrl, { redirect: "manual" });
				expect(startRes.status).toBe(302);
				const location = new URL(startRes.headers.get("location") as string);
				expect(location.origin).toBe("https://slack.com");
				const state = location.searchParams.get("state") as string;
				// 2. Simulate Slack redirecting back to /v1/oauth/slack/callback
				const cbRes = await fetch(
					`${relay.baseUrl}/v1/oauth/slack/callback?code=oauth-code-123&state=${encodeURIComponent(state)}`,
				);
				expect(cbRes.status).toBe(200);
				return true;
			},
		});

		expect(result.platform).toBe("slack");
		expect(result.workspaceId).toBe("T_ACME");
		expect(result.ownerUserId).toBe("U_OWNER_1");

		// Verify 0600 secret permissions and zero leaked tokens in CLI output
		const joinedLogs = logs.join("\n");
		expect(joinedLogs).not.toContain(SLACK_BOT_TOKEN);
		expect(joinedLogs).not.toContain("gwrelay_");
		const botMode = (await stat(join(home, "secrets/slack-bot-token"))).mode & 0o777;
		const relayMode = (await stat(join(home, "secrets/slack-relay-token"))).mode & 0o777;
		expect(botMode).toBe(0o600);
		expect(relayMode).toBe(0o600);

		// Verify config.json has engine=agy and allowlisted owner
		const gatewayConfig = JSON.parse(await readFile(join(home, "config.json"), "utf8"));
		expect(gatewayConfig.engine).toBe("agy");
		expect(gatewayConfig.mentionAllowlist).toContain("U_OWNER_1");

		// Verify adapter-slack loads the generated relay config cleanly
		const loaded = await loadSlackAdapterConfig({ GAJAEWAY_HOME: home });
		expect(loaded.botToken).toBe(SLACK_BOT_TOKEN);
		expect(loaded.appToken).toBeUndefined();
		expect(loaded.relay?.url).toBe(relay.baseUrl);
		expect(loaded.relay?.token).toStartWith("gwrelay_");

		// Connect real SlackSocketMode through the relay's /v1/connections/open -> /v1/ws
		const receivedEvents: Record<string, unknown>[] = [];
		const receivedCommands: string[] = [];
		const socketMode = new SlackSocketMode(
			async (signal) => {
				const res = await fetch(`${loaded.relay?.url}/v1/connections/open`, {
					method: "POST",
					headers: { authorization: `Bearer ${loaded.relay?.token}` },
					signal,
				});
				const body = (await res.json()) as { ok: boolean; url: string };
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
			expect(socketMode.connected).toBe(true);
			expect(relay.connectedCount()).toBe(1);

			// 1. Slack URL verification challenge
			const nowTs = String(Math.floor(Date.now() / 1000));
			const challengeBody = JSON.stringify({ type: "url_verification", challenge: "chal-999" });
			const challengeRes = await fetch(`${relay.baseUrl}/v1/webhooks/slack/events`, {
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
			const badSigRes = await fetch(`${relay.baseUrl}/v1/webhooks/slack/events`, {
				method: "POST",
				headers: {
					"content-type": "application/json",
					"x-slack-request-timestamp": nowTs,
					"x-slack-signature": "v0=deadbeef",
				},
				body: challengeBody,
			});
			expect(badSigRes.status).toBe(401);

			// 3. Deliver a signed Slack message event over WebSocket
			const eventBody = JSON.stringify({
				type: "event_callback",
				team_id: "T_ACME",
				event_id: "Ev_1",
				event: { type: "message", channel: "C123", user: "U_OWNER_1", text: "ship it!", ts: "1700000001.000100" },
			});
			const eventRes = await fetch(`${relay.baseUrl}/v1/webhooks/slack/events`, {
				method: "POST",
				headers: {
					"content-type": "application/json",
					"x-slack-request-timestamp": nowTs,
					"x-slack-signature": computeSlackSignature(SLACK_SIGNING_SECRET, nowTs, eventBody),
				},
				body: eventBody,
			});
			expect(eventRes.status).toBe(200);

			// 4. Deliver a signed Slack slash command over WebSocket
			const cmdBody = new URLSearchParams({
				team_id: "T_ACME",
				channel_id: "C123",
				user_id: "U_OWNER_1",
				command: "/model",
				text: "gemini-4-neon-high",
				trigger_id: "trig-1",
				response_url: "https://hooks.slack.com/commands/T/1/2",
			}).toString();
			const cmdRes = await fetch(`${relay.baseUrl}/v1/webhooks/slack/commands`, {
				method: "POST",
				headers: {
					"content-type": "application/x-www-form-urlencoded",
					"x-slack-request-timestamp": nowTs,
					"x-slack-signature": computeSlackSignature(SLACK_SIGNING_SECRET, nowTs, cmdBody),
				},
				body: cmdBody,
			});
			expect(cmdRes.status).toBe(200);

			// Wait briefly for WebSocket delivery and ack round-trip
			const waitUntil = Date.now() + 2_000;
			while (
				(receivedEvents.length < 1 || receivedCommands.length < 1 || relay.acknowledgedEnvelopes().length < 2) &&
				Date.now() < waitUntil
			) {
				await Bun.sleep(20);
			}
			expect(receivedEvents).toHaveLength(1);
			expect(receivedEvents[0]?.text).toBe("ship it!");
			expect(receivedCommands).toEqual(["/model gemini-4-neon-high"]);
			expect(relay.acknowledgedEnvelopes().length).toBeGreaterThanOrEqual(2);
		} finally {
			socketMode.stop();
		}
	});

	test("full Discord flow: OAuth pairing -> gajaeway connect discord writes relay token and allowlists owner", async () => {
		const relay = startRelayServer({
			discord: {
				clientId: "discord-client-id",
				clientSecret: "discord-client-secret",
			},
			fetch: async (url) => {
				if (url === "https://discord.com/api/v10/oauth2/token") {
					return new Response(JSON.stringify({ access_token: "discord-oauth-access-token" }), {
						status: 200,
						headers: { "content-type": "application/json" },
					});
				}
				if (url === "https://discord.com/api/v10/users/@me") {
					return new Response(JSON.stringify({ id: "660473980301344768", username: "bellman" }), {
						status: 200,
						headers: { "content-type": "application/json" },
					});
				}
				throw new Error(`unexpected upstream fetch: ${url}`);
			},
		});
		runningServers.push(relay);

		const home = await mkdtemp(join(tmpdir(), "gajaeway-connect-discord-"));
		tempHomes.push(home);

		const result = await runConnect(["discord", "--relay-url", relay.baseUrl, "--engine", "agy"], {
			home,
			pollIntervalMs: 10,
			log: () => {},
			openUrl: async (authorizeUrl) => {
				const startRes = await fetch(authorizeUrl, { redirect: "manual" });
				expect(startRes.status).toBe(302);
				const location = new URL(startRes.headers.get("location") as string);
				expect(location.origin).toBe("https://discord.com");
				const state = location.searchParams.get("state") as string;
				const cbRes = await fetch(
					`${relay.baseUrl}/v1/oauth/discord/callback?code=disc-code-456&guild_id=1469222606497648690&state=${encodeURIComponent(state)}`,
				);
				expect(cbRes.status).toBe(200);
				return true;
			},
		});

		expect(result.platform).toBe("discord");
		expect(result.workspaceId).toBe("1469222606497648690");
		expect(result.ownerUserId).toBe("660473980301344768");

		const relayMeta = JSON.parse(await readFile(join(home, "adapter-discord-relay.json"), "utf8"));
		expect(relayMeta.guildId).toBe("1469222606497648690");
		expect(relayMeta.relay.url).toBe(relay.baseUrl);
		const config = JSON.parse(await readFile(join(home, "config.json"), "utf8"));
		expect(config.engine).toBe("agy");
		expect(config.mentionAllowlist).toContain("660473980301344768");
	});
});
