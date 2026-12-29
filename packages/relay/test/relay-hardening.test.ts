import { afterEach, describe, expect, test } from "bun:test";
import { mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { SlackSocketMode } from "../../adapter-slack/src/socket";
import { runConnect } from "../../cli/src/connect";
import { computeSlackSignature, hashRelayToken } from "../src/security";
import { type RelayServerConfig, type RunningRelayServer, startRelayServer } from "../src/server";

const SLACK_SIGNING_SECRET = "slack-signing-secret-test-value";
const SLACK_BOT_TOKEN = "xoxb-relay-test-token-hardening";
const RELAY_TOKEN_SECRET = "relay-token-secret-hardening-test";

function json(status: number, body: unknown): Response {
	return new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
}

function slackOAuthFetch(url: string): Promise<Response> {
	if (url === "https://slack.com/api/oauth.v2.access") {
		return Promise.resolve(
			json(200, {
				ok: true,
				access_token: SLACK_BOT_TOKEN,
				bot_user_id: "U_BOT_1",
				team: { id: "T_ACME", name: "Acme Team" },
				authed_user: { id: "U_OWNER_1" },
			}),
		);
	}
	return Promise.reject(new Error(`unexpected upstream fetch: ${url}`));
}

function slackHeaders(rawBody: string, contentType: string, ts = String(Math.floor(Date.now() / 1000))) {
	return {
		"content-type": contentType,
		"x-slack-request-timestamp": ts,
		"x-slack-signature": computeSlackSignature(SLACK_SIGNING_SECRET, ts, rawBody),
	};
}

function interactiveBody(actionId = "panel_approve"): string {
	return new URLSearchParams({
		payload: JSON.stringify({
			type: "block_actions",
			team: { id: "T_ACME" },
			actions: [{ action_id: actionId, value: "yes" }],
		}),
	}).toString();
}

async function waitUntil(predicate: () => boolean, timeoutMs = 2_000): Promise<void> {
	const deadline = Date.now() + timeoutMs;
	while (!predicate()) {
		if (Date.now() >= deadline) throw new Error("timed out waiting for condition");
		await Bun.sleep(10);
	}
}

describe("relay durability and envelope acknowledgement", () => {
	const runningServers: RunningRelayServer[] = [];
	const tempDirs: string[] = [];

	afterEach(async () => {
		while (runningServers.length > 0) runningServers.pop()?.stop();
		while (tempDirs.length > 0) {
			const dir = tempDirs.pop();
			if (dir) await rm(dir, { recursive: true, force: true });
		}
	});

	async function tempDir(prefix: string): Promise<string> {
		const dir = await mkdtemp(join(tmpdir(), prefix));
		tempDirs.push(dir);
		return dir;
	}

	async function startRelay(config: RelayServerConfig = {}): Promise<RunningRelayServer> {
		const dataDir = config.dataDir ?? (await tempDir("gajaeway-relay-hardening-state-"));
		const relay = startRelayServer({
			slack: {
				clientId: "slack-client-id",
				clientSecret: "slack-client-secret",
				signingSecret: SLACK_SIGNING_SECRET,
			},
			tokenSecret: RELAY_TOKEN_SECRET,
			fetch: slackOAuthFetch,
			...config,
			dataDir,
		});
		runningServers.push(relay);
		return relay;
	}

	async function pairSlack(relay: RunningRelayServer, home: string): Promise<string> {
		await runConnect(["slack", "--relay-url", relay.baseUrl], {
			home,
			pollIntervalMs: 10,
			log: () => {},
			openUrl: async (authorizeUrl) => {
				const startRes = await fetch(authorizeUrl, { redirect: "manual" });
				expect(startRes.status).toBe(302);
				const location = new URL(startRes.headers.get("location") as string);
				const state = location.searchParams.get("state") as string;
				const cbRes = await fetch(
					`${relay.baseUrl}/v1/oauth/slack/callback?code=oauth-code-123&state=${encodeURIComponent(state)}`,
				);
				expect(cbRes.status).toBe(200);
				return true;
			},
		});
		return (await readFile(join(home, "secrets/slack-relay-token"), "utf8")).trim();
	}

	test("persists only hashed bindings with 0600 permissions, restores them across restart, and refuses corrupt stores", async () => {
		const dataDir = await tempDir("gajaeway-relay-bindings-");
		const first = await startRelay({ dataDir });
		const home = await tempDir("gajaeway-relay-home-");
		const token = await pairSlack(first, home);
		first.stop();
		runningServers.pop();

		const bindingsPath = join(dataDir, "bindings.json");
		const text = await readFile(bindingsPath, "utf8");
		expect(text).not.toContain(token);
		expect(text).not.toContain("gwrelay_v1.");
		expect((await stat(bindingsPath)).mode & 0o777).toBe(0o600);
		const stored = JSON.parse(text) as { version: number; bindings: Array<Record<string, unknown>> };
		expect(stored.version).toBe(1);
		expect(stored.bindings).toHaveLength(1);
		expect(stored.bindings[0]?.tokenHash).toBe(hashRelayToken(token));
		expect(stored.bindings[0]?.workspaceId).toBe("T_ACME");

		const restarted = await startRelay({ dataDir });
		const openRes = await fetch(`${restarted.baseUrl}/v1/connections/open`, {
			method: "POST",
			headers: { authorization: `Bearer ${token}` },
		});
		expect(openRes.status).toBe(200);
		const rejected = await fetch(`${restarted.baseUrl}/v1/connections/open`, {
			method: "POST",
			headers: { authorization: "Bearer gwrelay_v1.invalid.signature" },
		});
		expect(rejected.status).toBe(401);
		restarted.stop();
		runningServers.pop();

		const corrupt = "{ corrupt";
		await writeFile(bindingsPath, corrupt, { mode: 0o600 });
		expect(() =>
			startRelayServer({
				dataDir,
				slack: { clientId: "id", clientSecret: "secret", signingSecret: SLACK_SIGNING_SECRET },
				tokenSecret: RELAY_TOKEN_SECRET,
			}),
		).toThrow(/corrupt|refusing to start/);
		expect(await readFile(bindingsPath, "utf8")).toBe(corrupt);

		await writeFile(
			bindingsPath,
			JSON.stringify({ version: 1, bindings: [{ token, platform: "slack", workspaceId: "T_ACME" }] }),
			{ mode: 0o600 },
		);
		expect(() =>
			startRelayServer({
				dataDir,
				slack: { clientId: "id", clientSecret: "secret", signingSecret: SLACK_SIGNING_SECRET },
				tokenSecret: RELAY_TOKEN_SECRET,
			}),
		).toThrow(/tokenHash/);
	});

	test("retries an unacknowledged interactive envelope until the adapter acknowledges with the same envelope id", async () => {
		const relay = await startRelay({ pendingRetryIntervalMs: 20 });
		const home = await tempDir("gajaeway-relay-retry-home-");
		const token = await pairSlack(relay, home);

		const attempts: string[] = [];
		const socketMode = new SlackSocketMode(
			async (signal) => {
				const res = await fetch(`${relay.baseUrl}/v1/connections/open`, {
					method: "POST",
					headers: { authorization: `Bearer ${token}` },
					signal,
				});
				const body = (await res.json()) as { url: string };
				return { url: body.url };
			},
			{
				onEvent: (_event, envelope) => {
					attempts.push(envelope.envelope_id);
					if (attempts.length === 1) throw new Error("gateway send failed");
				},
				onSlashCommand: () => {},
			},
			{ log: { log: () => {}, error: () => {} } },
		);
		try {
			await socketMode.start();
			await waitUntil(() => socketMode.connected);
			const body = interactiveBody();
			const res = await fetch(`${relay.baseUrl}/v1/webhooks/slack/interactive`, {
				method: "POST",
				headers: slackHeaders(body, "application/x-www-form-urlencoded"),
				body,
			});
			expect(res.status).toBe(200);
			await waitUntil(() => attempts.length === 2 && relay.pendingEnvelopeCount() === 0);
			expect(attempts[0]).toBe(attempts[1]);
			expect(relay.acknowledgedEnvelopes()).toContain(attempts[0] as string);
		} finally {
			socketMode.stop();
		}
	});

	test("does not double-process an interactive response while the first handoff is still in flight", async () => {
		const relay = await startRelay({ pendingRetryIntervalMs: 10 });
		const home = await tempDir("gajaeway-relay-dedupe-home-");
		const token = await pairSlack(relay, home);

		let calls = 0;
		const socketMode = new SlackSocketMode(
			async (signal) => {
				const res = await fetch(`${relay.baseUrl}/v1/connections/open`, {
					method: "POST",
					headers: { authorization: `Bearer ${token}` },
					signal,
				});
				const body = (await res.json()) as { url: string };
				return { url: body.url };
			},
			{
				onEvent: async () => {
					calls++;
					await Bun.sleep(60);
				},
				onSlashCommand: () => {},
			},
			{ log: { log: () => {}, error: () => {} } },
		);
		try {
			await socketMode.start();
			await waitUntil(() => socketMode.connected);
			const body = interactiveBody("dedupe_action");
			const res = await fetch(`${relay.baseUrl}/v1/webhooks/slack/interactive`, {
				method: "POST",
				headers: slackHeaders(body, "application/x-www-form-urlencoded"),
				body,
			});
			expect(res.status).toBe(200);
			await waitUntil(() => relay.pendingEnvelopeCount() === 0);
			await Bun.sleep(50);
			expect(calls).toBe(1);
		} finally {
			socketMode.stop();
		}
	});

	test("rejects envelopes past count, byte, or retention limits with non-success", async () => {
		let nowMs = Date.now();
		const relay = await startRelay({
			now: () => nowMs,
			maxPendingEnvelopes: 1,
			maxPendingBytes: 1_000,
			pendingRetentionMs: 100,
			pendingRetryIntervalMs: 10_000,
		});
		const home = await tempDir("gajaeway-relay-limits-home-");
		const token = await pairSlack(relay, home);

		const socketMode = new SlackSocketMode(
			async (signal) => {
				const res = await fetch(`${relay.baseUrl}/v1/connections/open`, {
					method: "POST",
					headers: { authorization: `Bearer ${token}` },
					signal,
				});
				const body = (await res.json()) as { url: string };
				return { url: body.url };
			},
			{
				onEvent: () => new Promise(() => {}),
				onSlashCommand: () => {},
			},
			{ log: { log: () => {}, error: () => {} } },
		);
		try {
			await socketMode.start();
			await waitUntil(() => socketMode.connected);
			const ts = String(Math.floor(nowMs / 1000));
			const first = interactiveBody("first");
			const firstRes = await fetch(`${relay.baseUrl}/v1/webhooks/slack/interactive`, {
				method: "POST",
				headers: slackHeaders(first, "application/x-www-form-urlencoded", ts),
				body: first,
			});
			expect(firstRes.status).toBe(200);
			expect(relay.pendingEnvelopeCount()).toBe(1);

			const second = interactiveBody("second");
			const secondRes = await fetch(`${relay.baseUrl}/v1/webhooks/slack/interactive`, {
				method: "POST",
				headers: slackHeaders(second, "application/x-www-form-urlencoded", ts),
				body: second,
			});
			expect(secondRes.status).toBe(503);
			expect(await secondRes.json()).toMatchObject({ error: "relay_queue_full" });
			expect(relay.pendingEnvelopeCount()).toBe(1);

			nowMs += 200;
			const health = await fetch(`${relay.baseUrl}/healthz`);
			expect(health.status).toBe(200);
			expect(relay.pendingEnvelopeCount()).toBe(0);
		} finally {
			socketMode.stop();
		}

		const smallBytesRelay = await startRelay({ maxPendingBytes: 300, pendingRetryIntervalMs: 10_000 });
		const smallHome = await tempDir("gajaeway-relay-bytes-home-");
		const smallToken = await pairSlack(smallBytesRelay, smallHome);
		const smallSocket = new SlackSocketMode(
			async (signal) => {
				const res = await fetch(`${smallBytesRelay.baseUrl}/v1/connections/open`, {
					method: "POST",
					headers: { authorization: `Bearer ${smallToken}` },
					signal,
				});
				const body = (await res.json()) as { url: string };
				return { url: body.url };
			},
			{ onEvent: () => {}, onSlashCommand: () => {} },
			{ log: { log: () => {}, error: () => {} } },
		);
		try {
			await smallSocket.start();
			await waitUntil(() => smallSocket.connected);
			const largeBody = interactiveBody("x".repeat(2_000));
			const res = await fetch(`${smallBytesRelay.baseUrl}/v1/webhooks/slack/interactive`, {
				method: "POST",
				headers: slackHeaders(largeBody, "application/x-www-form-urlencoded"),
				body: largeBody,
			});
			expect(res.status).toBe(503);
			expect(await res.json()).toMatchObject({ error: "relay_queue_full" });
			expect(smallBytesRelay.pendingEnvelopeCount()).toBe(0);
		} finally {
			smallSocket.stop();
		}
	});

	test("returns 503 instead of silently accepting undelivered commands and interactive payloads while disconnected", async () => {
		const relay = await startRelay();
		const ts = String(Math.floor(Date.now() / 1000));
		const command = new URLSearchParams({
			team_id: "T_ACME",
			command: "/model",
			text: "gemini-4-neon-high",
		}).toString();
		const cmdRes = await fetch(`${relay.baseUrl}/v1/webhooks/slack/commands`, {
			method: "POST",
			headers: slackHeaders(command, "application/x-www-form-urlencoded", ts),
			body: command,
		});
		expect(cmdRes.status).toBe(503);
		const interactive = interactiveBody();
		const interactiveRes = await fetch(`${relay.baseUrl}/v1/webhooks/slack/interactive`, {
			method: "POST",
			headers: slackHeaders(interactive, "application/x-www-form-urlencoded", ts),
			body: interactive,
		});
		expect(interactiveRes.status).toBe(503);
		expect(relay.pendingEnvelopeCount()).toBe(0);
	});
});
