import { afterEach, describe, expect, test } from "bun:test";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { SlackSocketMode } from "../../adapter-slack/src/socket";
import { runConnect } from "../../cli/src/connect";
import { computeSlackSignature, signRelayToken } from "../src/security";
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

type RelayEnvelope = Record<string, unknown> & { readonly envelope_id: string };

interface RelayWsClient {
	readonly frames: Record<string, unknown>[];
	readonly envelopes: () => RelayEnvelope[];
	readonly sendAck: (envelopeId: string) => void;
	readonly close: () => void;
}

async function openRelayClient(relay: RunningRelayServer, token: string): Promise<RelayWsClient> {
	const openRes = await fetch(`${relay.baseUrl}/v1/connections/open`, {
		method: "POST",
		headers: { authorization: `Bearer ${token}` },
	});
	expect(openRes.status).toBe(200);
	const body = (await openRes.json()) as { ok: boolean; url: string };
	expect(body.ok).toBe(true);
	const ws = new WebSocket(body.url);
	const frames: Record<string, unknown>[] = [];
	ws.addEventListener("message", (event) => {
		try {
			frames.push(JSON.parse(String(event.data)) as Record<string, unknown>);
		} catch {
			// Ignore malformed frames in test diagnostics.
		}
	});
	await new Promise<void>((resolve, reject) => {
		ws.addEventListener("open", () => resolve(), { once: true });
		ws.addEventListener("error", () => reject(new Error("relay websocket failed to open")), { once: true });
	});
	const client: RelayWsClient = {
		frames,
		envelopes: () => frames.filter((frame): frame is RelayEnvelope => typeof frame.envelope_id === "string"),
		sendAck: (envelopeId) => ws.send(JSON.stringify({ envelope_id: envelopeId })),
		close: () => ws.close(),
	};
	await waitUntil(() => frames.some((frame) => frame.type === "hello"));
	return client;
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
		const relay = startRelayServer({
			slack: {
				clientId: "slack-client-id",
				clientSecret: "slack-client-secret",
				signingSecret: SLACK_SIGNING_SECRET,
			},
			tokenSecret: RELAY_TOKEN_SECRET,
			fetch: slackOAuthFetch,
			...config,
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

	test("reconnects across relay restart with the same HMAC token and rejects old tokens after the signing key changes", async () => {
		const first = await startRelay();
		const home = await tempDir("gajaeway-relay-restart-home-");
		const token = await pairSlack(first, home);
		first.stop();
		runningServers.pop();

		const restarted = await startRelay();
		const openRes = await fetch(`${restarted.baseUrl}/v1/connections/open`, {
			method: "POST",
			headers: { authorization: `Bearer ${token}` },
		});
		expect(openRes.status).toBe(200);
		expect(await openRes.json()).toMatchObject({ ok: true });

		const rejected = await fetch(`${restarted.baseUrl}/v1/connections/open`, {
			method: "POST",
			headers: { authorization: "Bearer gwrelay_v1.invalid.signature" },
		});
		expect(rejected.status).toBe(401);
		restarted.stop();
		runningServers.pop();

		const rotated = startRelayServer({
			slack: { clientId: "id", clientSecret: "secret", signingSecret: SLACK_SIGNING_SECRET },
			tokenSecret: "rotated-relay-token-secret",
			fetch: slackOAuthFetch,
		});
		runningServers.push(rotated);
		const staleRes = await fetch(`${rotated.baseUrl}/v1/connections/open`, {
			method: "POST",
			headers: { authorization: `Bearer ${token}` },
		});
		expect(staleRes.status).toBe(401);
		expect(await staleRes.json()).toEqual({ ok: false, error: "invalid_relay_token" });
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

	test("delivers each Slack envelope to one connection, retries only to that connection, and fails over only after it disconnects", async () => {
		const relay = await startRelay({ pendingRetryIntervalMs: 25 });
		const home = await tempDir("gajaeway-relay-single-home-");
		const token = await pairSlack(relay, home);

		const first = await openRelayClient(relay, token);
		const second = await openRelayClient(relay, token);
		let third: RelayWsClient | undefined;
		try {
			expect(relay.connectedCount()).toBe(2);

			const eventBody = JSON.stringify({
				type: "event_callback",
				team_id: "T_ACME",
				event_id: "Ev_single_1",
				event: { type: "message", channel: "C123", user: "U_OWNER_1", text: "one copy", ts: "1700000002.000100" },
			});
			const eventRes = await fetch(`${relay.baseUrl}/v1/webhooks/slack/events`, {
				method: "POST",
				headers: slackHeaders(eventBody, "application/json"),
				body: eventBody,
			});
			expect(eventRes.status).toBe(200);
			await waitUntil(() =>
				[first, second].some((client) => client.envelopes().some((envelope) => envelope.type === "events_api")),
			);
			const eventEnvelopes = [first, second].flatMap((client) =>
				client.envelopes().filter((envelope) => envelope.type === "events_api"),
			);
			const eventEnvelope = eventEnvelopes[0] as RelayEnvelope;
			expect(
				[first, second].filter((client) =>
					client.envelopes().some((envelope) => envelope.envelope_id === eventEnvelope.envelope_id),
				),
			).toHaveLength(1);
			const eventOwner =
				[first, second].find((client) =>
					client.envelopes().some((envelope) => envelope.envelope_id === eventEnvelope.envelope_id),
				) ?? first;
			eventOwner.sendAck(eventEnvelope.envelope_id);
			await waitUntil(
				() => relay.pendingEnvelopeCount() === 0 && relay.acknowledgedEnvelopes().includes(eventEnvelope.envelope_id),
			);

			const commandBody = new URLSearchParams({
				team_id: "T_ACME",
				channel_id: "C123",
				user_id: "U_OWNER_1",
				command: "/model",
				text: "one-command",
				trigger_id: "trig-single-1",
				response_url: "https://hooks.slack.com/commands/T/1/2",
			}).toString();
			const cmdRes = await fetch(`${relay.baseUrl}/v1/webhooks/slack/commands`, {
				method: "POST",
				headers: slackHeaders(commandBody, "application/x-www-form-urlencoded"),
				body: commandBody,
			});
			expect(cmdRes.status).toBe(200);
			await waitUntil(() =>
				[first, second].some((client) => client.envelopes().some((envelope) => envelope.type === "slash_commands")),
			);
			const commandEnvelopes = [first, second].flatMap((client) =>
				client.envelopes().filter((envelope) => envelope.type === "slash_commands"),
			);
			const commandEnvelope = commandEnvelopes[0] as RelayEnvelope;
			expect(
				[first, second].filter((client) =>
					client.envelopes().some((envelope) => envelope.envelope_id === commandEnvelope.envelope_id),
				),
			).toHaveLength(1);
			const commandOwner =
				[first, second].find((client) =>
					client.envelopes().some((envelope) => envelope.envelope_id === commandEnvelope.envelope_id),
				) ?? first;
			commandOwner.sendAck(commandEnvelope.envelope_id);
			await waitUntil(
				() => relay.pendingEnvelopeCount() === 0 && relay.acknowledgedEnvelopes().includes(commandEnvelope.envelope_id),
			);

			const interactiveBody = new URLSearchParams({
				payload: JSON.stringify({
					type: "block_actions",
					team: { id: "T_ACME" },
					actions: [{ action_id: "single_delivery", value: "yes" }],
				}),
			}).toString();
			const interactiveRes = await fetch(`${relay.baseUrl}/v1/webhooks/slack/interactive`, {
				method: "POST",
				headers: slackHeaders(interactiveBody, "application/x-www-form-urlencoded"),
				body: interactiveBody,
			});
			expect(interactiveRes.status).toBe(200);
			await waitUntil(() =>
				[first, second].some((client) => client.envelopes().some((envelope) => envelope.type === "interactive")),
			);
			const interactiveEnvelopes = [first, second].flatMap((client) =>
				client.envelopes().filter((envelope) => envelope.type === "interactive"),
			);
			const interactiveEnvelope = interactiveEnvelopes[0] as RelayEnvelope;
			const interactiveReceivers = [first, second].filter((client) =>
				client.envelopes().some((envelope) => envelope.envelope_id === interactiveEnvelope.envelope_id),
			);
			expect(interactiveReceivers).toHaveLength(1);
			const interactiveOwner = interactiveReceivers[0] as RelayWsClient;
			const interactiveOther = interactiveOwner === first ? second : first;
			expect(relay.pendingEnvelopeCount()).toBe(1);

			// Retransmission must stay on the assigned connection, never the sibling.
			const ownerCountBeforeRetry = interactiveOwner.envelopes().length;
			const siblingCountBeforeRetry = interactiveOther.envelopes().length;
			await waitUntil(() => interactiveOwner.envelopes().length > ownerCountBeforeRetry);
			await Bun.sleep(40);
			expect(interactiveOther.envelopes().length).toBe(siblingCountBeforeRetry);
			for (const envelope of interactiveOwner.envelopes()) {
				if (envelope.envelope_id === interactiveEnvelope.envelope_id) expect(envelope.type).toBe("interactive");
			}

			// A fresh connection must not steal the live connection's pending envelope.
			third = await openRelayClient(relay, token);
			await Bun.sleep(80);
			expect(third.envelopes()).toHaveLength(0);
			expect(interactiveOther.envelopes().length).toBe(siblingCountBeforeRetry);

			// Acknowledgements from any connection other than the assignee are ignored.
			interactiveOther.sendAck(interactiveEnvelope.envelope_id);
			await Bun.sleep(40);
			expect(relay.pendingEnvelopeCount()).toBe(1);
			expect(relay.acknowledgedEnvelopes()).not.toContain(interactiveEnvelope.envelope_id);

			// Once the assigned connection disconnects, the envelope fails over to exactly one survivor.
			interactiveOwner.close();
			await waitUntil(() => relay.connectedCount() === 2);
			await waitUntil(() =>
				[interactiveOther, third as RelayWsClient].some((client) =>
					client.envelopes().some((envelope) => envelope.envelope_id === interactiveEnvelope.envelope_id),
				),
			);
			await Bun.sleep(60);
			const receivers = [interactiveOther, third as RelayWsClient].filter((client) =>
				client.envelopes().some((envelope) => envelope.envelope_id === interactiveEnvelope.envelope_id),
			);
			expect(receivers).toHaveLength(1);
			const failoverOwner = receivers[0] as RelayWsClient;
			failoverOwner.sendAck(interactiveEnvelope.envelope_id);
			await waitUntil(
				() =>
					relay.pendingEnvelopeCount() === 0 && relay.acknowledgedEnvelopes().includes(interactiveEnvelope.envelope_id),
			);
		} finally {
			first.close();
			second.close();
			third?.close();
		}
	});

	test("a workspace that fills its queue does not block deliveries to another workspace", async () => {
		const relay = await startRelay({ maxPendingEnvelopes: 1, pendingRetryIntervalMs: 10_000 });
		const tokenFor = (workspaceId: string) =>
			signRelayToken({ platform: "slack", workspaceId, iat: Math.floor(Date.now() / 1000) }, RELAY_TOKEN_SECRET);
		const stalled = await openRelayClient(relay, tokenFor("T_STALLED"));
		const healthy = await openRelayClient(relay, tokenFor("T_HEALTHY"));
		const sendCommand = async (teamId: string): Promise<number> => {
			const body = new URLSearchParams({ team_id: teamId, command: "/model", text: "show" }).toString();
			const res = await fetch(`${relay.baseUrl}/v1/webhooks/slack/commands`, {
				method: "POST",
				headers: slackHeaders(body, "application/x-www-form-urlencoded"),
				body,
			});
			return res.status;
		};
		try {
			expect(await sendCommand("T_STALLED")).toBe(200);
			expect(await sendCommand("T_STALLED")).toBe(503);
			expect(await sendCommand("T_HEALTHY")).toBe(200);
			await waitUntil(() => healthy.envelopes().length === 1);
			expect(stalled.envelopes()).toHaveLength(1);
		} finally {
			stalled.close();
			healthy.close();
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
