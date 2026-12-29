import { afterEach, describe, expect, test } from "bun:test";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { SlackSocketMode, type WebSocketLike } from "../../adapter-slack/src/socket";
import { runConnect } from "../../cli/src/connect";
import { relayConfigFromEnv } from "../src/main";
import { computeSlackSignature, signRelayToken, verifyRelayToken } from "../src/security";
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

function extractUserCode(logs: readonly string[]): string {
	const match = logs.join("\n").match(/verification code from your terminal: ([A-Z0-9]{4}-[A-Z0-9]{4})/);
	expect(match?.[1]).toBeTruthy();
	return match?.[1] as string;
}

function cookiePairFromResponse(res: Response): string {
	const setCookie = res.headers.get("set-cookie");
	expect(setCookie).toBeTruthy();
	return (setCookie as string).split(";")[0] as string;
}

async function createSlackSession(relay: RunningRelayServer): Promise<{
	sessionId: string;
	pollSecret: string;
	userCode: string;
	verificationUrl: string;
}> {
	const res = await fetch(`${relay.baseUrl}/v1/connect/sessions`, {
		method: "POST",
		headers: { "content-type": "application/json" },
		body: JSON.stringify({ platform: "slack" }),
	});
	expect(res.status).toBe(201);
	return (await res.json()) as {
		sessionId: string;
		pollSecret: string;
		userCode: string;
		verificationUrl: string;
	};
}

async function submitDeviceCode(verificationUrl: string, userCode: string, origin: string): Promise<Response> {
	return fetch(verificationUrl, {
		method: "POST",
		headers: {
			"content-type": "application/x-www-form-urlencoded",
			origin,
		},
		body: new URLSearchParams({ user_code: userCode }).toString(),
		redirect: "manual",
	});
}

async function pollConnectSession(
	relay: RunningRelayServer,
	sessionId: string,
	pollSecret: string,
): Promise<{ readonly status: number; readonly body: Record<string, unknown> }> {
	const res = await fetch(`${relay.baseUrl}/v1/connect/sessions/${encodeURIComponent(sessionId)}`, {
		headers: { authorization: `Bearer ${pollSecret}` },
	});
	return { status: res.status, body: (await res.json().catch(() => ({}))) as Record<string, unknown> };
}

function wrapWebSocket(real: WebSocket, interceptSend: (data: string) => boolean): WebSocketLike {
	return {
		send(data: string) {
			if (!interceptSend(data)) real.send(data);
		},
		close(code?: number, reason?: string) {
			real.close(code, reason);
		},
		get onopen() {
			return real.onopen as WebSocketLike["onopen"];
		},
		set onopen(value) {
			real.onopen = value as unknown as typeof real.onopen;
		},
		get onmessage() {
			return real.onmessage as WebSocketLike["onmessage"];
		},
		set onmessage(value) {
			real.onmessage = value as unknown as typeof real.onmessage;
		},
		get onclose() {
			return real.onclose as WebSocketLike["onclose"];
		},
		set onclose(value) {
			real.onclose = value as unknown as typeof real.onclose;
		},
		get onerror() {
			return real.onerror as WebSocketLike["onerror"];
		},
		set onerror(value) {
			real.onerror = value as unknown as typeof real.onerror;
		},
		addEventListener(type, listener) {
			real.addEventListener(type, listener as EventListener);
		},
		ping(data?: string) {
			const ping = (real as unknown as { ping?: (payload?: string) => void }).ping;
			if (ping) ping.call(real, data);
		},
	};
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

	async function startRelay(config: Partial<RelayServerConfig> = {}): Promise<RunningRelayServer> {
		const base: RelayServerConfig = {
			slack: {
				clientId: "slack-client-id",
				clientSecret: "slack-client-secret",
				signingSecret: SLACK_SIGNING_SECRET,
			},
			tokenSecret: RELAY_TOKEN_SECRET,
			fetch: slackOAuthFetch,
		};
		const relay = startRelayServer({ ...base, ...config });
		runningServers.push(relay);
		return relay;
	}

	async function pairSlack(relay: RunningRelayServer, home: string): Promise<string> {
		const logs: string[] = [];
		await runConnect(["slack", "--relay-url", relay.baseUrl], {
			home,
			pollIntervalMs: 10,
			log: (line) => logs.push(line),
			openUrl: async (verificationUrl) => {
				const verifyRes = await submitDeviceCode(verificationUrl, extractUserCode(logs), new URL(relay.baseUrl).origin);
				expect(verifyRes.status).toBe(302);
				const cookie = cookiePairFromResponse(verifyRes);
				const location = new URL(verifyRes.headers.get("location") as string);
				expect(location.origin).toBe("https://slack.com");
				const state = location.searchParams.get("state") as string;
				const cbRes = await fetch(
					`${relay.baseUrl}/v1/oauth/slack/callback?code=oauth-code-123&state=${encodeURIComponent(state)}`,
					{ headers: { cookie } },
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

	test("waits for the assigned adapter ACK before returning 200 and times out with 503", async () => {
		const relay = await startRelay({ ackTimeoutMs: 120 });
		const home = await tempDir("gajaeway-relay-ack-home-");
		const token = await pairSlack(relay, home);
		const client = await openRelayClient(relay, token);
		try {
			const body = interactiveBody("ack_before_200");
			let settled = false;
			const pendingRes = fetch(`${relay.baseUrl}/v1/webhooks/slack/interactive`, {
				method: "POST",
				headers: slackHeaders(body, "application/x-www-form-urlencoded"),
				body,
			}).then((res) => {
				settled = true;
				return res;
			});
			await waitUntil(() => client.envelopes().some((envelope) => envelope.type === "interactive"));
			const envelope = client.envelopes().find((item) => item.type === "interactive") as RelayEnvelope;
			await Bun.sleep(20);
			expect(settled).toBe(false);
			client.sendAck(envelope.envelope_id);
			expect((await pendingRes).status).toBe(200);
			expect(relay.acknowledgedEnvelopes()).toContain(envelope.envelope_id);

			const timeoutBody = interactiveBody("ack_timeout");
			const timeoutRes = await fetch(`${relay.baseUrl}/v1/webhooks/slack/interactive`, {
				method: "POST",
				headers: slackHeaders(timeoutBody, "application/x-www-form-urlencoded"),
				body: timeoutBody,
			});
			expect(timeoutRes.status).toBe(503);
			expect(await timeoutRes.json()).toEqual({ ok: false, error: "adapter_ack_unavailable" });
			await waitUntil(() => client.envelopes().filter((item) => item.type === "interactive").length >= 2);
		} finally {
			client.close();
		}
	});

	test("does not double-process an interactive response while the first handoff is still in flight", async () => {
		const relay = await startRelay({ ackTimeoutMs: 500 });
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
			await Bun.sleep(50);
			expect(calls).toBe(1);
		} finally {
			socketMode.stop();
		}
	});

	test("returns 503 immediately when the assigned connection disconnects before acknowledging, even with another connection live", async () => {
		const relay = await startRelay({ ackTimeoutMs: 10_000 });
		const home = await tempDir("gajaeway-relay-disconnect-home-");
		const token = await pairSlack(relay, home);
		const first = await openRelayClient(relay, token);
		const second = await openRelayClient(relay, token);
		try {
			const body = interactiveBody("disconnect_before_ack");
			const startedAt = Date.now();
			const resPromise = fetch(`${relay.baseUrl}/v1/webhooks/slack/interactive`, {
				method: "POST",
				headers: slackHeaders(body, "application/x-www-form-urlencoded"),
				body,
			});
			const receives = (client: RelayWsClient) =>
				client.envelopes().some((envelope) => envelope.type === "interactive");
			await waitUntil(() => receives(first) || receives(second));
			const owner = receives(first) ? first : second;
			const survivor = owner === first ? second : first;
			owner.close();
			const res = await resPromise;
			expect(res.status).toBe(503);
			expect(Date.now() - startedAt).toBeLessThan(1_000);
			expect(survivor.envelopes().some((envelope) => envelope.type === "interactive")).toBe(false);
		} finally {
			first.close();
			second.close();
		}
	});

	test("delivers each Slack envelope to exactly one connection and accepts only that connection's ACK", async () => {
		const relay = await startRelay({ ackTimeoutMs: 1_000 });
		const home = await tempDir("gajaeway-relay-single-home-");
		const token = await pairSlack(relay, home);

		const first = await openRelayClient(relay, token);
		const second = await openRelayClient(relay, token);
		try {
			expect(relay.connectedCount()).toBe(2);

			const assertSingleDelivery = async (
				type: "events_api" | "slash_commands" | "interactive",
				path: "events" | "commands" | "interactive",
				body: string,
				contentType: string,
			): Promise<void> => {
				const resPromise = fetch(`${relay.baseUrl}/v1/webhooks/slack/${path}`, {
					method: "POST",
					headers: slackHeaders(body, contentType),
					body,
				});
				await waitUntil(() =>
					[first, second].some((client) => client.envelopes().some((envelope) => envelope.type === type)),
				);
				const envelopes = [first, second].flatMap((client) =>
					client.envelopes().filter((envelope) => envelope.type === type),
				);
				expect(envelopes).toHaveLength(1);
				const envelope = envelopes[0] as RelayEnvelope;
				const receivers = [first, second].filter((client) =>
					client.envelopes().some((item) => item.envelope_id === envelope.envelope_id),
				);
				expect(receivers).toHaveLength(1);
				const owner = receivers[0] as RelayWsClient;
				const other = owner === first ? second : first;

				// Acknowledgements from any connection other than the assignee are ignored.
				other.sendAck(envelope.envelope_id);
				await Bun.sleep(30);
				expect(relay.acknowledgedEnvelopes()).not.toContain(envelope.envelope_id);

				owner.sendAck(envelope.envelope_id);
				const res = await resPromise;
				expect(res.status).toBe(200);
				expect(relay.acknowledgedEnvelopes()).toContain(envelope.envelope_id);
			};

			const eventBody = JSON.stringify({
				type: "event_callback",
				team_id: "T_ACME",
				event_id: "Ev_single_1",
				event: {
					type: "message",
					channel: "C123",
					user: "U_OWNER_1",
					text: "one copy",
					ts: "1700000002.000100",
				},
			});
			await assertSingleDelivery("events_api", "events", eventBody, "application/json");

			const commandBody = new URLSearchParams({
				team_id: "T_ACME",
				channel_id: "C123",
				user_id: "U_OWNER_1",
				command: "/model",
				text: "one-command",
				trigger_id: "trig-single-1",
				response_url: "https://hooks.slack.com/commands/T/1/2",
			}).toString();
			await assertSingleDelivery("slash_commands", "commands", commandBody, "application/x-www-form-urlencoded");

			const interactiveBody = new URLSearchParams({
				payload: JSON.stringify({
					type: "block_actions",
					team: { id: "T_ACME" },
					actions: [{ action_id: "single_delivery", value: "yes" }],
				}),
			}).toString();
			await assertSingleDelivery("interactive", "interactive", interactiveBody, "application/x-www-form-urlencoded");
		} finally {
			first.close();
			second.close();
		}
	});

	test("adapter deduplicates by event_id when Slack retries with a new envelope_id after a timed-out ACK", async () => {
		const relay = await startRelay({ ackTimeoutMs: 40 });
		const token = signRelayToken(
			{ platform: "slack", workspaceId: "T_ACME", iat: Math.floor(Date.now() / 1000) },
			RELAY_TOKEN_SECRET,
		);
		let dropFirstAck = true;
		const ackedEnvelopeIds: string[] = [];
		const dispatchedEnvelopeIds: string[] = [];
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
					dispatchedEnvelopeIds.push(envelope.envelope_id);
				},
				onSlashCommand: () => {},
			},
			{
				factory: (url) =>
					wrapWebSocket(new WebSocket(url), (data) => {
						try {
							const frame = JSON.parse(data) as { envelope_id?: unknown };
							if (typeof frame.envelope_id === "string") {
								ackedEnvelopeIds.push(frame.envelope_id);
								if (dropFirstAck) {
									dropFirstAck = false;
									return true;
								}
							}
						} catch {
							// Not an ACK frame.
						}
						return false;
					}),
				log: { log: () => {}, error: () => {} },
			},
		);
		try {
			await socketMode.start();
			await waitUntil(() => socketMode.connected);
			const eventBody = JSON.stringify({
				type: "event_callback",
				team_id: "T_ACME",
				event_id: "Ev_retry_dedupe",
				event: { type: "message", channel: "C123", user: "U_OWNER_1", text: "one turn", ts: "1700000003.000100" },
			});
			const firstRes = await fetch(`${relay.baseUrl}/v1/webhooks/slack/events`, {
				method: "POST",
				headers: slackHeaders(eventBody, "application/json"),
				body: eventBody,
			});
			expect(firstRes.status).toBe(503);
			expect(dispatchedEnvelopeIds).toHaveLength(1);

			const retryRes = await fetch(`${relay.baseUrl}/v1/webhooks/slack/events`, {
				method: "POST",
				headers: slackHeaders(eventBody, "application/json"),
				body: eventBody,
			});
			expect(retryRes.status).toBe(200);
			const retryBody = (await retryRes.json()) as { envelopeId?: string };
			expect(dispatchedEnvelopeIds).toHaveLength(1);
			expect(ackedEnvelopeIds).toHaveLength(2);
			expect(new Set(ackedEnvelopeIds).size).toBe(2);
			expect(retryBody.envelopeId).toBe(ackedEnvelopeIds[1] as string);
		} finally {
			socketMode.stop();
		}
	});

	test("a pending webhook for one workspace does not block deliveries to another workspace", async () => {
		const relay = await startRelay({ ackTimeoutMs: 5_000 });
		const tokenFor = (workspaceId: string) =>
			signRelayToken({ platform: "slack", workspaceId, iat: Math.floor(Date.now() / 1000) }, RELAY_TOKEN_SECRET);
		const stalled = await openRelayClient(relay, tokenFor("T_STALLED"));
		const healthy = await openRelayClient(relay, tokenFor("T_HEALTHY"));
		const sendCommand = (teamId: string): Promise<Response> => {
			const body = new URLSearchParams({ team_id: teamId, command: "/model", text: "show" }).toString();
			return fetch(`${relay.baseUrl}/v1/webhooks/slack/commands`, {
				method: "POST",
				headers: slackHeaders(body, "application/x-www-form-urlencoded"),
				body,
			});
		};
		try {
			const stalledPromise = sendCommand("T_STALLED");
			await waitUntil(() => stalled.envelopes().length === 1);
			const healthyPromise = sendCommand("T_HEALTHY");
			await waitUntil(() => healthy.envelopes().length === 1);
			healthy.sendAck((healthy.envelopes()[0] as RelayEnvelope).envelope_id);
			expect((await healthyPromise).status).toBe(200);
			stalled.sendAck((stalled.envelopes()[0] as RelayEnvelope).envelope_id);
			expect((await stalledPromise).status).toBe(200);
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
	});

	test("does not exchange OAuth code or consume state when callback lacks the verifier browser cookie", async () => {
		let exchangeCalls = 0;
		const relay = await startRelay({
			fetch: async (url) => {
				exchangeCalls++;
				return slackOAuthFetch(url);
			},
		});
		const session = await createSlackSession(relay);
		const verifyRes = await submitDeviceCode(session.verificationUrl, session.userCode, new URL(relay.baseUrl).origin);
		expect(verifyRes.status).toBe(302);
		const cookie = cookiePairFromResponse(verifyRes);
		const location = new URL(verifyRes.headers.get("location") as string);
		expect(location.origin).toBe("https://slack.com");
		const state = location.searchParams.get("state") as string;
		const callbackUrl = `${relay.baseUrl}/v1/oauth/slack/callback?code=oauth-code-123&state=${encodeURIComponent(state)}`;

		const missingCookie = await fetch(callbackUrl);
		expect(missingCookie.status).toBe(403);
		expect(exchangeCalls).toBe(0);

		const cookieName = cookie.split("=")[0] as string;
		const wrongCookie = await fetch(callbackUrl, { headers: { cookie: `${cookieName}=wrong-secret` } });
		expect(wrongCookie.status).toBe(403);
		expect(exchangeCalls).toBe(0);

		const stillPending = await pollConnectSession(relay, session.sessionId, session.pollSecret);
		expect(stillPending.status).toBe(200);
		expect(stillPending.body).toEqual({ status: "pending" });

		// Rejected callbacks must not have consumed OAuth state or failed the session.
		const okRes = await fetch(callbackUrl, { headers: { cookie } });
		expect(okRes.status).toBe(200);
		expect(exchangeCalls).toBe(1);
		const completed = await pollConnectSession(relay, session.sessionId, session.pollSecret);
		expect(completed.status).toBe(200);
		expect(completed.body.status).toBe("completed");
		expect(completed.body.credentials).toMatchObject({
			platform: "slack",
			botToken: SLACK_BOT_TOKEN,
			workspaceId: "T_ACME",
		});
	});

	test("rejects verify POST from foreign, missing, or null Origin and accepts the relay origin", async () => {
		const relay = await startRelay();
		const session = await createSlackSession(relay);
		const body = new URLSearchParams({ user_code: session.userCode }).toString();
		const origins: Array<string | undefined> = [undefined, "null", "https://evil.example"];
		for (const origin of origins) {
			const headers: Record<string, string> = { "content-type": "application/x-www-form-urlencoded" };
			if (origin !== undefined) headers.origin = origin;
			const res = await fetch(session.verificationUrl, {
				method: "POST",
				headers,
				body,
				redirect: "manual",
			});
			expect(res.status).toBe(403);
			expect(res.headers.get("set-cookie")).toBeNull();
		}
		const stillPending = await pollConnectSession(relay, session.sessionId, session.pollSecret);
		expect(stillPending.body).toEqual({ status: "pending" });

		const verifyRes = await submitDeviceCode(session.verificationUrl, session.userCode, new URL(relay.baseUrl).origin);
		expect(verifyRes.status).toBe(302);
		const cookie = cookiePairFromResponse(verifyRes);
		const state = new URL(verifyRes.headers.get("location") as string).searchParams.get("state") as string;
		const cbRes = await fetch(
			`${relay.baseUrl}/v1/oauth/slack/callback?code=oauth-code-123&state=${encodeURIComponent(state)}`,
			{ headers: { cookie } },
		);
		expect(cbRes.status).toBe(200);
		const completed = await pollConnectSession(relay, session.sessionId, session.pollSecret);
		expect(completed.body.status).toBe("completed");
	});

	test("compares verify Origin against configured publicBaseUrl behind a proxy and sets a Secure __Host- cookie", async () => {
		const relay = await startRelay({ publicBaseUrl: "https://relay.example.com" });
		const localBase = `http://127.0.0.1:${relay.server.port}`;
		const createRes = await fetch(`${localBase}/v1/connect/sessions`, {
			method: "POST",
			headers: { "content-type": "application/json" },
			body: JSON.stringify({ platform: "slack" }),
		});
		expect(createRes.status).toBe(201);
		const session = (await createRes.json()) as {
			sessionId: string;
			pollSecret: string;
			userCode: string;
			verificationUrl: string;
		};
		expect(session.verificationUrl).toBe("https://relay.example.com/v1/oauth/slack/verify");
		const localVerifyUrl = `${localBase}${new URL(session.verificationUrl).pathname}`;
		const body = new URLSearchParams({ user_code: session.userCode }).toString();

		const requestOriginRes = await fetch(localVerifyUrl, {
			method: "POST",
			headers: { "content-type": "application/x-www-form-urlencoded", origin: localBase },
			body,
			redirect: "manual",
		});
		expect(requestOriginRes.status).toBe(403);

		const verifyRes = await fetch(localVerifyUrl, {
			method: "POST",
			headers: { "content-type": "application/x-www-form-urlencoded", origin: "https://relay.example.com" },
			body,
			redirect: "manual",
		});
		expect(verifyRes.status).toBe(302);
		const setCookie = verifyRes.headers.get("set-cookie") as string;
		expect(setCookie).toMatch(/^__Host-gwrelay_browser_[0-9a-f]{24}=/);
		expect(setCookie).toContain("Secure");
		expect(setCookie).toContain("HttpOnly");
		expect(setCookie).toContain("SameSite=Lax");
		const cookie = setCookie.split(";")[0] as string;
		const state = new URL(verifyRes.headers.get("location") as string).searchParams.get("state") as string;
		const cbRes = await fetch(
			`${localBase}/v1/oauth/slack/callback?code=oauth-code-123&state=${encodeURIComponent(state)}`,
			{ headers: { cookie } },
		);
		expect(cbRes.status).toBe(200);
		const pollRes = await fetch(`${localBase}/v1/connect/sessions/${encodeURIComponent(session.sessionId)}`, {
			headers: { authorization: `Bearer ${session.pollSecret}` },
		});
		expect(((await pollRes.json()) as { status?: string }).status).toBe("completed");
	});

	test("escapes callback error parameters and Slack errors, and serves the verify page with frame-ancestors CSP", async () => {
		const relay = await startRelay();
		const page = await fetch(`${relay.baseUrl}/v1/oauth/slack/verify`);
		expect(page.status).toBe(200);
		expect(page.headers.get("content-security-policy")).toContain("frame-ancestors 'none'");

		const session = await createSlackSession(relay);
		const verifyRes = await submitDeviceCode(session.verificationUrl, session.userCode, new URL(relay.baseUrl).origin);
		const cookie = cookiePairFromResponse(verifyRes);
		const state = new URL(verifyRes.headers.get("location") as string).searchParams.get("state") as string;
		const errorRes = await fetch(
			`${relay.baseUrl}/v1/oauth/slack/callback?error=${encodeURIComponent('<script>alert("x")</script>')}&state=${encodeURIComponent(state)}`,
			{ headers: { cookie } },
		);
		expect(errorRes.status).toBe(400);
		const errorBody = await errorRes.text();
		expect(errorBody).not.toContain("<script>");
		expect(errorBody).toContain("&lt;script&gt;alert(&quot;x&quot;)&lt;/script&gt;");

		const errorRelay = await startRelay({
			fetch: async () =>
				new Response(JSON.stringify({ ok: false, error: '<img src=x onerror="alert(1)">' }), {
					status: 200,
					headers: { "content-type": "application/json" },
				}),
		});
		const session2 = await createSlackSession(errorRelay);
		const verify2 = await submitDeviceCode(
			session2.verificationUrl,
			session2.userCode,
			new URL(errorRelay.baseUrl).origin,
		);
		const cookie2 = cookiePairFromResponse(verify2);
		const state2 = new URL(verify2.headers.get("location") as string).searchParams.get("state") as string;
		const exchangeErr = await fetch(
			`${errorRelay.baseUrl}/v1/oauth/slack/callback?code=oauth-code-123&state=${encodeURIComponent(state2)}`,
			{ headers: { cookie: cookie2 } },
		);
		expect(exchangeErr.status).toBe(502);
		const exchangeBody = await exchangeErr.text();
		expect(exchangeBody).not.toContain("<img");
		expect(exchangeBody).toContain("&lt;img src=x onerror=&quot;alert(1)&quot;&gt;");
	});

	test("caps active pairing sessions, rejects overflow without evicting, and admits new sessions after expiry", async () => {
		const MAX_PAIRING_SESSIONS = 1024;
		let clock = 1_700_000_000_000;
		const relay = await startRelay({
			now: () => clock,
			pairingAdmissionLimit: { maxRequestsPerSource: MAX_PAIRING_SESSIONS + 10, windowMs: 60 * 60_000 },
		});
		const sessions: Array<{ sessionId: string; pollSecret: string }> = [];
		for (let i = 0; i < MAX_PAIRING_SESSIONS; i++) {
			const session = await createSlackSession(relay);
			sessions.push(session);
		}
		const overflow = await fetch(`${relay.baseUrl}/v1/connect/sessions`, {
			method: "POST",
			headers: { "content-type": "application/json" },
			body: JSON.stringify({ platform: "slack" }),
		});
		expect(overflow.status).toBe(429);
		expect(await overflow.json()).toEqual({ error: "too_many_pairing_sessions" });

		const first = sessions[0] as { sessionId: string; pollSecret: string };
		const stillPending = await pollConnectSession(relay, first.sessionId, first.pollSecret);
		expect(stillPending.status).toBe(200);
		expect(stillPending.body).toEqual({ status: "pending" });

		clock += 10 * 60_000 + 1;
		const afterExpiry = await fetch(`${relay.baseUrl}/v1/connect/sessions`, {
			method: "POST",
			headers: { "content-type": "application/json" },
			body: JSON.stringify({ platform: "slack" }),
		});
		expect(afterExpiry.status).toBe(201);
	});

	test("existing pairing sessions still complete normally when the cap has been reached", async () => {
		const MAX_PAIRING_SESSIONS = 1024;
		const relay = await startRelay({
			pairingAdmissionLimit: { maxRequestsPerSource: MAX_PAIRING_SESSIONS + 10, windowMs: 60 * 60_000 },
		});
		let first: Awaited<ReturnType<typeof createSlackSession>> | undefined;
		for (let i = 0; i < MAX_PAIRING_SESSIONS; i++) {
			const session = await createSlackSession(relay);
			if (i === 0) first = session;
		}
		const overflow = await fetch(`${relay.baseUrl}/v1/connect/sessions`, {
			method: "POST",
			headers: { "content-type": "application/json" },
			body: JSON.stringify({ platform: "slack" }),
		});
		expect(overflow.status).toBe(429);

		const session = first as Awaited<ReturnType<typeof createSlackSession>>;
		const verifyRes = await submitDeviceCode(session.verificationUrl, session.userCode, new URL(relay.baseUrl).origin);
		expect(verifyRes.status).toBe(302);
		const cookie = cookiePairFromResponse(verifyRes);
		const state = new URL(verifyRes.headers.get("location") as string).searchParams.get("state") as string;
		const cbRes = await fetch(
			`${relay.baseUrl}/v1/oauth/slack/callback?code=oauth-code-123&state=${encodeURIComponent(state)}`,
			{ headers: { cookie } },
		);
		expect(cbRes.status).toBe(200);
		const completed = await pollConnectSession(relay, session.sessionId, session.pollSecret);
		expect(completed.status).toBe(200);
		expect(completed.body.status).toBe("completed");
	});

	test("rate-limits pairing session creation per source before exhausting global pairing slots", async () => {
		const MAX_REQUESTS_PER_SOURCE = 3;
		const relay = await startRelay({
			hostname: "::",
			pairingAdmissionLimit: { maxRequestsPerSource: MAX_REQUESTS_PER_SOURCE, windowMs: 60_000 },
		});
		const port = relay.server.port;
		const firstSource = `http://127.0.0.1:${port}`;
		const secondSource = `http://[::1]:${port}`;
		const createFrom = (base: string, headers: Record<string, string> = {}) =>
			fetch(`${base}/v1/connect/sessions`, {
				method: "POST",
				headers: { "content-type": "application/json", ...headers },
				body: JSON.stringify({ platform: "slack" }),
			});

		for (let i = 0; i < MAX_REQUESTS_PER_SOURCE; i++) {
			expect((await createFrom(firstSource)).status).toBe(201);
		}
		const blocked = await createFrom(firstSource);
		expect(blocked.status).toBe(429);
		expect(await blocked.json()).toEqual({ error: "too_many_session_requests" });
		expect(blocked.headers.get("retry-after")).toBeTruthy();

		// Spoofable forwarding headers must not reset or escape the per-source bucket.
		const spoofed = await createFrom(firstSource, { "x-forwarded-for": "203.0.113.9", "x-real-ip": "203.0.113.9" });
		expect(spoofed.status).toBe(429);

		// A genuinely different peer address still gets an allocation.
		expect((await createFrom(secondSource)).status).toBe(201);
	});

	test("limits each client behind a trusted proxy separately and ignores client-supplied entries", async () => {
		const relay = await startRelay({
			clientIpHeader: "x-forwarded-for",
			pairingAdmissionLimit: { maxRequestsPerSource: 1, windowMs: 60_000 },
		});
		const createAs = async (forwarded?: string) =>
			(
				await fetch(`${relay.baseUrl}/v1/connect/sessions`, {
					method: "POST",
					headers: {
						"content-type": "application/json",
						...(forwarded === undefined ? {} : { "x-forwarded-for": forwarded }),
					},
					body: JSON.stringify({ platform: "slack" }),
				})
			).status;

		expect(await createAs("203.0.113.1")).toBe(201);
		expect(await createAs("203.0.113.1")).toBe(429);
		expect(await createAs("203.0.113.2")).toBe(201);
		// Only the last entry comes from the proxy; a forged first entry changes nothing.
		expect(await createAs("198.51.100.7, 203.0.113.1")).toBe(429);
		// One /64 is one client.
		expect(await createAs("2001:db8:1:2::1")).toBe(201);
		expect(await createAs("2001:db8:1:2:ffff::9")).toBe(429);
		expect(await createAs("2001:db8:1:3::1")).toBe(201);
		// Missing and malformed values share one limit instead of escaping it.
		expect(await createAs()).toBe(201);
		expect(await createAs("not-an-address")).toBe(429);
	});

	test("requires a client address header when the public URL implies a TLS proxy", () => {
		const names = [
			"GAJAEWAY_RELAY_TOKEN_SECRET",
			"GAJAEWAY_RELAY_SLACK_SIGNING_SECRET",
			"GAJAEWAY_RELAY_PUBLIC_URL",
			"GAJAEWAY_RELAY_CLIENT_IP_HEADER",
		];
		const saved = names.map((name) => [name, process.env[name]] as const);
		try {
			for (const name of names) delete process.env[name];
			process.env.GAJAEWAY_RELAY_TOKEN_SECRET = "relay-token-secret-for-env-test";
			process.env.GAJAEWAY_RELAY_PUBLIC_URL = "https://relay.example.com";
			expect(() => relayConfigFromEnv()).toThrow(/GAJAEWAY_RELAY_CLIENT_IP_HEADER is required/);
			process.env.GAJAEWAY_RELAY_CLIENT_IP_HEADER = "X-Forwarded-For";
			expect(relayConfigFromEnv().clientIpHeader).toBe("x-forwarded-for");
		} finally {
			for (const [name, value] of saved) {
				if (value === undefined) delete process.env[name];
				else process.env[name] = value;
			}
		}
	});

	test("rejects re-verification and duplicate callbacks while the OAuth token exchange is pending", async () => {
		let exchangeCalls = 0;
		let resolveExchange!: (response: Response) => void;
		const relay = await startRelay({
			fetch: (url) => {
				if (url !== "https://slack.com/api/oauth.v2.access") return slackOAuthFetch(url);
				exchangeCalls += 1;
				return new Promise<Response>((resolve) => {
					resolveExchange = resolve;
				});
			},
		});
		const session = await createSlackSession(relay);
		const origin = new URL(relay.baseUrl).origin;
		const verifyRes = await submitDeviceCode(session.verificationUrl, session.userCode, origin);
		expect(verifyRes.status).toBe(302);
		const cookie = cookiePairFromResponse(verifyRes);
		const state = new URL(verifyRes.headers.get("location") as string).searchParams.get("state") as string;

		const firstCallback = fetch(
			`${relay.baseUrl}/v1/oauth/slack/callback?code=oauth-code-1&state=${encodeURIComponent(state)}`,
			{ headers: { cookie } },
		);
		await waitUntil(() => exchangeCalls === 1);

		// While the winning callback awaits Slack, the same code cannot be re-verified and
		// the consumed state/cookie cannot start a competing exchange.
		const reverify = await submitDeviceCode(session.verificationUrl, session.userCode, origin);
		expect(reverify.status).toBe(400);
		const duplicateCallback = await fetch(
			`${relay.baseUrl}/v1/oauth/slack/callback?code=oauth-code-2&state=${encodeURIComponent(state)}`,
			{ headers: { cookie } },
		);
		expect(duplicateCallback.status).toBe(400);
		const polledWhileExchanging = await pollConnectSession(relay, session.sessionId, session.pollSecret);
		expect(polledWhileExchanging.status).toBe(200);
		expect(polledWhileExchanging.body).toEqual({ status: "pending" });

		resolveExchange(
			json(200, {
				ok: true,
				access_token: SLACK_BOT_TOKEN,
				bot_user_id: "U_BOT_1",
				team: { id: "T_ACME", name: "Acme Team" },
				authed_user: { id: "U_OWNER_1" },
			}),
		);
		expect((await firstCallback).status).toBe(200);
		expect(exchangeCalls).toBe(1);
		const completed = await pollConnectSession(relay, session.sessionId, session.pollSecret);
		expect(completed.status).toBe(200);
		expect(completed.body.status).toBe("completed");
		const credentials = completed.body.credentials as { botToken?: string; workspaceId?: string };
		expect(credentials.botToken).toBe(SLACK_BOT_TOKEN);
		expect(credentials.workspaceId).toBe("T_ACME");
	});

	test("refuses to start without a dedicated relay token secret independent from the Slack signing secret", () => {
		const slack = { clientId: "id", clientSecret: "secret", signingSecret: SLACK_SIGNING_SECRET };
		expect(() => startRelayServer({ slack, fetch: slackOAuthFetch } as unknown as RelayServerConfig)).toThrow(
			/token signing secret is required/i,
		);
		expect(() => startRelayServer({ slack, tokenSecret: "   ", fetch: slackOAuthFetch })).toThrow(
			/token signing secret is required/i,
		);
		expect(() => startRelayServer({ slack, tokenSecret: SLACK_SIGNING_SECRET, fetch: slackOAuthFetch })).toThrow(
			/independent/i,
		);
	});

	test("relayConfigFromEnv requires GAJAEWAY_RELAY_TOKEN_SECRET and rejects reusing the Slack signing secret", () => {
		const keys = [
			"GAJAEWAY_RELAY_SLACK_CLIENT_ID",
			"GAJAEWAY_RELAY_SLACK_CLIENT_SECRET",
			"GAJAEWAY_RELAY_SLACK_SIGNING_SECRET",
			"GAJAEWAY_RELAY_TOKEN_SECRET",
		] as const;
		const saved = new Map<string, string | undefined>(keys.map((key) => [key, process.env[key]]));
		try {
			for (const key of keys) delete process.env[key];
			process.env.GAJAEWAY_RELAY_SLACK_CLIENT_ID = "id";
			process.env.GAJAEWAY_RELAY_SLACK_CLIENT_SECRET = "secret";
			process.env.GAJAEWAY_RELAY_SLACK_SIGNING_SECRET = SLACK_SIGNING_SECRET;
			expect(() => relayConfigFromEnv()).toThrow(/GAJAEWAY_RELAY_TOKEN_SECRET is required/);

			process.env.GAJAEWAY_RELAY_TOKEN_SECRET = SLACK_SIGNING_SECRET;
			expect(() => relayConfigFromEnv()).toThrow(/must be different/);

			process.env.GAJAEWAY_RELAY_TOKEN_SECRET = RELAY_TOKEN_SECRET;
			const config = relayConfigFromEnv();
			expect(config.tokenSecret).toBe(RELAY_TOKEN_SECRET);
			expect(config.slack?.signingSecret).toBe(SLACK_SIGNING_SECRET);
		} finally {
			for (const key of keys) {
				const value = saved.get(key);
				if (value === undefined) delete process.env[key];
				else process.env[key] = value;
			}
		}
	});

	test("signs relay tokens with only the dedicated secret and rejects tokens forged with the Slack signing secret", async () => {
		const relay = await startRelay();
		const home = await tempDir("gajaeway-relay-token-secret-home-");
		const token = await pairSlack(relay, home);
		expect(verifyRelayToken(token, RELAY_TOKEN_SECRET)).toMatchObject({ platform: "slack", workspaceId: "T_ACME" });
		expect(verifyRelayToken(token, SLACK_SIGNING_SECRET)).toBeUndefined();

		const forged = signRelayToken(
			{ platform: "slack", workspaceId: "T_ACME", iat: Math.floor(Date.now() / 1000) },
			SLACK_SIGNING_SECRET,
		);
		const forgedRes = await fetch(`${relay.baseUrl}/v1/connections/open`, {
			method: "POST",
			headers: { authorization: `Bearer ${forged}` },
		});
		expect(forgedRes.status).toBe(401);
		const legitRes = await fetch(`${relay.baseUrl}/v1/connections/open`, {
			method: "POST",
			headers: { authorization: `Bearer ${token}` },
		});
		expect(legitRes.status).toBe(200);
	});

	test("supports concurrent pairing sessions in one browser without overwriting verification cookies", async () => {
		const relay = await startRelay();
		const first = await createSlackSession(relay);
		const second = await createSlackSession(relay);
		const origin = new URL(relay.baseUrl).origin;
		const verify1 = await submitDeviceCode(first.verificationUrl, first.userCode, origin);
		const verify2 = await submitDeviceCode(second.verificationUrl, second.userCode, origin);
		expect(verify1.status).toBe(302);
		expect(verify2.status).toBe(302);

		// Simulate one browser cookie jar keyed by cookie name: a shared cookie name
		// would let the second verification overwrite the first session's binding.
		const jar = new Map<string, string>();
		const remember = (res: Response): string => {
			const pair = cookiePairFromResponse(res);
			const separator = pair.indexOf("=");
			jar.set(pair.slice(0, separator), pair);
			return new URL(res.headers.get("location") as string).searchParams.get("state") as string;
		};
		const state1 = remember(verify1);
		const state2 = remember(verify2);
		expect(jar.size).toBe(2);
		const cookie = [...jar.values()].join("; ");

		const cb1 = await fetch(
			`${relay.baseUrl}/v1/oauth/slack/callback?code=oauth-code-1&state=${encodeURIComponent(state1)}`,
			{ headers: { cookie } },
		);
		const cb2 = await fetch(
			`${relay.baseUrl}/v1/oauth/slack/callback?code=oauth-code-2&state=${encodeURIComponent(state2)}`,
			{ headers: { cookie } },
		);
		expect(cb1.status).toBe(200);
		expect(cb2.status).toBe(200);
		const poll1 = await pollConnectSession(relay, first.sessionId, first.pollSecret);
		const poll2 = await pollConnectSession(relay, second.sessionId, second.pollSecret);
		expect(poll1.status).toBe(200);
		expect(poll1.body.status).toBe("completed");
		expect(poll2.status).toBe(200);
		expect(poll2.body.status).toBe("completed");
	});

	test("transitions the pairing session to failed when the Slack token-exchange fetch rejects", async () => {
		const relay = await startRelay({
			fetch: async (url) => {
				if (url === "https://slack.com/api/oauth.v2.access") throw new Error("network down");
				return slackOAuthFetch(url);
			},
		});
		const session = await createSlackSession(relay);
		const verifyRes = await submitDeviceCode(session.verificationUrl, session.userCode, new URL(relay.baseUrl).origin);
		expect(verifyRes.status).toBe(302);
		const cookie = cookiePairFromResponse(verifyRes);
		const state = new URL(verifyRes.headers.get("location") as string).searchParams.get("state") as string;
		const cbRes = await fetch(
			`${relay.baseUrl}/v1/oauth/slack/callback?code=oauth-code-123&state=${encodeURIComponent(state)}`,
			{ headers: { cookie } },
		);
		expect(cbRes.status).toBe(502);
		expect(await cbRes.text()).toContain("token_exchange_failed");
		const polled = await pollConnectSession(relay, session.sessionId, session.pollSecret);
		expect(polled.status).toBe(200);
		expect(polled.body).toEqual({ status: "failed", error: "token_exchange_failed" });
	});
});
