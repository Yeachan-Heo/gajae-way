import { randomUUID } from "node:crypto";
import type { Server, ServerWebSocket } from "bun";
import {
	constantTimeEqual,
	extractBearerToken,
	randomToken,
	signRelayToken,
	verifyRelayToken,
	verifySlackSignature,
} from "./security";

export type RelayPlatform = "slack";

export type RelayFetchLike = (input: string, init?: RequestInit) => Promise<Response>;

export interface RelaySlackConfig {
	readonly clientId: string;
	readonly clientSecret: string;
	readonly signingSecret: string;
	readonly scopes?: readonly string[];
}

export interface RelayServerConfig {
	/** Host interface to bind (default: `127.0.0.1`). */
	readonly hostname?: string;
	/** Port to bind (`0` selects an ephemeral port). */
	readonly port?: number;
	/** Public HTTPS/HTTP origin exposed to Slack OAuth callbacks and CLI users. */
	readonly publicBaseUrl?: string;
	/**
	 * Stable HMAC secret used to sign and verify restart-safe `gwrelay_v1.…` tokens.
	 * Defaults to `slack.signingSecret` when omitted.
	 */
	readonly tokenSecret?: string;
	readonly slack?: RelaySlackConfig;
	readonly fetch?: RelayFetchLike;
	readonly now?: () => number;
	/** Maximum unacknowledged envelopes retained per workspace, so one stalled workspace cannot block the others. */
	readonly maxPendingEnvelopes?: number;
	/** Maximum total UTF-8 bytes of unacknowledged envelopes per workspace. */
	readonly maxPendingBytes?: number;
	/** Retention window before an unacknowledged envelope expires. */
	readonly pendingRetentionMs?: number;
	/** Interval between retransmissions of unacknowledged envelopes. */
	readonly pendingRetryIntervalMs?: number;
}

export interface ClaimedSlackCredentials {
	readonly platform: "slack";
	readonly relayToken: string;
	readonly botToken: string;
	readonly workspaceId: string;
	readonly workspaceName?: string;
	readonly botUserId?: string;
	readonly ownerUserId?: string;
}

interface PairingSession {
	readonly sessionId: string;
	readonly platform: RelayPlatform;
	readonly pollSecret: string;
	readonly expiresAt: number;
	status: "pending" | "completed" | "failed" | "claimed";
	credentials?: ClaimedSlackCredentials;
	error?: string;
}

interface WsTicket {
	readonly ticket: string;
	readonly platform: RelayPlatform;
	readonly workspaceId: string;
	readonly expiresAt: number;
}

interface PendingEnvelope {
	readonly envelopeId: string;
	readonly frame: string;
	readonly bytes: number;
	readonly expiresAt: number;
	/** Connection currently responsible for this envelope; undefined while waiting for a live connection. */
	assignedConnectionId?: string;
}

interface WsData {
	readonly platform: RelayPlatform;
	readonly workspaceId: string;
	readonly connectionId: string;
}

const DEFAULT_SLACK_SCOPES = [
	"app_mentions:read",
	"assistant:write",
	"channels:history",
	"channels:read",
	"chat:write",
	"commands",
	"files:read",
	"files:write",
	"groups:history",
	"groups:read",
	"im:history",
	"im:read",
	"im:write",
	"mpim:history",
	"mpim:read",
	"reactions:read",
	"reactions:write",
	"users:read",
] as const;

const PAIRING_TTL_MS = 10 * 60_000;
const WS_TICKET_TTL_MS = 60_000;
const DEFAULT_PENDING_RETENTION_MS = 60_000;
const DEFAULT_MAX_PENDING_ENVELOPES = 64;
const DEFAULT_MAX_PENDING_BYTES = 4 * 1024 * 1024;
const DEFAULT_PENDING_RETRY_INTERVAL_MS = 2_000;

function jsonResponse(status: number, body: unknown): Response {
	return new Response(JSON.stringify(body), {
		status,
		headers: { "content-type": "application/json; charset=utf-8", "cache-control": "no-store" },
	});
}

function htmlResponse(status: number, title: string, message: string): Response {
	const safeTitle = title.replace(/[<>&"]/g, "");
	const safeMessage = message.replace(/[<>&"]/g, "");
	return new Response(
		`<!doctype html>
<html lang="en">
<head><meta charset="utf-8"><title>${safeTitle}</title>
<style>body{font-family:system-ui,-apple-system,sans-serif;max-width:520px;margin:80px auto;padding:0 20px;color:#111;line-height:1.5}h1{font-size:1.4rem}</style>
</head>
<body><h1>${safeTitle}</h1><p>${safeMessage}</p></body>
</html>`,
		{ status, headers: { "content-type": "text/html; charset=utf-8", "cache-control": "no-store" } },
	);
}

function toWebSocketBase(httpBase: string): string {
	const parsed = new URL(httpBase);
	parsed.protocol = parsed.protocol === "https:" ? "wss:" : "ws:";
	return parsed.toString().replace(/\/+$/, "");
}

function workspaceKey(platform: RelayPlatform, workspaceId: string): string {
	return `${platform}:${workspaceId}`;
}

export interface RunningRelayServer {
	readonly server: Server<WsData>;
	readonly baseUrl: string;
	readonly stop: () => void;
	/** Inspect live connection count (diagnostics and tests). */
	readonly connectedCount: () => number;
	/** Inspect envelope IDs acknowledged by connected adapters (tests). */
	readonly acknowledgedEnvelopes: () => readonly string[];
	/** Inspect envelopes still awaiting adapter acknowledgement (tests). */
	readonly pendingEnvelopeCount: () => number;
}

export function startRelayServer(config: RelayServerConfig): RunningRelayServer {
	const fetcher = config.fetch ?? ((input, init) => fetch(input, init));
	const now = config.now ?? Date.now;
	const tokenSecret = config.tokenSecret?.trim() || config.slack?.signingSecret;

	const sessions = new Map<string, PairingSession>();
	const tickets = new Map<string, WsTicket>();
	const sockets = new Map<string, Map<string, ServerWebSocket<WsData>>>();
	const pendingEnvelopes = new Map<string, Map<string, PendingEnvelope>>();
	const ackedEnvelopes: string[] = [];
	const maxPendingEnvelopes = config.maxPendingEnvelopes ?? DEFAULT_MAX_PENDING_ENVELOPES;
	const maxPendingBytes = config.maxPendingBytes ?? DEFAULT_MAX_PENDING_BYTES;
	const pendingRetentionMs = config.pendingRetentionMs ?? DEFAULT_PENDING_RETENTION_MS;
	const pendingRetryIntervalMs = config.pendingRetryIntervalMs ?? DEFAULT_PENDING_RETRY_INTERVAL_MS;

	const removePending = (key: string, envelopeId: string): void => {
		const map = pendingEnvelopes.get(key);
		if (!map) return;
		map.delete(envelopeId);
		if (map.size === 0) pendingEnvelopes.delete(key);
	};

	const pruneExpired = (): void => {
		const ts = now();
		for (const [id, session] of sessions) if (session.expiresAt <= ts) sessions.delete(id);
		for (const [id, ticket] of tickets) if (ticket.expiresAt <= ts) tickets.delete(id);
		for (const [key, map] of [...pendingEnvelopes]) {
			for (const [envelopeId, entry] of [...map]) if (entry.expiresAt <= ts) removePending(key, envelopeId);
		}
	};

	const trackPendingEnvelope = (
		key: string,
		envelopeId: string,
		frame: string,
		bytes: number,
		assignedConnectionId: string,
	): void => {
		let map = pendingEnvelopes.get(key);
		if (!map) {
			map = new Map();
			pendingEnvelopes.set(key, map);
		}
		map.set(envelopeId, {
			envelopeId,
			frame,
			bytes,
			expiresAt: now() + pendingRetentionMs,
			assignedConnectionId,
		});
	};

	/**
	 * Delivery policy: each Slack envelope is delivered to exactly one adapter
	 * connection per workspace, never broadcast. The deterministic target is the
	 * most recently connected live socket (Map insertion order, reversed).
	 * Retries stay pinned to the assigned connection; failover to another live
	 * connection happens only when the assignee is no longer connected.
	 */
	const sendToSinglePeer = (
		key: string,
		frame: string,
		preferredConnectionId?: string,
	): ServerWebSocket<WsData> | undefined => {
		const peers = sockets.get(key);
		if (!peers || peers.size === 0) return undefined;
		if (preferredConnectionId) {
			const preferred = peers.get(preferredConnectionId);
			if (preferred) {
				try {
					preferred.send(frame);
					return preferred;
				} catch {
					// Fall through only when the assigned connection can no longer accept frames.
				}
			}
		}
		const candidates = [...peers.values()].reverse();
		for (const peer of candidates) {
			if (peer.data.connectionId === preferredConnectionId) continue;
			try {
				peer.send(frame);
				return peer;
			} catch {
				// Stale socket is cleaned up by close handler.
			}
		}
		return undefined;
	};

	const pushSlackEnvelope = (
		teamId: string,
		type: string,
		payload: unknown,
	): { delivered: number; envelopeId: string; error?: string } => {
		pruneExpired();
		const key = workspaceKey("slack", teamId);
		const envelopeId = randomUUID();
		const frame = JSON.stringify({
			envelope_id: envelopeId,
			type,
			payload,
			accepts_response_payload: type === "slash_commands" || type === "interactive",
		});
		const bytes = Buffer.byteLength(frame, "utf8");
		const peers = sockets.get(key);
		if (!peers || peers.size === 0) return { delivered: 0, envelopeId };
		const pending = pendingEnvelopes.get(key);
		let pendingBytes = 0;
		for (const entry of pending?.values() ?? []) pendingBytes += entry.bytes;
		if ((pending?.size ?? 0) >= maxPendingEnvelopes || pendingBytes + bytes > maxPendingBytes) {
			return { delivered: 0, envelopeId, error: "relay_queue_full" };
		}
		const peer = sendToSinglePeer(key, frame);
		if (!peer) return { delivered: 0, envelopeId };
		trackPendingEnvelope(key, envelopeId, frame, bytes, peer.data.connectionId);
		return { delivered: 1, envelopeId };
	};

	let resolvedBaseUrl = config.publicBaseUrl?.replace(/\/+$/, "");

	const baseUrl = (): string => {
		if (resolvedBaseUrl) return resolvedBaseUrl;
		return `http://${server.hostname}:${server.port}`;
	};

	const server = Bun.serve<WsData>({
		hostname: config.hostname ?? "127.0.0.1",
		port: config.port ?? 0,
		fetch: async (request, currentServer) => {
			pruneExpired();
			const url = new URL(request.url);
			const path = url.pathname;

			if (request.method === "GET" && path === "/healthz") {
				return jsonResponse(200, {
					ok: true,
					platforms: {
						slack: config.slack !== undefined,
					},
					connectedWorkspaces: sockets.size,
				});
			}

			// 1. Create a short-lived CLI pairing session
			if (request.method === "POST" && path === "/v1/connect/sessions") {
				let body: unknown;
				try {
					body = await request.json();
				} catch {
					return jsonResponse(400, { error: "invalid_json" });
				}
				const platform =
					typeof body === "object" && body !== null ? (body as Record<string, unknown>).platform : undefined;
				if (platform !== "slack") {
					return jsonResponse(400, {
						error: platform === "discord" ? "discord_relay_unsupported" : "invalid_platform",
						supported: ["slack"],
					});
				}
				if (!config.slack || !tokenSecret) {
					return jsonResponse(503, { error: "slack_not_configured" });
				}
				const sessionId = randomToken("gwsess_", 18);
				const pollSecret = randomToken("gwpoll_", 24);
				const expiresAt = now() + PAIRING_TTL_MS;
				sessions.set(sessionId, {
					sessionId,
					platform: "slack",
					pollSecret,
					expiresAt,
					status: "pending",
				});
				return jsonResponse(201, {
					sessionId,
					pollSecret,
					authorizeUrl: `${baseUrl()}/v1/oauth/slack/start?session=${encodeURIComponent(sessionId)}`,
					expiresAt: new Date(expiresAt).toISOString(),
				});
			}

			// 2. Poll and one-time claim a pairing session
			const pollMatch = /^\/v1\/connect\/sessions\/([^/]+)$/.exec(path);
			if (request.method === "GET" && pollMatch) {
				const sessionId = decodeURIComponent(pollMatch[1] as string);
				const session = sessions.get(sessionId);
				if (!session) return jsonResponse(404, { error: "session_not_found" });
				const bearer = extractBearerToken(request.headers.get("authorization"));
				if (!bearer || !constantTimeEqual(bearer, session.pollSecret)) {
					return jsonResponse(401, { error: "unauthorized" });
				}
				if (session.status === "pending") return jsonResponse(200, { status: "pending" });
				if (session.status === "failed") {
					sessions.delete(sessionId);
					return jsonResponse(200, { status: "failed", error: session.error ?? "oauth_failed" });
				}
				if (session.status === "completed" && session.credentials) {
					const credentials = session.credentials;
					session.status = "claimed";
					session.credentials = undefined;
					sessions.delete(sessionId);
					return jsonResponse(200, { status: "completed", credentials });
				}
				return jsonResponse(410, { error: "session_already_claimed" });
			}

			// 3. Slack OAuth start & callback
			if (request.method === "GET" && path === "/v1/oauth/slack/start") {
				if (!config.slack) return htmlResponse(503, "Slack relay unavailable", "Slack OAuth is not configured.");
				const sessionId = url.searchParams.get("session");
				const session = sessionId ? sessions.get(sessionId) : undefined;
				if (session?.platform !== "slack" || session.status !== "pending") {
					return htmlResponse(400, "Invalid session", "This gajae-way connect link is invalid or expired.");
				}
				const redirectUri = `${baseUrl()}/v1/oauth/slack/callback`;
				const scopes = (config.slack.scopes ?? DEFAULT_SLACK_SCOPES).join(",");
				const authorize = new URL("https://slack.com/oauth/v2/authorize");
				authorize.searchParams.set("client_id", config.slack.clientId);
				authorize.searchParams.set("scope", scopes);
				authorize.searchParams.set("redirect_uri", redirectUri);
				authorize.searchParams.set("state", session.sessionId);
				return Response.redirect(authorize.toString(), 302);
			}

			if (request.method === "GET" && path === "/v1/oauth/slack/callback") {
				if (!config.slack || !tokenSecret)
					return htmlResponse(503, "Slack relay unavailable", "Slack OAuth is not configured.");
				const state = url.searchParams.get("state");
				const code = url.searchParams.get("code");
				const oauthError = url.searchParams.get("error");
				const session = state ? sessions.get(state) : undefined;
				if (session?.platform !== "slack" || session.status !== "pending") {
					return htmlResponse(400, "Invalid session", "This gajae-way connect session expired or was already used.");
				}
				if (oauthError || !code) {
					session.status = "failed";
					session.error = oauthError ?? "missing_code";
					return htmlResponse(400, "Slack authorization cancelled", `Slack returned: ${session.error}`);
				}
				const redirectUri = `${baseUrl()}/v1/oauth/slack/callback`;
				const form = new URLSearchParams({
					client_id: config.slack.clientId,
					client_secret: config.slack.clientSecret,
					code,
					redirect_uri: redirectUri,
				});
				const exchange = await fetcher("https://slack.com/api/oauth.v2.access", {
					method: "POST",
					headers: { "content-type": "application/x-www-form-urlencoded" },
					body: form.toString(),
				});
				const payload = (await exchange.json().catch(() => ({}))) as Record<string, unknown>;
				if (!exchange.ok || payload.ok !== true || typeof payload.access_token !== "string") {
					session.status = "failed";
					session.error = typeof payload.error === "string" ? payload.error : `http_${exchange.status}`;
					return htmlResponse(502, "Slack OAuth failed", `Could not exchange OAuth code (${session.error}).`);
				}
				const team = (payload.team as Record<string, unknown> | undefined) ?? {};
				const authedUser = (payload.authed_user as Record<string, unknown> | undefined) ?? {};
				const teamId = typeof team.id === "string" ? team.id : undefined;
				if (!teamId) {
					session.status = "failed";
					session.error = "missing_team_id";
					return htmlResponse(502, "Slack OAuth incomplete", "Slack did not return a workspace team id.");
				}
				const relayToken = signRelayToken(
					{ platform: "slack", workspaceId: teamId, iat: Math.floor(now() / 1000) },
					tokenSecret,
				);
				session.credentials = {
					platform: "slack",
					relayToken,
					botToken: payload.access_token,
					workspaceId: teamId,
					...(typeof team.name === "string" ? { workspaceName: team.name } : {}),
					...(typeof payload.bot_user_id === "string" ? { botUserId: payload.bot_user_id } : {}),
					...(typeof authedUser.id === "string" ? { ownerUserId: authedUser.id } : {}),
				};
				session.status = "completed";
				return htmlResponse(
					200,
					"Connected to gajae-way!",
					"Slack workspace authorized. Return to your terminal — you can close this browser tab.",
				);
			}

			// 4. Open a short-lived WebSocket connection ticket (stateless HMAC token verification)
			if (request.method === "POST" && path === "/v1/connections/open") {
				const bearer = extractBearerToken(request.headers.get("authorization"));
				const claims = bearer && tokenSecret ? verifyRelayToken(bearer, tokenSecret) : undefined;
				if (!claims) return jsonResponse(401, { ok: false, error: "invalid_relay_token" });
				const ticket = randomToken("gwticket_", 24);
				tickets.set(ticket, {
					ticket,
					platform: claims.platform,
					workspaceId: claims.workspaceId,
					expiresAt: now() + WS_TICKET_TTL_MS,
				});
				const wsUrl = `${toWebSocketBase(baseUrl())}/v1/ws?ticket=${encodeURIComponent(ticket)}`;
				return jsonResponse(200, { ok: true, url: wsUrl });
			}

			// 5. WebSocket upgrade
			if (request.method === "GET" && path === "/v1/ws") {
				const ticketId = url.searchParams.get("ticket");
				const ticket = ticketId ? tickets.get(ticketId) : undefined;
				if (!ticket || ticket.expiresAt <= now()) {
					return jsonResponse(401, { error: "invalid_or_expired_ticket" });
				}
				tickets.delete(ticket.ticket);
				const upgraded = currentServer.upgrade(request, {
					data: {
						platform: ticket.platform,
						workspaceId: ticket.workspaceId,
						connectionId: randomUUID(),
					},
				});
				if (!upgraded) return jsonResponse(400, { error: "websocket_upgrade_failed" });
				return undefined;
			}

			// 6. Slack Events API webhook -> Socket Mode `events_api` envelope
			if (request.method === "POST" && path === "/v1/webhooks/slack/events") {
				if (!config.slack) return jsonResponse(503, { error: "slack_not_configured" });
				const rawBody = await request.text();
				const valid = verifySlackSignature({
					signingSecret: config.slack.signingSecret,
					timestamp: request.headers.get("x-slack-request-timestamp"),
					signature: request.headers.get("x-slack-signature"),
					rawBody,
					nowSeconds: Math.floor(now() / 1000),
				});
				if (!valid) return jsonResponse(401, { error: "invalid_slack_signature" });
				let payload: Record<string, unknown>;
				try {
					payload = JSON.parse(rawBody) as Record<string, unknown>;
				} catch {
					return jsonResponse(400, { error: "invalid_json" });
				}
				if (payload.type === "url_verification" && typeof payload.challenge === "string") {
					return jsonResponse(200, { challenge: payload.challenge });
				}
				const teamId = typeof payload.team_id === "string" ? payload.team_id : undefined;
				if (!teamId) return jsonResponse(400, { error: "missing_team_id" });
				const { delivered, envelopeId, error } = pushSlackEnvelope(teamId, "events_api", payload);
				if (delivered === 0) {
					return jsonResponse(503, { ok: false, error: error ?? "adapter_disconnected" });
				}
				return jsonResponse(200, { ok: true, delivered, envelopeId });
			}

			// 7. Slack Slash Commands & Interactive webhooks -> Socket Mode envelopes
			if (
				request.method === "POST" &&
				(path === "/v1/webhooks/slack/commands" || path === "/v1/webhooks/slack/interactive")
			) {
				if (!config.slack) return jsonResponse(503, { error: "slack_not_configured" });
				const rawBody = await request.text();
				const valid = verifySlackSignature({
					signingSecret: config.slack.signingSecret,
					timestamp: request.headers.get("x-slack-request-timestamp"),
					signature: request.headers.get("x-slack-signature"),
					rawBody,
					nowSeconds: Math.floor(now() / 1000),
				});
				if (!valid) return jsonResponse(401, { error: "invalid_slack_signature" });
				const form = new URLSearchParams(rawBody);
				if (path.endsWith("/commands")) {
					const payload: Record<string, string> = {};
					for (const [k, v] of form.entries()) payload[k] = v;
					const teamId = payload.team_id;
					if (!teamId) return jsonResponse(400, { error: "missing_team_id" });
					const { delivered, error } = pushSlackEnvelope(teamId, "slash_commands", payload);
					if (delivered === 0) return jsonResponse(503, { ok: false, error: error ?? "adapter_disconnected" });
					return new Response("", { status: 200 });
				}
				const rawPayload = form.get("payload");
				if (!rawPayload) return jsonResponse(400, { error: "missing_payload" });
				let payload: Record<string, unknown>;
				try {
					payload = JSON.parse(rawPayload) as Record<string, unknown>;
				} catch {
					return jsonResponse(400, { error: "invalid_payload_json" });
				}
				const team = payload.team as Record<string, unknown> | undefined;
				const teamId = typeof team?.id === "string" ? team.id : undefined;
				if (!teamId) return jsonResponse(400, { error: "missing_team_id" });
				const { delivered, error } = pushSlackEnvelope(teamId, "interactive", payload);
				if (delivered === 0) return jsonResponse(503, { ok: false, error: error ?? "adapter_disconnected" });
				return new Response("", { status: 200 });
			}

			return jsonResponse(404, { error: "not_found" });
		},
		websocket: {
			open(ws) {
				const key = workspaceKey(ws.data.platform, ws.data.workspaceId);
				let peers = sockets.get(key);
				if (!peers) {
					peers = new Map();
					sockets.set(key, peers);
				}
				peers.set(ws.data.connectionId, ws);
				ws.send(
					JSON.stringify({
						type: "hello",
						connection_info: { app_id: "gajae-way-relay" },
						num_connections: peers.size,
					}),
				);
				// Replay unacknowledged envelopes only when their assigned connection is gone.
				// A newly opened sibling must not receive an envelope still owned by a live connection.
				pruneExpired();
				const pending = pendingEnvelopes.get(key);
				if (pending) {
					for (const entry of [...pending.values()]) {
						if (entry.expiresAt <= now()) {
							removePending(key, entry.envelopeId);
							continue;
						}
						if (entry.assignedConnectionId !== undefined && peers.has(entry.assignedConnectionId)) continue;
						entry.assignedConnectionId = ws.data.connectionId;
						try {
							ws.send(entry.frame);
						} catch {
							entry.assignedConnectionId = undefined;
							break;
						}
					}
				}
			},
			message(ws, message) {
				try {
					const parsed = JSON.parse(typeof message === "string" ? message : Buffer.from(message).toString("utf8")) as {
						envelope_id?: unknown;
					};
					if (typeof parsed.envelope_id === "string") {
						const key = workspaceKey(ws.data.platform, ws.data.workspaceId);
						const entry = pendingEnvelopes.get(key)?.get(parsed.envelope_id);
						// Only the connection currently assigned to an envelope may acknowledge it.
						if (!entry || entry.assignedConnectionId !== ws.data.connectionId) return;
						removePending(key, parsed.envelope_id);
						ackedEnvelopes.push(parsed.envelope_id);
						if (ackedEnvelopes.length > 500) ackedEnvelopes.shift();
					}
				} catch {
					// Ignore non-JSON control frames.
				}
			},
			close(ws) {
				const key = workspaceKey(ws.data.platform, ws.data.workspaceId);
				const peers = sockets.get(key);
				if (!peers) return;
				peers.delete(ws.data.connectionId);
				if (peers.size === 0) sockets.delete(key);
				const pending = pendingEnvelopes.get(key);
				if (!pending) return;
				for (const entry of pending.values()) {
					if (entry.assignedConnectionId !== ws.data.connectionId) continue;
					if (peers.size === 0) {
						entry.assignedConnectionId = undefined;
						continue;
					}
					const peer = sendToSinglePeer(key, entry.frame);
					entry.assignedConnectionId = peer?.data.connectionId;
				}
			},
		},
	});

	const retryTimer = setInterval(() => {
		pruneExpired();
		for (const [key, map] of pendingEnvelopes) {
			const peers = sockets.get(key);
			for (const entry of map.values()) {
				if (!peers || peers.size === 0) {
					entry.assignedConnectionId = undefined;
					continue;
				}
				const preferred =
					entry.assignedConnectionId !== undefined && peers.has(entry.assignedConnectionId)
						? entry.assignedConnectionId
						: undefined;
				const peer = sendToSinglePeer(key, entry.frame, preferred);
				entry.assignedConnectionId = peer?.data.connectionId;
			}
		}
	}, pendingRetryIntervalMs);
	const timerHandle = retryTimer as unknown as { unref?: () => void };
	if (typeof timerHandle.unref === "function") timerHandle.unref();

	if (!resolvedBaseUrl) resolvedBaseUrl = `http://${server.hostname}:${server.port}`;

	return {
		server,
		baseUrl: resolvedBaseUrl,
		stop: () => {
			clearInterval(retryTimer);
			server.stop(true);
		},
		connectedCount: () => {
			let total = 0;
			for (const peers of sockets.values()) total += peers.size;
			return total;
		},
		acknowledgedEnvelopes: () => [...ackedEnvelopes],
		pendingEnvelopeCount: () => {
			let total = 0;
			for (const map of pendingEnvelopes.values()) total += map.size;
			return total;
		},
	};
}
