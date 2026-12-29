import { randomBytes, randomUUID } from "node:crypto";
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
	/**
	 * How long a Slack webhook waits for the connected local adapter to ACK
	 * `{ envelope_id }` before returning HTTP 503 (default 2,500ms, within Slack's 3s budget).
	 */
	readonly ackTimeoutMs?: number;
	readonly slack?: RelaySlackConfig;
	readonly fetch?: RelayFetchLike;
	readonly now?: () => number;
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
	/** Human-entered device verification code shown only in the operator's terminal (RFC 8628 pattern). */
	readonly userCode: string;
	/** Server-minted OAuth state issued only AFTER the user submits `userCode` in their browser. */
	oauthState?: string;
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

interface InflightAck {
	readonly workspaceKey: string;
	readonly peer: ServerWebSocket<WsData>;
	readonly resolve: (acked: boolean) => void;
	readonly timer: ReturnType<typeof setTimeout>;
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
const DEFAULT_ACK_TIMEOUT_MS = 2_500;
/** Hard bound on concurrent unauthenticated pairing sessions; also bounds expiry scans. */
const MAX_PAIRING_SESSIONS = 1024;
const USER_CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";

function generateUserCode(): string {
	const bytes = randomBytes(8);
	let raw = "";
	for (const b of bytes) raw += USER_CODE_ALPHABET[b % USER_CODE_ALPHABET.length];
	return `${raw.slice(0, 4)}-${raw.slice(4, 8)}`;
}

function normalizeUserCode(input: string): string {
	const stripped = input.toUpperCase().replace(/[^A-Z0-9]/g, "");
	return stripped.length === 8 ? `${stripped.slice(0, 4)}-${stripped.slice(4, 8)}` : input.trim().toUpperCase();
}

function escapeHtml(input: string): string {
	return input
		.replace(/&/g, "&amp;")
		.replace(/</g, "&lt;")
		.replace(/>/g, "&gt;")
		.replace(/"/g, "&quot;")
		.replace(/'/g, "&#39;");
}

function jsonResponse(status: number, body: unknown): Response {
	return new Response(JSON.stringify(body), {
		status,
		headers: { "content-type": "application/json; charset=utf-8", "cache-control": "no-store" },
	});
}

function htmlResponse(status: number, title: string, bodyHtml: string): Response {
	const safeTitle = title.replace(/[<>&"]/g, "");
	return new Response(
		`<!doctype html>
<html lang="en">
<head><meta charset="utf-8"><title>${safeTitle}</title>
<style>body{font-family:system-ui,-apple-system,sans-serif;max-width:520px;margin:80px auto;padding:0 20px;color:#111;line-height:1.5}h1{font-size:1.4rem}input{font-size:1.1rem;padding:8px 10px;letter-spacing:0.08em;text-transform:uppercase;width:200px}button{font-size:1rem;padding:9px 16px;margin-left:8px;cursor:pointer}</style>
</head>
<body><h1>${safeTitle}</h1>${bodyHtml}</body>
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
}

export function startRelayServer(config: RelayServerConfig): RunningRelayServer {
	const fetcher = config.fetch ?? ((input, init) => fetch(input, init));
	const now = config.now ?? Date.now;
	const tokenSecret = config.tokenSecret?.trim() || config.slack?.signingSecret;
	const ackTimeoutMs = config.ackTimeoutMs ?? DEFAULT_ACK_TIMEOUT_MS;

	const sessions = new Map<string, PairingSession>();
	const sessionsByOAuthState = new Map<string, string>();
	const tickets = new Map<string, WsTicket>();
	const sockets = new Map<string, Set<ServerWebSocket<WsData>>>();
	const deliveryCursor = new Map<string, number>();
	const inflightAcks = new Map<string, InflightAck>();
	const ackedEnvelopes: string[] = [];

	const pruneExpired = (): void => {
		const ts = now();
		for (const [id, session] of sessions) {
			if (session.expiresAt <= ts) {
				if (session.oauthState) sessionsByOAuthState.delete(session.oauthState);
				sessions.delete(id);
			}
		}
		for (const [id, ticket] of tickets) if (ticket.expiresAt <= ts) tickets.delete(id);
	};

	/**
	 * Sends a Socket Mode envelope to the connected workspace adapter and waits for
	 * explicit `{ envelope_id }` acknowledgement before the webhook responds 200.
	 * If no adapter is connected or the ACK does not arrive within `ackTimeoutMs`,
	 * resolves `{ acked: false }` so the caller returns HTTP 503 for Slack retry.
	 */
	const deliverAndAwaitAck = async (
		teamId: string,
		type: string,
		payload: unknown,
	): Promise<{ readonly acked: boolean; readonly envelopeId: string }> => {
		const key = workspaceKey("slack", teamId);
		const peers = sockets.get(key);
		const envelopeId = randomUUID();
		if (!peers || peers.size === 0) return { acked: false, envelopeId };
		const frame = JSON.stringify({
			envelope_id: envelopeId,
			type,
			payload,
			accepts_response_payload: type === "slash_commands" || type === "interactive",
		});

		const peerList = [...peers];
		const startIdx = (deliveryCursor.get(key) ?? 0) % peerList.length;
		let assignedPeer: ServerWebSocket<WsData> | undefined;
		for (let offset = 0; offset < peerList.length; offset++) {
			const idx = (startIdx + offset) % peerList.length;
			const candidate = peerList[idx] as ServerWebSocket<WsData>;
			try {
				candidate.send(frame);
				assignedPeer = candidate;
				deliveryCursor.set(key, (idx + 1) % peerList.length);
				break;
			} catch {
				// Stale socket is cleaned up by close handler; try the next live peer.
			}
		}
		if (!assignedPeer) {
			return { acked: false, envelopeId };
		}

		const ackPromise = new Promise<boolean>((resolve) => {
			const timer = setTimeout(() => {
				inflightAcks.delete(envelopeId);
				resolve(false);
			}, ackTimeoutMs);
			inflightAcks.set(envelopeId, { workspaceKey: key, peer: assignedPeer, resolve, timer });
		});
		const acked = await ackPromise;
		return { acked, envelopeId };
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

			// 1. Create a short-lived device-code pairing session (RFC 8628 pattern).
			// The verification URL intentionally omits any session secret; the operator
			// must enter `userCode` displayed in their own terminal before Slack OAuth starts.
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
				if (sessions.size >= MAX_PAIRING_SESSIONS) {
					return jsonResponse(429, { error: "too_many_pairing_sessions" });
				}
				const sessionId = randomToken("gwsess_", 18);
				const pollSecret = randomToken("gwpoll_", 24);
				const userCode = generateUserCode();
				const expiresAt = now() + PAIRING_TTL_MS;
				sessions.set(sessionId, {
					sessionId,
					platform: "slack",
					pollSecret,
					userCode,
					expiresAt,
					status: "pending",
				});
				return jsonResponse(201, {
					sessionId,
					pollSecret,
					userCode,
					verificationUrl: `${baseUrl()}/v1/oauth/slack/verify`,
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
					if (session.oauthState) sessionsByOAuthState.delete(session.oauthState);
					sessions.delete(sessionId);
					return jsonResponse(200, { status: "failed", error: session.error ?? "oauth_failed" });
				}
				if (session.status === "completed" && session.credentials) {
					const credentials = session.credentials;
					session.status = "claimed";
					session.credentials = undefined;
					if (session.oauthState) sessionsByOAuthState.delete(session.oauthState);
					sessions.delete(sessionId);
					return jsonResponse(200, { status: "completed", credentials });
				}
				return jsonResponse(410, { error: "session_already_claimed" });
			}

			// 3. Device-code verification page: operator manually enters the code shown in their own terminal
			if (request.method === "GET" && path === "/v1/oauth/slack/verify") {
				if (!config.slack) return htmlResponse(503, "Slack relay unavailable", "<p>Slack OAuth is not configured.</p>");
				return htmlResponse(
					200,
					"Confirm gajae-way CLI code",
					`<p>Enter the one-time code displayed in your <code>gajaeway connect slack</code> terminal. Never enter a code sent to you by someone else.</p>
<form method="POST" action="/v1/oauth/slack/verify">
  <input name="user_code" placeholder="XXXX-XXXX" autocomplete="off" required />
  <button type="submit">Continue to Slack</button>
</form>`,
				);
			}

			if (request.method === "POST" && path === "/v1/oauth/slack/verify") {
				if (!config.slack) return htmlResponse(503, "Slack relay unavailable", "<p>Slack OAuth is not configured.</p>");
				const form = new URLSearchParams(await request.text());
				const submitted = normalizeUserCode(form.get("user_code") ?? "");
				let matched: PairingSession | undefined;
				for (const candidate of sessions.values()) {
					if (
						candidate.platform === "slack" &&
						candidate.status === "pending" &&
						candidate.oauthState === undefined &&
						constantTimeEqual(candidate.userCode, submitted)
					) {
						matched = candidate;
						break;
					}
				}
				if (!matched) {
					return htmlResponse(
						400,
						"Invalid or expired code",
						"<p>That pairing code is invalid or expired. Check your terminal and try again.</p>",
					);
				}
				const oauthState = randomToken("gwstate_", 24);
				matched.oauthState = oauthState;
				sessionsByOAuthState.set(oauthState, matched.sessionId);

				const redirectUri = `${baseUrl()}/v1/oauth/slack/callback`;
				const scopes = (config.slack.scopes ?? DEFAULT_SLACK_SCOPES).join(",");
				const authorize = new URL("https://slack.com/oauth/v2/authorize");
				authorize.searchParams.set("client_id", config.slack.clientId);
				authorize.searchParams.set("scope", scopes);
				authorize.searchParams.set("redirect_uri", redirectUri);
				authorize.searchParams.set("state", oauthState);
				return Response.redirect(authorize.toString(), 302);
			}

			if (request.method === "GET" && path === "/v1/oauth/slack/callback") {
				if (!config.slack || !tokenSecret)
					return htmlResponse(503, "Slack relay unavailable", "<p>Slack OAuth is not configured.</p>");
				const state = url.searchParams.get("state");
				const code = url.searchParams.get("code");
				const oauthError = url.searchParams.get("error");
				const sessionId = state ? sessionsByOAuthState.get(state) : undefined;
				const session = sessionId ? sessions.get(sessionId) : undefined;
				if (session?.platform !== "slack" || session.status !== "pending") {
					return htmlResponse(
						400,
						"Invalid session",
						"<p>This gajae-way connect session expired or was already used.</p>",
					);
				}
				if (state) sessionsByOAuthState.delete(state);
				if (oauthError || !code) {
					session.status = "failed";
					session.error = oauthError ?? "missing_code";
					return htmlResponse(
						400,
						"Slack authorization cancelled",
						`<p>Slack returned: ${escapeHtml(session.error)}</p>`,
					);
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
					return htmlResponse(
						502,
						"Slack OAuth failed",
						`<p>Could not exchange OAuth code (${escapeHtml(session.error)}).</p>`,
					);
				}
				const team = (payload.team as Record<string, unknown> | undefined) ?? {};
				const authedUser = (payload.authed_user as Record<string, unknown> | undefined) ?? {};
				const teamId = typeof team.id === "string" ? team.id : undefined;
				if (!teamId) {
					session.status = "failed";
					session.error = "missing_team_id";
					return htmlResponse(502, "Slack OAuth incomplete", "<p>Slack did not return a workspace team id.</p>");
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
					"<p>Slack workspace authorized. Return to your terminal — you can close this browser tab.</p>",
				);
			}

			// 4. Open a short-lived WebSocket connection ticket (stateless HMAC token verification)
			if (request.method === "POST" && path === "/v1/connections/open") {
				if (!tokenSecret) return jsonResponse(503, { ok: false, error: "relay_not_configured" });
				const bearer = extractBearerToken(request.headers.get("authorization"));
				const claims = bearer ? verifyRelayToken(bearer, tokenSecret) : undefined;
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

			// 6. Slack Events API webhook -> wait for adapter ACK before returning 200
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
				const { acked, envelopeId } = await deliverAndAwaitAck(teamId, "events_api", payload);
				if (!acked) return jsonResponse(503, { ok: false, error: "adapter_ack_unavailable" });
				return jsonResponse(200, { ok: true, envelopeId });
			}

			// 7. Slack Slash Commands & Interactive webhooks -> wait for adapter ACK before returning 200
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
					const { acked } = await deliverAndAwaitAck(teamId, "slash_commands", payload);
					if (!acked) return jsonResponse(503, { ok: false, error: "adapter_ack_unavailable" });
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
				const { acked } = await deliverAndAwaitAck(teamId, "interactive", payload);
				if (!acked) return jsonResponse(503, { ok: false, error: "adapter_ack_unavailable" });
				return new Response("", { status: 200 });
			}

			return jsonResponse(404, { error: "not_found" });
		},
		websocket: {
			open(ws) {
				const key = workspaceKey(ws.data.platform, ws.data.workspaceId);
				let set = sockets.get(key);
				if (!set) {
					set = new Set();
					sockets.set(key, set);
				}
				set.add(ws);
				ws.send(
					JSON.stringify({
						type: "hello",
						connection_info: { app_id: "gajae-way-relay" },
						num_connections: set.size,
					}),
				);
			},
			message(ws, message) {
				try {
					const parsed = JSON.parse(typeof message === "string" ? message : Buffer.from(message).toString("utf8")) as {
						envelope_id?: unknown;
					};
					if (typeof parsed.envelope_id === "string") {
						const key = workspaceKey(ws.data.platform, ws.data.workspaceId);
						const inflight = inflightAcks.get(parsed.envelope_id);
						if (inflight && inflight.workspaceKey === key && inflight.peer === ws) {
							clearTimeout(inflight.timer);
							inflightAcks.delete(parsed.envelope_id);
							inflight.resolve(true);
						}
						ackedEnvelopes.push(parsed.envelope_id);
						if (ackedEnvelopes.length > 500) ackedEnvelopes.shift();
					}
				} catch {
					// Ignore non-JSON control frames.
				}
			},
			close(ws) {
				const key = workspaceKey(ws.data.platform, ws.data.workspaceId);
				const set = sockets.get(key);
				if (!set) return;
				set.delete(ws);
				for (const [envelopeId, inflight] of inflightAcks) {
					if (inflight.peer === ws) {
						clearTimeout(inflight.timer);
						inflightAcks.delete(envelopeId);
						inflight.resolve(false);
					}
				}
				if (set.size === 0) {
					sockets.delete(key);
					deliveryCursor.delete(key);
				}
			},
		},
	});

	if (!resolvedBaseUrl) resolvedBaseUrl = `http://${server.hostname}:${server.port}`;

	return {
		server,
		baseUrl: resolvedBaseUrl,
		stop: () => {
			for (const [envelopeId, inflight] of inflightAcks) {
				clearTimeout(inflight.timer);
				inflightAcks.delete(envelopeId);
				inflight.resolve(false);
			}
			server.stop(true);
		},
		connectedCount: () => {
			let total = 0;
			for (const set of sockets.values()) total += set.size;
			return total;
		},
		acknowledgedEnvelopes: () => [...ackedEnvelopes],
	};
}
