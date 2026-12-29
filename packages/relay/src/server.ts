import { randomUUID } from "node:crypto";
import type { Server, ServerWebSocket } from "bun";
import { constantTimeEqual, extractBearerToken, randomToken, verifySlackSignature } from "./security";

export type RelayPlatform = "slack" | "discord";

export type RelayFetchLike = (input: string, init?: RequestInit) => Promise<Response>;

export interface RelaySlackConfig {
	readonly clientId: string;
	readonly clientSecret: string;
	readonly signingSecret: string;
	readonly scopes?: readonly string[];
}

export interface RelayDiscordConfig {
	readonly clientId: string;
	readonly clientSecret: string;
	readonly permissions?: string;
}

export interface RelayServerConfig {
	/** Host interface to bind (default: `127.0.0.1`). */
	readonly hostname?: string;
	/** Port to bind (`0` selects an ephemeral port). */
	readonly port?: number;
	/** Public HTTPS/HTTP origin exposed to Slack/Discord OAuth callbacks and CLI users. */
	readonly publicBaseUrl?: string;
	readonly slack?: RelaySlackConfig;
	readonly discord?: RelayDiscordConfig;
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

export interface ClaimedDiscordCredentials {
	readonly platform: "discord";
	readonly relayToken: string;
	readonly guildId: string;
	readonly ownerUserId?: string;
	readonly ownerUsername?: string;
}

export type ClaimedRelayCredentials = ClaimedSlackCredentials | ClaimedDiscordCredentials;

interface PairingSession {
	readonly sessionId: string;
	readonly platform: RelayPlatform;
	readonly pollSecret: string;
	readonly expiresAt: number;
	status: "pending" | "completed" | "failed" | "claimed";
	credentials?: ClaimedRelayCredentials;
	error?: string;
}

interface WorkspaceBinding {
	readonly platform: RelayPlatform;
	readonly workspaceId: string;
	readonly relayToken: string;
}

interface WsTicket {
	readonly ticket: string;
	readonly platform: RelayPlatform;
	readonly workspaceId: string;
	readonly expiresAt: number;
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

const DEFAULT_DISCORD_PERMISSIONS = String(2048 | 16384 | 33554432 | 65536 | 131072 | 8192 | 64);
const PAIRING_TTL_MS = 10 * 60_000;
const WS_TICKET_TTL_MS = 60_000;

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
}

export function startRelayServer(config: RelayServerConfig): RunningRelayServer {
	const fetcher = config.fetch ?? ((input, init) => fetch(input, init));
	const now = config.now ?? Date.now;

	const sessions = new Map<string, PairingSession>();
	const bindingsByToken = new Map<string, WorkspaceBinding>();
	const tickets = new Map<string, WsTicket>();
	const sockets = new Map<string, Set<ServerWebSocket<WsData>>>();
	const ackedEnvelopes: string[] = [];

	const pruneExpired = (): void => {
		const ts = now();
		for (const [id, session] of sessions) if (session.expiresAt <= ts) sessions.delete(id);
		for (const [id, ticket] of tickets) if (ticket.expiresAt <= ts) tickets.delete(id);
	};

	const pushSlackEnvelope = (
		teamId: string,
		type: string,
		payload: unknown,
	): { delivered: number; envelopeId: string } => {
		const envelopeId = randomUUID();
		const frame = JSON.stringify({
			envelope_id: envelopeId,
			type,
			payload,
			accepts_response_payload: type === "slash_commands" || type === "interactive",
		});
		const peers = sockets.get(workspaceKey("slack", teamId));
		if (!peers || peers.size === 0) return { delivered: 0, envelopeId };
		let delivered = 0;
		for (const peer of peers) {
			try {
				peer.send(frame);
				delivered++;
			} catch {
				// Stale socket is cleaned up by close handler.
			}
		}
		return { delivered, envelopeId };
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
						discord: config.discord !== undefined,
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
				if (platform !== "slack" && platform !== "discord") {
					return jsonResponse(400, { error: "invalid_platform", supported: ["slack", "discord"] });
				}
				if (platform === "slack" && !config.slack) {
					return jsonResponse(503, { error: "slack_not_configured" });
				}
				if (platform === "discord" && !config.discord) {
					return jsonResponse(503, { error: "discord_not_configured" });
				}
				const sessionId = randomToken("gwsess_", 18);
				const pollSecret = randomToken("gwpoll_", 24);
				const expiresAt = now() + PAIRING_TTL_MS;
				sessions.set(sessionId, {
					sessionId,
					platform,
					pollSecret,
					expiresAt,
					status: "pending",
				});
				return jsonResponse(201, {
					sessionId,
					pollSecret,
					authorizeUrl: `${baseUrl()}/v1/oauth/${platform}/start?session=${encodeURIComponent(sessionId)}`,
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
				if (!config.slack) return htmlResponse(503, "Slack relay unavailable", "Slack OAuth is not configured.");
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
				const relayToken = randomToken("gwrelay_", 24);
				bindingsByToken.set(relayToken, { platform: "slack", workspaceId: teamId, relayToken });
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

			// 4. Discord OAuth start & callback
			if (request.method === "GET" && path === "/v1/oauth/discord/start") {
				if (!config.discord) return htmlResponse(503, "Discord relay unavailable", "Discord OAuth is not configured.");
				const sessionId = url.searchParams.get("session");
				const session = sessionId ? sessions.get(sessionId) : undefined;
				if (session?.platform !== "discord" || session.status !== "pending") {
					return htmlResponse(400, "Invalid session", "This gajae-way connect link is invalid or expired.");
				}
				const redirectUri = `${baseUrl()}/v1/oauth/discord/callback`;
				const authorize = new URL("https://discord.com/oauth2/authorize");
				authorize.searchParams.set("client_id", config.discord.clientId);
				authorize.searchParams.set("permissions", config.discord.permissions ?? DEFAULT_DISCORD_PERMISSIONS);
				authorize.searchParams.set("response_type", "code");
				authorize.searchParams.set("scope", "bot applications.commands identify");
				authorize.searchParams.set("redirect_uri", redirectUri);
				authorize.searchParams.set("state", session.sessionId);
				return Response.redirect(authorize.toString(), 302);
			}

			if (request.method === "GET" && path === "/v1/oauth/discord/callback") {
				if (!config.discord) return htmlResponse(503, "Discord relay unavailable", "Discord OAuth is not configured.");
				const state = url.searchParams.get("state");
				const code = url.searchParams.get("code");
				const guildId = url.searchParams.get("guild_id");
				const oauthError = url.searchParams.get("error");
				const session = state ? sessions.get(state) : undefined;
				if (session?.platform !== "discord" || session.status !== "pending") {
					return htmlResponse(400, "Invalid session", "This gajae-way connect session expired or was already used.");
				}
				if (oauthError || !code || !guildId) {
					session.status = "failed";
					session.error = oauthError ?? (!guildId ? "missing_guild_id" : "missing_code");
					return htmlResponse(400, "Discord authorization cancelled", `Discord returned: ${session.error}`);
				}
				const redirectUri = `${baseUrl()}/v1/oauth/discord/callback`;
				const form = new URLSearchParams({
					client_id: config.discord.clientId,
					client_secret: config.discord.clientSecret,
					grant_type: "authorization_code",
					code,
					redirect_uri: redirectUri,
				});
				const exchange = await fetcher("https://discord.com/api/v10/oauth2/token", {
					method: "POST",
					headers: { "content-type": "application/x-www-form-urlencoded" },
					body: form.toString(),
				});
				const tokenBody = (await exchange.json().catch(() => ({}))) as Record<string, unknown>;
				if (!exchange.ok || typeof tokenBody.access_token !== "string") {
					session.status = "failed";
					session.error = typeof tokenBody.error === "string" ? tokenBody.error : `http_${exchange.status}`;
					return htmlResponse(502, "Discord OAuth failed", `Could not exchange OAuth code (${session.error}).`);
				}
				let ownerUserId: string | undefined;
				let ownerUsername: string | undefined;
				const meResponse = await fetcher("https://discord.com/api/v10/users/@me", {
					headers: { authorization: `Bearer ${tokenBody.access_token}` },
				}).catch(() => undefined);
				if (meResponse?.ok) {
					const me = (await meResponse.json().catch(() => ({}))) as Record<string, unknown>;
					if (typeof me.id === "string") ownerUserId = me.id;
					if (typeof me.username === "string") ownerUsername = me.username;
				}
				const relayToken = randomToken("gwrelay_", 24);
				bindingsByToken.set(relayToken, { platform: "discord", workspaceId: guildId, relayToken });
				session.credentials = {
					platform: "discord",
					relayToken,
					guildId,
					...(ownerUserId ? { ownerUserId } : {}),
					...(ownerUsername ? { ownerUsername } : {}),
				};
				session.status = "completed";
				return htmlResponse(
					200,
					"Connected to gajae-way!",
					"Discord server authorized. Return to your terminal — you can close this browser tab.",
				);
			}

			// 5. Open a short-lived WebSocket connection ticket (Slack Socket Mode compatible)
			if (request.method === "POST" && path === "/v1/connections/open") {
				const bearer = extractBearerToken(request.headers.get("authorization"));
				const binding = bearer ? bindingsByToken.get(bearer) : undefined;
				if (!binding) return jsonResponse(401, { ok: false, error: "invalid_relay_token" });
				const ticket = randomToken("gwticket_", 24);
				tickets.set(ticket, {
					ticket,
					platform: binding.platform,
					workspaceId: binding.workspaceId,
					expiresAt: now() + WS_TICKET_TTL_MS,
				});
				const wsUrl = `${toWebSocketBase(baseUrl())}/v1/ws?ticket=${encodeURIComponent(ticket)}`;
				return jsonResponse(200, { ok: true, url: wsUrl });
			}

			// 6. WebSocket upgrade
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

			// 7. Slack Events API webhook -> Socket Mode `events_api` envelope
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
				const { delivered, envelopeId } = pushSlackEnvelope(teamId, "events_api", payload);
				return jsonResponse(200, { ok: true, delivered, envelopeId });
			}

			// 8. Slack Slash Commands & Interactive webhooks -> Socket Mode envelopes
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
					pushSlackEnvelope(teamId, "slash_commands", payload);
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
				pushSlackEnvelope(teamId, "interactive", payload);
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
			message(_ws, message) {
				try {
					const parsed = JSON.parse(typeof message === "string" ? message : Buffer.from(message).toString("utf8")) as {
						envelope_id?: unknown;
					};
					if (typeof parsed.envelope_id === "string") {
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
				if (set.size === 0) sockets.delete(key);
			},
		},
	});

	if (!resolvedBaseUrl) resolvedBaseUrl = `http://${server.hostname}:${server.port}`;

	return {
		server,
		baseUrl: resolvedBaseUrl,
		stop: () => {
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
