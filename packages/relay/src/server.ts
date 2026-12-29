import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { chmod, mkdir, rename, rm, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import type { Server, ServerWebSocket } from "bun";
import {
	constantTimeEqual,
	extractBearerToken,
	hashRelayToken,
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
	/**
	 * Directory for the durable hashed workspace-binding registry.
	 * Defaults to `GAJAEWAY_RELAY_DATA_DIR` when set; omit to run stateless.
	 */
	readonly dataDir?: string;
	/** Explicit bindings file path; overrides `dataDir/bindings.json`. */
	readonly bindingsFile?: string;
	/** Maximum unacknowledged envelopes retained across all workspaces. */
	readonly maxPendingEnvelopes?: number;
	/** Maximum total UTF-8 bytes of unacknowledged envelopes. */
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
}

interface WorkspaceBinding {
	readonly platform: "slack";
	readonly workspaceId: string;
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

function loadBindings(path: string): Map<string, WorkspaceBinding> {
	const bindings = new Map<string, WorkspaceBinding>();
	let text: string;
	try {
		text = readFileSync(path, "utf8");
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ENOENT") return bindings;
		const detail = error instanceof Error ? error.message : String(error);
		throw new Error(`relay bindings store ${path} is unreadable (${detail}); refusing to start`);
	}
	let parsed: unknown;
	try {
		parsed = JSON.parse(text);
	} catch {
		throw new Error(`relay bindings store ${path} is corrupt: not valid JSON; refusing to start`);
	}
	if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
		throw new Error(`relay bindings store ${path} is corrupt: root must be a JSON object; refusing to start`);
	}
	const root = parsed as Record<string, unknown>;
	if (root.version !== 1 || !Array.isArray(root.bindings)) {
		throw new Error(
			`relay bindings store ${path} is corrupt: expected version 1 and a bindings array; refusing to start`,
		);
	}
	for (const raw of root.bindings) {
		if (typeof raw !== "object" || raw === null || Array.isArray(raw)) {
			throw new Error(`relay bindings store ${path} is corrupt: binding entry must be an object; refusing to start`);
		}
		const entry = raw as Record<string, unknown>;
		if (typeof entry.tokenHash !== "string" || !/^[0-9a-f]{64}$/.test(entry.tokenHash)) {
			throw new Error(
				`relay bindings store ${path} is corrupt: binding tokenHash must be a SHA-256 hex digest; refusing to start`,
			);
		}
		if (entry.platform !== "slack" || typeof entry.workspaceId !== "string" || entry.workspaceId.trim() === "") {
			throw new Error(
				`relay bindings store ${path} is corrupt: binding needs platform slack and a non-empty workspaceId; refusing to start`,
			);
		}
		bindings.set(entry.tokenHash, { platform: "slack", workspaceId: entry.workspaceId });
	}
	return bindings;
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
	const configuredDataDir =
		config.dataDir ??
		(process.env.GAJAEWAY_RELAY_DATA_DIR?.trim() ? process.env.GAJAEWAY_RELAY_DATA_DIR.trim() : undefined);
	const bindingsFile =
		config.bindingsFile ?? (configuredDataDir ? join(configuredDataDir, "bindings.json") : undefined);
	const bindingsByTokenHash = bindingsFile ? loadBindings(bindingsFile) : new Map<string, WorkspaceBinding>();

	const sessions = new Map<string, PairingSession>();
	const tickets = new Map<string, WsTicket>();
	const sockets = new Map<string, Set<ServerWebSocket<WsData>>>();
	const pendingEnvelopes = new Map<string, Map<string, PendingEnvelope>>();
	const ackedEnvelopes: string[] = [];
	let pendingCount = 0;
	let pendingBytes = 0;
	const maxPendingEnvelopes = config.maxPendingEnvelopes ?? DEFAULT_MAX_PENDING_ENVELOPES;
	const maxPendingBytes = config.maxPendingBytes ?? DEFAULT_MAX_PENDING_BYTES;
	const pendingRetentionMs = config.pendingRetentionMs ?? DEFAULT_PENDING_RETENTION_MS;
	const pendingRetryIntervalMs = config.pendingRetryIntervalMs ?? DEFAULT_PENDING_RETRY_INTERVAL_MS;

	let persistQueue: Promise<void> = Promise.resolve();
	const persistBindings = (): Promise<void> => {
		if (!bindingsFile) return Promise.resolve();
		const next = persistQueue
			.catch(() => undefined)
			.then(async () => {
				const bindings = [...bindingsByTokenHash.entries()]
					.map(([tokenHash, binding]) => ({
						tokenHash,
						platform: binding.platform,
						workspaceId: binding.workspaceId,
					}))
					.sort((a, b) => a.tokenHash.localeCompare(b.tokenHash));
				await mkdir(dirname(bindingsFile), { recursive: true, mode: 0o700 });
				const temporary = `${bindingsFile}.tmp-${process.pid}-${randomUUID()}`;
				try {
					await writeFile(temporary, `${JSON.stringify({ version: 1, bindings }, null, "\t")}\n`, {
						mode: 0o600,
					});
					await chmod(temporary, 0o600);
					await rename(temporary, bindingsFile);
				} finally {
					await rm(temporary, { force: true });
				}
			});
		persistQueue = next;
		return next;
	};

	const removePending = (key: string, envelopeId: string): void => {
		const map = pendingEnvelopes.get(key);
		const entry = map?.get(envelopeId);
		if (!map || !entry) return;
		map.delete(envelopeId);
		pendingCount = Math.max(0, pendingCount - 1);
		pendingBytes = Math.max(0, pendingBytes - entry.bytes);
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

	const trackPendingEnvelope = (key: string, envelopeId: string, frame: string, bytes: number): void => {
		let map = pendingEnvelopes.get(key);
		if (!map) {
			map = new Map();
			pendingEnvelopes.set(key, map);
		}
		map.set(envelopeId, { envelopeId, frame, bytes, expiresAt: now() + pendingRetentionMs });
		pendingCount++;
		pendingBytes += bytes;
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
		if (pendingCount >= maxPendingEnvelopes || bytes > maxPendingBytes - pendingBytes) {
			return { delivered: 0, envelopeId, error: "relay_queue_full" };
		}
		let delivered = 0;
		for (const peer of peers) {
			try {
				peer.send(frame);
				delivered++;
			} catch {
				// Stale socket is cleaned up by close handler.
			}
		}
		if (delivered > 0) trackPendingEnvelope(key, envelopeId, frame, bytes);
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
				const tokenHash = hashRelayToken(relayToken);
				if (bindingsFile) {
					bindingsByTokenHash.set(tokenHash, { platform: "slack", workspaceId: teamId });
					try {
						await persistBindings();
					} catch {
						bindingsByTokenHash.delete(tokenHash);
						session.status = "failed";
						session.error = "bindings_store_failed";
						return htmlResponse(
							500,
							"Relay storage unavailable",
							"Could not persist the workspace binding. Please retry pairing.",
						);
					}
				}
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

			// 4. Open a short-lived WebSocket connection ticket (stateless HMAC token verification + restored binding store)
			if (request.method === "POST" && path === "/v1/connections/open") {
				const bearer = extractBearerToken(request.headers.get("authorization"));
				const claims = bearer && tokenSecret ? verifyRelayToken(bearer, tokenSecret) : undefined;
				const stored = bearer ? bindingsByTokenHash.get(hashRelayToken(bearer)) : undefined;
				const binding = claims ?? stored;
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
				// Replay any still-unacknowledged envelopes from before a brief reconnect
				pruneExpired();
				const pending = pendingEnvelopes.get(key);
				if (pending) {
					for (const entry of [...pending.values()]) {
						try {
							ws.send(entry.frame);
						} catch {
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
				const set = sockets.get(key);
				if (!set) return;
				set.delete(ws);
				if (set.size === 0) sockets.delete(key);
			},
		},
	});

	const retryTimer = setInterval(() => {
		pruneExpired();
		for (const [key, map] of pendingEnvelopes) {
			const peers = sockets.get(key);
			if (!peers || peers.size === 0) continue;
			for (const entry of map.values()) {
				for (const peer of peers) {
					try {
						peer.send(entry.frame);
					} catch {
						// Stale socket is cleaned up by close handler.
					}
				}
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
			for (const set of sockets.values()) total += set.size;
			return total;
		},
		acknowledgedEnvelopes: () => [...ackedEnvelopes],
		pendingEnvelopeCount: () => pendingCount,
	};
}
