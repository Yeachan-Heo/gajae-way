import { createHash, randomBytes, randomUUID } from "node:crypto";
import { isIP } from "node:net";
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
	 * Independent HMAC secret used to sign and verify restart-safe `gwrelay_v1.…` tokens.
	 * Required: must not reuse or equal `slack.signingSecret`, so exposing the Slack webhook
	 * signing secret cannot be used to forge relay tokens.
	 */
	readonly tokenSecret: string;
	readonly slack?: RelaySlackConfig;
	/**
	 * Request header in which a trusted reverse proxy reports the client address, used
	 * for the per-source pairing limit. Unset means clients connect directly and the
	 * peer address is used.
	 */
	readonly clientIpHeader?: string;
	/**
	 * Per-source admission limit for `POST /v1/connect/sessions` keyed on the
	 * client address: `clientIpHeader` when set, otherwise the socket peer address.
	 * Kept separate from the global pairing-session cap so a single source cannot
	 * allocate every pairing slot.
	 */
	readonly pairingAdmissionLimit?: {
		readonly windowMs?: number;
		readonly maxRequestsPerSource?: number;
	};
	readonly fetch?: RelayFetchLike;
	readonly now?: () => number;
	/**
	 * How long a Slack webhook waits for the connected local adapter to ACK
	 * `{ envelope_id }` before returning HTTP 503 (default 2,500ms, within Slack's 3s budget).
	 */
	readonly ackTimeoutMs?: number;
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
	/** Server-minted OAuth state issued only after the user submits `userCode` in their browser. */
	oauthState?: string;
	/** SHA-256 hash of the HttpOnly browser cookie set by the verification POST. */
	browserSecretHash?: string;
	readonly expiresAt: number;
	status: "pending" | "exchanging" | "completed" | "failed";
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
	readonly connectionId: string;
	readonly resolve: (acked: boolean) => void;
	readonly timer: ReturnType<typeof setTimeout>;
}

interface WsData {
	readonly platform: RelayPlatform;
	readonly workspaceId: string;
	readonly connectionId: string;
}

/** Matches the app manifest's SLACK_BOT_SCOPES in packages/cli/src/slack-setup.ts. */
export const DEFAULT_SLACK_SCOPES = [
	"app_mentions:read",
	"assistant:write",
	"bookmarks:read",
	"bookmarks:write",
	"calls:read",
	"calls:write",
	"canvases:read",
	"canvases:write",
	"channels:history",
	"channels:join",
	"channels:manage",
	"channels:read",
	"channels:write.invites",
	"channels:write.topic",
	"chat:write",
	"chat:write.customize",
	"chat:write.public",
	"commands",
	"dnd:read",
	"emoji:read",
	"files:read",
	"files:write",
	"groups:history",
	"groups:read",
	"groups:write",
	"groups:write.invites",
	"groups:write.topic",
	"im:history",
	"im:read",
	"im:write",
	"im:write.topic",
	"lists:read",
	"lists:write",
	"mpim:history",
	"mpim:read",
	"mpim:write",
	"mpim:write.topic",
	"pins:read",
	"pins:write",
	"reactions:read",
	"reactions:write",
	"reminders:read",
	"reminders:write",
	"search:read.files",
	"search:read.public",
	"search:read.users",
	"team:read",
	"usergroups:read",
	"usergroups:write",
	"users.profile:read",
	"users:read",
	"users:read.email",
	"users:write",
] as const;

const PAIRING_TTL_MS = 10 * 60_000;
const MAX_PAIRING_SESSIONS = 1024;
const DEFAULT_PAIRING_ADMISSION_WINDOW_MS = PAIRING_TTL_MS;
const DEFAULT_MAX_SESSION_REQUESTS_PER_SOURCE = 32;
const WS_TICKET_TTL_MS = 60_000;
const DEFAULT_ACK_TIMEOUT_MS = 2_500;
const USER_CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
const VERIFY_PAGE_CSP = "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'";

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

function readCookie(header: string | null, name: string): string | undefined {
	if (!header) return undefined;
	for (const part of header.split(";")) {
		const [rawName, ...rest] = part.trim().split("=");
		if (rawName === name) return rest.join("=");
	}
	return undefined;
}

function hashBrowserSecret(secret: string): string {
	return createHash("sha256").update(secret, "utf8").digest("hex");
}

/** Groups an address for admission: IPv4 per address, IPv6 per /64, since one client usually controls a whole /64. */
function admissionSourceKey(address: string): string | undefined {
	const lower = address.trim().toLowerCase();
	const candidate = lower.startsWith("::ffff:") && isIP(lower.slice(7)) === 4 ? lower.slice(7) : lower;
	const family = isIP(candidate);
	if (family === 4) return candidate;
	if (family !== 6 || candidate.includes("%")) return undefined;
	const [head = "", tail] = new URL(`http://[${candidate}]`).hostname.slice(1, -1).split("::");
	const left = head === "" ? [] : head.split(":");
	const right = tail ? tail.split(":") : [];
	const groups =
		tail === undefined ? left : [...left, ...Array<string>(8 - left.length - right.length).fill("0"), ...right];
	return `${groups.slice(0, 4).join(":")}::/64`;
}

function isLoopbackHostname(hostname: string): boolean {
	return hostname === "127.0.0.1" || hostname === "localhost" || hostname === "::1" || hostname === "[::1]";
}

function jsonResponse(status: number, body: unknown): Response {
	return new Response(JSON.stringify(body), {
		status,
		headers: { "content-type": "application/json; charset=utf-8", "cache-control": "no-store" },
	});
}

function htmlPageResponse(
	status: number,
	title: string,
	bodyHtml: string,
	options: { readonly csp?: string } = {},
): Response {
	const headers: Record<string, string> = {
		"content-type": "text/html; charset=utf-8",
		"cache-control": "no-store",
	};
	if (options.csp) headers["content-security-policy"] = options.csp;
	return new Response(
		`<!doctype html>
<html lang="en">
<head><meta charset="utf-8"><title>${escapeHtml(title)}</title>
<style>body{font-family:system-ui,-apple-system,sans-serif;max-width:520px;margin:80px auto;padding:0 20px;color:#111;line-height:1.5}h1{font-size:1.4rem}input{font-size:1.1rem;padding:8px 10px;letter-spacing:0.08em;text-transform:uppercase;width:200px}button{font-size:1rem;padding:9px 16px;margin-left:8px;cursor:pointer}</style>
</head>
<body><h1>${escapeHtml(title)}</h1>${bodyHtml}</body>
</html>`,
		{ status, headers },
	);
}

function htmlResponse(status: number, title: string, message: string): Response {
	return htmlPageResponse(status, title, `<p>${escapeHtml(message)}</p>`);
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
	const tokenSecret = config.tokenSecret?.trim();
	if (!tokenSecret) {
		throw new Error(
			"Relay token signing secret is required: set GAJAEWAY_RELAY_TOKEN_SECRET to a secret independent from the Slack signing secret.",
		);
	}
	if (config.slack?.signingSecret && tokenSecret === config.slack.signingSecret) {
		throw new Error(
			"Relay token signing secret must be independent from the Slack signing secret: a signing-secret leak must not permit relay-token forgery.",
		);
	}

	const ackTimeoutMs = config.ackTimeoutMs ?? DEFAULT_ACK_TIMEOUT_MS;
	const admissionWindowMs = config.pairingAdmissionLimit?.windowMs ?? DEFAULT_PAIRING_ADMISSION_WINDOW_MS;
	const admissionMaxRequests =
		config.pairingAdmissionLimit?.maxRequestsPerSource ?? DEFAULT_MAX_SESSION_REQUESTS_PER_SOURCE;
	if (!Number.isFinite(admissionWindowMs) || admissionWindowMs <= 0) {
		throw new Error("pairingAdmissionLimit.windowMs must be a positive number");
	}
	if (!Number.isInteger(admissionMaxRequests) || admissionMaxRequests <= 0) {
		throw new Error("pairingAdmissionLimit.maxRequestsPerSource must be a positive integer");
	}

	// All pairing, ticket, and WebSocket connection state is process-local: the relay
	// supports a single stateful replica only (it does not support horizontal replicas).
	const sessions = new Map<string, PairingSession>();
	const sessionsByOAuthState = new Map<string, string>();
	const tickets = new Map<string, WsTicket>();
	const sockets = new Map<string, Map<string, ServerWebSocket<WsData>>>();
	const inflightAcks = new Map<string, InflightAck>();
	const ackedEnvelopes: string[] = [];
	const admissionBySource = new Map<string, { count: number; resetsAt: number }>();

	const pruneExpired = (): void => {
		const ts = now();
		for (const [id, session] of sessions) {
			if (session.expiresAt <= ts) {
				if (session.oauthState) sessionsByOAuthState.delete(session.oauthState);
				sessions.delete(id);
			}
		}
		for (const [id, ticket] of tickets) if (ticket.expiresAt <= ts) tickets.delete(id);
		for (const [source, window] of admissionBySource) {
			if (window.resetsAt <= ts) admissionBySource.delete(source);
		}
	};

	/**
	 * Sends a Socket Mode envelope to exactly one adapter connection per workspace
	 * (the most recently connected live socket, never broadcast) and waits for
	 * explicit `{ envelope_id }` acknowledgement before the webhook responds 200.
	 * Only the assigned connection's ACK is accepted. A missing ACK, timeout, or
	 * assigned-connection disconnect resolves `{ acked: false }` so the caller
	 * returns HTTP 503 instead of acknowledging work it has not handed off.
	 */
	const deliverAndAwaitAck = async (
		teamId: string,
		type: string,
		payload: unknown,
	): Promise<{ readonly acked: boolean; readonly envelopeId: string }> => {
		const key = workspaceKey("slack", teamId);
		const envelopeId = randomUUID();
		const frame = JSON.stringify({
			envelope_id: envelopeId,
			type,
			payload,
			accepts_response_payload: type === "slash_commands" || type === "interactive",
		});
		const peers = sockets.get(key);
		if (!peers || peers.size === 0) return { acked: false, envelopeId };
		let peer: ServerWebSocket<WsData> | undefined;
		for (const candidate of [...peers.values()].reverse()) {
			try {
				candidate.send(frame);
				peer = candidate;
				break;
			} catch {
				// Stale socket is cleaned up by close handler.
			}
		}
		if (!peer) return { acked: false, envelopeId };
		const assignedConnectionId = peer.data.connectionId;
		const ackPromise = new Promise<boolean>((resolve) => {
			const timer = setTimeout(() => {
				const inflight = inflightAcks.get(envelopeId);
				if (!inflight) return;
				inflightAcks.delete(envelopeId);
				inflight.resolve(false);
			}, ackTimeoutMs);
			inflightAcks.set(envelopeId, {
				workspaceKey: key,
				connectionId: assignedConnectionId,
				resolve,
				timer,
			});
		});
		const acked = await ackPromise;
		return { acked, envelopeId };
	};

	let resolvedBaseUrl = config.publicBaseUrl?.replace(/\/+$/, "");

	const baseUrl = (): string => {
		if (resolvedBaseUrl) return resolvedBaseUrl;
		return `http://${server.hostname}:${server.port}`;
	};

	const webOrigin = (): { readonly origin: string; readonly secure: boolean; readonly loopback: boolean } => {
		const parsed = new URL(baseUrl());
		return {
			origin: parsed.origin,
			secure: parsed.protocol === "https:",
			loopback: isLoopbackHostname(parsed.hostname),
		};
	};

	const browserCookieName = (secure: boolean, sessionId: string): string => {
		// Bind each pairing session to its own cookie name so concurrent flows in one
		// browser keep both verification bindings instead of overwriting a shared cookie.
		const sessionSuffix = createHash("sha256").update(sessionId, "utf8").digest("hex").slice(0, 24);
		return `${secure ? "__Host-" : ""}gwrelay_browser_${sessionSuffix}`;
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
				// A comma-separated header is read from the right: that entry was added by the
				// trusted proxy, while anything before it may come from the client.
				const forwarded = config.clientIpHeader
					? request.headers.get(config.clientIpHeader)?.split(",").at(-1)
					: currentServer.requestIP(request)?.address;
				const admissionSource = (forwarded && admissionSourceKey(forwarded)) || "unknown";
				const admissionTs = now();
				let admission = admissionBySource.get(admissionSource);
				if (!admission || admission.resetsAt <= admissionTs) {
					admission = { count: 0, resetsAt: admissionTs + admissionWindowMs };
					admissionBySource.set(admissionSource, admission);
				}
				if (admission.count >= admissionMaxRequests) {
					const retryAfter = Math.max(1, Math.ceil((admission.resetsAt - admissionTs) / 1000));
					return new Response(JSON.stringify({ error: "too_many_session_requests" }), {
						status: 429,
						headers: {
							"content-type": "application/json; charset=utf-8",
							"cache-control": "no-store",
							"retry-after": String(retryAfter),
						},
					});
				}
				admission.count += 1;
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

			// 2. Poll a pairing session, then delete it once the CLI has saved the credentials
			const pollMatch = /^\/v1\/connect\/sessions\/([^/]+)$/.exec(path);
			if ((request.method === "GET" || request.method === "DELETE") && pollMatch) {
				const sessionId = decodeURIComponent(pollMatch[1] as string);
				const session = sessions.get(sessionId);
				if (!session) return jsonResponse(404, { error: "session_not_found" });
				const bearer = extractBearerToken(request.headers.get("authorization"));
				if (!bearer || !constantTimeEqual(bearer, session.pollSecret)) {
					return jsonResponse(401, { error: "unauthorized" });
				}
				if (request.method === "DELETE") {
					if (session.oauthState) sessionsByOAuthState.delete(session.oauthState);
					sessions.delete(sessionId);
					return new Response(null, { status: 204, headers: { "cache-control": "no-store" } });
				}
				if (session.status === "pending" || session.status === "exchanging") {
					return jsonResponse(200, { status: "pending" });
				}
				if (session.status === "failed") {
					if (session.oauthState) sessionsByOAuthState.delete(session.oauthState);
					sessions.delete(sessionId);
					return jsonResponse(200, { status: "failed", error: session.error ?? "oauth_failed" });
				}
				// Stays readable with the poll secret until the CLI deletes the session or it
				// expires, so the same CLI run can retry a dropped poll response. A failed
				// credential write ends that run without deleting the session; a new CLI run
				// starts a new pairing session and cannot retrieve these credentials.
				return jsonResponse(200, { status: "completed", credentials: session.credentials });
			}

			// 3. Device-code verification page: operator manually enters the code shown in their own terminal
			if (request.method === "GET" && path === "/v1/oauth/slack/verify") {
				if (!config.slack) return htmlResponse(503, "Slack relay unavailable", "Slack OAuth is not configured.");
				return htmlPageResponse(
					200,
					"Confirm gajae-way CLI code",
					`<p>Enter the one-time code displayed in your <code>gajaeway connect slack</code> terminal. Never enter a code sent to you by someone else.</p>
<form method="POST" action="/v1/oauth/slack/verify">
  <input name="user_code" placeholder="XXXX-XXXX" autocomplete="off" required />
  <button type="submit">Continue to Slack</button>
</form>`,
					{ csp: VERIFY_PAGE_CSP },
				);
			}

			if (request.method === "POST" && path === "/v1/oauth/slack/verify") {
				if (!config.slack) return htmlResponse(503, "Slack relay unavailable", "Slack OAuth is not configured.");
				const web = webOrigin();
				if (!web.secure && !web.loopback) {
					return htmlResponse(503, "HTTPS required", "This relay must be served over HTTPS for browser verification.");
				}
				const originHeader = request.headers.get("origin");
				let originMatches = false;
				if (originHeader) {
					try {
						originMatches = new URL(originHeader).origin === web.origin;
					} catch {
						originMatches = false;
					}
				}
				if (!originMatches) {
					return htmlResponse(403, "Invalid origin", "This code must be entered at the relay's own verification page.");
				}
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
						"That pairing code is invalid or expired. Check your terminal and try again.",
					);
				}
				const oauthState = randomToken("gwstate_", 24);
				const browserSecret = randomToken("gwsec_", 32);
				matched.oauthState = oauthState;
				matched.browserSecretHash = hashBrowserSecret(browserSecret);
				sessionsByOAuthState.set(oauthState, matched.sessionId);

				const redirectUri = `${baseUrl()}/v1/oauth/slack/callback`;
				const scopes = (config.slack.scopes ?? DEFAULT_SLACK_SCOPES).join(",");
				const authorize = new URL("https://slack.com/oauth/v2/authorize");
				authorize.searchParams.set("client_id", config.slack.clientId);
				authorize.searchParams.set("scope", scopes);
				authorize.searchParams.set("redirect_uri", redirectUri);
				authorize.searchParams.set("state", oauthState);
				const cookieName = browserCookieName(web.secure, matched.sessionId);
				const maxAge = Math.max(1, Math.floor((matched.expiresAt - now()) / 1000));
				const setCookie = `${cookieName}=${browserSecret}; Path=/; HttpOnly; SameSite=Lax; Max-Age=${maxAge}${
					web.secure ? "; Secure" : ""
				}`;
				return new Response(null, {
					status: 302,
					headers: {
						location: authorize.toString(),
						"set-cookie": setCookie,
						"cache-control": "no-store",
					},
				});
			}

			if (request.method === "GET" && path === "/v1/oauth/slack/callback") {
				if (!config.slack || !tokenSecret)
					return htmlResponse(503, "Slack relay unavailable", "Slack OAuth is not configured.");
				const state = url.searchParams.get("state");
				const code = url.searchParams.get("code");
				const oauthError = url.searchParams.get("error");
				const sessionId = state ? sessionsByOAuthState.get(state) : undefined;
				const session = sessionId ? sessions.get(sessionId) : undefined;
				if (session?.platform !== "slack" || session.status !== "pending") {
					return htmlResponse(400, "Invalid session", "This gajae-way connect session expired or was already used.");
				}
				const web = webOrigin();
				const cookieName = browserCookieName(web.secure, session.sessionId);
				const providedSecret = readCookie(request.headers.get("cookie"), cookieName);
				const providedHash = providedSecret ? hashBrowserSecret(providedSecret) : undefined;
				if (
					!providedHash ||
					!session.browserSecretHash ||
					!constantTimeEqual(providedHash, session.browserSecretHash)
				) {
					// Reject without exchanging the code, consuming state, or failing the session.
					return htmlResponse(
						403,
						"Browser verification required",
						"This authorization response did not come from the browser that entered the pairing code. Return to the terminal and start again.",
					);
				}
				if (state) sessionsByOAuthState.delete(state);
				session.oauthState = undefined;
				session.browserSecretHash = undefined;
				if (oauthError || !code) {
					session.status = "failed";
					session.error = oauthError ?? "missing_code";
					return htmlResponse(400, "Slack authorization cancelled", `Slack returned: ${session.error}`);
				}
				// Atomically claim the session before awaiting the upstream token exchange so
				// a concurrent callback or code re-verification cannot start a second exchange
				// and overwrite the credentials handed to the CLI.
				session.status = "exchanging";
				const redirectUri = `${baseUrl()}/v1/oauth/slack/callback`;
				const form = new URLSearchParams({
					client_id: config.slack.clientId,
					client_secret: config.slack.clientSecret,
					code,
					redirect_uri: redirectUri,
				});
				let exchange: Response;
				try {
					exchange = await fetcher("https://slack.com/api/oauth.v2.access", {
						method: "POST",
						headers: { "content-type": "application/x-www-form-urlencoded" },
						body: form.toString(),
					});
				} catch {
					// OAuth state is already consumed, so transport rejection must transition
					// the session to a terminal failure visible to the polling CLI.
					session.status = "failed";
					session.error = "token_exchange_failed";
					return htmlResponse(502, "Slack OAuth failed", "Could not exchange OAuth code (token_exchange_failed).");
				}
				if (session.status !== "exchanging") {
					return htmlResponse(410, "Session expired", "This gajae-way connect session expired while authorizing.");
				}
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
			},
			message(ws, message) {
				try {
					const parsed = JSON.parse(typeof message === "string" ? message : Buffer.from(message).toString("utf8")) as {
						envelope_id?: unknown;
					};
					if (typeof parsed.envelope_id === "string") {
						const key = workspaceKey(ws.data.platform, ws.data.workspaceId);
						const inflight = inflightAcks.get(parsed.envelope_id);
						// Only the assigned connection may acknowledge an envelope.
						if (!inflight || inflight.workspaceKey !== key || inflight.connectionId !== ws.data.connectionId) {
							return;
						}
						clearTimeout(inflight.timer);
						inflightAcks.delete(parsed.envelope_id);
						inflight.resolve(true);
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
				if (peers) {
					peers.delete(ws.data.connectionId);
					if (peers.size === 0) sockets.delete(key);
				}
				// Ending the assigned connection ends any wait immediately with a 503,
				// even when other connections for the workspace are still live.
				for (const [envelopeId, inflight] of inflightAcks) {
					if (inflight.workspaceKey !== key || inflight.connectionId !== ws.data.connectionId) continue;
					clearTimeout(inflight.timer);
					inflightAcks.delete(envelopeId);
					inflight.resolve(false);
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
			for (const peers of sockets.values()) total += peers.size;
			return total;
		},
		acknowledgedEnvelopes: () => [...ackedEnvelopes],
	};
}
