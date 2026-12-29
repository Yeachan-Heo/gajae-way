import { createHash, createHmac, randomBytes, timingSafeEqual } from "node:crypto";

export const SLACK_SIGNATURE_MAX_AGE_SECONDS = 300;
export const RELAY_TOKEN_PREFIX = "gwrelay_v1.";

export function randomToken(prefix: string, byteLength = 24): string {
	return `${prefix}${randomBytes(byteLength).toString("base64url")}`;
}

/** Stable SHA-256 hex digest persisted in place of the bearer token. */
export function hashRelayToken(token: string): string {
	return createHash("sha256").update(token).digest("hex");
}

export function constantTimeEqual(a: string, b: string): boolean {
	const left = Buffer.from(a, "utf8");
	const right = Buffer.from(b, "utf8");
	if (left.length !== right.length) return false;
	return timingSafeEqual(left, right);
}

export function computeSlackSignature(signingSecret: string, timestamp: string, rawBody: string): string {
	const base = `v0:${timestamp}:${rawBody}`;
	const digest = createHmac("sha256", signingSecret).update(base, "utf8").digest("hex");
	return `v0=${digest}`;
}

export function verifySlackSignature(input: {
	readonly signingSecret: string;
	readonly timestamp: string | null;
	readonly signature: string | null;
	readonly rawBody: string;
	readonly nowSeconds?: number;
}): boolean {
	if (!input.timestamp || !input.signature) return false;
	const parsedTs = Number.parseInt(input.timestamp, 10);
	if (!Number.isFinite(parsedTs) || String(parsedTs) !== input.timestamp.trim()) return false;
	const nowSeconds = input.nowSeconds ?? Math.floor(Date.now() / 1000);
	if (Math.abs(nowSeconds - parsedTs) > SLACK_SIGNATURE_MAX_AGE_SECONDS) return false;
	const expected = computeSlackSignature(input.signingSecret, input.timestamp, input.rawBody);
	return constantTimeEqual(expected, input.signature);
}

export function extractBearerToken(authorization: string | null): string | undefined {
	if (!authorization) return undefined;
	const match = /^Bearer\s+(\S+)$/i.exec(authorization.trim());
	return match?.[1];
}

export interface RelayTokenClaims {
	readonly platform: "slack";
	readonly workspaceId: string;
	readonly iat: number;
}

/**
 * Signs a stateless, restart-safe relay bearer token (`gwrelay_v1.<payload>.<sig>`).
 * Because verification depends only on `tokenSecret`, workspaces remain connected
 * across relay restarts, redeploys, and horizontal replicas without re-running OAuth.
 */
export function signRelayToken(
	claims: { readonly platform: "slack"; readonly workspaceId: string; readonly iat?: number },
	tokenSecret: string,
): string {
	const payload = Buffer.from(
		JSON.stringify({
			p: claims.platform,
			w: claims.workspaceId,
			i: claims.iat ?? Math.floor(Date.now() / 1000),
		}),
		"utf8",
	).toString("base64url");
	const sig = createHmac("sha256", tokenSecret).update(`${RELAY_TOKEN_PREFIX}${payload}`, "utf8").digest("base64url");
	return `${RELAY_TOKEN_PREFIX}${payload}.${sig}`;
}

export function verifyRelayToken(token: string, tokenSecret: string): RelayTokenClaims | undefined {
	if (!token.startsWith(RELAY_TOKEN_PREFIX)) return undefined;
	const body = token.slice(RELAY_TOKEN_PREFIX.length);
	const dot = body.indexOf(".");
	if (dot <= 0 || dot === body.length - 1 || body.indexOf(".", dot + 1) !== -1) return undefined;
	const payload = body.slice(0, dot);
	const sig = body.slice(dot + 1);
	const expected = createHmac("sha256", tokenSecret)
		.update(`${RELAY_TOKEN_PREFIX}${payload}`, "utf8")
		.digest("base64url");
	if (!constantTimeEqual(expected, sig)) return undefined;
	try {
		const decoded = JSON.parse(Buffer.from(payload, "base64url").toString("utf8")) as Record<string, unknown>;
		if (decoded.p !== "slack") return undefined;
		if (typeof decoded.w !== "string" || decoded.w.length === 0) return undefined;
		if (typeof decoded.i !== "number" || !Number.isFinite(decoded.i)) return undefined;
		return { platform: "slack", workspaceId: decoded.w, iat: decoded.i };
	} catch {
		return undefined;
	}
}
