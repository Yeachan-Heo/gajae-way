import { createHmac, randomBytes, timingSafeEqual } from "node:crypto";
import type { Store } from "../store";

/**
 * Env var delivered to hosted chat sessions and forwarded in the CLI hello.
 * The value is a signed per-binding credential, never a routing hint.
 */
export const SESSION_PRINCIPAL_ENV = "GAJAEWAY_SESSION_TOKEN";

const SESSION_PRINCIPAL_KEY = "session-principal-hmac-key";
const SESSION_PRINCIPAL_TOKEN_PREFIX = "gwp1";
const MAX_SESSION_PRINCIPAL_TOKEN_CHARS = 4_096;

/** Authenticated conversation session identity for a connection. */
export interface SessionPrincipal {
	readonly originKey: string;
	readonly epoch: number;
	readonly sessionId: string;
}

const principalKeyCache = new WeakMap<Store, string>();

function sessionPrincipalKey(store: Store): string {
	const cached = principalKeyCache.get(store);
	if (cached) return cached;
	let key = store.core.metaGet(SESSION_PRINCIPAL_KEY);
	if (!key) {
		key = randomBytes(32).toString("hex");
		store.core.metaSet(SESSION_PRINCIPAL_KEY, key);
	}
	principalKeyCache.set(store, key);
	return key;
}

/**
 * Deterministic per-binding credential so a pending `session.create` request
 * stays replay-identical across crashes and restarts. Rotation changes epoch
 * and invalidates every token from the previous binding.
 */
export function sessionPrincipalToken(store: Store, originKey: string, epoch: number): string {
	const payload = Buffer.from(JSON.stringify({ o: originKey, e: epoch })).toString("base64url");
	const mac = createHmac("sha256", sessionPrincipalKey(store)).update(payload).digest("base64url");
	return `${SESSION_PRINCIPAL_TOKEN_PREFIX}.${payload}.${mac}`;
}

/**
 * Verify a hello-presented credential against the current durable binding.
 * Unknown, malformed, stale-epoch, or unbound tokens authenticate nothing.
 */
/** Exact-value redaction index for the session credentials currently bound to active conversations. */
export function activeSessionPrincipalTokens(store: Store): string[] {
	return store.bindings
		.sessionPrincipalBindings()
		.map(({ originKey, epoch }) => sessionPrincipalToken(store, originKey, epoch));
}

export function verifySessionPrincipalToken(store: Store, token: unknown): SessionPrincipal | undefined {
	if (typeof token !== "string" || token.length === 0 || token.length > MAX_SESSION_PRINCIPAL_TOKEN_CHARS)
		return undefined;
	const parts = token.split(".");
	if (parts.length !== 3 || parts[0] !== SESSION_PRINCIPAL_TOKEN_PREFIX) return undefined;
	const payloadPart = parts[1];
	const macPart = parts[2];
	if (!payloadPart || !macPart) return undefined;
	let secret: string | undefined;
	try {
		secret = principalKeyCache.get(store) ?? store.core.metaGet(SESSION_PRINCIPAL_KEY);
		if (secret) principalKeyCache.set(store, secret);
	} catch {
		return undefined;
	}
	if (!secret) return undefined;
	const expected = createHmac("sha256", secret).update(payloadPart).digest();
	let provided: Buffer;
	try {
		provided = Buffer.from(macPart, "base64url");
	} catch {
		return undefined;
	}
	if (provided.length !== expected.length || !timingSafeEqual(provided, expected)) return undefined;
	let claims: unknown;
	try {
		claims = JSON.parse(Buffer.from(payloadPart, "base64url").toString("utf8"));
	} catch {
		return undefined;
	}
	if (!claims || typeof claims !== "object" || Array.isArray(claims)) return undefined;
	const { o, e } = claims as { o?: unknown; e?: unknown };
	if (
		typeof o !== "string" ||
		o.length === 0 ||
		o.length > 1_024 ||
		typeof e !== "number" ||
		!Number.isSafeInteger(e) ||
		e < 0
	)
		return undefined;
	let binding: { readonly sessionId: string; readonly epoch: number } | undefined;
	try {
		binding = store.bindings.getSessionRecord(o);
	} catch {
		return undefined;
	}
	if (!binding?.sessionId || binding.epoch !== e) return undefined;
	return { originKey: o, epoch: e, sessionId: binding.sessionId };
}
