import { createHmac, randomBytes, timingSafeEqual } from "node:crypto";

export const SLACK_SIGNATURE_MAX_AGE_SECONDS = 300;

export function randomToken(prefix: string, byteLength = 24): string {
	return `${prefix}${randomBytes(byteLength).toString("base64url")}`;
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
