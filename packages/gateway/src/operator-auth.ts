import { createHash, timingSafeEqual } from "node:crypto";

/**
 * Verify a caller-presented operator token against the digest configured for
 * the gateway. Only the digest lives in the gateway; children never receive the
 * original token. Missing or malformed credentials are never operator proof.
 */
export function verifyOperatorToken(token: unknown): boolean {
	const verifier = process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256;
	if (
		typeof verifier !== "string" ||
		!/^[a-f0-9]{64}$/i.test(verifier) ||
		typeof token !== "string" ||
		!/^[a-f0-9]{64}$/i.test(token)
	)
		return false;
	return timingSafeEqual(createHash("sha256").update(token).digest(), Buffer.from(verifier, "hex"));
}
