import { expect, test } from "bun:test";
import { classifyProviderError, formatVoiceDuration } from "../src/index";

test("an OpenAI-compatible error envelope is classified and redacted", async () => {
	const failure = await classifyProviderError(
		Response.json(
			{
				error: {
					message: "Invalid voice for key sk-live-abcdef123456",
					type: "invalid_request_error",
					code: "invalid_voice",
				},
			},
			{ status: 400 },
		),
	);
	expect(failure.code).toBe("invalid_voice");
	expect(failure.category).toBe("provider_error");
	expect(failure.diagnostic).not.toContain("sk-live-abcdef123456");
	const auth = await classifyProviderError(Response.json({ error: { message: "bad key" } }, { status: 401 }));
	expect(auth.code).toBe("authentication");
});

test("ElevenLabs fields still take precedence over an error envelope", async () => {
	const failure = await classifyProviderError(
		Response.json({ detail: { code: "voice_not_found" }, error: { code: "other" } }, { status: 404 }),
	);
	expect(failure.code).toBe("voice_not_found");
});

test("exhausted credits and OpenAI quota or spend limits take precedence over HTTP throttling", async () => {
	for (const code of [
		"quota_exceeded",
		"insufficient_credits",
		"credit_balance_exhausted",
		"insufficient_quota",
		"billing_hard_limit_reached",
		"billing_limit_reached",
	]) {
		for (const envelope of ["detail", "error"]) {
			for (const field of ["code", "status", "type"]) {
				for (const status of [402, 429]) {
					const failure = await classifyProviderError(Response.json({ [envelope]: { [field]: code } }, { status }));
					expect(failure.category).toBe("quota_exceeded");
					expect(failure.code).toBe("quota_exceeded");
					expect(failure.status).toBe(status);
				}
			}
		}
	}
});

test("genuine throttling stays rate limited rather than becoming quota exhaustion", async () => {
	for (const error of [
		{ code: "rate_limit_exceeded", type: "requests", message: "Request rate limit reached" },
		{ code: "rate_limit_exceeded", type: "tokens", message: "Token rate limit reached" },
		{ code: "too_many_requests", message: "Per-minute quota reached; retry after 1 second" },
		{ code: "concurrent_limit_exceeded", message: "Too many concurrent requests" },
		{},
	]) {
		const failure = await classifyProviderError(Response.json({ error }, { status: 429 }));
		expect(failure.category).toBe("rate_limited");
		expect(failure.code).toBe("rate_limited");
	}
	const failure = await classifyProviderError(
		Response.json({ error: { code: "rate_limit_exceeded" } }, { status: 503 }),
	);
	expect(failure.category).toBe("rate_limited");
});

test("voice durations read in seconds under a minute and m:ss above", () => {
	expect(formatVoiceDuration(4.26)).toBe("4.3s");
	expect(formatVoiceDuration(75)).toBe("1:15");
});
