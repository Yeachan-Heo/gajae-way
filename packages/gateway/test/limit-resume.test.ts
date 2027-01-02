import { expect, test } from "bun:test";
import { ClaudeTurnDecoder } from "../src/orchestrator/claude-engine";
import {
	describeReset,
	describeWait,
	type LimitResume,
	limitResumeAttempt,
	limitResumeDueAt,
	limitResumeMessageId,
	parseLimitResume,
} from "../src/orchestrator/limit-resume";

const NOW = Date.parse("2027-01-02T00:00:00Z");
const HOUR = 3_600_000;
const resume: LimitResume = {
	originRefJson: "{}",
	sessionId: "s",
	epoch: 1,
	opRef: "gw-p-1",
	attempt: 3,
	dueAtMs: NOW,
};

test("only a five-hour limit that resets within its own window is resumed, a minute after the reset", () => {
	expect(limitResumeDueAt({ window: "five_hour", resetsAtMs: NOW + HOUR }, NOW)).toBe(NOW + HOUR + 60_000);
	expect(limitResumeDueAt({ window: "five_hour", resetsAtMs: NOW - HOUR }, NOW)).toBe(NOW + 60_000);
	expect(limitResumeDueAt({ window: "five_hour", resetsAtMs: NOW + 7 * HOUR }, NOW)).toBeUndefined();
	expect(limitResumeDueAt({ window: "seven_day", resetsAtMs: NOW + HOUR }, NOW)).toBeUndefined();
	expect(limitResumeDueAt(undefined, NOW)).toBeUndefined();
});

test("the message id carries the attempt, and other ids count as none", () => {
	expect(limitResumeAttempt(limitResumeMessageId(resume))).toBe(3);
	expect(limitResumeAttempt("agent-run/s/batch")).toBe(0);
	expect(limitResumeAttempt("C1:1.0")).toBe(0);
});

test("a damaged record is ignored", () => {
	expect(parseLimitResume(JSON.stringify(resume))).toEqual(resume);
	for (const raw of [undefined, "", "null", "{}", JSON.stringify({ ...resume, dueAtMs: "soon" })])
		expect(parseLimitResume(raw)).toBeUndefined();
});

test("the wait reads as a duration first", () => {
	expect(describeWait(NOW + 2 * HOUR + 20 * 60_000, NOW)).toBe("2h 20m (02:20 UTC)");
	expect(describeReset(NOW + HOUR)).toBe("2027-01-02 01:00 UTC");
	expect(describeWait(NOW + HOUR, NOW)).toBe("1h (01:00 UTC)");
	expect(describeWait(NOW - 1, NOW)).toStartWith("1m (");
	expect(describeWait(NOW + 50 * HOUR, NOW)).toBe("50h (2027-01-04 02:00 UTC)");
});

test("the decoder names the refusing window from the error, or from the rejected event before it", () => {
	const info = { status: "rejected", resetsAt: NOW / 1000, rateLimitType: "five_hour" };
	const limit = { window: "five_hour", resetsAtMs: NOW };
	const run = (...records: object[]) => {
		const decoder = new ClaudeTurnDecoder();
		return records.flatMap((record) => decoder.push(JSON.stringify(record))).at(-1);
	};
	const event = (rate_limit_info: object) => ({ type: "rate_limit_event", rate_limit_info });
	const error = (extra = {}) => ({ type: "assistant", error: "rate_limit", is_api_error_message: true, ...extra });
	const result = { type: "result", subtype: "success", is_error: true, result: "You've hit your 5-hour limit" };
	expect(run(error({ api_error_params: { rate_limit_info: info } }), result)).toMatchObject({
		finishedReason: "claude_rate_limit",
		usageLimit: limit,
	});
	expect(run(event(info), error(), result)).toMatchObject({ usageLimit: limit });
	// A warning about one window does not explain a refusal that names none.
	expect(run(event({ ...info, status: "allowed_warning" }), error(), result)).not.toHaveProperty("usageLimit");
	expect(run(event(info), { ...error(), error: "server_error" }, result)).not.toHaveProperty("usageLimit");
});
