import { afterEach, beforeEach, expect, test } from "bun:test";
import { mkdir, mkdtemp, realpath, rename, rm, symlink, truncate, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
	type FailedTurnEvidenceInput,
	locateSavedTranscript,
	readFailedTurnEvidence,
} from "../src/orchestrator/failed-turn-evidence";

type Row = Record<string, unknown>;
let directory: string;
let path: string;
let input: FailedTurnEvidenceInput;
const start = 1_800_000_000_000;
const rawError = "400 Unknown parameter: 'input[117].status'.\nRequest diagnostic: private-provider-detail";

beforeEach(async () => {
	directory = await mkdtemp(join(tmpdir(), "failed-turn-evidence-"));
	await mkdir(join(directory, "sessions", "bucket"), { recursive: true });
	path = join(directory, "sessions", "bucket", "2026-09-09_session-id.jsonl");
	input = { sessionId: "session-id", repo: directory, startedAtMs: start, terminalAtMs: start + 1000 };
});

afterEach(async () => {
	await rm(directory, { recursive: true, force: true });
});

function message(id: string, parentId: string | null, role: string, offset: number, fields: Row = {}): Row {
	return {
		type: "message",
		id,
		parentId,
		timestamp: new Date(start + offset + 10).toISOString(),
		message: { role, timestamp: start + offset, content: [], ...fields },
	};
}
function prompt(): Row {
	return message("user", null, "user", -100, { content: [{ type: "text", text: "Please help" }] });
}
function failure(parentId = "user", fields: Row = {}): Row {
	return message("error", parentId, "assistant", 100, {
		stopReason: "error",
		errorStatus: 400,
		errorMessage: rawError,
		...fields,
	});
}
async function save(rows: Row[] = [prompt(), failure()], header: Row = {}): Promise<void> {
	await writeFile(
		path,
		`${[
			{
				type: "session",
				version: 5,
				id: input.sessionId,
				cwd: directory,
				timestamp: new Date(start - 10000).toISOString(),
				...header,
			},
			...rows,
		]
			.map((row) => JSON.stringify(row))
			.join("\n")}\n`,
	);
}
const evidence = () => readFailedTurnEvidence(directory, input);

test("exact private provider 400 returns only the current cause without diagnostics", async () => {
	await save([
		prompt(),
		failure("user", {
			transportFailure: {
				status: 400,
				providerCode: "unknown_parameter",
				openaiErrorCode: "unknown_parameter",
				anthropicErrorType: "invalid_request_error",
			},
		}),
	]);
	expect(await evidence()).toEqual({ reason: "unsupported_input_status" });
	expect(JSON.stringify(await evidence())).not.toContain("private-provider-detail");
});

test("explicit provider context code and measured prompt-too-long errors", async () => {
	await save([
		prompt(),
		failure("user", {
			errorMessage: "provider rejected context",
			transportFailure: { providerCode: "context_length_exceeded" },
		}),
	]);
	expect(await evidence()).toEqual({ reason: "context_exhausted" });
	await save([prompt(), failure("user", { errorMessage: "400 prompt is too long: 200001 tokens > 200000 maximum" })]);
	expect(await evidence()).toEqual({ reason: "context_exhausted" });
});

test("HTTP 402 assistant errors classify quota exhaustion without returning provider text", async () => {
	for (const fields of [
		{ errorStatus: 402 },
		{ errorStatus: undefined, transportFailure: { kind: "transport", status: 402 } },
		{ errorStatus: 402, transportFailure: { kind: "transport", status: 402 } },
	]) {
		await save([
			prompt(),
			failure("user", {
				errorMessage: '402 "Grok Build usage balance exhausted"',
				...fields,
			}),
		]);
		expect(await evidence()).toEqual({ reason: "provider_quota_exhausted" });
		expect(JSON.stringify(await evidence())).not.toContain("Grok Build");
	}
	await save([
		prompt(),
		failure("user", {
			errorStatus: 402,
			transportFailure: { kind: "transport", status: 500 },
		}),
	]);
	expect(await evidence()).toBeUndefined();
});

test("HTTP 401 assistant errors classify a refused sign-in without returning provider text", async () => {
	// Saved by the pinned GJC 0.24.1 for a refused Anthropic key.
	const refused = (fields: Row = {}) =>
		failure("user", {
			errorStatus: 401,
			errorMessage: '401 {"type":"error","error":{"type":"authentication_error","message":"invalid x-api-key"}}',
			transportFailure: { kind: "transport", status: 401 },
			...fields,
		});
	await save([prompt(), refused()]);
	expect(await evidence()).toEqual({ reason: "provider_auth_failed" });
	expect(JSON.stringify(await evidence())).not.toContain("x-api-key");
	await save([prompt(), refused({ transportFailure: { kind: "transport", status: 500 } })]);
	expect(await evidence()).toBeUndefined();
});

test("HTTP 429 rate_limit (2026-10-08 shape) classifies a rate limit with retry-after and no provider text", async () => {
	const rateLimited = (fields: Row = {}) =>
		failure("user", {
			errorStatus: 429,
			errorMessage:
				'429 {"type":"error","error":{"type":"rate_limit_error","message":"anthropic-ratelimit-unified-5h-status=rejected"}}',
			providerDiagnostic: { category: "rate_limit", code: "rate_limit_error" },
			transportFailure: { kind: "transport", status: 429, headers: { "retry-after": "7501" } },
			...fields,
		});
	await save([prompt(), rateLimited()]);
	expect(await evidence()).toEqual({ reason: "provider_rate_limited", retryAfterMs: 7_501_000 });
	expect(JSON.stringify(await evidence())).not.toContain("anthropic");
	// Only delta seconds count; an HTTP-date or a missing header leaves the instant out.
	for (const headers of [{ "retry-after": "Thu, 08 Oct 2026 11:20:00 GMT" }, {}]) {
		await save([prompt(), rateLimited({ transportFailure: { kind: "transport", status: 429, headers } })]);
		expect(await evidence()).toEqual({ reason: "provider_rate_limited" });
	}
	// A 429 the provider did not categorize as a rate limit is no evidence.
	await save([prompt(), rateLimited({ providerDiagnostic: { category: "overloaded", code: "overloaded_error" } })]);
	expect(await evidence()).toBeUndefined();
	await save([prompt(), rateLimited({ providerDiagnostic: undefined })]);
	expect(await evidence()).toBeUndefined();
	// Conflicting status facts are no evidence either.
	await save([prompt(), rateLimited({ transportFailure: { kind: "transport", status: 500 } })]);
	expect(await evidence()).toBeUndefined();
	// 402 keeps its own reason.
	await save([prompt(), rateLimited({ errorStatus: 402, transportFailure: { kind: "transport", status: 402 } })]);
	expect(await evidence()).toEqual({ reason: "provider_quota_exhausted" });
});

for (const errorStatus of [400, 413]) {
	test(`HTTP ${errorStatus} request_too_large is not context exhaustion`, async () => {
		await save([
			prompt(),
			failure("user", {
				errorStatus,
				errorMessage: `${errorStatus} request body exceeds maximum byte size`,
				transportFailure: { status: errorStatus, providerCode: "request_too_large" },
			}),
		]);
		expect(await evidence()).toBeUndefined();
	});
}

test("HTTP 500 untrusted_safety_stop (2026-10-13 shape) classifies a provider refusal by its policy token only", async () => {
	const refused = (fields: Row = {}) =>
		failure("user", {
			errorStatus: undefined,
			errorMessage:
				"Refusal (cyber): This request triggered restrictions on violative cyber content and was blocked under Anthropic's Usage Policy. To learn more, see https://platform.claude.com/docs/en/build-with-claude/refusals-and-fallback.",
			transportFailure: { kind: "transport", status: 500, providerCode: "untrusted_safety_stop" },
			...fields,
		});
	await save([prompt(), refused()]);
	expect(await evidence()).toEqual({ reason: "provider_refusal", refusalCategory: "cyber" });
	expect(JSON.stringify(await evidence())).not.toContain("Anthropic");
	expect(JSON.stringify(await evidence())).not.toContain("blocked");
	// The token is whatever the provider names; the prose after it never leaves.
	await save([
		prompt(),
		refused({
			errorMessage:
				"Refusal (reasoning_extraction): This request was blocked as it seems to violate Anthropic's Terms of Service.",
			errorStatus: 500,
		}),
	]);
	expect(await evidence()).toEqual({ reason: "provider_refusal", refusalCategory: "reasoning_extraction" });
	// A 500 without the safety-stop code, or without the refusal line, is an ordinary provider failure.
	await save([prompt(), refused({ transportFailure: { kind: "transport", status: 500 } })]);
	expect(await evidence()).toBeUndefined();
	await save([prompt(), refused({ errorMessage: "500 internal server error" })]);
	expect(await evidence()).toBeUndefined();
	await save([prompt(), refused({ errorMessage: "Refusal (Cyber Attack): nope" })]);
	expect(await evidence()).toBeUndefined();
	// Conflicting status facts are no evidence either.
	await save([prompt(), refused({ errorStatus: 400 })]);
	expect(await evidence()).toBeUndefined();
});

test("user and tool prose are never provider evidence", async () => {
	await save([
		prompt(),
		message("tool", "user", "toolResult", 100, {
			errorMessage: rawError,
			errorStatus: 400,
			content: [{ type: "text", text: rawError }],
		}),
	]);
	expect(await evidence()).toBeUndefined();
	await save([message("user", null, "user", 0, { errorMessage: rawError, errorStatus: 400 })]);
	expect(await evidence()).toBeUndefined();
});

for (const fields of [
	{ errorStatus: 429 },
	{ errorStatus: 403 },
	{ stopReason: "stop" },
	{ stopReason: "refusal" },
	{ errorMessage: `quoted: ${rawError}` },
	{ errorMessage: "400 bad request" },
	{ errorMessage: "400 Unknown parameter: 'input[1].content'." },
	{ errorMessage: "context at 100%" },
	{ errorStatus: undefined },
	{ transportFailure: { providerCode: "untrusted_safety_stop" } },
]) {
	test(`does not recognize unrelated provider failure ${JSON.stringify(fields)}`, async () => {
		await save([prompt(), failure("user", fields)]);
		expect(await evidence()).toBeUndefined();
	});
}

test("historical model start is never attached via skew or persistence", async () => {
	const old = failure();
	(old.message as Row).timestamp = start - 1;
	await save([prompt(), old]);
	expect(await evidence()).toBeUndefined();
	await save([prompt(), failure()]);
	input.startedAtMs += 2000;
	input.terminalAtMs += 2000;
	expect(await evidence()).toBeUndefined();
});

test("prompt skew is limited and assistant persistence must be inside operation", async () => {
	await save([message("user", null, "user", -2001), failure()]);
	expect(await evidence()).toBeUndefined();
	const late = failure();
	late.timestamp = new Date(input.terminalAtMs + 1).toISOString();
	await save([prompt(), late]);
	expect(await evidence()).toBeUndefined();
});

test("prior tool and assistant activity do not obscure the current failure cause", async () => {
	for (const content of [
		[{ type: "toolCall", id: "call", name: "write", arguments: {} }],
		[{ type: "thinking", thinking: "plan" }],
		[{ type: "text", text: "hello" }],
	]) {
		await save([
			prompt(),
			message("prior", "user", "assistant", 0, { content }),
			message("tool", "prior", "toolResult", 20),
			failure("tool"),
		]);
		expect(await evidence()).toEqual({ reason: "unsupported_input_status" });
		await save([prompt(), failure("user", { content })]);
		expect(await evidence()).toEqual({ reason: "unsupported_input_status" });
	}
});

test("steers do not obscure the current failure cause", async () => {
	await save([prompt(), message("steer", "user", "user", 0), failure("steer")]);
	expect(await evidence()).toEqual({ reason: "unsupported_input_status" });
});

test("latest assistant wins rather than an earlier error", async () => {
	await save([
		prompt(),
		failure(),
		message("later", "error", "assistant", 200, { stopReason: "stop", content: [{ type: "text", text: "done" }] }),
	]);
	expect(await evidence()).toBeUndefined();
});

test("current mixed branches and missing ancestry are uncertain", async () => {
	await save([prompt(), message("side", "user", "assistant", 0), failure()]);
	expect(await evidence()).toBeUndefined();
	await save([prompt(), failure("missing")]);
	expect(await evidence()).toBeUndefined();
});

test("missing or malformed chronology and partial records fail closed", async () => {
	for (const timestamp of [undefined, "not-a-date", new Date(start - 20000).toISOString()]) {
		await save([prompt(), { ...failure(), timestamp }]);
		expect(await evidence()).toBeUndefined();
	}
	await writeFile(path, "{broken}\n");
	expect(await evidence()).toBeUndefined();
	await save();
	await truncate(path, 20);
	expect(await evidence()).toBeUndefined();
});

test("file, line, and entry caps reject rather than infer from truncated history", async () => {
	await save();
	await truncate(path, 16 * 1024 * 1024 + 1);
	expect(await evidence()).toBeUndefined();
	await save([prompt(), failure("user", { errorMessage: "x".repeat(1024 * 1024) })]);
	expect(await evidence()).toBeUndefined();
	await writeFile(path, "{}\n".repeat(100001));
	expect(await evidence()).toBeUndefined();
});

test("header identity, version and canonical repo are required", async () => {
	for (const header of [{ id: "other" }, { version: 4 }, { cwd: tmpdir() }, { type: "other" }]) {
		await save(undefined, header);
		expect(await evidence()).toBeUndefined();
	}
	await save();
	const alias = join(directory, "alias");
	await symlink(directory, alias);
	input.repo = alias;
	expect(await evidence()).toEqual({ reason: "unsupported_input_status" });
});

test("unsafe ids, duplicate candidates and symlink escapes fail closed", async () => {
	await save();
	for (const sessionId of ["../session-id", "a/b", "", "a\\b", "*"]) {
		expect(await readFailedTurnEvidence(directory, { ...input, sessionId })).toBeUndefined();
	}
	const duplicate = join(directory, "sessions", "bucket", "other_session-id.jsonl");
	await writeFile(duplicate, "");
	expect(await evidence()).toBeUndefined();
	await rm(duplicate);
	const privateFile = join(directory, "private.jsonl");
	await rename(path, privateFile);
	await symlink(privateFile, path);
	expect(await evidence()).toBeUndefined();
	await rm(path);
	await rename(privateFile, path);
	await rename(join(directory, "sessions", "bucket"), join(directory, "outside"));
	await symlink(join(directory, "outside"), join(directory, "sessions", "bucket"));
	expect(await evidence()).toBeUndefined();
});

test("anchored provider context JSON envelope is recognized", async () => {
	await save([
		prompt(),
		failure("user", {
			errorMessage:
				'400 {"type":"error","error":{"type":"invalid_request_error","message":"prompt is too long: 200001 tokens > 200000 maximum"}}',
		}),
	]);
	expect(await evidence()).toEqual({ reason: "context_exhausted" });
});

test("later turns invalidate current failure evidence", async () => {
	await save([prompt(), failure(), message("next-user", "error", "user", 2000)]);
	expect(await evidence()).toBeUndefined();
});

test("real Anthropic context incident accepts generic outer error and ignores diagnostic suffix", async () => {
	await save([
		prompt(),
		failure("user", {
			transportFailure: { providerCode: "error", anthropicErrorType: "error" },
			errorMessage:
				'400 {"type":"error","error":{"type":"invalid_request_error","message":"prompt is too long: 1042682 tokens > 1000000 maximum"},"request_id":"private-request-id"}\nraw-http-request=private-request\nnote: private-note',
		}),
	]);
	expect(await evidence()).toEqual({ reason: "context_exhausted" });
});

test("explicit context codes require HTTP 400 or 413", async () => {
	for (const errorStatus of [undefined, 403, 429, 500]) {
		await save([
			prompt(),
			failure("user", { errorStatus, transportFailure: { providerCode: "context_length_exceeded" } }),
		]);
		expect(await evidence()).toBeUndefined();
	}
	await save([
		prompt(),
		failure("user", { errorStatus: 413, transportFailure: { providerCode: "context_length_exceeded" } }),
	]);
	expect(await evidence()).toEqual({ reason: "context_exhausted" });
});

test("generic error codes require exact measured context envelope on first line", async () => {
	for (const errorMessage of [
		"400 prompt is too long: 1042682 tokens > 1000000 maximum",
		rawError,
		'400 {"type":"error","error":{"type":"invalid_request_error","message":"request failed"}}\nprompt is too long: 1042682 tokens > 1000000 maximum',
		'400 {"type":"error","error":{"type":"authentication_error","message":"prompt is too long: 1042682 tokens > 1000000 maximum"}}',
		'400 {"type":"error","error":{"type":"invalid_request_error","message":"prompt is too long: 1 tokens > 1000000 maximum"}}',
		"400 {malformed}\nnote: diagnostic",
	]) {
		await save([
			prompt(),
			failure("user", { transportFailure: { providerCode: "error", anthropicErrorType: "error" }, errorMessage }),
		]);
		expect(await evidence()).toBeUndefined();
	}
});

test("a second transcript for the same session withdraws the path returned earlier", async () => {
	const agentDir = await realpath(await mkdtemp(join(tmpdir(), "gajaeway-transcript-unique-")));
	try {
		const scope = join(agentDir, "sessions", "scope");
		await mkdir(scope, { recursive: true });
		await writeFile(join(scope, "1_session-u.jsonl"), "{}\n");
		expect(await locateSavedTranscript(agentDir, "session-u")).toBe(join(scope, "1_session-u.jsonl"));
		await writeFile(join(scope, "2_session-u.jsonl"), "{}\n");
		expect(await locateSavedTranscript(agentDir, "session-u")).toBeUndefined();
	} finally {
		await rm(agentDir, { recursive: true, force: true });
	}
});
