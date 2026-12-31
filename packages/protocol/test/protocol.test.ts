import { describe, expect, test } from "bun:test";
import type { VerbCatalogV01 } from "../src/catalog";
import {
	CHAT_PLATFORMS,
	containsSilenceToken,
	decodeFrame,
	describeChatPlatforms,
	encodeFrame,
	FrameDecoder,
	isChatPlatform,
	isSilenceToken,
	isSilentOutput,
	LOOPBACK_ORIGIN,
	MAX_FRAME_BYTES,
	monitorSessionOrigin,
	negotiate,
	originKey,
	PROFILE_VERSION,
	ProtocolError,
	parseOriginKey,
	splitBreakParts,
	validateOriginRef,
} from "../src/index";

test("requestId belongs to work.start rather than work.run", () => {
	const params = {
		name: "worker",
		text: "Answer the requester",
		requestId: "request-one",
	} satisfies VerbCatalogV01["work.start"]["params"];
	const runParams = {
		name: "worker",
		text: "Run synchronously",
		// @ts-expect-error requestId is only supported by work.start.
		requestId: "request-one",
	} satisfies VerbCatalogV01["work.run"]["params"];
	void runParams;
	const frame = { v: PROFILE_VERSION, type: "request", id: "start-one", verb: "work.start", params } as const;
	expect(decodeFrame(encodeFrame(frame).trim())).toEqual(frame);
});

describe("negotiation", () => {
	test("picks highest mutual version", () => {
		const result = negotiate({ supportedVersions: [PROFILE_VERSION] });
		expect(result.ok).toBe(true);
		if (result.ok) expect(result.negotiated.profileVersion).toBe(PROFILE_VERSION);
	});

	test("rejects disjoint versions with typed code", () => {
		const result = negotiate({ supportedVersions: ["9.9"] });
		expect(result.ok).toBe(false);
		if (!result.ok) expect(result.code).toBe("incompatible_profile_version");
	});

	test("rejects missing required capability", () => {
		const result = negotiate({
			supportedVersions: ["0.1"],
			requiredCapabilities: ["timetravel"],
		});
		expect(result.ok).toBe(false);
		if (!result.ok) expect(result.code).toBe("missing_required_capability");
	});

	test("unknown optional fields are ignored", () => {
		const hello = {
			supportedVersions: ["0.1"],
			futureOptionalField: { anything: true },
		} as never;
		expect(negotiate(hello).ok).toBe(true);
	});
});

describe("frames", () => {
	test("round-trips a request frame", () => {
		const line = encodeFrame({
			v: PROFILE_VERSION,
			type: "request",
			id: "r1",
			verb: "gateway.status",
		});
		const frame = decodeFrame(line.trim());
		expect(frame.type).toBe("request");
	});

	test("rejects non-JSON with malformed_frame", () => {
		expect(() => decodeFrame("not json")).toThrow(ProtocolError);
		try {
			decodeFrame("not json");
		} catch (error) {
			expect((error as ProtocolError).code).toBe("malformed_frame");
		}
	});

	test("rejects unknown frame type typed", () => {
		try {
			decodeFrame(JSON.stringify({ v: "0.1", type: "teleport" }));
			expect.unreachable();
		} catch (error) {
			expect((error as ProtocolError).code).toBe("unsupported_frame_type");
		}
	});

	test("rejects oversized frames", () => {
		const big = "x".repeat(MAX_FRAME_BYTES + 1);
		expect(() => decodeFrame(big)).toThrow(ProtocolError);
	});

	test("decoder splits chunked NDJSON and buffers partials", () => {
		const decoder = new FrameDecoder();
		const line = encodeFrame({ v: "0.1", type: "event", event: "chat.message", payload: {} });
		const half = Math.floor(line.length / 2);
		expect(decoder.feed(line.slice(0, half))).toHaveLength(0);
		const frames = decoder.feed(line.slice(half));
		expect(frames).toHaveLength(1);
		expect(frames[0]?.type).toBe("event");
	});
});

describe("origin normalization", () => {
	test("originKey is deterministic and validated", () => {
		const key = originKey({
			platform: "discord",
			kind: "thread",
			conversationId: "111",
			parentId: "222",
		});
		expect(key).toBe("discord/thread/111/parent=222");
	});

	test("Discord thread visibility is validated metadata, not part of origin identity", () => {
		const publicThread = {
			platform: "discord",
			kind: "thread",
			conversationId: "111",
			parentId: "222",
			threadVisibility: "public",
		} as const;
		const privateThread = { ...publicThread, threadVisibility: "private" } as const;
		expect(validateOriginRef(publicThread)).toEqual(publicThread);
		expect(validateOriginRef(privateThread)).toEqual(privateThread);
		expect(originKey(publicThread)).toBe(originKey(privateThread));
		expect(() =>
			validateOriginRef({ ...publicThread, platform: "slack", threadVisibility: "private" } as never),
		).toThrow(/Discord thread origins/);
		expect(() =>
			validateOriginRef({
				platform: "discord",
				kind: "channel",
				conversationId: "111",
				threadVisibility: "private",
			} as never),
		).toThrow(/Discord thread origins/);
		expect(() => validateOriginRef({ ...publicThread, threadVisibility: "unknown" } as never)).toThrow(
			/invalid Discord thread visibility/,
		);
		const forumThread = { ...publicThread, threadParentType: "forum" } as const;
		expect(validateOriginRef(forumThread)).toEqual(forumThread);
		expect(originKey(forumThread)).toBe(originKey(publicThread));
		expect(() => validateOriginRef({ ...publicThread, platform: "slack", threadParentType: "forum" } as never)).toThrow(
			/Discord thread origins/,
		);
		expect(() => validateOriginRef({ ...publicThread, threadParentType: "voice" } as never)).toThrow(
			/invalid Discord thread parent type/,
		);
	});

	test("dm requires peerId; channel forbids it", () => {
		expect(() => validateOriginRef({ platform: "discord", kind: "dm", conversationId: "c1" })).toThrow();
		expect(() =>
			validateOriginRef({
				platform: "discord",
				kind: "channel",
				conversationId: "c1",
				peerId: "p1",
			}),
		).toThrow();
	});

	test("monitor session origins are scoped by monitor id and round-trip", () => {
		const key = originKey(monitorSessionOrigin("m-1", "backlog.watch"));
		expect(key).toBe("monitor/eventtype/backlog.watch/parent=m-1");
		expect(key).not.toBe(originKey(monitorSessionOrigin("m-2", "backlog.watch")));
		expect(parseOriginKey(key)).toEqual(monitorSessionOrigin("m-1", "backlog.watch"));
		expect(() => originKey(monitorSessionOrigin("bad/id", "backlog.watch"))).toThrow();
	});

	test("work lane origins are valid and round-trip", () => {
		// The gateway stores its own lane sessions as `work/task/<name>`
		// (WORK_LANE_PREFIX) and writes that ref into sessions.origin_ref_json, so
		// omitting the pair here made `gajaeway sessions list` fail on a gateway
		// that has any lane history: "unknown platform: work".
		const origin = { platform: "work", kind: "task", conversationId: "gw-smoke" } as const;
		expect(validateOriginRef(origin)).toEqual(origin);
		expect(originKey(origin)).toBe("work/task/gw-smoke");
		expect(parseOriginKey("work/task/gw-smoke")).toEqual(origin);
	});

	test("thread requires parentId", () => {
		expect(() => validateOriginRef({ platform: "telegram", kind: "topic", conversationId: "c1" })).toThrow();
	});

	test("slack supports dm, channel and thread, and its thread ids round-trip through originKey", () => {
		expect(originKey({ platform: "slack", kind: "dm", conversationId: "D1", peerId: "U1" })).toBe(
			"slack/dm/D1/peer=U1",
		);
		expect(originKey({ platform: "slack", kind: "channel", conversationId: "C1" })).toBe("slack/channel/C1");
		// A Slack thread is identified by its channel:ts pair; the colon and dot are
		// legal segment characters, so the key parses back to the same origin.
		const thread = {
			platform: "slack",
			kind: "thread",
			conversationId: "C123:1726543210.123456",
			parentId: "C123",
		} as const;
		const key = originKey(thread);
		expect(key).toBe("slack/thread/C123:1726543210.123456/parent=C123");
		expect(parseOriginKey(key)).toEqual(thread);
	});

	test("slack rejects the telegram-only topic kind", () => {
		expect(() =>
			validateOriginRef({ platform: "slack", kind: "topic", conversationId: "C1:1.2", parentId: "C1" }),
		).toThrow(/topic/);
		expect(() =>
			validateOriginRef({ platform: "telegram", kind: "topic", conversationId: "t1", parentId: "-100" }),
		).not.toThrow();
	});

	test("chat platforms are exactly the ones an adapter can deliver to", () => {
		expect(CHAT_PLATFORMS).toEqual(["discord", "telegram", "slack"]);
		for (const platform of CHAT_PLATFORMS) expect(isChatPlatform(platform)).toBe(true);
		expect(isChatPlatform("loopback")).toBe(false);
		expect(isChatPlatform("monitor")).toBe(false);
		expect(describeChatPlatforms()).toBe("discord, telegram or slack");
	});

	test("loopback origin is valid and stable", () => {
		expect(originKey(LOOPBACK_ORIGIN)).toBe("loopback/loopback/loopback");
	});

	test("two distinct origins never share a key", () => {
		const a = originKey({
			platform: "discord",
			kind: "dm",
			conversationId: "c1",
			peerId: "alice",
		});
		const b = originKey({
			platform: "discord",
			kind: "dm",
			conversationId: "c1",
			peerId: "bob",
		});
		expect(a).not.toBe(b);
	});

	test("rejects segment injection attempts", () => {
		expect(() =>
			validateOriginRef({
				platform: "discord",
				kind: "channel",
				conversationId: "c1/parent=evil",
			}),
		).toThrow();
	});
});

describe("silence tokens", () => {
	for (const text of [
		"preamble [SILENT]",
		"preamble\n[SILENT]",
		"...nothing to add.\n\n[SILENT]",
		"preamble [silent]",
		"preamble\n  [silent]  \n\n",
		"no space before the closing marker[SILENT]",
	]) {
		test(`recognizes a closing embedded marker ${JSON.stringify(text)}`, () => {
			expect(containsSilenceToken(text)).toBe(true);
			expect(isSilenceToken(text)).toBe(false);
		});
	}

	// Only control tokens, no prose: a misplaced token must not reach the room.
	for (const text of ["[SILENT][REACT:🔥]", "[REACT:👍] [SILENT]", "[REPLY:123]\n[SILENT]"]) {
		test(`a control-tokens-only part carrying the marker is silent: ${JSON.stringify(text)}`, () => {
			expect(containsSilenceToken(text)).toBe(true);
		});
	}

	// A leading marker is a decision not to speak even when prose follows it:
	// models routinely put the report after the marker, which leaked a routine
	// report into the room (live, 2026-12-30).
	for (const text of [
		"[SILENT] PR #8551 재확인: 상태 MERGED (merged) — 상태 변화 없음, 보고할 차단 사유 없음.",
		"[SILENT] This is a status update",
		"[silent] lowercase marker with text",
		"[SILENT] see the docs",
		"  \n\t[silent] leading after whitespace\nmore lines",
		"[SILENT]\nMultiline status",
		"[REPLY:123] [SILENT] PR #8551 재확인: 상태 MERGED",
		"[REPLY:123]\n[REACT:👍] [silent] status after control tokens",
		"[REPLY:123][SILENT] no space between control tokens",
	]) {
		test(`recognizes a leading embedded marker ${JSON.stringify(text)}`, () => {
			expect(containsSilenceToken(text)).toBe(true);
			expect(isSilentOutput(text)).toBe(true);
		});
	}

	test("an ordinary bracketed label before [SILENT] is prose, not a control prefix", () => {
		for (const text of [
			"[summary] [SILENT] This is the no-delivery token, not an instruction to suppress this explanation.",
			"[draft] [SILENT] not a directive",
		]) {
			expect(containsSilenceToken(text)).toBe(false);
			expect(isSilentOutput(text)).toBe(false);
		}
		expect(containsSilenceToken("[REPLY:123] [SILENT] prose")).toBe(true);
		expect(containsSilenceToken("[REACT:👍] [SILENT] prose")).toBe(true);
	});

	test("a malformed reaction prefix is prose, so a later [SILENT] is not promoted to leading", () => {
		for (const text of [
			"[REACT:🚀] [SILENT] this is an explanation, not a directive",
			"[REACT:] [SILENT] this is an explanation, not a directive",
			"[REACT:👍@] [SILENT] this is an explanation, not a directive",
			"[UNREACT:👍] [SILENT] this is an explanation, not a directive",
			"[REACT:Rocket] [SILENT] this is an explanation, not a directive",
			"[REACT:🚀][REACT:👍] [SILENT] this is an explanation, not a directive",
			"[REPLY:123] [REACT:🚀] [SILENT] this is an explanation, not a directive",
		]) {
			expect(containsSilenceToken(text)).toBe(false);
			expect(isSilentOutput(text)).toBe(false);
		}
	});

	// A marker that is not leading or closing is a mention: a persona explaining
	// its own rules lost a 1,590-character answer as {"none":"silent"} because
	// any occurrence counted (live, 2026-10-12).
	for (const text of [
		"Rule: reply with exactly [SILENT] when the message is not for you, else answer.",
		"The [SILENT] token suppresses delivery.",
		"preamble\n[SILENT]\npostscript",
		"I opted out.\n[SILENT]\nActually, one more thing.",
		"[SILENT]은 프로토콜 표시입니다",
		"[SILENT]There is no word boundary after the marker",
		"The docs explain how [SILENT] works in replies.",
	]) {
		test(`a marker that is neither leading nor closing is prose: ${JSON.stringify(text)}`, () => {
			expect(containsSilenceToken(text)).toBe(false);
			expect(isSilentOutput(text)).toBe(false);
		});
	}

	test("recognizes an original-body marker beyond a 2 KiB excerpt", () => {
		const text = `${"x".repeat(2049)}\n[SILENT]`;
		expect(containsSilenceToken(text)).toBe(true);
		expect(containsSilenceToken(text.slice(0, 2048))).toBe(false);
	});

	for (const text of ["ordinary text", "preamble SILENT", "preamble [NO_REPLY]", "preamble [ SILENT ]"]) {
		test(`does not broaden embedded grammar for ${JSON.stringify(text)}`, () => {
			expect(containsSilenceToken(text)).toBe(false);
		});
	}

	for (const text of [
		"- **답장 표시**: 👀 리액션, `[SILENT]`(답하지 않기) 같은 표시를 해석해요.",
		"quoted ``[SILENT]`` with a double-backtick span",
		"flow\n```\nadapter ⇄ [SILENT] ⇄ session\n```\nend",
		"inline `[silent]` lowercase",
		"`[SILENT]` markdown code at the very start is quoted, not leading",
		"```\n[SILENT]\n```\nprose after the fence",
		"`[SILENT]` code then [SILENT] with prose after it",
		"```\ncode\n```\n[SILENT] is mentioned here\nmore prose",
	]) {
		test(`a marker inside markdown code is quoted, not a directive: ${JSON.stringify(text)}`, () => {
			expect(containsSilenceToken(text)).toBe(false);
			expect(isSilentOutput(text)).toBe(false);
		});
	}

	for (const text of [
		"explains `[SILENT]` in code, then opts out.\n\n[SILENT]",
		"```\ncode\n```\n[SILENT]",
		"unclosed ```\n[SILENT]",
		"stray ` backtick [SILENT]",
	]) {
		test(`a marker outside markdown code still silences: ${JSON.stringify(text)}`, () => {
			expect(containsSilenceToken(text)).toBe(true);
		});
	}

	test(`embedded [Silent] is not recognized (case-sensitive)`, () => {
		expect(containsSilenceToken("preamble [Silent]")).toBe(false);
		expect(containsSilenceToken("[Silent] leading mixed case is prose")).toBe(false);
	});

	for (const text of ["SILENT", "[SILENT]", "silent", "NO_REPLY", "NO REPLY", "[NO_REPLY]", "[NO REPLY]"]) {
		test(`preserves exact-body alias ${text}`, () => {
			expect(isSilenceToken(text)).toBe(true);
			expect(isSilenceToken(`  ${text}\n`)).toBe(true);
		});
	}
});

describe("isSilentOutput", () => {
	test("exact-match tokens are silent", () => {
		expect(isSilentOutput("[SILENT]")).toBe(true);
		expect(isSilentOutput("SILENT")).toBe(true);
		expect(isSilentOutput("silent")).toBe(true);
		expect(isSilentOutput("NO_REPLY")).toBe(true);
		expect(isSilentOutput("NO REPLY")).toBe(true);
		expect(isSilentOutput("[NO_REPLY]")).toBe(true);
		expect(isSilentOutput("[NO REPLY]")).toBe(true);
		expect(isSilentOutput("  [SILENT]\n")).toBe(true);
		expect(isSilentOutput("  silent  ")).toBe(true);
	});

	test("a closing [SILENT] or [silent] marker silences (issue #338: propagate.ts must use this)", () => {
		expect(isSilentOutput("Nothing to report. [SILENT]")).toBe(true);
		expect(isSilentOutput("Finished processing. [silent]")).toBe(true);
		expect(isSilentOutput("Pure chatter, nothing to add.\n\n[SILENT]")).toBe(true);
	});

	test("a leading [SILENT] or [silent] marker silences with prose on the same or later lines", () => {
		expect(isSilentOutput("[SILENT] PR #8551 재확인: 상태 MERGED")).toBe(true);
		expect(isSilentOutput("[SILENT] This is a status update")).toBe(true);
		expect(isSilentOutput("[SILENT]\nMultiline status")).toBe(true);
		expect(isSilentOutput("  [silent] lowercase marker with text")).toBe(true);
		expect(isSilentOutput("[REPLY:123] [SILENT] routed reply")).toBe(true);
	});

	test("a mentioned [SILENT] marker is prose, not a directive", () => {
		// Mid-sentence
		expect(isSilentOutput("Please see [SILENT] in docs")).toBe(false);
		expect(isSilentOutput("This bug is about [SILENT] marker support")).toBe(false);
		// Glued to following text
		expect(isSilentOutput("[SILENT]은 프로토콜 표시입니다")).toBe(false);
		// In a code span or fence, including at the start
		expect(isSilentOutput("reply with `[SILENT]` to stay quiet")).toBe(false);
		expect(isSilentOutput("`[SILENT]` is the silence marker")).toBe(false);
		expect(isSilentOutput("```\n[SILENT]\n```")).toBe(false);
		expect(isSilentOutput("Example: ```\n[SILENT]\n```")).toBe(false);
		expect(isSilentOutput("~~~\n[SILENT]\n~~~")).toBe(false);
		// An unclosed fence is prose, so the closing marker still silences the note
		expect(isSilentOutput("internal note\n```\nlog line\n\n[SILENT]")).toBe(true);
		// Stripping code must not make a later marker look leading
		expect(isSilentOutput("`code` [SILENT] trailing prose")).toBe(false);
		// On its own line but preceded and followed by more prose
		expect(isSilentOutput("Opting out.\n[SILENT]\nOn second thought, here is the answer.")).toBe(false);
	});

	test("non-silent text is not silent", () => {
		expect(isSilentOutput("ordinary text")).toBe(false);
		expect(isSilentOutput("hello world")).toBe(false);
		expect(isSilentOutput("")).toBe(false);
		expect(isSilentOutput("This is a real response")).toBe(false);
		// Case-sensitive embedded markers: [Silent], [silent] only, not mixed case
		expect(isSilentOutput("preamble [Silent]")).toBe(false);
	});
});

describe("splitBreakParts", () => {
	test("keeps [BREAK] inside fenced code as literal example text", () => {
		const fenced = [
			"Here is the protocol example:",
			"```text",
			"[BREAK]",
			"[SILENT]",
			"```",
			"This prose after the fence is visible.",
		].join("\n");
		expect(splitBreakParts(fenced)).toEqual([fenced]);
		expect(splitBreakParts(`first\n[BREAK]\n${fenced}`)).toEqual(["first", fenced]);
		expect(splitBreakParts(fenced.replace(/\n/g, "\r\n"))).toEqual([fenced.replace(/\n/g, "\r\n")]);
		for (const block of [
			"~~~md\n[BREAK]\n[SILENT]\n~~~\nvisible after",
			"````md\n```\nx\n```\n[BREAK]\n[SILENT]\n````\nvisible after",
			"Example: ```\n[BREAK]\n[SILENT]\n```\nvisible after",
			"- item\n    ```\n    [BREAK]\n    [SILENT]\n    ```\nvisible after",
		])
			expect(splitBreakParts(block)).toEqual([block]);
		// An unclosed fence does not swallow the parts after it.
		expect(splitBreakParts("answer\n```\nlog\n[BREAK]\n[SILENT] private")).toEqual([
			"answer\n```\nlog",
			"[SILENT] private",
		]);
		// Ordinary delimiters still split into trimmed parts the delivery path trims.
		expect(splitBreakParts("a\n[BREAK]\nb")).toEqual(["a", "b"]);
		expect(splitBreakParts("a\n\n[BREAK]\n\nb")).toEqual(["a", "b"]);
	});
});
