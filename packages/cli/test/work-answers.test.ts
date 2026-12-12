import { expect, test } from "bun:test";
import { parseWorkAnswersArgs } from "../src/work-answers";

test("requester answer CLI parses explicit multi-request text and delivery correlations", () => {
	expect(parseWorkAnswersArgs(["resolve", "--text", "Concise blocker", "one", "two", "--json"], "caller")).toEqual({
		action: "resolve",
		callerSessionId: "caller",
		text: "Concise blocker",
		requestIds: ["one", "two"],
	});
	expect(parseWorkAnswersArgs(["resolve", "one", "--delivery", "receipt"], "caller")).toEqual({
		action: "resolve",
		callerSessionId: "caller",
		deliveryId: "receipt",
		requestIds: ["one"],
	});
	expect(parseWorkAnswersArgs(["list", "--offset", "100", "--json"], "caller")).toEqual({
		action: "list",
		callerSessionId: "caller",
		offset: 100,
	});
});

test("requester answer CLI preserves literal text beginning with option prefixes", () => {
	for (const text of ["--flag is unsupported", "--json", "--delivery", "--text", "--"]) {
		expect(parseWorkAnswersArgs(["resolve", "--text", text, "one", "--json"], "caller")).toEqual({
			action: "resolve",
			callerSessionId: "caller",
			text,
			requestIds: ["one"],
		});
	}
});

test("requester answer CLI refuses ambiguous options and unscoped callers", () => {
	for (const args of [
		["resolve", "one"],
		["resolve", "--text", "answer", "--delivery", "id", "one"],
		["resolve", "--delivery", "id"],
		["resolve", "--delivery", "--json", "one"],
		["resolve", "--text"],
		["resolve", "--text", "--json"],
		["resolve", "--text", "answer", "--text", "other", "one"],
		["list", "one"],
		["list", "--offset", "-1"],
		["list", "--offset", "1.2"],
		["list", "--offset", "9007199254740992"],
		["resolve", "--text", " ", "one"],
	])
		expect(() => parseWorkAnswersArgs(args, "caller")).toThrow();
	expect(() => parseWorkAnswersArgs(["list"], undefined)).toThrow();
});
