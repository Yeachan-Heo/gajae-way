import { expect, spyOn, test } from "bun:test";
import { resolve } from "node:path";
import { GajaewayClient } from "@gajae-gateway/sdk";
import { main } from "../src/main";

async function run(args: string[], result: unknown) {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const lines: string[] = [];
	let closed = false;
	const connect = spyOn(GajaewayClient, "connectSocketWithBackoff").mockResolvedValue({
		request: async (verb: string, params: unknown) => {
			requests.push({ verb, params });
			return result;
		},
		close: async () => {
			closed = true;
		},
	} as unknown as GajaewayClient);
	const log = spyOn(console, "log").mockImplementation((line) => {
		lines.push(String(line));
	});
	const error = spyOn(console, "error").mockImplementation(() => {});
	const previousCode = process.exitCode;
	const previousSession = process.env.GJC_SESSION_ID;
	process.env.GJC_SESSION_ID = "caller-session";
	process.exitCode = 0;
	try {
		await main(["work", "queue", ...args]);
		return { requests, lines, closed, code: process.exitCode };
	} finally {
		connect.mockRestore();
		log.mockRestore();
		error.mockRestore();
		process.exitCode = previousCode;
		if (previousSession === undefined) delete process.env.GJC_SESSION_ID;
		else process.env.GJC_SESSION_ID = previousSession;
	}
}

test("queue add resolves local repo and forwards admission options and caller", async () => {
	const result = await run(
		["add", "next", "--repo", "repo", "--base", "main", "--preset", "fast", "--notify", "origin", "do", "task"],
		{ queued: true, id: "q1" },
	);
	expect(result.requests).toEqual([
		{
			verb: "work.queue.add",
			params: {
				name: "next",
				text: "do task",
				repo: resolve("repo"),
				base: "main",
				model: { preset: "fast" },
				notifyOriginKey: "origin",
				callerSessionId: "caller-session",
			},
		},
	]);
	expect(result.lines).toEqual(["queued: next id=q1"]);
	expect(result.closed).toBe(true);
});

test("queue add accepts cwd and model", async () => {
	const result = await run(["add", "next", "--cwd", "/tmp", "--model", "model", "task"], { queued: true, id: "q1" });
	expect(result.requests[0]?.params).toEqual({
		name: "next",
		text: "task",
		cwd: "/tmp",
		model: "model",
		callerSessionId: "caller-session",
	});
});

test("queue list renders table or preserves JSON envelope", async () => {
	const data = {
		entries: [{ id: "q1", name: "next", state: "queued", createdAt: "2026-01-01T00:00:00Z", lastError: "busy" }],
	};
	const table = await run(["list"], data);
	expect(table.requests).toEqual([{ verb: "work.queue.list", params: { callerSessionId: "caller-session" } }]);
	expect(table.lines[0]).toContain("NAME");
	expect(table.lines[1]).toContain("next");
	expect(table.lines[1]).toContain("busy");
	expect((await run(["list", "--json"], data)).lines).toEqual([JSON.stringify(data)]);
});

test("queue remove confirms removal and limit supports query and set", async () => {
	const removed = await run(["remove", "next"], { removed: true });
	expect(removed.requests[0]).toEqual({
		verb: "work.queue.remove",
		params: { name: "next", callerSessionId: "caller-session" },
	});
	expect(removed.lines).toEqual(["removed: next"]);
	const query = await run(["limit"], { current: 2 });
	expect(query.requests[0]).toEqual({ verb: "work.queue.limit", params: { callerSessionId: "caller-session" } });
	expect(query.lines).toEqual(["limit: 2"]);
	const set = await run(["limit", "3"], { set: true, limit: 3 });
	expect(set.requests[0]).toEqual({
		verb: "work.queue.limit",
		params: { callerSessionId: "caller-session", limit: 3 },
	});
	expect(set.lines).toEqual(["limit: 3"]);
});

test("queue refuses malformed options before connecting", async () => {
	for (const args of [
		["add", "next", "--cwd", "/tmp", "--repo", "repo", "task"],
		["add", "next", "--base", "main", "task"],
		["add", "next", "--model", "one", "--preset", "two", "task"],
		["add", "next", "--notify"],
		["list", "extra"],
		["remove", "next", "extra"],
		["limit", "0"],
		["limit", "1.5"],
		["limit", "9007199254740992"],
	]) {
		const result = await run(args, {});
		expect(result.requests).toEqual([]);
		expect(result.code).toBe(1);
	}
});

test("queue refusal results set failure exit status and close client", async () => {
	for (const [args, data] of [
		[["add", "next", "task"], { queued: false, reason: "duplicate" }],
		[["remove", "next"], { removed: false, reason: "missing" }],
		[["limit", "3"], { set: false, reason: "invalid" }],
	] as const) {
		const result = await run([...args], data);
		expect(result.code).toBe(1);
		expect(result.closed).toBe(true);
		expect(result.lines[0]).toContain(data.reason);
	}
});
