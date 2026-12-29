import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { callDiscordApi, callSlackApi } from "../src/platform-api";
import type { FetchLike } from "../src/setup";

const SLACK_TOKEN = "xoxb-test-token-value";
const DISCORD_TOKEN = "discord-test-token-value";
let home: string;

beforeEach(async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-platform-api-"));
	await mkdir(join(home, "secrets"));
	await writeFile(join(home, "secrets", "slack"), `${SLACK_TOKEN}\n`);
	await writeFile(join(home, "secrets", "discord"), `${DISCORD_TOKEN}\n`);
	await writeFile(join(home, "adapter-slack.json"), JSON.stringify({ botTokenFile: "secrets/slack" }));
	await writeFile(join(home, "adapter-discord.json"), JSON.stringify({ tokenFile: "secrets/discord" }));
});
afterEach(async () => {
	await rm(home, { recursive: true, force: true });
});

function recorder(...responses: Response[]) {
	const calls: { url: string; init: RequestInit }[] = [];
	const fetch: FetchLike = async (url, init) => {
		calls.push({ url, init: init ?? {} });
		return responses.shift() ?? Response.json({ ok: true });
	};
	return { calls, fetch };
}

describe("gajaeway slack", () => {
	test("form-encodes parameters, nested values as JSON", async () => {
		const { calls, fetch } = recorder();
		const result = await callSlackApi(
			["chat.postMessage", JSON.stringify({ channel: "C1", unfurl_links: false, blocks: [{ type: "divider" }] })],
			{ home, fetch },
		);
		expect(result.ok).toBe(true);
		expect(calls[0]?.url).toBe("https://slack.com/api/chat.postMessage");
		expect(calls[0]?.init.headers).toMatchObject({ authorization: `Bearer ${SLACK_TOKEN}` });
		const form = new URLSearchParams(String(calls[0]?.init.body));
		expect(Object.fromEntries(form)).toEqual({
			channel: "C1",
			unfurl_links: "false",
			blocks: '[{"type":"divider"}]',
		});
	});

	test("ok:false is a failure that keeps the platform's explanation", async () => {
		const { fetch } = recorder(Response.json({ ok: false, error: "missing_scope", needed: "pins:write" }));
		const result = await callSlackApi(["pins.add", "{}"], { home, fetch });
		expect(result.ok).toBe(false);
		expect(result.output).toContain("pins:write");
	});

	test("waits as told when rate limited, then retries", async () => {
		const { calls, fetch } = recorder(new Response("{}", { status: 429, headers: { "retry-after": "2" } }));
		const waits: number[] = [];
		const result = await callSlackApi(["users.list"], { home, fetch, sleep: async (ms) => void waits.push(ms) });
		expect(result.ok).toBe(true);
		expect(calls).toHaveLength(2);
		expect(waits).toEqual([2_000]);
	});

	test("rejects anything that is not a method name", async () => {
		const { calls, fetch } = recorder();
		for (const method of ["", "chat", "../x.y", "chat.postMessage?x=1", "https://evil.example/a.b"])
			await expect(callSlackApi([method], { home, fetch })).rejects.toThrow("usage:");
		expect(calls).toEqual([]);
	});
});

describe("gajaeway discord", () => {
	test("sends the bot token and a JSON body to Discord", async () => {
		const { calls, fetch } = recorder(Response.json({ id: "9" }));
		const result = await callDiscordApi(["POST", "/channels/1/messages", '{"content":"hi"}'], { home, fetch });
		expect(result).toEqual({ ok: true, output: '{"id":"9"}' });
		expect(calls[0]?.url).toBe("https://discord.com/api/v10/channels/1/messages");
		expect(calls[0]?.init).toMatchObject({ method: "POST", body: '{"content":"hi"}' });
	});

	test("never sends the token outside the API root", async () => {
		const { calls, fetch } = recorder();
		for (const path of ["users/@me", "/../../oauth2/token", "https://evil.example/", "@evil.example/"])
			await expect(callDiscordApi(["GET", path], { home, fetch })).rejects.toThrow("usage:");
		expect(calls).toEqual([]);
	});

	test("scrubs the token from an echoed response", async () => {
		const { fetch } = recorder(new Response(`bad ${DISCORD_TOKEN}`, { status: 400 }));
		const result = await callDiscordApi(["GET", "/users/@me"], { home, fetch });
		expect(result.ok).toBe(false);
		expect(result.output).not.toContain(DISCORD_TOKEN);
	});
});
