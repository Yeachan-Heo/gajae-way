import { expect, test } from "bun:test";
import { LOGIN_METHODS, parseLoginPrompt, startLogin } from "../src/login";
import type { GajaeRuntime } from "../src/runtime";

/** Runs `script` on the host in place of the engine CLI inside a gajae. */
function fakeRuntime(script: string): GajaeRuntime {
	return { hostCommand: () => ["sh", "-c", script], verify: async () => {} } as unknown as GajaeRuntime;
}

test("codex output yields the link and the device code", () => {
	const output =
		"1. Open this link\n   \u001b[94mhttps://auth.openai.com/codex/device\u001b[0m\n\n2. Enter this one-time code\n   \u001b[94mWMAW-XE5PB\u001b[0m\n";
	expect(parseLoginPrompt("codex", output)).toEqual({
		url: "https://auth.openai.com/codex/device",
		userCode: "WMAW-XE5PB",
		needsCode: false,
	});
	expect(parseLoginPrompt("codex", output.slice(0, output.indexOf("2. Enter")))).toBeUndefined();
});

test("gjc prints its device code on a labelled line", () => {
	const output =
		"Open this URL in your browser:\nhttps://auth.openai.com/codex/device\nEnter code: WNI0-DCHVR\n\nWaiting\u2026\n";
	expect(parseLoginPrompt("gjc-codex", output)?.userCode).toBe("WNI0-DCHVR");
});

test("a link cut off mid-chunk is not used", () => {
	expect(parseLoginPrompt("claude", "visit:\nhttps://claude.ai/oauth/auth")).toBeUndefined();
	expect(parseLoginPrompt("claude", "visit:\nhttps://claude.ai/oauth/authorize?x=1\n")?.url).toBe(
		"https://claude.ai/oauth/authorize?x=1",
	);
});

test("an Antigravity account signs in only through the agy engine", () => {
	expect(LOGIN_METHODS.filter((method) => method.startsWith("gjc-"))).toEqual(["gjc-codex", "gjc-claude"]);
	expect(LOGIN_METHODS).toContain("agy");
});

test("a link to any other host is refused", () => {
	expect(() => parseLoginPrompt("agy", "https://accounts.google.com.evil.test/o \n")).toThrow("unexpected login URL");
});

test("the pasted code reaches the CLI and completes the login", async () => {
	const session = await startLogin(
		fakeRuntime('echo "https://claude.ai/oauth/authorize?x=1"; read code; [ "$code" = abc#123 ]'),
		"red",
		"claude",
	);
	expect(session.prompt.needsCode).toBe(true);
	expect(() => session.submit("a\nb")).toThrow("single line");
	session.submit(" abc#123 ");
	await session.done;
});

test("a refused code rejects without repeating it", async () => {
	const session = await startLogin(
		fakeRuntime('echo "https://claude.ai/oauth/authorize?x=1"; read code; echo "bad $code"; exit 1'),
		"red",
		"claude",
	);
	session.submit("private-code");
	const error = await session.done.then(
		() => undefined,
		(reason: Error) => reason,
	);
	expect(error?.message).toContain("exit 1");
	expect(error?.message).not.toContain("private-code");
});

test("startLogin verifies ownership before spawning", async () => {
	let spawned = 0;
	const runtime = {
		verify: async () => {
			throw new Error("not owned");
		},
		hostCommand: () => {
			spawned += 1;
			return ["sh", "-c", "true"];
		},
	} as unknown as GajaeRuntime;
	await expect(startLogin(runtime, "red", "agy")).rejects.toThrow("not owned");
	expect(spawned).toBe(0);
});

test("a CLI that never prints a link fails instead of hanging", async () => {
	await expect(startLogin(fakeRuntime("exit 0"), "red", "agy")).rejects.toThrow("without a login link");
	await expect(startLogin(fakeRuntime("exec sleep 5"), "red", "agy", { promptTimeoutMs: 50 })).rejects.toThrow(
		"did not print a login link",
	);
});
