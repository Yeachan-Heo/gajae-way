import { afterEach, beforeEach, expect, test } from "bun:test";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { AVATARS, giveAvatars } from "../src/avatar";
import type { FetchLike, SetupTokens, ValidatedIdentity } from "../src/setup";

const DISCORD = "discord-secret-token";
const TELEGRAM = "123:telegram-secret-token";
let home: string;
let lines: string[];
let calls: { url: string; init: RequestInit }[];

beforeEach(async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-avatar-"));
	lines = [];
	calls = [];
});
afterEach(async () => {
	await rm(home, { recursive: true, force: true });
});

function give(
	tokens: SetupTokens,
	options: { hasPicture?: boolean; photos?: number; status?: number; random?: number } = {},
) {
	const fetch: FetchLike = async (url, init) => {
		calls.push({ url, init: init ?? {} });
		if (url.endsWith("/getMe")) return Response.json({ ok: true, result: { id: 5 } });
		if (url.includes("/getUserProfilePhotos"))
			return Response.json({ ok: true, result: { total_count: options.photos ?? 0 } });
		const status = options.status ?? 200;
		return Response.json({ ok: status === 200 }, { status });
	};
	const identities: ValidatedIdentity[] = tokens.discord
		? [{ platform: "discord", summary: "", hasPicture: options.hasPicture ?? false }]
		: [];
	return giveAvatars({
		home,
		tokens,
		identities,
		fetch,
		log: (line) => lines.push(line),
		random: () => options.random ?? 0,
	});
}

test("every colour is a distinct JPEG of at least 512 pixels", async () => {
	const seen = new Set<string>();
	for (const path of Object.values(AVATARS)) {
		const bytes = await readFile(path);
		expect(bytes.subarray(0, 3).toString("hex")).toBe("ffd8ff");
		expect(await new Bun.Image(bytes).metadata()).toMatchObject({ width: 512, height: 512 });
		seen.add(Bun.hash(bytes).toString());
	}
	expect(seen.size).toBe(10);
});

test("a new home gets one random colour and shows the same one on every platform", async () => {
	await give({ discord: { token: DISCORD }, telegram: { token: TELEGRAM } }, { random: 0.99 });
	const pink = await readFile(AVATARS.pink);
	expect((await readFile(join(home, "avatar.jpg"))).equals(pink)).toBe(true);
	const patch = calls.find((call) => call.init.method === "PATCH");
	expect(JSON.parse(String(patch?.init.body)).avatar).toBe(`data:image/jpeg;base64,${pink.toString("base64")}`);
	const form = calls.find((call) => call.url.endsWith("/setMyProfilePhoto"))?.init.body as FormData;
	expect(JSON.parse(String(form.get("photo")))).toEqual({ type: "static", photo: "attach://picture" });
	expect(Buffer.from(await (form.get("picture") as Blob).arrayBuffer()).equals(pink)).toBe(true);
});

test("a bot that already has a picture keeps it", async () => {
	await give({ discord: { token: DISCORD }, telegram: { token: TELEGRAM } }, { hasPicture: true, photos: 1 });
	expect(calls.some((call) => call.init.method !== undefined)).toBe(false);
	expect(await Bun.file(join(home, "avatar.jpg")).exists()).toBe(false);
});

test("Slack links the app's own page and never prints its token", async () => {
	const slack = { botToken: "xoxb-1", appToken: "xapp-1-A0123-99-secret" };
	await give({ slack });
	expect(lines.join("\n")).toContain("https://api.slack.com/apps/A0123/general");
	expect(lines.join("\n")).not.toContain("secret");
});

test("Slack prints upload instructions when avatar.jpg already exists from an earlier setup", async () => {
	await give({ discord: { token: DISCORD } });
	expect(lines).toEqual(["discord: gave the bot its profile picture"]);
	lines.length = 0;
	await give({ slack: { botToken: "xoxb-1", appToken: "xapp-1-A0123-99-secret" } });
	const output = lines.join("\n");
	expect(output).toContain(`upload ${join(home, "avatar.jpg")} under Display Information > App icon`);
	expect(output).toContain("https://api.slack.com/apps/A0123/general");
	expect(output).not.toContain("secret");
});

test("a kept avatar.jpg is reused, never replaced, and still gets Slack upload instructions", async () => {
	await writeFile(join(home, "avatar.jpg"), "my own picture");
	await give({ slack: { botToken: "xoxb-1", appToken: "xapp-1-A0123-99-secret" }, discord: { token: DISCORD } });
	expect(lines).toContain(
		`slack: to give your bot its picture, upload ${join(home, "avatar.jpg")} under Display Information > App icon:`,
	);
	expect(lines).toContain("  https://api.slack.com/apps/A0123/general");
	expect(lines).toContain("discord: gave the bot its profile picture");
	expect(String(calls.at(-1)?.init.body)).toContain(Buffer.from("my own picture").toString("base64"));
	expect(await readFile(join(home, "avatar.jpg"), "utf8")).toBe("my own picture");
});

test("a refusal is a warning without the token, not a failed setup", async () => {
	await give({ discord: { token: DISCORD }, telegram: { token: TELEGRAM } }, { status: 429 });
	expect(lines).toHaveLength(2);
	for (const line of lines) expect(line).toContain("could not set the profile picture (HTTP 429)");
	expect(lines.join("\n")).not.toContain("secret");
});
