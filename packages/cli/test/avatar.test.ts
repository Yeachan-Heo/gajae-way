import { afterEach, beforeEach, expect, test } from "bun:test";
import { lstat, mkdtemp, readFile, rm, symlink, truncate, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { AVATARS, giveAvatars, MAX_AVATAR_BYTES, readKeptAvatar } from "../src/avatar";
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

type GiveOptions = {
	hasPicture?: boolean;
	photos?: number;
	photosStatus?: number;
	photosBody?: Record<string, unknown>;
	status?: number;
	random?: number;
};

function makeFetch(sink: { url: string; init: RequestInit }[], options: GiveOptions = {}): FetchLike {
	return async (url, init) => {
		sink.push({ url, init: init ?? {} });
		if (url.endsWith("/getMe")) return Response.json({ ok: true, result: { id: 5 } });
		if (url.includes("/getUserProfilePhotos"))
			return Response.json(options.photosBody ?? { ok: true, result: { total_count: options.photos ?? 0 } }, {
				status: options.photosStatus ?? 200,
			});
		const status = options.status ?? 200;
		return Response.json({ ok: status === 200 }, { status });
	};
}

function give(tokens: SetupTokens, options: GiveOptions = {}) {
	const identities: ValidatedIdentity[] = tokens.discord
		? [{ platform: "discord", summary: "", hasPicture: options.hasPicture ?? false }]
		: [];
	return giveAvatars({
		home,
		tokens,
		identities,
		fetch: makeFetch(calls, options),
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

test("a symlinked avatar.jpg is rejected, not read or uploaded", async () => {
	const target = join(home, "secret.txt");
	await writeFile(target, "local secret");
	await symlink(target, join(home, "avatar.jpg"));
	await give({ discord: { token: DISCORD }, telegram: { token: TELEGRAM } });
	for (const line of lines) expect(line).toContain("could not set the profile picture (");
	expect(lines.join("\n")).toContain("symbolic link");
	expect(calls.some((call) => call.init.method === "PATCH")).toBe(false);
	expect(calls.some((call) => call.url.endsWith("/setMyProfilePhoto"))).toBe(false);
	expect((await lstat(join(home, "avatar.jpg"))).isSymbolicLink()).toBe(true);
	expect(lines.join("\n")).not.toContain(Buffer.from("local secret").toString("base64"));
});

test("a FIFO at avatar.jpg is rejected without blocking setup", async () => {
	expect(Bun.spawnSync(["mkfifo", join(home, "avatar.jpg")]).exitCode).toBe(0);
	await give({ discord: { token: DISCORD } });
	expect(lines).toHaveLength(1);
	expect(lines[0]).toContain("is not a regular file");
	expect(calls.some((call) => call.init.method === "PATCH")).toBe(false);
});

test("a platform without O_NOFOLLOW never reads avatar.jpg", async () => {
	await writeFile(join(home, "avatar.jpg"), "picture");
	await expect(readKeptAvatar(join(home, "avatar.jpg"), 0)).rejects.toThrow("without following links");
});

test("an avatar.jpg over the size limit is a warning and is not uploaded", async () => {
	const path = join(home, "avatar.jpg");
	await writeFile(path, "");
	await truncate(path, MAX_AVATAR_BYTES + 1);
	await give({ discord: { token: DISCORD }, telegram: { token: TELEGRAM } });
	expect(lines).toHaveLength(2);
	for (const line of lines) expect(line).toContain("is larger than 8 MiB");
	expect(calls.some((call) => call.init.method !== undefined)).toBe(false);
	await truncate(path, MAX_AVATAR_BYTES);
	expect((await readKeptAvatar(path))?.byteLength).toBe(MAX_AVATAR_BYTES);
});

test("concurrent first setups apply one winning avatar to every platform", async () => {
	const callsA: { url: string; init: RequestInit }[] = [];
	const callsB: { url: string; init: RequestInit }[] = [];
	const logA: string[] = [];
	const logB: string[] = [];
	const identities: ValidatedIdentity[] = [{ platform: "discord", summary: "", hasPicture: false }];
	const setup = (sink: { url: string; init: RequestInit }[], log: string[], random: number) =>
		giveAvatars({
			home,
			tokens: { discord: { token: DISCORD } },
			identities,
			fetch: makeFetch(sink, { random }),
			log: (line) => log.push(line),
			random: () => random,
		});
	await Promise.all([setup(callsA, logA, 0), setup(callsB, logB, 0.1)]);
	const payload = (sink: { url: string; init: RequestInit }[]) =>
		JSON.parse(String(sink.find((call) => call.init.method === "PATCH")?.init.body)).avatar;
	expect(payload(callsA)).toBe(payload(callsB));
	const stored = await readFile(join(home, "avatar.jpg"));
	expect(payload(callsA)).toBe(`data:image/jpeg;base64,${stored.toString("base64")}`);
});

test("a Telegram profile lookup failure warns instead of silently skipping the avatar", async () => {
	await give({ telegram: { token: TELEGRAM } }, { photosStatus: 500 });
	expect(lines).toEqual(["warning: telegram: could not set the profile picture (profile lookup failed (HTTP 500))"]);
	expect(calls.some((call) => call.url.endsWith("/setMyProfilePhoto"))).toBe(false);
	lines.length = 0;
	calls.length = 0;
	await give({ telegram: { token: TELEGRAM } }, { photosBody: { ok: true, result: {} } });
	expect(lines).toHaveLength(1);
	expect(lines[0]).toContain("profile lookup failed");
});
