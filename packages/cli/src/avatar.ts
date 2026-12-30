import { randomUUID } from "node:crypto";
import { constants } from "node:fs";
import { chmod, link, open, rm, writeFile } from "node:fs/promises";
import { isAbsolute, join } from "node:path";
import cobalt from "./avatars/cobalt.jpg" with { type: "file" };
import coral from "./avatars/coral.jpg" with { type: "file" };
import lemon from "./avatars/lemon.jpg" with { type: "file" };
import lime from "./avatars/lime.jpg" with { type: "file" };
import mint from "./avatars/mint.jpg" with { type: "file" };
import pink from "./avatars/pink.jpg" with { type: "file" };
import sky from "./avatars/sky.jpg" with { type: "file" };
import tangerine from "./avatars/tangerine.jpg" with { type: "file" };
import teal from "./avatars/teal.jpg" with { type: "file" };
import violet from "./avatars/violet.jpg" with { type: "file" };
import { type FetchLike, requestJson, type SetupTokens, type ValidatedIdentity } from "./setup";

/** The brand mascot in ten colours, rendered by `scripts/render-avatars.ts`. */
export const AVATARS = { coral, tangerine, lemon, lime, mint, teal, sky, cobalt, violet, pink } as const;

export interface AvatarOptions {
	readonly home: string;
	readonly tokens: SetupTokens;
	readonly identities: readonly ValidatedIdentity[];
	readonly fetch: FetchLike;
	readonly log: (line: string) => void;
	readonly random?: () => number;
}

interface Avatar {
	readonly path: string;
	readonly bytes: Uint8Array<ArrayBuffer>;
}

function errorCode(error: unknown): string | undefined {
	return (error as NodeJS.ErrnoException | undefined)?.code;
}

/** Read an avatar without following a symlink that another principal may have planted. */
async function readKeptAvatar(path: string): Promise<Uint8Array<ArrayBuffer> | undefined> {
	let handle: Awaited<ReturnType<typeof open>> | undefined;
	try {
		// O_NONBLOCK: opening a planted FIFO would otherwise wait for a writer forever.
		handle = await open(path, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0) | (constants.O_NONBLOCK ?? 0));
	} catch (error) {
		const code = errorCode(error);
		if (code === "ENOENT") return undefined;
		if (code === "ELOOP") throw new Error(`${path} is a symbolic link; remove it and run setup again`);
		throw new Error(`cannot read ${path} (${code ?? "unreadable"})`);
	}
	try {
		const stat = await handle.stat();
		if (!stat.isFile()) throw new Error(`${path} is not a regular file; remove it and run setup again`);
		return (await handle.readFile()) as Uint8Array<ArrayBuffer>;
	} finally {
		await handle.close();
	}
}

/**
 * One colour per home, kept in `avatar.jpg` so the bot looks the same on every platform.
 * Creation links a fully written temp file into place, so only one process wins and a
 * loser reloads the winner's bytes instead of applying its own choice.
 */
async function homeAvatar(home: string, random: () => number): Promise<Avatar> {
	const path = join(home, "avatar.jpg");
	const kept = await readKeptAvatar(path);
	if (kept !== undefined) return { path, bytes: kept };
	const sources = Object.values(AVATARS);
	const source = sources[Math.floor(random() * sources.length)] ?? coral;
	const bytes = await Bun.file(isAbsolute(source) ? source : join(import.meta.dir, source)).bytes();
	const temporary = `${path}.${randomUUID()}.tmp`;
	try {
		await writeFile(temporary, bytes, { flag: "wx", mode: 0o600 });
		await chmod(temporary, 0o600);
		try {
			await link(temporary, path);
			return { path, bytes };
		} catch (error) {
			if (errorCode(error) !== "EEXIST") throw error;
		}
	} finally {
		await rm(temporary, { force: true });
	}
	const winner = await readKeptAvatar(path);
	if (winner === undefined) throw new Error(`${path} disappeared while setup was choosing an avatar; run setup again`);
	return { path, bytes: winner };
}

/**
 * Gives a new bot the mascot in a random colour. A bot that already has a picture
 * keeps it, and a platform that refuses only costs the picture, never the setup.
 */
export async function giveAvatars(options: AvatarOptions): Promise<void> {
	const { home, tokens, identities, fetch: fetcher, log } = options;
	const avatar = () => homeAvatar(home, options.random ?? Math.random);
	const attempt = async (platform: string, set: () => Promise<void>) => {
		try {
			await set();
		} catch (error) {
			log(
				`warning: ${platform}: could not set the profile picture (${error instanceof Error ? error.message : String(error)})`,
			);
		}
	};

	const { slack, discord, telegram } = tokens;
	if (slack)
		await attempt("slack", async () => {
			const { path } = await avatar();
			// Slack lets only a separate manager app set another app's icon, so this one is by hand.
			const appId = /^xapp-\d+-(A[A-Z0-9]+)-/.exec(slack.appToken)?.[1];
			log(`slack: to give your bot its picture, upload ${path} under Display Information > App icon:`);
			log(`  https://api.slack.com/apps${appId ? `/${appId}/general` : ""}`);
		});
	if (discord && identities.some((identity) => identity.platform === "discord" && identity.hasPicture === false))
		await attempt("discord", async () => {
			const { bytes } = await avatar();
			const { status } = await requestJson(
				fetcher,
				"discord",
				"https://discord.com/api/v10/users/@me",
				{
					method: "PATCH",
					headers: { authorization: `Bot ${discord.token}`, "content-type": "application/json" },
					body: JSON.stringify({ avatar: `data:image/jpeg;base64,${Buffer.from(bytes).toString("base64")}` }),
				},
				[discord.token],
			);
			if (status !== 200) throw new Error(`HTTP ${status}`);
			log("discord: gave the bot its profile picture");
		});
	if (telegram)
		await attempt("telegram", async () => {
			const api = `https://api.telegram.org/bot${telegram.token}`;
			const secrets = [telegram.token];
			const me = await requestJson(fetcher, "telegram", `${api}/getMe`, {}, secrets);
			const id = (me.body.result as { id?: unknown } | undefined)?.id;
			if (me.status !== 200 || me.body.ok !== true || id === undefined)
				throw new Error(`getMe failed (HTTP ${me.status})`);
			const photos = await requestJson(
				fetcher,
				"telegram",
				`${api}/getUserProfilePhotos?user_id=${String(id)}&limit=1`,
				{},
				secrets,
			);
			const count = (photos.body.result as { total_count?: unknown } | undefined)?.total_count;
			if (photos.status !== 200 || photos.body.ok !== true || typeof count !== "number" || count < 0)
				throw new Error(`profile lookup failed (HTTP ${photos.status})`);
			// Anything but a certain "none" may be a picture somebody chose.
			if (count !== 0) return;
			const { bytes } = await avatar();
			const form = new FormData();
			form.set("photo", JSON.stringify({ type: "static", photo: "attach://picture" }));
			form.set("picture", new Blob([bytes], { type: "image/jpeg" }), "avatar.jpg");
			const set = await requestJson(
				fetcher,
				"telegram",
				`${api}/setMyProfilePhoto`,
				{ method: "POST", body: form },
				secrets,
			);
			if (set.body.ok !== true) throw new Error(`HTTP ${set.status}`);
			log("telegram: gave the bot its profile picture");
		});
}
