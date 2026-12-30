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
import { type FetchLike, requestJson, type SetupTokens, type ValidatedIdentity, writePrivateFile } from "./setup";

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
	/** False when an earlier setup of this home already chose it. */
	readonly chosenNow: boolean;
}

/** One colour per home, kept in `avatar.jpg` so the bot looks the same on every platform. */
async function homeAvatar(home: string, random: () => number): Promise<Avatar> {
	const path = join(home, "avatar.jpg");
	const kept = Bun.file(path);
	if (await kept.exists()) return { path, bytes: await kept.bytes(), chosenNow: false };
	const sources = Object.values(AVATARS);
	const source = sources[Math.floor(random() * sources.length)] ?? coral;
	const bytes = await Bun.file(isAbsolute(source) ? source : join(import.meta.dir, source)).bytes();
	await writePrivateFile(path, bytes);
	return { path, bytes, chosenNow: true };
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
			const { path, chosenNow } = await avatar();
			if (!chosenNow) return;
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
			const photos = await requestJson(
				fetcher,
				"telegram",
				`${api}/getUserProfilePhotos?user_id=${String(id)}&limit=1`,
				{},
				secrets,
			);
			// Anything but a certain "none" may be a picture somebody chose.
			if ((photos.body.result as { total_count?: unknown } | undefined)?.total_count !== 0) return;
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
